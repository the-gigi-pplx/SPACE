//! The adoption reads against Postgres, with the Direct route identity and
//! lifecycle epoch seeded: the probe's guard, and the lock verb's lock, scope
//! and no-wait refusal.

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, TestDbResult, insert_suspended_sandbox, pg_test_db,
    pg_test_db_with_max_connections,
};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sql_locator::sql;
use sqlx::PgPool;
use uuid::Uuid;

use super::{LiveAdoptionGenerations, lock_live_adoption_candidate, route_identity_trails_record};

/// A suspended Direct row with no active node, its route identity on
/// `node_id` at `route_generation` and its lifecycle epoch at
/// `last_generation`.
async fn unplaced(
    pool: &PgPool,
    node_id: NodeId,
    route_generation: i64,
    last_generation: i64,
) -> TestDbResult<SandboxId> {
    let sandbox_id = insert_suspended_sandbox(
        pool,
        OrgId::from_uuid(SEED_ORG_ID),
        UserId::from_uuid(SEED_USER_ID),
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET placement = 'unplaced', active_node_id = NULL WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_execution
            SET execution_generation = $3, execution_active = TRUE, execution_state = 'running',
                execution_node_id = $2, execution_route_activation_id = $4,
                execution_created_at = NOW(), execution_updated_at = NOW()
          WHERE execution_sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .bind(node_id)
    .bind(route_generation)
    .bind(Uuid::now_v7())
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle_epoch = $2 WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(last_generation)
    .execute(pool)
    .await?;
    Ok(sandbox_id)
}

/// Moves the row to `restoring` under a restore operation whose deadline is
/// `expires_in_secs` from now (negative for an expired one).
async fn lease(pool: &PgPool, sandbox_id: SandboxId, expires_in_secs: i64) -> TestDbResult<()> {
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'restoring' WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle_epoch = lifecycle_epoch + 1, op_kind = 'restore', op_owner = 'test',
                op_origin = 'suspended', op_opened_at = NOW(),
                op_deadline = NOW() + make_interval(secs => $2)
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(expires_in_secs as f64)
    .execute(pool)
    .await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn route_identity_trails_record_only_behind_a_reserved_generation() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = NodeId::new();
    let sandbox_id = unplaced(pool, node_id, 2, 3).await?;
    let suspended = SandboxLifecycle::Suspended;

    assert!(route_identity_trails_record(pool, sandbox_id, node_id, 3, suspended).await?);
    for (node, generation, lifecycle, case) in [
        (
            node_id,
            2,
            suspended,
            "the route is at the record's generation",
        ),
        (
            node_id,
            4,
            suspended,
            "the epoch never reserved the generation",
        ),
        (NodeId::new(), 3, suspended, "the route is on another node"),
        (
            node_id,
            3,
            SandboxLifecycle::Started,
            "the row left the lifecycle",
        ),
    ] {
        assert!(
            !route_identity_trails_record(pool, sandbox_id, node, generation, lifecycle).await?,
            "{case}"
        );
    }

    // A row holding a restore-lease token is adopted only at its receipt.
    lease(pool, sandbox_id, -60).await?;
    assert!(
        !route_identity_trails_record(pool, sandbox_id, node_id, 3, SandboxLifecycle::Restoring)
            .await?
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn lock_live_adoption_candidate_locks_the_row_and_its_execution() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(3).await?;
    let pool = &db.pool;
    let node_id = NodeId::new();
    let sandbox_id = unplaced(pool, node_id, 2, 3).await?;

    let mut transaction = pool.begin().await?;
    let generations = lock_live_adoption_candidate(
        &mut *transaction,
        sandbox_id,
        SandboxLifecycle::Suspended,
        node_id,
        3,
    )
    .await?;
    assert_eq!(
        generations,
        Some(LiveAdoptionGenerations {
            execution_generation: 2,
            lifecycle_epoch: 3,
        })
    );

    // Until the transaction ends, the row and its execution row are locked.
    let mut other = pool.acquire().await?;
    let row_lock = sqlx::query(sql!(
        "SELECT 1 FROM sandboxes WHERE id = $1 FOR NO KEY UPDATE NOWAIT"
    ))
    .bind(sandbox_id)
    .execute(&mut *other)
    .await
    .expect_err("the candidate row is locked");
    assert_eq!(
        row_lock
            .as_database_error()
            .and_then(|error| error.code())
            .as_deref(),
        Some("55P03")
    );
    // The lock is exactly `FOR NO KEY UPDATE`: a route insert's foreign-key
    // check (`FOR KEY SHARE`) is not blocked, and `FOR SHARE` is.
    sqlx::query(sql!(
        "SELECT 1 FROM sandboxes WHERE id = $1 FOR KEY SHARE NOWAIT"
    ))
    .bind(sandbox_id)
    .execute(&mut *other)
    .await?;
    let share_lock = sqlx::query(sql!(
        "SELECT 1 FROM sandboxes WHERE id = $1 FOR SHARE NOWAIT"
    ))
    .bind(sandbox_id)
    .execute(&mut *other)
    .await
    .expect_err("the candidate row is locked against FOR SHARE");
    assert_eq!(
        share_lock
            .as_database_error()
            .and_then(|error| error.code())
            .as_deref(),
        Some("55P03")
    );
    // The derived table locks the execution row the same way, so a route
    // writer's update of it waits for the adoption.
    let execution_lock = sqlx::query(sql!(
        "SELECT 1 FROM sandbox_execution WHERE execution_sandbox_id = $1 FOR NO KEY UPDATE NOWAIT"
    ))
    .bind(sandbox_id)
    .execute(&mut *other)
    .await
    .expect_err("the candidate's execution row is locked");
    assert_eq!(
        execution_lock
            .as_database_error()
            .and_then(|error| error.code())
            .as_deref(),
        Some("55P03")
    );
    transaction.commit().await?;
    sqlx::query(sql!(
        "SELECT 1 FROM sandboxes WHERE id = $1 FOR NO KEY UPDATE NOWAIT"
    ))
    .bind(sandbox_id)
    .execute(&mut *other)
    .await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn lock_live_adoption_candidate_refuses_without_waiting() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(3).await?;
    let pool = &db.pool;
    let node_id = NodeId::new();
    let leased = unplaced(pool, node_id, 3, 3).await?;
    lease(pool, leased, 60).await?;
    let behind = unplaced(pool, node_id, 4, 4).await?;

    // Another transaction holds both rows. A row that fails the guard in the
    // statement's snapshot returns no row instead of waiting for it.
    let mut holder = pool.begin().await?;
    sqlx::query(sql!(
        "SELECT 1 FROM sandboxes WHERE id = ANY($1) FOR UPDATE"
    ))
    .bind(vec![leased, behind])
    .execute(&mut *holder)
    .await?;

    let mut transaction = pool.begin().await?;
    sqlx::query(sql!("SET LOCAL lock_timeout = '5s'"))
        .execute(&mut *transaction)
        .await?;
    for (sandbox_id, lifecycle, case) in [
        (leased, SandboxLifecycle::Restoring, "a live restore lease"),
        (
            behind,
            SandboxLifecycle::Suspended,
            "a route newer than the record",
        ),
        (behind, SandboxLifecycle::Started, "another lifecycle"),
    ] {
        assert_eq!(
            lock_live_adoption_candidate(&mut *transaction, sandbox_id, lifecycle, node_id, 3)
                .await?,
            None,
            "{case}"
        );
    }
    transaction.rollback().await?;
    holder.rollback().await?;
    Ok(())
}

/// The adoption publishes a placement and maybe `started`, so it lands only
/// under the lifecycle lease: outside an operation while none is open, and
/// inside one only at the lease's current epoch, so a wake the reconciler
/// took over can't publish its placement.
#[tokio::test(flavor = "current_thread")]
async fn adopt_live_execution_lands_only_under_the_lifecycle_lease() -> TestDbResult<()> {
    use crate::lifecycle_lease;
    use crate::test_support::lifecycle_operation::open_restore;
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = NodeId::new();
    let sandbox_id = unplaced(pool, node_id, 2, 3).await?;
    let adopt = || async {
        let mut transaction = pool.begin().await?;
        let adopted = crate::direct::adopt_live_execution(
            &mut *transaction,
            sandbox_id,
            node_id,
            SandboxLifecycle::Suspended,
            true,
            true,
        )
        .await?;
        transaction.commit().await?;
        TestDbResult::Ok(adopted)
    };

    let Some(stale) = open_restore(pool, sandbox_id, std::time::Duration::ZERO).await? else {
        return Err("the restore didn't open".into());
    };
    assert!(!adopt().await?, "outside the open restore");
    let Some(current) = lifecycle_lease::take_over(
        pool,
        sandbox_id,
        stale,
        "test-reconciler",
        std::time::Duration::from_secs(60),
    )
    .await?
    else {
        return Err("the takeover didn't land".into());
    };
    assert!(
        !lifecycle_lease::fenced(sandbox_id, stale, adopt()).await?,
        "under the superseded epoch"
    );
    assert!(
        lifecycle_lease::fenced(sandbox_id, current, adopt()).await?,
        "under the current epoch"
    );
    Ok(())
}
