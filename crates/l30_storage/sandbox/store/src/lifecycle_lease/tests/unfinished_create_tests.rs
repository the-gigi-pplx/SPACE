//! Unfinished creates against Postgres. A `created` row (an earlier
//! release's, or one a node's activation rollback still leaves) that the
//! switch adopts, and a pooled claim that never settled, both end as an
//! expired `create` the reconciler's classification discards.

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{self as fix, try_pg_test_db};
use pplx_space_golden_lifecycle::classify::{Bounds, Cell, ProblemKind, Repair, classify};
use pplx_space_golden_lifecycle::graph::OperationKind;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle as L, SandboxTransitionTargetState};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::super::unfinished_create::LEGACY_CREATED_OWNER;
use super::super::{adopt_legacy_created, expired, read};
use super::{insert_sandbox, let_deadline_pass, lifecycle_of, place_on};
use crate::lifecycle_lease;

/// The repair the reconciler's expired scan classifies `id` to.
async fn repair_of(pool: &PgPool, id: SandboxId) -> TestResult<Repair> {
    let scan = expired(pool, 100, None).await?;
    let (_, facts) = scan
        .facts
        .iter()
        .find(|(found, _)| *found == id)
        .ok_or_else(|| format!("{id} is in the expired scan"))?;
    match classify(facts, scan.now, Bounds::default()) {
        Cell::Problem(problem) => {
            assert!(
                matches!(problem.kind, ProblemKind::OperationExpired { .. }),
                "{problem:?}"
            );
            Ok(problem.repair)
        }
        other => Err(format!("expected an expired operation, got {other:?}").into()),
    }
}

/// The open operation's kind, origin and owner.
async fn open_of(pool: &PgPool, id: SandboxId) -> TestResult<(OperationKind, L, String)> {
    let open = read(pool, id)
        .await?
        .and_then(|lease| lease.open)
        .ok_or_else(|| format!("{id} has an open operation"))?;
    Ok((open.kind, open.origin, open.owner))
}

/// The switch adopts idle `created` rows of its substrate only, skips a
/// held row and one an operation reached first, and leaves every other
/// lifecycle alone. What it adopts is an expired create from `created`,
/// which the reconciler discards, and a second pass finds nothing.
#[tokio::test]
async fn a_legacy_created_row_becomes_an_expired_create_the_reconciler_discards() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let idle = insert_sandbox(pool, "created").await?;
    let held = insert_sandbox(pool, "created").await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET hold_reason = 'operator' WHERE id = $1"
    ))
    .bind(held)
    .execute(pool)
    .await?;
    let open = insert_sandbox(pool, "created").await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle_epoch = 1, op_kind = 'delete', op_owner = 'api', op_origin = 'created',
                op_opened_at = now(), op_deadline = now() + interval '1 hour'
          WHERE id = $1"
    ))
    .bind(open)
    .execute(pool)
    .await?;
    let started = insert_sandbox(pool, "started").await?;

    assert_eq!(
        adopt_legacy_created(&Db::from(pool.clone()), 100, None, false).await?,
        0,
        "a substrate that tears down through a node leaves an unplaced row alone"
    );
    assert_eq!(
        adopt_legacy_created(&Db::from(pool.clone()), 100, Some("k8s"), true).await?,
        0,
        "another substrate's switch leaves the rows alone"
    );
    assert_eq!(
        adopt_legacy_created(&Db::from(pool.clone()), 100, None, true).await?,
        1
    );
    assert_eq!(
        lifecycle_of(pool, idle).await?,
        "created",
        "the adoption keeps it refused"
    );
    assert_eq!(
        open_of(pool, idle).await?,
        (
            OperationKind::Create,
            L::Created,
            LEGACY_CREATED_OWNER.to_string()
        )
    );
    for (id, lifecycle) in [(held, "created"), (open, "created"), (started, "started")] {
        assert_eq!(lifecycle_of(pool, id).await?, lifecycle, "{id}");
    }
    assert_eq!(
        read(pool, open)
            .await?
            .and_then(|lease| lease.open)
            .map(|op| op.kind),
        Some(OperationKind::Delete),
        "the delete that reached it first still holds it"
    );
    assert!(matches!(
        repair_of(pool, idle).await?,
        Repair::DiscardCreate { .. }
    ));
    assert_eq!(
        adopt_legacy_created(&Db::from(pool.clone()), 100, None, true).await?,
        0
    );
    Ok(())
}

/// A node's activation rollback whose receipt targets `created` still
/// unplaces the row at `created`, deleting nothing while the switch is off;
/// the switch's adoption then makes it an expired create to discard.
#[tokio::test]
async fn an_activation_rollback_to_created_is_discarded_only_once_adopted() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "starting").await?;
    let node = NodeId::new();
    fix::insert_ready_worker_node(pool, node).await?;
    place_on(pool, id, node).await?;

    let mut tx = pool.begin().await?;
    assert!(
        crate::quarantine::converge_activation_rollback(
            &mut *tx,
            node,
            id,
            SandboxTransitionTargetState::Created,
            true,
        )
        .await?
    );
    tx.commit().await?;

    assert_eq!(lifecycle_of(pool, id).await?, "created");
    assert!(read(pool, id).await?.and_then(|lease| lease.open).is_none());
    let (placement, active): (String, Option<NodeId>) = sqlx::query_as(sql!(
        "SELECT placement::TEXT, active_node_id FROM sandboxes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?;
    assert_eq!((placement.as_str(), active), ("unplaced", None));
    assert_eq!(
        adopt_legacy_created(&Db::from(pool.clone()), 100, None, false).await?,
        1,
        "its target node still names where it ran, so even Direct adopts it"
    );
    assert_eq!(
        open_of(pool, id).await?,
        (
            OperationKind::Create,
            L::Created,
            LEGACY_CREATED_OWNER.to_string()
        )
    );
    assert!(matches!(
        repair_of(pool, id).await?,
        Repair::DiscardCreate { .. }
    ));
    Ok(())
}

/// A pooled claim opens a create from the slot's `paused` row; one that
/// expires before it settles is discarded, never rolled back to `paused`.
#[tokio::test]
async fn an_expired_pooled_claim_is_a_create_discard() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "paused").await?;
    lifecycle_lease::open_pooled_create(pool, id, "api").await?;
    assert_eq!(
        open_of(pool, id).await?,
        (OperationKind::Create, L::Paused, "api".to_string())
    );
    sqlx::query(sql!(
        "UPDATE sandboxes SET op_deadline = now() - interval '1 second' WHERE id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    let_deadline_pass().await;
    assert!(matches!(
        repair_of(pool, id).await?,
        Repair::DiscardCreate { .. }
    ));
    Ok(())
}

/// Adoptions not yet discarded count against the limit, whoever made them,
/// so adopting again with the same limit takes only what's left of it, and
/// concurrent adopters together never exceed it.
#[tokio::test]
async fn outstanding_adoptions_count_against_the_limit() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    for _ in 0..8 {
        insert_sandbox(pool, "created").await?;
    }
    assert_eq!(adopt_legacy_created(&handle, 3, None, true).await?, 3);
    assert_eq!(
        adopt_legacy_created(&handle, 3, None, true).await?,
        0,
        "3 are outstanding"
    );
    assert_eq!(adopt_legacy_created(&handle, 4, None, true).await?, 1);
    // A reconciler's takeover replaces the owner but not the origin, so the
    // adoption it took over still counts.
    let taken: SandboxId = sqlx::query_scalar(sql!(
        "SELECT id FROM sandboxes WHERE op_kind = 'create' ORDER BY id LIMIT 1"
    ))
    .fetch_one(pool)
    .await?;
    let epoch = read(pool, taken)
        .await?
        .and_then(|lease| lease.open)
        .map(|open| open.epoch)
        .ok_or("the adopted row has an open create")?;
    let took = lifecycle_lease::take_over(
        pool,
        taken,
        epoch,
        "reconciler",
        std::time::Duration::from_secs(60),
    )
    .await?;
    assert!(took.is_some(), "the expired adoption is taken over");
    assert_eq!(
        adopt_legacy_created(&handle, 4, None, true).await?,
        0,
        "the taken-over adoption still counts"
    );
    let (first, second) = tokio::join!(
        adopt_legacy_created(&handle, 6, None, true),
        adopt_legacy_created(&handle, 6, None, true)
    );
    assert_eq!(first? + second?, 2, "two replicas share the 2 left");
    Ok(())
}
