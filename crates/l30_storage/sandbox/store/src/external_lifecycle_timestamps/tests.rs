use pplx_space_accounts::OrgId;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_node_model::SubstrateKind;
use pplx_space_public_api::{OperationId, OperationKind, OperationTargetType, PublicSandboxId};
use pplx_space_public_operation_store::operations;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use time::Duration;

use super::{
    JoiningStamp, record_external_activated, record_external_activated_joining,
    record_external_stopped,
};
use crate::get;
use crate::lifecycle_lease::{Settle, settle};

async fn insert_sandbox(pool: &PgPool, lifecycle: &str) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes
            (id, user_id, org_id, managed_by, lifecycle, placement, template_id,
             network_policy_generation)
         VALUES ($1, $2, $3, $4, $5, 'unplaced', 'tmpl-ext-ts-test', 1)"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Space)
    .bind(lifecycle)
    .execute(pool)
    .await?;
    Ok(id)
}

#[tokio::test(flavor = "current_thread")]
async fn new_sandbox_starts_with_null_external_timestamps_and_internal_stamps_leave_them_null()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "started").await?;

    let initial = get(pool, id).await?.expect("inserted sandbox");
    assert_eq!(initial.last_external_stopped_at, None);
    assert_eq!(initial.last_external_activated_at, None);

    // Internal action stamps (shared controller/campaign/drain paths) must not
    // touch either external lifecycle timestamp.
    assert!(settle(pool, id, Settle::Stopped).await?);
    assert!(settle(pool, id, Settle::Started).await?);

    let after_internal = get(pool, id).await?.expect("sandbox still exists");
    assert_eq!(after_internal.last_external_stopped_at, None);
    assert_eq!(after_internal.last_external_activated_at, None);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn record_external_stopped_and_activated_advance_monotonically_without_touching_lifecycle_changed_at()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "stopped").await?;
    let initial = get(pool, id).await?.expect("inserted sandbox");

    assert!(record_external_stopped(pool, id).await?);
    let after_first_stop = get(pool, id).await?.expect("sandbox exists");
    let first_stop = after_first_stop
        .last_external_stopped_at
        .expect("first external stop stamped");
    assert_eq!(after_first_stop.last_external_activated_at, None);
    assert_eq!(
        after_first_stop.lifecycle_changed_at,
        initial.lifecycle_changed_at
    );

    // Repeated stop on an already-stopped sandbox advances monotonically.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    assert!(record_external_stopped(pool, id).await?);
    let after_second_stop = get(pool, id).await?.expect("sandbox exists");
    let second_stop = after_second_stop
        .last_external_stopped_at
        .expect("second external stop stamped");
    assert!(
        second_stop >= first_stop,
        "repeated stop must not move backward: first={first_stop}, second={second_stop}"
    );
    assert_eq!(after_second_stop.last_external_activated_at, None);

    // Recording activation leaves last_external_stopped_at intact.
    assert!(record_external_activated(pool, id).await?);
    let after_activate = get(pool, id).await?.expect("sandbox exists");
    let first_activate = after_activate
        .last_external_activated_at
        .expect("external activation stamped");
    assert_eq!(after_activate.last_external_stopped_at, Some(second_stop));
    assert_eq!(
        after_activate.lifecycle_changed_at,
        initial.lifecycle_changed_at
    );

    // Neither column moves backward when an existing value is already ahead of
    // the database clock (e.g. concurrent newer writer or clock skew).
    let future_stop = second_stop + Duration::hours(1);
    let future_activate = first_activate + Duration::hours(2);
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET last_external_stopped_at = $2,
                last_external_activated_at = $3
          WHERE id = $1"
    ))
    .bind(id)
    .bind(future_stop)
    .bind(future_activate)
    .execute(pool)
    .await?;

    assert!(record_external_stopped(pool, id).await?);
    assert!(record_external_activated(pool, id).await?);
    let after_future = get(pool, id).await?.expect("sandbox exists");
    assert_eq!(after_future.last_external_stopped_at, Some(future_stop));
    assert_eq!(
        after_future.last_external_activated_at,
        Some(future_activate)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn record_external_timestamps_return_false_for_missing_sandbox() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let missing = SandboxId::new();
    assert!(!record_external_stopped(&db.pool, missing).await?);
    assert!(!record_external_activated(&db.pool, missing).await?);
    Ok(())
}

/// A wake on `sandbox`, recorded and claimed through its own store.
async fn running_wake(pool: &PgPool, sandbox: SandboxId) -> TestResult<(OperationId, String)> {
    let operation_id = OperationId::new();
    let target = PublicSandboxId::from(sandbox).to_string();
    operations::insert(
        pool,
        operations::NewOperation {
            operation_id,
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            actor_user_id: None,
            api_product: "ecw",
            kind: OperationKind::WakeSandbox,
            target_type: Some(&OperationTargetType::Sandbox),
            target_id: Some(&target),
            payload_json: serde_json::json!({}),
            gc_after_days: 1,
            traceparent: None,
        },
    )
    .await?;
    let mut tx = pool.begin().await?;
    operations::claim_created(&mut *tx, operation_id, "joining-test").await?;
    tx.commit().await?;
    Ok((operation_id, target))
}

#[tokio::test(flavor = "current_thread")]
async fn a_joining_activation_stamps_only_while_its_wake_is_active() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "restoring").await?;
    let (operation, target) = running_wake(pool, id).await?;
    let stamp = |target: &str| {
        let target = target.to_owned();
        async move { record_external_activated_joining(pool, id, operation.as_uuid(), &target).await }
    };

    // A wake on another sandbox authorizes nothing here.
    let other = insert_sandbox(pool, "restoring").await?;
    let (_, other_target) = running_wake(pool, other).await?;
    assert_eq!(stamp(&other_target).await?, JoiningStamp::WakeEnded);

    // A sandbox row another writer holds is skipped, not waited on.
    let mut holder = pool.begin().await?;
    sqlx::query(sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(id)
        .execute(&mut *holder)
        .await?;
    assert_eq!(stamp(&target).await?, JoiningStamp::RowBusy);
    holder.rollback().await?;
    assert_eq!(
        get(pool, id)
            .await?
            .expect("sandbox exists")
            .last_external_activated_at,
        None
    );

    assert_eq!(stamp(&target).await?, JoiningStamp::Stamped);
    let joined = get(pool, id).await?.expect("sandbox exists");
    let stamped = joined
        .last_external_activated_at
        .expect("joined activation stamped");

    // Once the wake ended, a stop queued behind it may have finished: a late
    // joiner leaves the stamps as they are.
    assert!(
        operations::complete_claimed(
            pool,
            operation,
            "joining-test",
            "woken",
            serde_json::json!({})
        )
        .await?
    );
    assert!(record_external_stopped(pool, id).await?);
    let stopped = get(pool, id).await?.expect("sandbox exists");
    assert_eq!(stamp(&target).await?, JoiningStamp::WakeEnded);
    let after = get(pool, id).await?.expect("sandbox exists");
    assert_eq!(after.last_external_activated_at, Some(stamped));
    assert_eq!(
        after.last_external_stopped_at,
        stopped.last_external_stopped_at
    );
    Ok(())
}

/// A stop that took the row down ahead of the joined wake leaves the
/// activation unstamped even while the wake is still queued or running:
/// the executor refuses that wake.
#[tokio::test(flavor = "current_thread")]
async fn a_joining_activation_after_a_stop_leaves_the_stamps() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "stopped").await?;
    let (operation, target) = running_wake(pool, id).await?;
    assert!(record_external_stopped(pool, id).await?);
    let stopped = get(pool, id).await?.expect("sandbox exists");
    assert_eq!(
        record_external_activated_joining(pool, id, operation.as_uuid(), &target).await?,
        JoiningStamp::WakeEnded
    );
    let after = get(pool, id).await?.expect("sandbox exists");
    assert_eq!(after.last_external_activated_at, None);
    assert_eq!(
        after.last_external_stopped_at,
        stopped.last_external_stopped_at
    );
    Ok(())
}
