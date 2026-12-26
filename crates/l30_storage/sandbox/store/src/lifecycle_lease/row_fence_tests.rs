//! Writes that fence in their own predicate instead of calling
//! `sandbox_lifecycle_fence_assert` first: a stale epoch is still refused
//! with `LF001` and writes nothing, a gone row answers as the assert did, and
//! the current epoch writes.

use std::time::Duration;

use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_golden_lifecycle::graph::OperationKind;
use pplx_space_golden_lifecycle::lease::Epoch;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::{Acquired, Settle, acquire, fenced, is_fence_refusal, settle};
use crate::{restore_lease, suspend, wake};

const MINUTE: Duration = Duration::from_secs(60);

async fn insert_sandbox(pool: &PgPool, lifecycle: &str) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, managed_by, lifecycle, placement, network_policy_generation
         )
         VALUES ($1, $2, $3, 'k8s', $4, 'on_node', 1)"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(lifecycle)
    .execute(pool)
    .await?;
    Ok(id)
}

async fn open(pool: &PgPool, id: SandboxId, kind: OperationKind) -> TestResult<Epoch> {
    let Acquired::Opened { epoch, .. } = acquire(pool, id, kind, "api", None, MINUTE).await? else {
        panic!("opens");
    };
    Ok(epoch)
}

async fn row(pool: &PgPool, id: SandboxId) -> TestResult<(String, String)> {
    Ok(sqlx::query_as(sql!(
        "SELECT lifecycle, placement FROM sandboxes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

#[tokio::test]
async fn a_restore_revert_at_a_stale_epoch_is_refused_and_writes_nothing() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "restoring").await?;
    let epoch = open(pool, id, OperationKind::Restore).await?;

    let mut tx = pool.begin().await?;
    let refused = fenced(
        id,
        epoch.next(),
        restore_lease::revert_restore_claim(
            &mut *tx,
            id,
            restore_lease::RevertPlacement::RetireExecution,
            false,
        ),
    )
    .await
    .expect_err("a stale epoch is refused");
    assert!(is_fence_refusal(&refused), "{refused}");
    drop(tx);

    assert_eq!(row(pool, id).await?, ("restoring".into(), "on_node".into()));
    Ok(())
}

#[tokio::test]
async fn a_restore_revert_at_the_current_epoch_writes() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "restoring").await?;
    let epoch = open(pool, id, OperationKind::Restore).await?;

    let mut tx = pool.begin().await?;
    fenced(
        id,
        epoch,
        restore_lease::revert_restore_claim(
            &mut *tx,
            id,
            restore_lease::RevertPlacement::RetireExecution,
            false,
        ),
    )
    .await?;
    tx.commit().await?;

    assert_eq!(
        row(pool, id).await?,
        ("suspended".into(), "unplaced".into())
    );
    Ok(())
}

#[tokio::test]
async fn a_fenced_restore_revert_of_a_gone_sandbox_is_refused_as_before() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = SandboxId::new();

    let mut tx = pool.begin().await?;
    let refused = fenced(
        id,
        Epoch::new(3),
        restore_lease::revert_restore_claim(
            &mut *tx,
            id,
            restore_lease::RevertPlacement::Keep,
            false,
        ),
    )
    .await
    .expect_err("the fence refuses a gone row, as the assert did");
    assert!(is_fence_refusal(&refused), "{refused}");
    Ok(())
}

#[tokio::test]
async fn a_missing_pod_finalize_at_a_stale_epoch_is_refused_and_writes_nothing() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "suspending").await?;
    let epoch = open(pool, id, OperationKind::Suspend).await?;

    let mut tx = pool.begin().await?;
    let refused = fenced(
        id,
        epoch.next(),
        suspend::finalize_missing_pod_from_current_snapshot(&mut *tx, id, false),
    )
    .await
    .expect_err("a stale epoch is refused");
    assert!(is_fence_refusal(&refused), "{refused}");
    drop(tx);
    assert_eq!(
        row(pool, id).await?,
        ("suspending".into(), "on_node".into())
    );

    let mut tx = pool.begin().await?;
    fenced(
        id,
        epoch,
        suspend::finalize_missing_pod_from_current_snapshot(&mut *tx, id, false),
    )
    .await?;
    tx.commit().await?;
    assert_eq!(
        row(pool, id).await?,
        ("suspended".into(), "unplaced".into())
    );
    Ok(())
}

#[tokio::test]
async fn a_missing_pod_finalize_of_a_gone_sandbox_writes_nothing_as_before() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = SandboxId::new();

    let mut tx = pool.begin().await?;
    fenced(
        id,
        Epoch::new(3),
        suspend::finalize_missing_pod_from_current_snapshot(&mut *tx, id, false),
    )
    .await?;
    Ok(())
}

async fn epoch(pool: &PgPool, id: SandboxId) -> TestResult<i64> {
    Ok(
        sqlx::query_scalar(sql!("SELECT lifecycle_epoch FROM sandboxes WHERE id = $1"))
            .bind(id)
            .fetch_one(pool)
            .await?,
    )
}

#[tokio::test]
async fn an_unscoped_closing_write_bumps_the_epoch_past_a_stale_fenced_writer() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "restoring").await?;
    let stale = epoch(pool, id).await?;

    assert!(
        wake::complete_wake(pool, id, false).await?,
        "the wake lands with nothing open"
    );
    let current = epoch(pool, id).await?;
    assert!(
        current > stale,
        "the unscoped close bumps the epoch: {stale} -> {current}"
    );

    let refused = fenced(id, Epoch::new(stale), settle(pool, id, Settle::Started)).await;
    assert!(
        matches!(&refused, Ok(false)) || refused.as_ref().is_err_and(is_fence_refusal),
        "a writer fenced at the old epoch is refused: {refused:?}"
    );
    assert_eq!(epoch(pool, id).await?, current);

    assert!(
        fenced(id, Epoch::new(current), settle(pool, id, Settle::Started)).await?,
        "the current epoch writes"
    );
    Ok(())
}
