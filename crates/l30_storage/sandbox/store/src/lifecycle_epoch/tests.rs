//! The epoch the trigger keeps and the generations the claim mints from it.

use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::{LifecycleEpoch, lock, read};
use crate::k8s_executions::claim::mint_generation;

async fn insert_sandbox(pool: &PgPool, lifecycle: &str) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes
            (id, user_id, org_id, managed_by, lifecycle, network_policy_generation)
         VALUES ($1, $2::UUID, $3::UUID, $4, $5, 1)"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Kubernetes)
    .bind(lifecycle)
    .execute(pool)
    .await?;
    Ok(id)
}

async fn epoch(pool: &PgPool, id: SandboxId) -> TestResult<i64> {
    Ok(read(pool, id).await?.ok_or("sandbox row must exist")?.get())
}

async fn write(pool: &PgPool, id: SandboxId, set: &'static str) -> TestResult {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE sandboxes SET {set} WHERE id = $1"
    )))
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn the_trigger_bumps_the_epoch_on_lifecycle_and_restore_operation_changes_only() -> TestResult
{
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "suspended").await?;
    assert_eq!(epoch(pool, id).await?, LifecycleEpoch::CREATE.get());

    // A write that moves neither leaves it.
    write(
        pool,
        id,
        "placement = 'unplaced', command_ready_pending = FALSE",
    )
    .await?;
    assert_eq!(epoch(pool, id).await?, 1);
    // A writer can't set it: the trigger keeps one bump per change.
    write(pool, id, "lifecycle_epoch = 40").await?;
    assert_eq!(epoch(pool, id).await?, 1);

    // A lifecycle change and a restore operation's token each bump it once,
    // even in one write.
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle = 'restoring',
                restore_lease_token = $2,
                restore_lease_expires_at = NOW() + INTERVAL '1 minute'
          WHERE id = $1"
    ))
    .bind(id)
    .bind(Uuid::now_v7())
    .execute(pool)
    .await?;
    assert_eq!(epoch(pool, id).await?, 2);
    sqlx::query(sql!(
        "UPDATE sandboxes SET restore_lease_token = $2 WHERE id = $1"
    ))
    .bind(id)
    .bind(Uuid::now_v7())
    .execute(pool)
    .await?;
    assert_eq!(epoch(pool, id).await?, 3);
    // Expiring the lease keeps its token: the same operation.
    write(pool, id, "restore_lease_expires_at = NOW()").await?;
    assert_eq!(epoch(pool, id).await?, 3);
    write(pool, id, "lifecycle = 'started'").await?;
    assert_eq!(epoch(pool, id).await?, 4);

    let mut tx = pool.begin().await?;
    assert_eq!(lock(&mut *tx, id).await?.map(LifecycleEpoch::get), Some(4));
    assert_eq!(lock(&mut *tx, SandboxId::new()).await?, None);
    tx.rollback().await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_new_generation_is_the_epoch_unless_one_past_the_last_is_larger() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "creating").await?;
    let mut tx = pool.begin().await?;
    // No execution yet: the first is 1, whatever the epoch.
    write(pool, id, "lifecycle = 'started'").await?;
    write(pool, id, "lifecycle = 'stopped'").await?;
    assert_eq!(epoch(pool, id).await?, 3);
    assert_eq!(mint_generation(&mut *tx, id).await?, 1);
    tx.rollback().await?;

    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
            (sandbox_id, generation, pod_name, pod_namespace, state, active)
         VALUES ($1, 1, $2, 'sandboxes', 'terminated', FALSE)"
    ))
    .bind(id)
    .bind(format!("sbx-epoch-{}", Uuid::now_v7()))
    .execute(pool)
    .await?;
    let mut tx = pool.begin().await?;
    assert_eq!(mint_generation(&mut *tx, id).await?, 3, "the epoch");
    tx.rollback().await?;

    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
            (sandbox_id, generation, pod_name, pod_namespace, state, active)
         VALUES ($1, 7, $2, 'sandboxes', 'terminated', FALSE)"
    ))
    .bind(id)
    .bind(format!("sbx-epoch-{}", Uuid::now_v7()))
    .execute(pool)
    .await?;
    let mut tx = pool.begin().await?;
    assert_eq!(mint_generation(&mut *tx, id).await?, 8, "one past the last");
    tx.rollback().await?;
    Ok(())
}
