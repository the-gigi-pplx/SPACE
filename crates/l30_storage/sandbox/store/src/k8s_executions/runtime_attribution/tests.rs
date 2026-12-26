//! [`lock_tracked_pod`] reads what its caller decides on, and holds a
//! `FOR UPDATE` lock on the active execution row until the caller's
//! transaction ends.

use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::lock_tracked_pod;

async fn insert_sandbox(pool: &PgPool) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes
            (id, user_id, org_id, managed_by, lifecycle, network_policy_generation)
         VALUES ($1, $2::UUID, $3::UUID, $4, 'started', 1)"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Kubernetes)
    .execute(pool)
    .await?;
    Ok(id)
}

async fn insert_execution(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
    active: bool,
    pod_uid: Option<&str>,
) -> TestResult {
    sqlx::query(pplx_space_sql_locator::sql_concat!("UPDATE sandbox_execution
            SET execution_generation = $2,
                execution_pod_name = 'pod-' || $1::TEXT || '-' || $2::TEXT,
                execution_pod_namespace = 'sandboxes',
                execution_pod_uid = $3,
                execution_state = 'running',
                execution_active = $4,
                execution_pod_ip = NULL,
                execution_k8s_node_name = NULL,
                execution_created_at = NOW(),
                execution_updated_at = NOW(),
                execution_terminated_at = NULL,
                execution_activation_attempt_id = NULL,
                execution_activation_attempt_expires_at = NULL,
                execution_activation_attempt_target_state = NULL,
                execution_route_activation_id = NULL,
                execution_pod_materialized_at = NULL,
                execution_runtime_upgrade_operation_id = NULL,
                execution_runtime_upgrade_target_environment_ref = NULL,
                execution_runtime_upgrade_authorization_id = NULL, ", crate::execution_replacement_set!("TRUE"), "
            WHERE execution_sandbox_id = $1 AND (execution_generation IS NULL OR execution_generation < ($2))"))
    .bind(sandbox_id)
    .bind(generation)
    .bind(pod_uid)
    .bind(active)
    .execute(pool)
    .await?;
    Ok(())
}

/// Whether another transaction's `FOR KEY SHARE NOWAIT` on the execution
/// row fails with `lock_not_available`. Only `FOR UPDATE` refuses it, so this
/// pins the lock's mode.
async fn key_share_blocked(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
) -> TestResult<bool> {
    let mut probe = pool.begin().await?;
    let result = sqlx::query(sql!(
        "SELECT 1 FROM sandbox_execution
          WHERE execution_pod_name IS NOT NULL AND (execution_sandbox_id = $1 AND execution_generation = $2)
          FOR KEY SHARE NOWAIT"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .fetch_optional(&mut *probe)
    .await;
    probe.rollback().await?;
    match result {
        Ok(_) => Ok(false),
        Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some("55P03") => Ok(true),
        Err(error) => Err(error.into()),
    }
}

#[tokio::test(flavor = "current_thread")]
async fn lock_tracked_pod_reads_the_active_generations_uid() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let tracked = insert_sandbox(pool).await?;
    insert_execution(pool, tracked, 1, false, Some("uid-old")).await?;
    insert_execution(pool, tracked, 2, true, Some("uid-a")).await?;
    let blank = insert_sandbox(pool).await?;
    insert_execution(pool, blank, 1, true, Some("  ")).await?;

    let mut tx = pool.begin().await?;
    assert_eq!(
        lock_tracked_pod(&mut *tx, tracked, 2)
            .await?
            .map(|pod| pod.pod_uid),
        Some(Some("uid-a".to_string()))
    );
    assert_eq!(
        lock_tracked_pod(&mut *tx, blank, 1)
            .await?
            .map(|pod| pod.pod_uid),
        Some(None)
    );
    // A retired generation, one never minted, and a missing sandbox.
    assert_eq!(
        lock_tracked_pod(&mut *tx, tracked, 1)
            .await?
            .map(|pod| pod.pod_uid),
        None
    );
    assert_eq!(
        lock_tracked_pod(&mut *tx, tracked, 3)
            .await?
            .map(|pod| pod.pod_uid),
        None
    );
    assert_eq!(
        lock_tracked_pod(&mut *tx, SandboxId::new(), 1)
            .await?
            .map(|pod| pod.pod_uid),
        None
    );
    tx.rollback().await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn lock_tracked_pod_holds_for_update_until_the_transaction_ends() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox = insert_sandbox(pool).await?;
    insert_execution(pool, sandbox, 1, false, Some("uid-old")).await?;
    insert_execution(pool, sandbox, 2, true, Some("uid-a")).await?;
    assert!(!key_share_blocked(pool, sandbox, 2).await?);

    // Held until commit.
    let mut tx = pool.begin().await?;
    assert!(
        lock_tracked_pod(&mut *tx, sandbox, 2)
            .await?
            .map(|pod| pod.pod_uid)
            .is_some()
    );
    assert!(key_share_blocked(pool, sandbox, 2).await?);
    tx.commit().await?;
    assert!(!key_share_blocked(pool, sandbox, 2).await?);

    // Held until rollback.
    let mut tx = pool.begin().await?;
    assert!(
        lock_tracked_pod(&mut *tx, sandbox, 2)
            .await?
            .map(|pod| pod.pod_uid)
            .is_some()
    );
    assert!(key_share_blocked(pool, sandbox, 2).await?);
    tx.rollback().await?;
    assert!(!key_share_blocked(pool, sandbox, 2).await?);

    // A retired generation matches no row and locks nothing.
    let mut tx = pool.begin().await?;
    assert_eq!(
        lock_tracked_pod(&mut *tx, sandbox, 1)
            .await?
            .map(|pod| pod.pod_uid),
        None
    );
    assert!(!key_share_blocked(pool, sandbox, 1).await?);
    assert!(!key_share_blocked(pool, sandbox, 2).await?);
    tx.rollback().await?;
    Ok(())
}
