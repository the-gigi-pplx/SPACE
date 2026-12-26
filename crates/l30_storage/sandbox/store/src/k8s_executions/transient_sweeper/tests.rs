use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::super::ownership_test_fixture::{
    execution_state, execution_version, insert_execution, insert_sandbox,
};
use super::retire_reverted_restore_execution;

/// Runs [`retire_reverted_restore_execution`] in a transaction of its own and
/// commits it.
async fn retire(
    pool: &PgPool,
    sandbox_id: SandboxId,
    pod_name: &str,
    generation: Option<i64>,
    activation_attempt_id: Option<SandboxActivationAttemptId>,
    pod_uid: Option<&str>,
    route_activation_id: Option<SandboxActivationAttemptId>,
) -> TestResult<bool> {
    let mut tx = pool.begin().await?;
    let retired = retire_reverted_restore_execution(
        &mut *tx,
        sandbox_id,
        pod_name,
        generation,
        activation_attempt_id,
        pod_uid,
        route_activation_id,
    )
    .await?;
    tx.commit().await?;
    Ok(retired)
}

#[tokio::test(flavor = "current_thread")]
async fn retire_reverted_restore_execution_fences_on_the_recorded_identity() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox_id = insert_sandbox(pool, "suspended").await?;
    let execution = insert_execution(pool, sandbox_id, 2, "running", true, Some(" uid-2 ")).await?;
    let attempt = SandboxActivationAttemptId::from_uuid(Uuid::now_v7());
    let route = SandboxActivationAttemptId::from_uuid(Uuid::now_v7());
    let other = SandboxActivationAttemptId::from_uuid(Uuid::now_v7());
    sqlx::query(sql!(
        "UPDATE sandbox_execution
            SET execution_activation_attempt_id = $2, execution_route_activation_id = $3
          WHERE execution_pod_name IS NOT NULL AND (execution_sandbox_id = $1)"
    ))
    .bind(execution.id)
    .bind(attempt)
    .bind(route)
    .execute(pool)
    .await?;
    let before = execution_version(pool, execution.id).await?;
    let pod_name = execution.pod_name.as_str();

    // The losing cases: any one field of the identity differs.
    for (pod_name, generation, attempt_id, pod_uid, route_id) in [
        (
            "sbx-other",
            Some(2),
            Some(attempt),
            Some("uid-2"),
            Some(route),
        ),
        (pod_name, Some(3), Some(attempt), Some("uid-2"), Some(route)),
        (pod_name, None, Some(attempt), Some("uid-2"), Some(route)),
        (pod_name, Some(2), Some(other), Some("uid-2"), Some(route)),
        (pod_name, Some(2), None, Some("uid-2"), Some(route)),
        (
            pod_name,
            Some(2),
            Some(attempt),
            Some("uid-other"),
            Some(route),
        ),
        (pod_name, Some(2), Some(attempt), None, Some(route)),
        (pod_name, Some(2), Some(attempt), Some("uid-2"), Some(other)),
        (pod_name, Some(2), Some(attempt), Some("uid-2"), None),
    ] {
        assert!(
            !retire(
                pool, sandbox_id, pod_name, generation, attempt_id, pod_uid, route_id,
            )
            .await?
        );
    }
    assert_eq!(execution_version(pool, execution.id).await?, before);

    // The stored UID is compared trimmed.
    assert!(
        retire(
            pool,
            sandbox_id,
            pod_name,
            Some(2),
            Some(attempt),
            Some("uid-2"),
            Some(route),
        )
        .await?
    );
    assert_eq!(
        execution_state(pool, execution.id).await?,
        (false, "replaced".to_string())
    );
    // Retired, it no longer matches `active`.
    let retired = execution_version(pool, execution.id).await?;
    assert!(
        !retire(
            pool,
            sandbox_id,
            pod_name,
            Some(2),
            Some(attempt),
            Some("uid-2"),
            Some(route),
        )
        .await?
    );
    assert_eq!(execution_version(pool, execution.id).await?, retired);
    Ok(())
}
