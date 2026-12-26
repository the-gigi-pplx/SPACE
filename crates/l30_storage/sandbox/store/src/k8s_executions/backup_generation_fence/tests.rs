use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_sandbox_model::ExecutionGeneration;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;

use super::super::ownership_test_fixture::{
    execution_no_key_update_blocked, execution_share_blocked, insert_execution, insert_sandbox,
};
use super::{FenceRow, share_lock_from_generation};

#[tokio::test(flavor = "current_thread")]
async fn share_lock_from_generation_share_locks_the_executions_from_the_generation() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox_id = insert_sandbox(pool, "started").await?;
    let older = insert_execution(pool, sandbox_id, 1, "suspended", false, None).await?;
    let captured = insert_execution(pool, sandbox_id, 2, "replaced", false, Some(" ")).await?;
    let newer = insert_execution(pool, sandbox_id, 3, "creating", true, None).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_execution SET execution_pod_materialized_at = NOW() WHERE execution_pod_name IS NOT NULL AND (execution_sandbox_id = $1)"
    ))
    .bind(newer.id)
    .execute(pool)
    .await?;

    let mut tx = pool.begin().await?;
    let mut rows =
        share_lock_from_generation(&mut *tx, sandbox_id, ExecutionGeneration::new(2)?).await?;
    rows.sort_by_key(|row| row.generation);
    assert_eq!(
        rows,
        [
            FenceRow {
                generation: 2,
                active: false,
                replaced: true,
                materialized: false,
            },
            FenceRow {
                generation: 3,
                active: true,
                replaced: false,
                materialized: true,
            },
        ]
    );
    // `FOR SHARE` of the sandbox row, which holds all three, not `FOR KEY
    // SHARE`: a `FOR NO KEY UPDATE` waits. And not `FOR NO KEY UPDATE` or
    // `FOR UPDATE`: another `FOR SHARE` doesn't.
    assert_eq!((older.id, captured.id), (newer.id, newer.id));
    assert!(execution_no_key_update_blocked(pool, newer.id).await?);
    assert!(!execution_share_blocked(pool, newer.id).await?);
    tx.commit().await?;
    assert!(!execution_no_key_update_blocked(pool, newer.id).await?);
    Ok(())
}

/// A claim folds what the fence needs of the execution it replaces into the
/// row: a materialized one supersedes every generation below it, and one
/// retired as `replaced` supersedes its own.
#[tokio::test(flavor = "current_thread")]
async fn share_lock_from_generation_reads_the_replaced_executions_a_claim_folded() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox_id = insert_sandbox(pool, "started").await?;
    insert_execution(pool, sandbox_id, 1, "replaced", false, None).await?;
    insert_execution(pool, sandbox_id, 2, "suspended", false, Some("uid-2")).await?;
    insert_execution(pool, sandbox_id, 3, "replaced", false, None).await?;
    insert_execution(pool, sandbox_id, 4, "creating", true, None).await?;

    let read = |generation| async move {
        let mut tx = pool.begin().await?;
        let mut rows =
            share_lock_from_generation(&mut *tx, sandbox_id, ExecutionGeneration::new(generation)?)
                .await?;
        tx.rollback().await?;
        rows.sort_by_key(|row| row.generation);
        TestResult::Ok(rows)
    };
    let row = |generation, active, replaced, materialized| FenceRow {
        generation,
        active,
        replaced,
        materialized,
    };
    // Generation 1's replacement is below generation 2's pod, so it's gone
    // from `replaced_generations`: generation 2 supersedes it anyway.
    assert_eq!(
        read(1).await?,
        [
            row(2, false, false, true),
            row(3, false, true, false),
            row(4, true, false, false),
        ]
    );
    assert_eq!(
        read(3).await?,
        [row(3, false, true, false), row(4, true, false, false)]
    );
    assert_eq!(read(5).await?, []);
    Ok(())
}
