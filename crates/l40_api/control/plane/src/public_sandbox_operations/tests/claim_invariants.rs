//! Executor invariants against a row or a claim that moved since the
//! executor read it, each a class a review found one instance of:
//!
//! 1. An attempt whose claim generation passed to another claimant makes
//!    no further writes and answers nothing: the new claimant's attempt
//!    stands.
//! 2. A suspend-settle answer read from a `started` row is not reused once
//!    the row moved: the answer comes from where the row rests now, for
//!    every lifecycle it can move to.

use super::*;

/// Record `operation` as `running` under a later claim generation than the
/// one it carries, as when another executor reclaimed it.
async fn reclaimed(
    pool: &PgPool,
    operation: ClaimedPublicOperation,
) -> TestResult<ClaimedPublicOperation> {
    pplx_space_public_operation_store::operations::insert(
        pool,
        pplx_space_public_operation_store::operations::NewOperation {
            operation_id: operation.id,
            org_id: operation.org_id,
            actor_user_id: operation.actor_user_id,
            api_product: operation.api_product.as_str(),
            kind: operation.kind,
            target_type: operation.target_type.as_ref(),
            target_id: operation.target_id.as_deref(),
            payload_json: operation.payload.clone(),
            gc_after_days: 7,
            traceparent: None,
        },
    )
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(
        "UPDATE public_operations
            SET state = 'running', claim_generation = $2,
                claim_token = 'another-executor', claimed_at = NOW()
          WHERE operation_id = $1",
    ))
    .bind(operation.id.as_uuid())
    .bind(operation.claim_generation + 1)
    .execute(pool)
    .await?;
    Ok(operation)
}

/// Invariant 1: a user's wake whose claim passed to another executor
/// before it records the suspend fence doesn't go on to answer the wake
/// (here the gate's already-running answer on a `started` row).
#[test]
fn invariant_a_wake_that_lost_its_claim_answers_nothing() -> TestResult {
    // The executor's wake path needs more than a test thread's default
    // stack (Bazel doesn't raise it as nextest does).
    let wake = std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(|| -> TestResult {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?
                .block_on(a_wake_that_lost_its_claim())
        })?;
    wake.join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}

async fn a_wake_that_lost_its_claim() -> TestResult {
    let db = pg_test_db().await?;
    let org_id = seed_org(&db.pool).await?;
    let user_id = seed_user(&db.pool, org_id).await?;
    let executor = SandboxLifecycleOperationExecutor::new(
        db.pool.clone(),
        direct_sandbox_controller(&db.pool),
    );
    let sandbox_id = seed_sandbox(
        &db.pool,
        SandboxSeed {
            org_id,
            user_id,
            lifecycle: SandboxLifecycle::Started,
            placement: SeedSandboxPlacement::OnNode(NodeId::new()),
        },
    )
    .await?;
    let wake = ClaimedPublicOperation {
        kind: SandboxLifecycleAction::Wake.operation_kind(),
        payload: serde_json::to_value(SandboxLifecycleOperationPayload {
            sandbox_id: PublicSandboxId::from(sandbox_id),
            action: SandboxLifecycleAction::Wake,
            rollback: None,
            wake_activity: None,
            delete_if_idle: None,
            client_id: None,
            metric_client_id: None,
            metric_client_class: None,
            repair: false,
        })?,
        ..claimed_delete_operation(sandbox_id, org_id, Some(user_id), ApiProduct::Ecw)
    };
    let reclaimed = reclaimed(&db.pool, wake).await?;
    let answered = executor.execute(&reclaimed).await;
    assert_ne!(
        answered.state,
        OperationState::Succeeded,
        "a wake under a lost claim answered: {answered:?}"
    );
    assert!(
        answered
            .result_json
            .as_ref()
            .and_then(|json| json.pointer("/controller_response"))
            .is_none(),
        "a wake under a lost claim reached the controller: {answered:?}"
    );
    Ok(())
}

/// Invariant 2: for each lifecycle a `started` row can move to between
/// the wake's read and its settle, the settle answers from the row as it
/// rests now, never "nothing to wait for" on the stale read.
#[tokio::test(flavor = "current_thread")]
async fn invariant_a_settle_never_answers_from_a_row_that_moved() -> TestResult {
    let db = pg_test_db().await?;
    let org_id = seed_org(&db.pool).await?;
    let user_id = seed_user(&db.pool, org_id).await?;
    let pool = pplx_space_postgres_pool::Db::from(db.pool.clone());
    let mut stale_answers = Vec::new();
    for moved in [
        SandboxLifecycle::Suspended,
        SandboxLifecycle::Suspending,
        SandboxLifecycle::Stopped,
        SandboxLifecycle::Paused,
    ] {
        let sandbox_id = seed_sandbox(
            &db.pool,
            SandboxSeed {
                org_id,
                user_id,
                lifecycle: SandboxLifecycle::Started,
                placement: SeedSandboxPlacement::OnNode(NodeId::new()),
            },
        )
        .await?;
        let stale = fetch_sandbox(&db.pool, sandbox_id)
            .await?
            .ok_or("the seeded sandbox")?;
        sqlx::query(sqlx::AssertSqlSafe(
            "UPDATE sandboxes SET lifecycle = $2 WHERE id = $1",
        ))
        .bind(sandbox_id)
        .bind(moved.as_str())
        .execute(&db.pool)
        .await?;
        let settled = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            direct_sandbox_controller(&db.pool).settle_pending_suspend(&pool, &stale, false),
        )
        .await
        .map_err(|_| "the settle waited on nothing")?;
        match settled {
            Ok(Some((row, _))) if row.lifecycle == moved.as_str() => {}
            // A refusal is an answer from the fresh row too.
            Err(_) => {}
            other => stale_answers.push(format!("{moved:?}: {other:?}")),
        }
    }
    assert!(
        stale_answers.is_empty(),
        "the settle answered from the stale `started` read: {stale_answers:#?}"
    );
    Ok(())
}
