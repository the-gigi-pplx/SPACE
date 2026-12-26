//! A create attempt that finds an earlier attempt's create still open.

use super::*;

/// Opens a `create` operation on the row, as an earlier attempt's insert
/// leaves it while that attempt runs or before the reconciler discards it.
async fn open_create(pool: &PgPool, id: SandboxId) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle_epoch = lifecycle_epoch + 1,
                op_kind = 'create',
                op_owner = 'earlier-attempt',
                op_origin = 'creating',
                op_opened_at = NOW(),
                op_deadline = NOW() + INTERVAL '60 seconds',
                op_key = NULL
          WHERE id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

#[tokio::test]
async fn an_open_create_waits_without_spending_the_budget() -> TestResult {
    let db = pg_test_db().await?;
    let org_id = seed_org(&db.pool).await?;
    let user_id = seed_user(&db.pool, org_id).await?;
    // Placed, so without the open create it would read as created.
    let sandbox_id = seed_sandbox(
        &db.pool,
        SandboxSeed {
            org_id,
            user_id,
            lifecycle: SandboxLifecycle::Creating,
            placement: SeedSandboxPlacement::OnNode(NodeId::new()),
        },
    )
    .await?;
    open_create(&db.pool, sandbox_id).await?;

    let executor =
        CreateSandboxOperationExecutor::new(db.pool.clone(), direct_sandbox_controller(&db.pool));
    let operation = claimed_create_operation_for(sandbox_id, org_id, user_id);
    let result = executor.execute(&operation).await;

    assert_eq!(
        result.state,
        OperationState::Queued,
        "an open create is never success"
    );
    assert_eq!(
        result.requeue_reason,
        PublicOperationRequeueReason::WorkflowProgress,
        "waiting for the earlier attempt spends no retry budget"
    );
    assert_eq!(result.retry_after, Some(LIFECYCLE_OPERATION_OPEN_POLL));
    assert!(
        result.progress_message.starts_with(EARLIER_CREATE_OPEN),
        "{}",
        result.progress_message
    );
    let lease = pplx_space_sandbox_store::lifecycle_lease::read(&db.pool, sandbox_id)
        .await?
        .ok_or("the row stays")?;
    assert!(
        lease.open.is_some(),
        "the refusal leaves the earlier create open"
    );
    Ok(())
}

/// A quarantine keeps the lifecycle it found, so a held row can read
/// `started`. It never confirms the create: it's retried as a row that
/// doesn't, spending an attempt, until the attempts or the deadline run out.
#[tokio::test]
async fn a_held_row_is_never_create_success() -> TestResult {
    let db = pg_test_db().await?;
    let org_id = seed_org(&db.pool).await?;
    let user_id = seed_user(&db.pool, org_id).await?;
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
    sqlx::query(sql!(
        "UPDATE sandboxes SET hold_reason = 'create discard failed' WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(&db.pool)
    .await?;

    let executor =
        CreateSandboxOperationExecutor::new(db.pool.clone(), direct_sandbox_controller(&db.pool));
    let operation = claimed_create_operation_for(sandbox_id, org_id, user_id);
    let result = executor.execute(&operation).await;

    assert_eq!(
        result.state,
        OperationState::Queued,
        "a held row is never success"
    );
    assert_eq!(
        result.requeue_reason,
        PublicOperationRequeueReason::TransientFailure,
        "a held row spends an attempt"
    );
    assert!(
        result.progress_message.contains("create discard failed"),
        "{}",
        result.progress_message
    );
    Ok(())
}

/// The refusal's message keeps the earlier attempt's stored reason, so a
/// final failure past the deadline records the create's own failure, and
/// repeated refusals don't nest it.
#[test]
fn the_refusal_keeps_the_earlier_reason() {
    let reason = "sandbox create failed: kube API unavailable";
    let first = earlier_create_open_message(Some(reason));
    assert!(first.starts_with(EARLIER_CREATE_OPEN), "{first}");
    assert!(first.ends_with(reason), "{first}");
    assert_eq!(earlier_create_open_message(Some(&first)), first);
    assert_eq!(earlier_create_open_message(None), EARLIER_CREATE_OPEN);
    assert_eq!(earlier_create_open_message(Some("")), EARLIER_CREATE_OPEN);
}
