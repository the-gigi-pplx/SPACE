//! The lifecycle executor against the release pair's compatibility spec
//! (`pplx-space-release-compat`), and one race reached with the interleave
//! harness (`pplx-space-interleave`).

use std::time::Duration;

use pplx_space_interleave::Barrier;
use pplx_space_release_compat::{Class, SPEC, rollback_drain};

use super::*;

fn spec_names(class: Class) -> Vec<&'static str> {
    let mut names: Vec<&'static str> = SPEC
        .artifacts
        .iter()
        .filter(|a| a.class == class)
        .map(|a| a.name)
        .collect();
    names.sort_unstable();
    names
}

/// Every operation kind and API product the code knows has a spec row, and
/// every row names one the code knows.
#[test]
fn every_kind_and_product_has_a_spec_row() {
    let mut kinds: Vec<&str> = OperationKind::ALL.iter().map(|k| k.as_str()).collect();
    kinds.sort_unstable();
    assert_eq!(kinds, spec_names(Class::OperationKind));
    let mut products: Vec<&str> = ApiProduct::ALL.iter().map(|p| p.as_str()).collect();
    products.sort_unstable();
    assert_eq!(products, spec_names(Class::ApiProduct));
}

/// Every key of the lifecycle payload has a spec row. A field added to the
/// payload fails to compile here until its key, and its row, are added.
#[test]
fn every_lifecycle_payload_key_has_a_spec_row() {
    let payload = SandboxLifecycleOperationPayload {
        sandbox_id: PublicSandboxId::from(SandboxId::new()),
        action: SandboxLifecycleAction::Wake,
        rollback: None,
        wake_activity: None,
        delete_if_idle: None,
        client_id: None,
        metric_client_id: None,
        metric_client_class: None,
        repair: false,
    };
    let SandboxLifecycleOperationPayload {
        sandbox_id: _,
        action: _,
        rollback: _,
        wake_activity: _,
        delete_if_idle: _,
        client_id: _,
        metric_client_id: _,
        metric_client_class: _,
        repair: _,
    } = payload;
    let mut keys = vec![
        "sandbox_id",
        "action",
        "rollback",
        "wake_activity",
        "delete_if_idle",
        "client_id",
        "metric_client_id",
        "metric_client_class",
        "repair",
    ];
    keys.sort_unstable();
    assert_eq!(keys, spec_names(Class::LifecyclePayloadKey));
}

/// The rollback drain query counts one queued operation of each class the
/// spec derives for a rollback from N+1 to N, alone: a native wake as well
/// as an `ecw` operation of another kind.
#[tokio::test]
async fn the_rollback_drain_counts_every_class_the_spec_derives() -> TestResult {
    let drains = rollback_drain(&SPEC, 3, 2);
    assert!(!drains.is_empty());
    for drain in drains {
        let db = pg_test_db().await?;
        let org_id = seed_org(&db.pool).await?;
        let store = crate::public_operations::PublicOperationStore::new(db.pool.clone());
        // The class's own kind and product, or one no other class names.
        let kind = drain.kinds.first().copied().unwrap_or("start_sandbox");
        let product = drain.products.first().copied().unwrap_or("native");
        let kind = OperationKind::ALL
            .iter()
            .copied()
            .find(|k| k.as_str() == kind)
            .ok_or("a known kind")?;
        let api_product = ApiProduct::ALL
            .iter()
            .copied()
            .find(|p| p.as_str() == product)
            .ok_or("a known product")?;
        let target_id = PublicSandboxId::from(SandboxId::new()).to_string();
        store
            .create_operation(crate::public_operations::CreatePublicOperation {
                org_id,
                actor_user_id: None,
                api_product,
                kind,
                target_type: Some(OperationTargetType::Sandbox),
                target_id: Some(&target_id),
                payload_json: serde_json::json!({}),
                idempotency: None,
                traceparent: None,
            })
            .await?;
        let work =
            pplx_space_public_operation_store::operations::pending_rollback_work(&db.pool, 2)
                .await?;
        assert!(
            !work.is_empty(),
            "{drain:?} ({kind:?}, {api_product:?}) is not drained"
        );
    }
    Ok(())
}

/// A suspend requested after a wake lands after it. The wake lands
/// between the suspend's row read and its check for wakes ahead of it
/// (placed there by a barrier on `public_operations`); the suspend then
/// must not answer done from the row it read before the wake, leaving the
/// sandbox started under a succeeded suspend.
#[test]
fn a_suspend_never_answers_done_from_a_row_read_before_the_wake_ahead_landed() -> TestResult {
    // The suspend path needs more than a test thread's default stack in an
    // unoptimized build, so the test runs on a thread of its own.
    std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?
                .block_on(Box::pin(suspend_after_a_wake_lands_in_its_gap()))
        })?
        .join()
        .map_err(|_| "the test thread panicked")?
}

async fn suspend_after_a_wake_lands_in_its_gap() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(8).await?;
    let org_id = seed_org(&db.pool).await?;
    let user_id = seed_user(&db.pool, org_id).await?;
    let executor = SandboxLifecycleOperationExecutor::new(
        db.pool.clone(),
        direct_sandbox_controller(&db.pool),
    );
    let store = crate::public_operations::PublicOperationStore::new(db.pool.clone());
    let id = seed_sandbox(
        &db.pool,
        SandboxSeed {
            org_id,
            user_id,
            lifecycle: SandboxLifecycle::Suspended,
            placement: SeedSandboxPlacement::Unplaced,
        },
    )
    .await?;
    let target_id = PublicSandboxId::from(id).to_string();
    let record = |kind: OperationKind| {
        let store = &store;
        let target_id = &target_id;
        async move {
            match store
                .create_operation(crate::public_operations::CreatePublicOperation {
                    org_id,
                    actor_user_id: None,
                    api_product: ApiProduct::Ecw,
                    kind,
                    target_type: Some(OperationTargetType::Sandbox),
                    target_id: Some(target_id),
                    payload_json: serde_json::json!({}),
                    idempotency: None,
                    traceparent: None,
                })
                .await?
            {
                crate::public_operations::CreatePublicOperationResult::Created(id) => {
                    Ok::<_, Box<dyn std::error::Error + Send + Sync>>(id)
                }
                _ => Err("the operation is recorded".into()),
            }
        }
    };
    let wake = record(OperationKind::WakeSandbox).await?;
    let suspend = record(OperationKind::SuspendSandbox).await?;
    let operation = ClaimedPublicOperation {
        id: suspend,
        kind: OperationKind::SuspendSandbox,
        payload: serde_json::to_value(SandboxLifecycleOperationPayload {
            sandbox_id: PublicSandboxId::from(id),
            action: SandboxLifecycleAction::Suspend,
            rollback: None,
            wake_activity: None,
            delete_if_idle: None,
            client_id: None,
            metric_client_id: None,
            metric_client_class: None,
            repair: false,
        })?,
        ..claimed_delete_operation(id, org_id, Some(user_id), ApiProduct::Ecw)
    };

    let mut barrier = Barrier::lock_table(&db.pool, "public_operations").await?;
    let running = {
        let executor = executor.clone();
        tokio::spawn(async move { Box::pin(executor.execute(&operation)).await })
    };
    // The suspend has read the row and now checks for wakes ahead of it.
    barrier
        .wait_for_blocked(
            &db.pool,
            "op.kind = 'wake_sandbox'",
            Duration::from_secs(10),
        )
        .await?;
    // The wake lands in the gap: the row is started and the wake done.
    sqlx::query("UPDATE sandboxes SET lifecycle = 'started' WHERE id = $1")
        .bind(id)
        .execute(barrier.conn())
        .await?;
    sqlx::query(
        "UPDATE public_operations SET state = 'succeeded', completed_at = now()
          WHERE operation_id = $1",
    )
    .bind(wake.as_uuid())
    .execute(barrier.conn())
    .await?;
    barrier.release().await?;
    let answered = running.await?;

    let lifecycle = fetch_sandbox(&db.pool, id)
        .await?
        .map(|sandbox| sandbox.lifecycle);
    assert!(
        !(answered.state == OperationState::Succeeded && lifecycle.as_deref() == Some("started")),
        "the suspend answered done while the wake ahead of it left the sandbox started: {answered:?}"
    );
    Ok(())
}
