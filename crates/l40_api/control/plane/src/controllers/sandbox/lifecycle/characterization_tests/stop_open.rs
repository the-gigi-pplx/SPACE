//! A stop holds its lifecycle operation across the node call: it opens
//! before the call, an operation racing it is refused as busy while the call
//! is in flight, and the stop's result is the closing write at the epoch it
//! opened.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use pplx_space_golden_lifecycle::graph::OperationKind;

use super::*;
use crate::controllers::ControllerRetryAfterCause;
use crate::golden_lifecycle::{BUSY_RETRY_AFTER, Config, Gate};

/// Epoch, open kind and lifecycle.
async fn lease_row(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<(i64, Option<String>, String)> {
    Ok(sqlx::query_as(sql!(
        "SELECT lifecycle_epoch, op_kind, lifecycle FROM sandboxes WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?)
}

/// Runs `kind` through a gate of its own, as another request would, with
/// an operation that only records that it ran.
async fn race(
    db: &Db,
    sandbox_id: SandboxId,
    kind: OperationKind,
) -> (Result<(), ControllerError>, bool) {
    let ran = Arc::new(AtomicBool::new(false));
    let flag = ran.clone();
    let result = Gate::new(Config::default())
        .guard(db, sandbox_id, Some(kind), async move {
            flag.store(true, Ordering::SeqCst);
            Ok(())
        })
        .await;
    (result, ran.load(Ordering::SeqCst))
}

#[tokio::test(flavor = "current_thread")]
async fn a_stop_holds_its_operation_across_the_node_call() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let test_db = pg_test_db_with_max_connections(4).await?;
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let controller = direct_controller(pool);
    let (worker, node_id) = start_sim_worker(pool).await?;
    let sandbox_id = SandboxId::new();
    seed_sandbox(
        pool,
        sandbox_id,
        "space",
        "started",
        Placed::OnNode(node_id),
    )
    .await?;
    insert_resident(worker.state(), sandbox_id, "running").await?;
    let sandbox = tracked(pool, sandbox_id).await?;
    let (before, ..) = lease_row(pool, sandbox_id).await?;

    let (held, release) = worker.state().stall_next_stop(sandbox_id.to_string()).await;
    let stop = run_action(
        &controller,
        pool,
        sandbox_id,
        Some(&sandbox),
        SandboxAction::Stop,
        None,
    );
    let during = async {
        // Bounded, so a stop that returns before the node call ends the
        // wait and the test reports the stop's own result.
        tokio::time::timeout(Duration::from_secs(30), held)
            .await
            .map_err(|_| "the stop never reached the node")??;
        // The node call is in flight, and the stop is already open.
        let open = lease_row(pool, sandbox_id).await?;
        assert!(open.0 > before, "{open:?} past {before}");
        assert_eq!(
            (open.1.as_deref(), open.2.as_str()),
            (Some("stop"), "started")
        );
        // A racing operation is refused as busy and doesn't run.
        let (raced, ran) = race(&db, sandbox_id, OperationKind::Suspend).await;
        let error = raced.expect_err("busy");
        assert!(!ran, "the refused operation never ran");
        assert_eq!(error.status(), StatusCode::CONFLICT);
        assert_eq!(error.retry_after_header(), Some(BUSY_RETRY_AFTER));
        assert_eq!(
            error.retry_after_cause(),
            Some(ControllerRetryAfterCause::LifecycleOperationOpen)
        );
        assert_eq!(lease_row(pool, sandbox_id).await?, open);
        let _ = release.send(());
        TestResult::Ok(open.0)
    };
    // The timeout only bounds the failure: a stop that never finishes
    // after its node call fails the test instead of hanging it.
    let (stopped, epoch) = tokio::time::timeout(Duration::from_secs(60), async {
        tokio::join!(stop, during)
    })
    .await
    .map_err(|_| "the stop didn't finish within 60s")?;
    stopped?;
    let epoch = epoch?;

    // The result closed the stop at the epoch it opened: nothing else
    // opened in between, and nothing is left open.
    assert_eq!(
        lease_row(pool, sandbox_id).await?,
        (epoch, None, "stopped".to_owned())
    );
    assert_eq!(
        worker.state().get(&sandbox_id.to_string()).await?.status,
        "stopped"
    );
    // The refused operation's retry runs once the stop has closed.
    let (retried, ran) = race(&db, sandbox_id, OperationKind::Suspend).await;
    retried?;
    assert!(ran, "the retry ran");
    Ok(())
}
