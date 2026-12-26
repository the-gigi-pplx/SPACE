//! A plain create's deadline timer ([`Gate::guard_create_until`]): it drops
//! a create whose operation is still open when the deadline passes, and
//! leaves one whose closing write already landed to run to its result.

use std::time::Duration;

use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::lifecycle_lease as lease;
use sqlx::PgPool;

use super::tests::gate;
use crate::controllers::ControllerError;

const DEADLINE: Duration = Duration::from_secs(60);

/// A pool that never connects: neither case below reaches the database (a
/// dropped plain create closes nothing, and a released one has nothing left
/// to close).
fn unused_db() -> Result<Db, sqlx::Error> {
    Ok(Db::from(PgPool::connect_lazy(
        "postgres://unused@127.0.0.1:1/unused",
    )?))
}

fn timed_out() -> ControllerError {
    ControllerError::service_unavailable("timed out")
}

/// A create still open at its deadline is dropped and answers the timer's
/// error: nothing of it runs past the deadline.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn an_open_create_is_dropped_at_its_deadline() -> pplx_space_test_env::TestResult {
    let db = unused_db()?;
    let finished = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = finished.clone();
    let result: Result<(), ControllerError> = gate(DEADLINE)
        .guard_create_until(
            &db,
            SandboxId::new(),
            false,
            Some((DEADLINE, timed_out)),
            async move {
                tokio::time::sleep(DEADLINE * 2).await;
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            },
        )
        .await;
    let error = result.expect_err("the open create is dropped");
    assert!(error.to_string().contains("timed out"), "{error}");
    assert!(
        !finished.load(std::sync::atomic::Ordering::SeqCst),
        "nothing of the create ran past the deadline"
    );
    Ok(())
}

/// A create whose closing write landed before the deadline isn't dropped:
/// its slow tail (here, past the deadline) runs, and its caller gets its
/// result instead of the timer's error.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_closed_create_runs_past_its_deadline_to_its_result() -> pplx_space_test_env::TestResult {
    let db = unused_db()?;
    let result = gate(DEADLINE)
        .guard_create_until(
            &db,
            SandboxId::new(),
            false,
            Some((DEADLINE, timed_out)),
            async {
                // A landed finalize releases its scope the same way.
                lease::leave_open_for_reconciler();
                assert!(lease::scope_released());
                tokio::time::sleep(DEADLINE * 2).await;
                Ok::<_, ControllerError>("created")
            },
        )
        .await;
    assert_eq!(result.ok(), Some("created"));
    Ok(())
}
