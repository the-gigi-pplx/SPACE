//! Stop, pause and resume hold their lifecycle operation across the node
//! call: each opens before the call, an operation racing it is refused as
//! busy while the call is in flight, and its result is the closing write at
//! the epoch it opened. A connect's resume that its budget cuts off after
//! its resume call went to the node leaves what it opened for the
//! reconciler, one cut off before that call closes it, and one whose result
//! write waits for the row's lock past its budget still closes it. A pause
//! or a resume whose node call's answer is lost leaves its operation for
//! the reconciler too, and one the node refused closes it. One whose open waits past its
//! budget, or past a shorter database bound, or whose lock waits add up
//! past its budget, opens nothing, and one that can't get a connection
//! answers at its budget. One whose open finds the row moved by another
//! operation or a hold answers with that, as a refused open does, and one
//! of a row the request already read stopped or suspended fails for good.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use pplx_space_golden_lifecycle::graph::OperationKind;
use pplx_space_node_api_sim::StalledCall;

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

/// `action` from `prior` (the simulated VM `resident`), with its node call
/// (`call`) held: it opens as `op_kind` before the call and ends at
/// `completed` (the VM `ran_to`).
#[rstest::rstest]
#[case::stop(
    SandboxAction::Stop,
    StalledCall::Stop,
    "started",
    "running",
    "stop",
    "stopped",
    "stopped"
)]
#[case::pause(
    SandboxAction::Pause,
    StalledCall::Pause,
    "started",
    "running",
    "pause",
    "paused",
    "paused"
)]
#[case::resume(
    SandboxAction::Resume,
    StalledCall::Resume,
    "paused",
    "paused",
    "resume",
    "started",
    "running"
)]
#[tokio::test(flavor = "current_thread")]
async fn an_operation_holds_its_open_across_the_node_call(
    #[case] action: SandboxAction,
    #[case] call: StalledCall,
    #[case] prior: &str,
    #[case] resident: &str,
    #[case] op_kind: &str,
    #[case] completed: &str,
    #[case] ran_to: &str,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let test_db = pg_test_db_with_max_connections(4).await?;
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let controller = direct_controller(pool);
    let (worker, node_id) = start_sim_worker(pool).await?;
    let sandbox_id = SandboxId::new();
    seed_sandbox(pool, sandbox_id, "space", prior, Placed::OnNode(node_id)).await?;
    insert_resident(worker.state(), sandbox_id, resident).await?;
    let sandbox = tracked(pool, sandbox_id).await?;
    let (before, ..) = lease_row(pool, sandbox_id).await?;

    let (held, release) = worker
        .state()
        .stall_next(call, sandbox_id.to_string())
        .await;
    let run = run_action(&controller, pool, sandbox_id, Some(&sandbox), action, None);
    let during = async {
        // Bounded, so an action that returns before the node call ends the
        // wait and the test reports the action's own result.
        tokio::time::timeout(Duration::from_secs(30), held)
            .await
            .map_err(|_| format!("the {action:?} never reached the node"))??;
        // The node call is in flight, and the operation is already open.
        let open = lease_row(pool, sandbox_id).await?;
        assert!(open.0 > before, "{action:?}: {open:?} past {before}");
        assert_eq!(
            (open.1.as_deref(), open.2.as_str()),
            (Some(op_kind), prior),
            "{action:?}"
        );
        // A racing operation is refused as busy and doesn't run.
        let (raced, ran) = race(&db, sandbox_id, OperationKind::Suspend).await;
        let error = raced.expect_err("busy");
        assert!(!ran, "{action:?}: the refused operation never ran");
        assert_eq!(error.status(), StatusCode::CONFLICT, "{action:?}");
        assert_eq!(error.retry_after_header(), Some(BUSY_RETRY_AFTER));
        assert_eq!(
            error.retry_after_cause(),
            Some(ControllerRetryAfterCause::LifecycleOperationOpen)
        );
        assert_eq!(lease_row(pool, sandbox_id).await?, open, "{action:?}");
        let _ = release.send(());
        TestResult::Ok(open.0)
    };
    // The timeout only bounds the failure: an action that never finishes
    // after its node call fails the test instead of hanging it.
    let (finished, epoch) =
        tokio::time::timeout(Duration::from_secs(60), async { tokio::join!(run, during) })
            .await
            .map_err(|_| format!("the {action:?} didn't finish within 60s"))?;
    finished?;
    let epoch = epoch?;

    // The result closed the operation at the epoch it opened: nothing else
    // opened in between, and nothing is left open.
    assert_eq!(
        lease_row(pool, sandbox_id).await?,
        (epoch, None, completed.to_owned()),
        "{action:?}"
    );
    assert_eq!(
        worker.state().get(&sandbox_id.to_string()).await?.status,
        ran_to,
        "{action:?}"
    );
    // The refused operation's retry runs once the action has closed.
    let (retried, ran) = race(&db, sandbox_id, OperationKind::Suspend).await;
    retried?;
    assert!(ran, "{action:?}: the retry ran");
    Ok(())
}

/// What moved the row out of the lifecycles a pause or a resume opens from
/// after the handler read it.
#[derive(Clone, Copy, Debug)]
enum MovedBy {
    /// A restore that's still open, over the `restoring` row it wrote.
    OpenRestore,
    /// An operator's hold on the `stopped` row a stop left.
    HoldOnStopped,
}

/// A pause or a resume whose open finds the row moved out of the
/// lifecycles it opens from answers with what moved it, as a refused open
/// does: an open restore is the typed busy `409`, an operator's hold a
/// plain `409`. Not retryable contention, which is for a row nothing holds.
/// The VM is untouched and the row keeps what landed.
#[rstest::rstest]
#[case::resume_over_restore(SandboxAction::Resume, "paused", "paused", MovedBy::OpenRestore)]
#[case::pause_over_restore(SandboxAction::Pause, "started", "running", MovedBy::OpenRestore)]
#[case::resume_over_hold(SandboxAction::Resume, "paused", "paused", MovedBy::HoldOnStopped)]
#[case::pause_over_hold(SandboxAction::Pause, "started", "running", MovedBy::HoldOnStopped)]
#[tokio::test(flavor = "current_thread")]
async fn an_open_the_row_moved_away_from_answers_with_what_moved_it(
    #[case] action: SandboxAction,
    #[case] prior: &str,
    #[case] resident: &str,
    #[case] moved_by: MovedBy,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let test_db = pg_test_db_with_max_connections(4).await?;
    let pool = &test_db.pool;
    let controller = direct_controller(pool);
    let (worker, node_id) = start_sim_worker(pool).await?;
    let sandbox_id = SandboxId::new();
    seed_sandbox(pool, sandbox_id, "space", prior, Placed::OnNode(node_id)).await?;
    insert_resident(worker.state(), sandbox_id, resident).await?;
    // The handler's read, before the row moved.
    let sandbox = tracked(pool, sandbox_id).await?;
    match moved_by {
        MovedBy::OpenRestore => {
            land_lifecycle(pool, sandbox_id, node_id, "restoring").await?;
            sqlx::query(sql!(
                "UPDATE sandboxes
                    SET lifecycle_epoch = lifecycle_epoch + 1, op_kind = 'restore',
                        op_owner = 'other', op_origin = 'suspended', op_opened_at = now(),
                        op_deadline = now() + interval '60 seconds'
                  WHERE id = $1"
            ))
            .bind(sandbox_id)
            .execute(pool)
            .await?;
        }
        MovedBy::HoldOnStopped => {
            land_lifecycle(pool, sandbox_id, node_id, "stopped").await?;
            sqlx::query(sql!(
                "UPDATE sandboxes SET hold_reason = 'operator check' WHERE id = $1"
            ))
            .bind(sandbox_id)
            .execute(pool)
            .await?;
        }
    }
    let landed = lease_row(pool, sandbox_id).await?;

    let result = run_action(&controller, pool, sandbox_id, Some(&sandbox), action, None).await;
    let error = result.expect_err("refused before the node call");
    assert_eq!(
        error.status(),
        StatusCode::CONFLICT,
        "{moved_by:?}: {error:?}"
    );
    assert!(!error.is_lock_contention(), "{moved_by:?}: {error:?}");
    match moved_by {
        MovedBy::OpenRestore => {
            assert_eq!(error.retry_after_header(), Some(BUSY_RETRY_AFTER));
            assert_eq!(
                error.retry_after_cause(),
                Some(ControllerRetryAfterCause::LifecycleOperationOpen)
            );
        }
        MovedBy::HoldOnStopped => {
            assert_eq!(error.retry_after_header(), None, "{error:?}");
        }
    }
    assert_eq!(lease_row(pool, sandbox_id).await?, landed, "{moved_by:?}");
    assert_eq!(
        worker.state().get(&sandbox_id.to_string()).await?.status,
        resident,
        "{action:?} {moved_by:?}: the VM is untouched"
    );
    Ok(())
}

/// A pause or a resume of a sandbox the request already read stopped,
/// suspended, failed or quarantined, with nothing holding the row, fails
/// for good with a `412`: no retry makes the row one the action runs on, so
/// a durable operation isn't requeued for it. The VM and the row are
/// untouched.
#[rstest::rstest]
#[case::resume_of_stopped(SandboxAction::Resume, "paused", "paused", "stopped")]
#[case::resume_of_suspended(SandboxAction::Resume, "paused", "paused", "suspended")]
#[case::resume_of_failed(SandboxAction::Resume, "paused", "paused", "failed")]
#[case::resume_of_quarantined(SandboxAction::Resume, "paused", "paused", "quarantined")]
#[case::pause_of_stopped(SandboxAction::Pause, "started", "running", "stopped")]
#[case::pause_of_suspended(SandboxAction::Pause, "started", "running", "suspended")]
#[case::pause_of_failed(SandboxAction::Pause, "started", "running", "failed")]
#[case::pause_of_quarantined(SandboxAction::Pause, "started", "running", "quarantined")]
#[tokio::test(flavor = "current_thread")]
async fn an_action_on_a_row_it_read_outside_its_origins_fails_for_good(
    #[case] action: SandboxAction,
    #[case] prior: &str,
    #[case] resident: &str,
    #[case] read: &str,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let test_db = pg_test_db_with_max_connections(4).await?;
    let pool = &test_db.pool;
    let controller = direct_controller(pool);
    let (worker, node_id) = start_sim_worker(pool).await?;
    let sandbox_id = SandboxId::new();
    seed_sandbox(pool, sandbox_id, "space", prior, Placed::OnNode(node_id)).await?;
    insert_resident(worker.state(), sandbox_id, resident).await?;
    land_lifecycle(pool, sandbox_id, node_id, read).await?;
    // The handler's read, after the row landed there.
    let sandbox = tracked(pool, sandbox_id).await?;
    assert_eq!(sandbox.lifecycle, read);
    let landed = lease_row(pool, sandbox_id).await?;

    let result = run_action(&controller, pool, sandbox_id, Some(&sandbox), action, None).await;
    let error = result.expect_err("refused before the node call");
    assert_eq!(
        error.status(),
        StatusCode::PRECONDITION_FAILED,
        "{action:?} of {read}: {error:?}"
    );
    assert!(!error.is_lock_contention(), "{error:?}");
    assert_eq!(error.retry_after_header(), None, "{error:?}");
    assert_eq!(
        lease_row(pool, sandbox_id).await?,
        landed,
        "{action:?} of {read}"
    );
    assert_eq!(
        worker.state().get(&sandbox_id.to_string()).await?.status,
        resident,
        "{action:?} of {read}: the VM is untouched"
    );
    Ok(())
}

/// A paused sandbox and its simulated VM at the execution the row tracks,
/// which a connect resumes in place.
async fn seed_paused_resident(
    pool: &PgPool,
    state: &SimState,
    node_id: NodeId,
    sandbox_id: SandboxId,
) -> TestResult<Sandbox> {
    seed_sandbox(pool, sandbox_id, "space", "paused", Placed::OnNode(node_id)).await?;
    let sandbox = tracked(pool, sandbox_id).await?;
    let mut record = SandboxRecord::new_creating(
        sandbox_id.to_string(),
        "seed".to_owned(),
        "fc".to_owned(),
        "root".to_owned(),
        Some("hash-seed".to_owned()),
        false,
    )
    .with_route_identity_provenance(1, 1, Some(NodeManagedBy::Space));
    record.status = "paused".to_owned();
    record.execution_generation = sandbox.active_execution_generation;
    state.insert_new(record).await?;
    Ok(sandbox)
}

/// A connect of the paused `sandbox` that started early enough to have
/// `left` of its budget.
async fn connect_with_left(
    controller: &SandboxController,
    db: &Db,
    sandbox: &Sandbox,
    left: Duration,
) -> Result<(), ControllerError> {
    let spent = pplx_space_sandbox_lifecycle::DEFAULT_BLOCKING_WAIT_TIMEOUT.saturating_sub(left);
    let Some(started) = std::time::Instant::now().checked_sub(spent) else {
        return Err(ControllerError::internal(
            "the clock can't go back the connect's budget",
        ));
    };
    controller
        .resume_paused_in_place(
            db,
            sandbox,
            SandboxApiMetricIdentity::native("connect"),
            crate::controllers::substrate::ActivationClient::Native,
            crate::controllers::sandbox::IfResidentGone::Wake,
            true,
            started,
        )
        .await
}

/// A connect's resume that its budget cuts off while the node call is in
/// flight fails, and leaves the operation it opened before the call open
/// for the reconciler: the node may still be resuming the VM, so the next
/// operation is refused as busy rather than run over it.
#[tokio::test(flavor = "current_thread")]
async fn a_connect_resume_past_its_budget_leaves_its_operation_for_the_reconciler() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let test_db = pg_test_db_with_max_connections(4).await?;
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let controller = direct_controller(pool);
    let (worker, node_id) = start_sim_worker(pool).await?;
    let sandbox_id = SandboxId::new();
    let sandbox = seed_paused_resident(pool, worker.state(), node_id, sandbox_id).await?;
    let before = lease_row(pool, sandbox_id).await?.0;

    // Never released: only the connect's budget ends the node call.
    let (held, _release) = worker
        .state()
        .stall_next(StalledCall::Resume, sandbox_id.to_string())
        .await;
    let connect = connect_with_left(&controller, &db, &sandbox, Duration::from_secs(2));
    let mut connect = std::pin::pin!(connect);
    // The timeouts only bound the failure.
    tokio::time::timeout(Duration::from_secs(60), async {
        tokio::select! {
            reached = held => reached.map_err(|_| "the stall went away".to_owned()),
            connected = &mut connect => Err(format!("ended before its node call: {connected:?}")),
        }
    })
    .await
    .map_err(|_| "the resume never reached the node")??;
    let connected = tokio::time::timeout(Duration::from_secs(60), connect)
        .await
        .map_err(|_| "the connect didn't end within 60s")?;
    let error = connected.expect_err("the budget cut the resume off");
    assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE);

    // The resume's operation is still open, and the row stays where it
    // was.
    let open = lease_row(pool, sandbox_id).await?;
    assert!(open.0 > before, "{open:?} past {before}");
    assert_eq!(
        (open.1.as_deref(), open.2.as_str()),
        (Some("resume"), "paused")
    );
    let (next, ran) = race(&db, sandbox_id, OperationKind::Suspend).await;
    let error = next.expect_err("busy");
    assert!(!ran, "the next operation never ran");
    assert_eq!(error.status(), StatusCode::CONFLICT);
    assert_eq!(
        error.retry_after_cause(),
        Some(ControllerRetryAfterCause::LifecycleOperationOpen)
    );
    assert_eq!(lease_row(pool, sandbox_id).await?, open);
    Ok(())
}

/// A connect's resume that its budget cuts off before its resume call goes
/// to the node (here in the state read the resume makes first) fails, and
/// its gate closes the operation it opened: the VM can't be resuming, so
/// nothing is left open until the deadline, and the next operation runs.
#[tokio::test(flavor = "current_thread")]
async fn a_connect_resume_cut_off_before_its_resume_call_closes_its_operation() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let test_db = pg_test_db_with_max_connections(4).await?;
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let controller = direct_controller(pool);
    let (worker, node_id) = start_sim_worker(pool).await?;
    let sandbox_id = SandboxId::new();
    let sandbox = seed_paused_resident(pool, worker.state(), node_id, sandbox_id).await?;
    let before = lease_row(pool, sandbox_id).await?.0;

    // Never released: only the connect's budget ends the state read.
    let (held, _release) = worker
        .state()
        .stall_next(StalledCall::State, sandbox_id.to_string())
        .await;
    let connect = connect_with_left(&controller, &db, &sandbox, Duration::from_secs(2));
    let mut connect = std::pin::pin!(connect);
    // The timeouts only bound the failure.
    tokio::time::timeout(Duration::from_secs(60), async {
        tokio::select! {
            reached = held => reached.map_err(|_| "the stall went away".to_owned()),
            connected = &mut connect => Err(format!("ended before its state read: {connected:?}")),
        }
    })
    .await
    .map_err(|_| "the resume never read the node's state")??;
    // The state read is the resume's, after its open.
    let open = lease_row(pool, sandbox_id).await?;
    assert!(open.0 > before, "{open:?} past {before}");
    assert_eq!(
        (open.1.as_deref(), open.2.as_str()),
        (Some("resume"), "paused")
    );
    let connected = tokio::time::timeout(Duration::from_secs(60), connect)
        .await
        .map_err(|_| "the connect didn't end within 60s")?;
    let error = connected.expect_err("the budget cut the resume off");
    assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE);

    let (epoch, op_kind, lifecycle) = lease_row(pool, sandbox_id).await?;
    assert!(epoch >= open.0, "{epoch} at or past {}", open.0);
    assert_eq!((op_kind, lifecycle.as_str()), (None, "paused"));
    assert_eq!(
        worker.state().get(&sandbox_id.to_string()).await?.status,
        "paused",
        "the VM is untouched"
    );
    let (next, ran) = race(&db, sandbox_id, OperationKind::Suspend).await;
    next?;
    assert!(ran, "the next operation ran");
    Ok(())
}

/// What answers a failure in
/// [`a_lost_node_answer_leaves_its_operation_and_a_refusal_closes_it`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Answer {
    /// A sandbox-manager that marks the failure as of known outcome.
    Known,
    /// One from before G13, which doesn't mark it, or a transport that
    /// made the failure itself from a lost connection.
    Unmarked,
    /// A sandbox-manager that couldn't see what node-manager did to the VM.
    OutcomeUnknown,
}

/// A pause or a resume whose node call fails with `code` from `prior` (the
/// simulated VM `resident`). A lost answer (an unmarked deadline or cancel
/// here, as a transport makes) leaves the operation it opened as `op_kind`
/// for the reconciler, since the node may still be changing the VM, so the
/// next operation is refused as busy. A failure sandbox-manager answered as
/// of known outcome, a deadline, an `Unavailable` or an `Internal` included,
/// closes it, since the node's handler has returned, and the next operation
/// runs, one whose message reads like a transport failure included:
/// sandbox-manager answers that way when its own dial to the node-manager
/// fails, before anything runs. Unmarked (from a sandbox-manager from
/// before G13, or made by a transport from a lost connection), an
/// `Unknown`, an `Internal`, an `Unavailable` or an `Aborted` (a
/// sandbox-manager from before G13 answers one when its rollback after a
/// lost answer is superseded) counts as lost too, and a refusal still
/// closes it. An answer sandbox-manager marks as of unknown
/// outcome counts as lost whatever its code.
#[rstest::rstest]
#[case::pause_lost(
    SandboxAction::Pause,
    StalledCall::Pause,
    "started",
    "running",
    "pause",
    (tonic::Code::DeadlineExceeded, "sim: call failed", Answer::Unmarked),
    true
)]
#[case::resume_lost(
    SandboxAction::Resume,
    StalledCall::Resume,
    "paused",
    "paused",
    "resume",
    (tonic::Code::DeadlineExceeded, "sim: call failed", Answer::Unmarked),
    true
)]
#[case::pause_cancelled(
    SandboxAction::Pause,
    StalledCall::Pause,
    "started",
    "running",
    "pause",
    (tonic::Code::Cancelled, "sim: call failed", Answer::Unmarked),
    true
)]
#[case::resume_answered_deadline(
    SandboxAction::Resume,
    StalledCall::Resume,
    "paused",
    "paused",
    "resume",
    (
        tonic::Code::DeadlineExceeded,
        "sim: template policy fetch timed out",
        Answer::Known
    ),
    false
)]
#[case::pause_answered_unavailable(
    SandboxAction::Pause,
    StalledCall::Pause,
    "started",
    "running",
    "pause",
    (tonic::Code::Unavailable, "sim: call failed", Answer::Known),
    false
)]
#[case::resume_answered_unavailable(
    SandboxAction::Resume,
    StalledCall::Resume,
    "paused",
    "paused",
    "resume",
    (tonic::Code::Unavailable, "sim: call failed", Answer::Known),
    false
)]
#[case::pause_answered_internal(
    SandboxAction::Pause,
    StalledCall::Pause,
    "started",
    "running",
    "pause",
    (tonic::Code::Internal, "sim: call failed", Answer::Known),
    false
)]
#[case::pause_answered_transport_text(
    SandboxAction::Pause,
    StalledCall::Pause,
    "started",
    "running",
    "pause",
    (tonic::Code::Internal, "cannot connect to node-manager: transport error", Answer::Known),
    false
)]
#[case::pause_refused(
    SandboxAction::Pause,
    StalledCall::Pause,
    "started",
    "running",
    "pause",
    (tonic::Code::InvalidArgument, "sim: call failed", Answer::Known),
    false
)]
#[case::resume_refused(
    SandboxAction::Resume,
    StalledCall::Resume,
    "paused",
    "paused",
    "resume",
    (tonic::Code::InvalidArgument, "sim: call failed", Answer::Known),
    false
)]
#[case::pause_unmarked_unknown(
    SandboxAction::Pause,
    StalledCall::Pause,
    "started",
    "running",
    "pause",
    (tonic::Code::Unknown, "transport error", Answer::Unmarked),
    true
)]
#[case::resume_unmarked_internal(
    SandboxAction::Resume,
    StalledCall::Resume,
    "paused",
    "paused",
    "resume",
    (tonic::Code::Internal, "h2 protocol error", Answer::Unmarked),
    true
)]
#[case::pause_unmarked_unavailable(
    SandboxAction::Pause,
    StalledCall::Pause,
    "started",
    "running",
    "pause",
    (tonic::Code::Unavailable, "sim: call failed", Answer::Unmarked),
    true
)]
#[case::pause_unmarked_aborted(
    SandboxAction::Pause,
    StalledCall::Pause,
    "started",
    "running",
    "pause",
    (
        tonic::Code::Aborted,
        "roll back pause: superseded",
        Answer::Unmarked
    ),
    true
)]
#[case::resume_unmarked_resource_exhausted(
    SandboxAction::Resume,
    StalledCall::Resume,
    "paused",
    "paused",
    "resume",
    (
        tonic::Code::ResourceExhausted,
        "h2 protocol error: stream no longer needed",
        Answer::Unmarked
    ),
    true
)]
#[case::pause_known_resource_exhausted(
    SandboxAction::Pause,
    StalledCall::Pause,
    "started",
    "running",
    "pause",
    (
        tonic::Code::ResourceExhausted,
        "sim: busy",
        Answer::Known
    ),
    false
)]
#[case::pause_known_aborted(
    SandboxAction::Pause,
    StalledCall::Pause,
    "started",
    "running",
    "pause",
    (
        tonic::Code::Aborted,
        "roll back pause: superseded",
        Answer::Known
    ),
    false
)]
#[case::pause_outcome_unknown(
    SandboxAction::Pause,
    StalledCall::Pause,
    "started",
    "running",
    "pause",
    (
        tonic::Code::Internal,
        "pause failed; sandbox reconciled to quarantined",
        Answer::OutcomeUnknown
    ),
    true
)]
#[case::resume_outcome_unknown(
    SandboxAction::Resume,
    StalledCall::Resume,
    "paused",
    "paused",
    "resume",
    (tonic::Code::Internal, "resume failed", Answer::OutcomeUnknown),
    true
)]
#[case::resume_unmarked_refused(
    SandboxAction::Resume,
    StalledCall::Resume,
    "paused",
    "paused",
    "resume",
    (tonic::Code::InvalidArgument, "sim: call failed", Answer::Unmarked),
    false
)]
#[tokio::test(flavor = "current_thread")]
async fn a_lost_node_answer_leaves_its_operation_and_a_refusal_closes_it(
    #[case] action: SandboxAction,
    #[case] call: StalledCall,
    #[case] prior: &str,
    #[case] resident: &str,
    #[case] op_kind: &str,
    #[case] failure: (tonic::Code, &str, Answer),
    #[case] left_open: bool,
) -> TestResult {
    let (code, message, answer) = failure;
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let test_db = pg_test_db_with_max_connections(4).await?;
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let controller = direct_controller(pool);
    let (worker, node_id) = start_sim_worker(pool).await?;
    let sandbox_id = SandboxId::new();
    seed_sandbox(pool, sandbox_id, "space", prior, Placed::OnNode(node_id)).await?;
    insert_resident(worker.state(), sandbox_id, resident).await?;
    let sandbox = tracked(pool, sandbox_id).await?;
    let (before, ..) = lease_row(pool, sandbox_id).await?;

    match answer {
        Answer::Known => {}
        Answer::Unmarked => worker.state().answer_unmarked(),
        Answer::OutcomeUnknown => worker.state().answer_with_outcome_unknown(),
    }
    worker
        .state()
        .fail_calls(call, sandbox_id.to_string(), code, message)
        .await;
    // The timeout only bounds the failure.
    let ran = tokio::time::timeout(
        Duration::from_secs(60),
        run_action(&controller, pool, sandbox_id, Some(&sandbox), action, None),
    )
    .await
    .map_err(|_| format!("the {action:?} didn't finish within 60s"))?;
    let _ = ran.expect_err("the node call failed");

    let (epoch, open_kind, lifecycle) = lease_row(pool, sandbox_id).await?;
    assert!(epoch > before, "{action:?}: {epoch} past {before}");
    assert_eq!(lifecycle, prior, "{action:?}: the row stays where it was");
    assert_eq!(
        worker.state().get(&sandbox_id.to_string()).await?.status,
        resident,
        "{action:?}: the VM is untouched"
    );
    let (next, next_ran) = race(&db, sandbox_id, OperationKind::Suspend).await;
    if left_open {
        assert_eq!(open_kind.as_deref(), Some(op_kind), "{action:?}");
        let error = next.expect_err("busy");
        assert!(!next_ran, "{action:?}: the next operation never ran");
        assert_eq!(error.status(), StatusCode::CONFLICT, "{action:?}");
        assert_eq!(
            error.retry_after_cause(),
            Some(ControllerRetryAfterCause::LifecycleOperationOpen)
        );
    } else {
        assert_eq!(open_kind, None, "{action:?}");
        next?;
        assert!(next_ran, "{action:?}: the next operation ran");
    }
    Ok(())
}

/// A connect's resume whose resume call the node refused, cut off by its
/// budget in the state read that follows the refusal, fails and closes the
/// operation it opened: the node answered, so nothing is resuming the VM.
#[tokio::test(flavor = "current_thread")]
async fn a_connect_resume_cut_off_after_its_refusal_closes_its_operation() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let test_db = pg_test_db_with_max_connections(4).await?;
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let controller = direct_controller(pool);
    let (worker, node_id) = start_sim_worker(pool).await?;
    let sandbox_id = SandboxId::new();
    let sandbox = seed_paused_resident(pool, worker.state(), node_id, sandbox_id).await?;
    let before = lease_row(pool, sandbox_id).await?.0;

    let (held, release) = worker
        .state()
        .stall_next(StalledCall::Resume, sandbox_id.to_string())
        .await;
    worker
        .state()
        .fail_calls(
            StalledCall::Resume,
            sandbox_id.to_string(),
            tonic::Code::FailedPrecondition,
            "sim: call failed",
        )
        .await;
    let connect = connect_with_left(&controller, &db, &sandbox, Duration::from_secs(2));
    let mut connect = std::pin::pin!(connect);
    // The timeouts only bound the failure.
    tokio::time::timeout(Duration::from_secs(60), async {
        tokio::select! {
            reached = held => reached.map_err(|_| "the stall went away".to_owned()),
            connected = &mut connect => Err(format!("ended before its resume call: {connected:?}")),
        }
    })
    .await
    .map_err(|_| "the resume never reached the node")??;
    // Never released: only the connect's budget ends the state read the
    // refusal leads to.
    let (_read, _release_read) = worker
        .state()
        .stall_next(StalledCall::State, sandbox_id.to_string())
        .await;
    let _ = release.send(());
    let connected = tokio::time::timeout(Duration::from_secs(60), connect)
        .await
        .map_err(|_| "the connect didn't end within 60s")?;
    let error = connected.expect_err("the budget cut the resume off");
    assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE);

    let (epoch, op_kind, lifecycle) = lease_row(pool, sandbox_id).await?;
    assert!(epoch > before, "{epoch} past {before}");
    assert_eq!((op_kind, lifecycle.as_str()), (None, "paused"));
    let (next, ran) = race(&db, sandbox_id, OperationKind::Suspend).await;
    next?;
    assert!(ran, "the next operation ran");
    Ok(())
}

/// A connect's resume whose resume call's answer is lost fails, and leaves
/// the operation it opened before the call for the reconciler, as when its
/// budget cuts the call off: the node may still be resuming the VM.
#[tokio::test(flavor = "current_thread")]
async fn a_connect_resume_whose_answer_is_lost_leaves_its_operation() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let test_db = pg_test_db_with_max_connections(4).await?;
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let controller = direct_controller(pool);
    let (worker, node_id) = start_sim_worker(pool).await?;
    let sandbox_id = SandboxId::new();
    let sandbox = seed_paused_resident(pool, worker.state(), node_id, sandbox_id).await?;
    let before = lease_row(pool, sandbox_id).await?.0;

    // Unmarked, as a deadline the transport made.
    worker.state().answer_unmarked();
    worker
        .state()
        .fail_calls(
            StalledCall::Resume,
            sandbox_id.to_string(),
            tonic::Code::DeadlineExceeded,
            "sim: call failed",
        )
        .await;
    // The timeout only bounds the failure.
    let connected = tokio::time::timeout(
        Duration::from_secs(60),
        connect_with_left(&controller, &db, &sandbox, Duration::from_secs(30)),
    )
    .await
    .map_err(|_| "the connect didn't end within 60s")?;
    let _ = connected.expect_err("the resume call failed");

    let open = lease_row(pool, sandbox_id).await?;
    assert!(open.0 > before, "{open:?} past {before}");
    assert_eq!(
        (open.1.as_deref(), open.2.as_str()),
        (Some("resume"), "paused")
    );
    let (next, ran) = race(&db, sandbox_id, OperationKind::Suspend).await;
    let error = next.expect_err("busy");
    assert!(!ran, "the next operation never ran");
    assert_eq!(error.status(), StatusCode::CONFLICT);
    assert_eq!(
        error.retry_after_cause(),
        Some(ControllerRetryAfterCause::LifecycleOperationOpen)
    );
    assert_eq!(lease_row(pool, sandbox_id).await?, open);
    Ok(())
}

/// A connect's resume whose result write meets the row locked after its
/// node call waits for the lock past its budget instead of being cut off:
/// the result is the closing write, so cutting it off would leave the
/// operation open until its deadline. Once the lock goes, it closes the
/// operation with the row started, and the connect succeeds.
#[tokio::test(flavor = "current_thread")]
async fn a_connect_resume_whose_result_write_waits_closes_its_operation() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let test_db = pg_test_db_with_max_connections(4).await?;
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let controller = direct_controller(pool);
    let (worker, node_id) = start_sim_worker(pool).await?;
    let sandbox_id = SandboxId::new();
    let sandbox = seed_paused_resident(pool, worker.state(), node_id, sandbox_id).await?;
    let before = lease_row(pool, sandbox_id).await?.0;

    let (held, release) = worker
        .state()
        .stall_next(StalledCall::Resume, sandbox_id.to_string())
        .await;
    let connect = connect_with_left(&controller, &db, &sandbox, Duration::from_secs(2));
    let mut connect = std::pin::pin!(connect);
    // The timeouts only bound the failure.
    tokio::time::timeout(Duration::from_secs(60), async {
        tokio::select! {
            reached = held => reached.map_err(|_| "the stall went away".to_owned()),
            connected = &mut connect => Err(format!("ended before its node call: {connected:?}")),
        }
    })
    .await
    .map_err(|_| "the resume never reached the node")??;
    // The row's lock is taken while the node call is in flight and held
    // past the connect's budget.
    let mut locked = pool.begin().await?;
    sqlx::query(sql!("SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(sandbox_id)
        .execute(&mut *locked)
        .await?;
    drop(release);
    let waited = tokio::time::timeout(Duration::from_secs(4), &mut connect).await;
    assert!(
        waited.is_err(),
        "answered while the row was locked: {waited:?}"
    );
    locked.rollback().await?;
    let connected = tokio::time::timeout(Duration::from_secs(60), connect)
        .await
        .map_err(|_| "the connect didn't end within 60s")?;
    connected?;

    let (epoch, op_kind, lifecycle) = lease_row(pool, sandbox_id).await?;
    assert!(epoch > before, "{epoch} past {before}");
    assert_eq!((op_kind, lifecycle.as_str()), (None, "started"));
    let (next, ran) = race(&db, sandbox_id, OperationKind::Suspend).await;
    next?;
    assert!(ran, "the next operation ran");
    Ok(())
}

/// What ends a connect's open that waits on the sandbox row's lock.
#[derive(Clone, Copy, Debug)]
enum OpenWaitBound {
    /// What's left of the connect's budget, two seconds.
    Budget,
    /// A session `lock_timeout` shorter than the twenty seconds left of the
    /// budget, which the budget mustn't raise.
    LockTimeout,
    /// A session `statement_timeout` shorter than the twenty seconds left of
    /// the budget, which ends the wait before any `lock_timeout` does.
    StatementTimeout,
}

/// The connect's pool: `pool`'s database, with `bound`'s session setting
/// on each connection.
async fn connect_pool(pool: &PgPool, bound: OpenWaitBound) -> TestResult<Db> {
    let setting = match bound {
        OpenWaitBound::Budget => return Ok(Db::from(pool.clone())),
        OpenWaitBound::LockTimeout => "lock_timeout",
        OpenWaitBound::StatementTimeout => "statement_timeout",
    };
    let configured = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .after_connect(move |conn, _| {
            Box::pin(async move {
                sqlx::query(sql!("SELECT set_config($1, '300ms', false)"))
                    .bind(setting)
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .connect_with((*pool.connect_options()).clone())
        .await?;
    Ok(Db::from(configured))
}

/// A connect's resume whose open waits on the row's lock fails at the first
/// bound to end the wait, as a retryable `503` (contention when a database
/// bound ends it): it answers while the lock is still held, well before a
/// longer budget ends, and its open never lands.
#[rstest::rstest]
#[case::budget(OpenWaitBound::Budget, Duration::from_secs(2))]
#[case::lock_timeout(OpenWaitBound::LockTimeout, Duration::from_secs(20))]
#[case::statement_timeout(OpenWaitBound::StatementTimeout, Duration::from_secs(20))]
#[tokio::test(flavor = "current_thread")]
async fn a_connect_resume_whose_open_waits_past_a_bound_opens_nothing(
    #[case] bound: OpenWaitBound,
    #[case] left: Duration,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let test_db = pg_test_db_with_max_connections(4).await?;
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let controller = direct_controller(pool);
    let (worker, node_id) = start_sim_worker(pool).await?;
    let sandbox_id = SandboxId::new();
    let sandbox = seed_paused_resident(pool, worker.state(), node_id, sandbox_id).await?;
    let before = lease_row(pool, sandbox_id).await?;
    let connect_db = connect_pool(pool, bound).await?;

    // Another transaction holds the row's lock until the connect answers.
    let mut locked = pool.begin().await?;
    sqlx::query(sql!("SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(sandbox_id)
        .execute(&mut *locked)
        .await?;
    let started = std::time::Instant::now();
    // The timeout only bounds the failure.
    let connected = tokio::time::timeout(
        Duration::from_secs(60),
        connect_with_left(&controller, &connect_db, &sandbox, left),
    )
    .await
    .map_err(|_| "the connect didn't end within 60s")?;
    let waited = started.elapsed();
    let error = connected.expect_err("a bound cut the open off");
    assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE, "{error:?}");
    // At the budget, the cutoff and the matching `lock_timeout` end the
    // wait together, and either answers. A shorter database bound ends it
    // first, as contention.
    if !matches!(bound, OpenWaitBound::Budget) {
        assert!(error.is_lock_contention(), "{bound:?}: {error:?}");
    }
    assert!(
        waited < Duration::from_secs(10),
        "{bound:?}: waited {waited:?} for {error:?}"
    );
    locked.rollback().await?;

    // Nothing opened, the VM is still paused, and the next operation runs.
    assert_eq!(lease_row(pool, sandbox_id).await?, before);
    assert_eq!(
        worker.state().get(&sandbox_id.to_string()).await?.status,
        "paused"
    );
    let (next, ran) = race(&db, sandbox_id, OperationKind::Suspend).await;
    next?;
    assert!(ran, "the next operation ran");
    Ok(())
}

/// A connect's resume whose open waits on one row lock and then another
/// answers at its budget: each wait is shorter than the budget, so no
/// `lock_timeout` ends either, but together they run past it, and the open
/// is cut off at the deadline before anything commits. It opens nothing.
#[tokio::test(flavor = "current_thread")]
async fn a_connect_resume_whose_lock_waits_add_up_past_its_budget_opens_nothing() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let test_db = pg_test_db_with_max_connections(5).await?;
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let controller = direct_controller(pool);
    let (worker, node_id) = start_sim_worker(pool).await?;
    let sandbox_id = SandboxId::new();
    let sandbox = seed_paused_resident(pool, worker.state(), node_id, sandbox_id).await?;
    let before = lease_row(pool, sandbox_id).await?;
    let left = Duration::from_secs(4);

    // The open locks the sandbox row and then its execution row. One
    // transaction holds the first for three seconds, another the second
    // until the connect answers.
    let mut sandbox_lock = pool.begin().await?;
    sqlx::query(sql!("SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(sandbox_id)
        .execute(&mut *sandbox_lock)
        .await?;
    let mut execution_lock = pool.begin().await?;
    let locked = sqlx::query(sql!(
        "SELECT execution_sandbox_id FROM sandbox_execution
          WHERE execution_sandbox_id = $1 FOR UPDATE"
    ))
    .bind(sandbox_id)
    .execute(&mut *execution_lock)
    .await?;
    assert_eq!(
        locked.rows_affected(),
        1,
        "the sandbox has an execution row"
    );
    let release_first = async {
        tokio::time::sleep(Duration::from_secs(3)).await;
        sandbox_lock.rollback().await
    };
    let started = std::time::Instant::now();
    // The timeout only bounds the failure.
    let (connected, released) = tokio::time::timeout(Duration::from_secs(60), async {
        tokio::join!(
            connect_with_left(&controller, &db, &sandbox, left),
            release_first
        )
    })
    .await
    .map_err(|_| "the connect didn't end within 60s")?;
    let waited = started.elapsed();
    released?;
    let error = connected.expect_err("the budget cut the open off");
    assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE, "{error:?}");
    assert!(
        waited < left + Duration::from_millis(1500),
        "waited {waited:?} for {error:?}"
    );
    execution_lock.rollback().await?;

    // Nothing opened, the VM is still paused, and the next operation runs.
    assert_eq!(lease_row(pool, sandbox_id).await?, before);
    assert_eq!(
        worker.state().get(&sandbox_id.to_string()).await?.status,
        "paused"
    );
    let (next, ran) = race(&db, sandbox_id, OperationKind::Suspend).await;
    next?;
    assert!(ran, "the next operation ran");
    Ok(())
}

/// A connect's resume that can't get a database connection answers at its
/// budget, not at the pool's longer acquire timeout, and opens nothing.
#[tokio::test(flavor = "current_thread")]
async fn a_connect_resume_without_a_connection_answers_at_its_budget() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let test_db = pg_test_db_with_max_connections(4).await?;
    let pool = &test_db.pool;
    let controller = direct_controller(pool);
    let (worker, node_id) = start_sim_worker(pool).await?;
    let sandbox_id = SandboxId::new();
    let sandbox = seed_paused_resident(pool, worker.state(), node_id, sandbox_id).await?;
    let before = lease_row(pool, sandbox_id).await?;
    let one = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(50))
        .connect_with((*pool.connect_options()).clone())
        .await?;
    // Held until the connect answers.
    let held = one.acquire().await?;
    let started = std::time::Instant::now();
    // The timeout only bounds the failure.
    let connected = tokio::time::timeout(
        Duration::from_secs(60),
        connect_with_left(
            &controller,
            &Db::from(one.clone()),
            &sandbox,
            Duration::from_secs(2),
        ),
    )
    .await
    .map_err(|_| "the connect didn't end within 60s")?;
    let waited = started.elapsed();
    let error = connected.expect_err("the budget cut the wait off");
    assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE, "{error:?}");
    assert!(waited < Duration::from_secs(10), "waited {waited:?}");
    drop(held);

    assert_eq!(lease_row(pool, sandbox_id).await?, before);
    assert_eq!(
        worker.state().get(&sandbox_id.to_string()).await?.status,
        "paused"
    );
    Ok(())
}

/// A failure the transport on this side made, a reset tonic reports as
/// `ResourceExhausted` included, counts as a lost answer whatever its code;
/// the same code with no source, as a peer answers it, doesn't.
#[test]
fn a_failure_made_by_the_transport_here_is_a_lost_answer_whatever_its_code() {
    let mut reset = tonic::Status::resource_exhausted("stream reset: enhance your calm");
    reset.set_source(std::sync::Arc::new(std::io::Error::new(
        std::io::ErrorKind::ConnectionReset,
        "stream reset",
    )));
    assert!(crate::controllers::sandbox::lifecycle::node_call_outcome_unknown(&reset));
    let mut made = tonic::Status::failed_precondition("transport refused the call");
    made.set_source(std::sync::Arc::new(std::io::Error::new(
        std::io::ErrorKind::BrokenPipe,
        "broken pipe",
    )));
    assert!(crate::controllers::sandbox::lifecycle::node_call_outcome_unknown(&made));
    assert!(
        !crate::controllers::sandbox::lifecycle::node_call_outcome_unknown(
            &tonic::Status::failed_precondition("sandbox is not running")
        )
    );
    assert!(
        !crate::controllers::sandbox::lifecycle::node_call_outcome_unknown(
            &pplx_space_common_grpc::MutationOutcome::Known
                .mark(tonic::Status::resource_exhausted("node at capacity"))
        )
    );
}
