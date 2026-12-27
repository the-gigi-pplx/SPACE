use std::sync::Arc;

use pplx_space_accounts::JobId;
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId};

use super::*;
use pplx_space_sbx_mgr_client::proto::{TeardownSuspendAction, TeardownSuspendOutcome};

use crate::service::activation_support::internal_request;
use crate::service::tests::service_tests::{
    insert_stranded_teardown_suspend_sandbox, prepare_teardown_suspend_request,
    service_with_runtime_probe,
};

const GENERATION: i64 = 7;

fn generation(value: i64) -> ExecutionGeneration {
    ExecutionGeneration::new(value).unwrap()
}

type Dispatched = Arc<std::sync::Mutex<Vec<(String, bool)>>>;

/// A service whose cleanup dispatcher records each runtime teardown.
fn service_recording_cleanup(conn: crate::db::Connection) -> (SandboxManagerService, Dispatched) {
    let service = service_with_runtime_probe(conn, false);
    let dispatched = Dispatched::default();
    let observed = Arc::clone(&dispatched);
    *service.cleanup_executor.dispatch.lock().unwrap() = Some(Arc::new(move |id, kill| {
        observed.lock().unwrap().push((id, kill));
        Box::pin(async { Ok(()) })
    }));
    (service, dispatched)
}

/// The upload job a teardown backup leaves running for `staged`, which a
/// suspend cleanup's backup handoff joins.
fn insert_uploading_job(
    conn: &crate::db::Connection,
    sandbox_id: &str,
    staged: LocalArtifactId,
    handed_off: bool,
) {
    let mut payload = crate::snapshot_upload_jobs::tests::reclaim_fixture_payload(
        &staged.to_string(),
        std::path::PathBuf::from(format!("/var/lib/space/sandboxes/{sandbox_id}/suspend")),
    );
    payload.meta.sandbox_id = sandbox_id.to_string();
    payload.execution_generation = Some(generation(GENERATION));
    if handed_off {
        payload.job_ids = vec![JobId::new()];
    }
    pplx_space_common_jobs::db::insert_job(
        conn.raw(),
        pplx_space_common_jobs::db::InsertJob {
            job_id: &JobId::new(),
            kind: crate::snapshot_upload_jobs::SNAPSHOT_UPLOAD_JOB_KIND,
            payload: &serde_json::to_string(&payload).unwrap(),
            subject_id: Some(sandbox_id),
            dedup_key: Some(&staged.to_string()),
            max_attempts: 1,
            traceparent: None,
            priority: pplx_space_common_jobs::JobPriority::default(),
        },
    )
    .unwrap();
}

/// A teardown suspend of `GENERATION` whose capture is staged and uploading.
fn uploading_teardown() -> (SandboxManagerService, Dispatched, String, LocalArtifactId) {
    teardown_with_upload(true)
}

/// A teardown suspend of `GENERATION` whose capture is staged, with an
/// upload job whose handoff is established or not.
fn teardown_with_upload(
    handed_off: bool,
) -> (SandboxManagerService, Dispatched, String, LocalArtifactId) {
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new();
    let id = sandbox_id.to_string();
    let staged =
        insert_stranded_teardown_suspend_sandbox(&conn, sandbox_id, generation(GENERATION));
    insert_uploading_job(&conn, &id, staged, handed_off);
    let (service, dispatched) = service_recording_cleanup(conn);
    (service, dispatched, id, staged)
}

fn fail_teardown(
    service: &SandboxManagerService,
    sandbox_id: &str,
    reason: crate::db::TeardownSuspendFailure,
) {
    let db = service.db.lock().unwrap();
    assert!(
        crate::db::fail_teardown_suspend_operation(&db, sandbox_id, generation(GENERATION), reason)
            .unwrap()
    );
}

fn row(service: &SandboxManagerService, sandbox_id: &str) -> crate::db::SandboxRow {
    let db = service.db.lock().unwrap();
    crate::db::get_sandbox(&db, sandbox_id).unwrap().unwrap()
}

fn teardown_status(
    service: &SandboxManagerService,
    sandbox_id: &str,
) -> crate::db::TeardownSuspendOperationStatus {
    let db = service.db.lock().unwrap();
    crate::db::latest_teardown_suspend_operation(&db, sandbox_id)
        .unwrap()
        .unwrap()
        .status
}

fn pending_backup(service: &SandboxManagerService, artifact: LocalArtifactId) -> bool {
    service
        .local_artifacts()
        .list_pending_backups()
        .unwrap()
        .iter()
        .any(|backup| backup.local_artifact_id == artifact)
}

/// A newer execution's checkpoint start takes over a teardown suspend whose
/// capture is staged and still backing up: the old runtime is finalized, the
/// row is `suspended` with the capture still pinned and pending backup, and
/// the teardown ends as superseded, so its driver stops.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_newer_execution_takes_over_an_uploading_teardown() {
    let (service, dispatched, id, staged) = uploading_teardown();
    let pending_before = pending_backup(&service, staged);

    assert!(
        service
            .take_over_uploading_teardown(&id, generation(GENERATION + 1))
            .await
            .unwrap()
    );

    let after = row(&service, &id);
    assert!(
        after.state.is_unowned(SandboxState::Suspended),
        "{}",
        after.state
    );
    assert_eq!(after.current_local_artifact_id, Some(staged));
    assert_eq!(
        pending_backup(&service, staged),
        pending_before,
        "the capture's backup intent is untouched"
    );
    assert_eq!(
        teardown_status(&service, &id),
        crate::db::TeardownSuspendOperationStatus::Failed
    );
    assert_eq!(
        dispatched
            .lock()
            .unwrap()
            .iter()
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>(),
        vec![id.clone()],
        "the old runtime is torn down"
    );
    // Taken over once: a retried start finds nothing more to take.
    assert!(
        !service
            .take_over_uploading_teardown(&id, generation(GENERATION + 1))
            .await
            .unwrap()
    );
}

/// A start of the teardown's own execution, or an older one, takes nothing
/// over, nor does one while another holder has the wake lock or the cleanup
/// fence; the row and its teardown stay as they were.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_a_newer_execution_takes_an_uploading_teardown_over() {
    let (service, dispatched, id, staged) = uploading_teardown();

    for requested in [GENERATION, GENERATION - 1] {
        assert!(
            !service
                .take_over_uploading_teardown(&id, generation(requested))
                .await
                .unwrap()
        );
    }
    {
        let wake_lock = service.auto_lifecycle.wake_lock(&id);
        let _held = wake_lock.lock().await;
        let refused = service
            .take_over_uploading_teardown(&id, generation(GENERATION + 1))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), tonic::Code::Unavailable);
    }
    {
        let fence = service.try_cleanup_fence(&id);
        assert!(matches!(fence, CleanupLockTryResult::Acquired(_)));
        let refused = service
            .take_over_uploading_teardown(&id, generation(GENERATION + 1))
            .await
            .unwrap_err();
        assert_eq!(refused.code(), tonic::Code::Unavailable);
    }
    let after = row(&service, &id);
    assert!(
        after.state.is_unowned(SandboxState::Suspending),
        "{}",
        after.state
    );
    assert_eq!(after.current_local_artifact_id, Some(staged));
    assert_eq!(
        teardown_status(&service, &id),
        crate::db::TeardownSuspendOperationStatus::Running
    );
    assert!(dispatched.lock().unwrap().is_empty());
}

/// A takeover whose finalization failed after it closed the teardown leaves
/// the row `suspending` under a superseded teardown; the retried start
/// finishes it. A teardown that failed for any other reason isn't taken over.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retried_start_finishes_a_takeover() {
    for (reason, taken) in [
        (crate::db::TeardownSuspendFailure::Superseded, true),
        (crate::db::TeardownSuspendFailure::Failed, false),
    ] {
        let (service, dispatched, id, staged) = uploading_teardown();
        fail_teardown(&service, &id, reason);

        assert_eq!(
            service
                .take_over_uploading_teardown(&id, generation(GENERATION + 1))
                .await
                .unwrap(),
            taken,
            "{reason}"
        );
        let after = row(&service, &id);
        let expected = if taken {
            SandboxState::Suspended
        } else {
            SandboxState::Suspending
        };
        assert!(
            after.state.is_unowned(expected),
            "{reason}: {}",
            after.state
        );
        assert_eq!(after.current_local_artifact_id, Some(staged), "{reason}");
        assert_eq!(
            dispatched.lock().unwrap().len(),
            usize::from(taken),
            "{reason}"
        );
    }
}

/// A draining manager refuses a takeover before it closes the teardown:
/// the finalization would write runtime state past the drain, so it's
/// admitted as a state writer first, and the teardown keeps running.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_draining_manager_refuses_a_takeover_before_closing_the_teardown() {
    let (service, dispatched, id, staged) = uploading_teardown();
    service.begin_draining_for_restart();

    let refused = service
        .take_over_uploading_teardown(&id, generation(GENERATION + 1))
        .await;

    assert!(
        matches!(&refused, Err(status) if status.code() == tonic::Code::Unavailable),
        "{refused:?}"
    );
    let after = row(&service, &id);
    assert!(
        after.state.is_unowned(SandboxState::Suspending),
        "{}",
        after.state
    );
    assert_eq!(after.current_local_artifact_id, Some(staged));
    assert_eq!(
        teardown_status(&service, &id),
        crate::db::TeardownSuspendOperationStatus::Running
    );
    assert!(dispatched.lock().unwrap().is_empty());
}

/// A takeover stops the closed teardown's driver, which would otherwise
/// hold its admission while it waits on the upload, and leaves a driver of
/// another execution alone.
#[rstest::rstest]
#[case::the_taken_over_execution(GENERATION, true)]
#[case::another_execution(GENERATION - 1, false)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_takeover_stops_the_closed_teardowns_driver(#[case] driven: i64, #[case] stopped: bool) {
    let (service, _dispatched, id, _staged) = uploading_teardown();
    let superseded = tokio_util::sync::CancellationToken::new();
    service.teardown_suspend_drivers.insert(
        id.parse().unwrap(),
        crate::service::TeardownSuspendDriverEntry {
            _permit: Arc::clone(&service.teardown_suspend_driver_sem)
                .try_acquire_owned()
                .unwrap(),
            execution_generation: generation(driven),
            superseded: superseded.clone(),
        },
    );

    assert!(
        service
            .take_over_uploading_teardown(&id, generation(GENERATION + 1))
            .await
            .unwrap()
    );

    assert_eq!(superseded.is_cancelled(), stopped);
}

/// What a poll of the teardown's own execution reads.
async fn observed(service: &SandboxManagerService, sandbox_id: &str) -> TeardownSuspendOutcome {
    let response = service
        .prepare_teardown_suspend(internal_request(prepare_teardown_suspend_request(
            sandbox_id,
            GENERATION,
            TeardownSuspendAction::ObserveOnly,
        )))
        .await
        .unwrap()
        .into_inner();
    TeardownSuspendOutcome::try_from(response.outcome).unwrap()
}

/// A poll of the superseded execution waits while the takeover hasn't
/// released its runtime, and then reads it as superseded, never as a
/// refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_taken_over_teardown_reads_as_superseded() {
    let (service, _dispatched, id, _staged) = uploading_teardown();
    assert_eq!(
        observed(&service, &id).await,
        TeardownSuspendOutcome::Pending
    );
    // Closed by a takeover that hasn't finalized yet.
    fail_teardown(&service, &id, crate::db::TeardownSuspendFailure::Superseded);
    assert_eq!(
        observed(&service, &id).await,
        TeardownSuspendOutcome::Pending
    );
    // The polls above may have started the teardown's driver, which takes
    // the wake lock for a moment; the start retries as its caller would.
    let mut taken = None;
    for _ in 0..100 {
        match service
            .take_over_uploading_teardown(&id, generation(GENERATION + 1))
            .await
        {
            Err(status) if status.code() == tonic::Code::Unavailable => {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            other => {
                taken = Some(other);
                break;
            }
        }
    }
    assert!(matches!(taken, Some(Ok(true))), "{taken:?}");
    assert_eq!(
        observed(&service, &id).await,
        TeardownSuspendOutcome::Superseded
    );
}

/// A takeover that closed the teardown and then stopped before its
/// finalization leaves the row `suspending` with no running job; the resumer
/// finds it and finishes the takeover, with no start retried.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_resumer_finishes_a_stranded_takeover() {
    let (service, _dispatched, id, staged) = uploading_teardown();
    assert!(service.finish_teardown_takeovers().is_empty());
    fail_teardown(&service, &id, crate::db::TeardownSuspendFailure::Superseded);

    let mut finished = false;
    for _ in 0..100 {
        service.finish_teardown_takeovers();
        if row(&service, &id).state.is_unowned(SandboxState::Suspended) {
            finished = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(finished, "{}", row(&service, &id).state);
    assert_eq!(row(&service, &id).current_local_artifact_id, Some(staged));
    assert!(service.finish_teardown_takeovers().is_empty());
}

/// A capture whose backup isn't handed off yet still registers under the
/// teardown's execution, so a newer execution's start is told to retry and
/// the teardown keeps running.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_takeover_waits_for_the_backup_handoff() {
    let (service, dispatched, id, staged) = teardown_with_upload(false);
    let refused = service
        .take_over_uploading_teardown(&id, generation(GENERATION + 1))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Unavailable);
    let after = row(&service, &id);
    assert!(
        after.state.is_unowned(SandboxState::Suspending),
        "{}",
        after.state
    );
    assert_eq!(after.current_local_artifact_id, Some(staged));
    assert_eq!(
        teardown_status(&service, &id),
        crate::db::TeardownSuspendOperationStatus::Running
    );
    assert!(dispatched.lock().unwrap().is_empty());
}

/// A poll reports the capture staged at once, so a suspend that fails from
/// then on is held, and names it only once its backup is handed off, so the
/// control plane lets a wake supersede the suspend only when a takeover can
/// follow.
#[rstest::rstest]
#[case::handed_off(true)]
#[case::not_handed_off(false)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_poll_reports_the_capture_once_its_backup_is_handed_off(#[case] handed_off: bool) {
    let (service, _dispatched, id, staged) = teardown_with_upload(handed_off);
    let response = service
        .prepare_teardown_suspend(internal_request(prepare_teardown_suspend_request(
            &id,
            GENERATION,
            TeardownSuspendAction::ObserveOnly,
        )))
        .await
        .unwrap()
        .into_inner();
    assert!(response.capture_staged);
    assert_eq!(
        response
            .captured_artifact
            .map(|artifact| artifact.local_artifact_id),
        handed_off.then(|| staged.to_string())
    );
}
