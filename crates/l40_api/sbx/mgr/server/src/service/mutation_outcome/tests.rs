use super::*;

fn outcome(result: Result<(), Status>) -> Option<MutationOutcome> {
    result.err().as_ref().and_then(MutationOutcome::from_status)
}

fn lost_connection() -> Status {
    Status::from_error(Box::new(std::io::Error::new(
        std::io::ErrorKind::ConnectionReset,
        "connection reset",
    )))
}

#[tokio::test]
async fn a_failure_is_known_unless_a_node_mutation_answer_was_lost() {
    for answered in [
        MutationOutcome::Known.mark(Status::unavailable("test pause failed")),
        MutationOutcome::Known.mark(Status::internal("test pause failed")),
        MutationOutcome::Known.mark(Status::unknown("test pause failed")),
        Status::invalid_argument("test pause refused"),
        Status::failed_precondition("test pause refused"),
    ] {
        let failed = marked(async {
            note_node_mutation_failure(&answered);
            Err::<(), _>(Status::internal("pause rolled back"))
        })
        .await;
        assert_eq!(
            outcome(failed),
            Some(MutationOutcome::Known),
            "{answered:?}"
        );
    }

    for lost in [
        lost_connection(),
        Status::deadline_exceeded("timed out"),
        Status::cancelled("cancelled"),
        // Node-manager's own deadline: its VM change may still have landed.
        MutationOutcome::Known.mark(Status::deadline_exceeded("timed out")),
        MutationOutcome::Unknown.mark(Status::failed_precondition("unseen")),
        // Unmarked, as tonic makes them from a response cut short and a
        // node-manager from before G13 answers.
        Status::unknown("h2 protocol error"),
        Status::internal("Missing response message."),
        Status::unavailable("test pause failed"),
    ] {
        let failed = marked(async {
            note_node_mutation_failure(&lost);
            // A probe then saw the VM as it was, and the handler answers a
            // plain failure.
            Err::<(), _>(Status::internal("pause rolled back"))
        })
        .await;
        assert_eq!(outcome(failed), Some(MutationOutcome::Unknown), "{lost:?}");
    }
}

/// A node-manager whose answer is cut short, a response with its headers
/// but neither its message nor its status, fails the call with no source
/// and no mark, which counts as a lost answer.
#[tokio::test]
async fn a_node_mutation_answer_cut_short_is_lost() {
    use pplx_space_node_mgr_client::proto::{PauseSandboxRequest, ResumeSandboxRequest};

    let node_manager = crate::node_manager_transport::fake::TruncatingNodeManager::bind();
    let mut client = node_manager.connector().lazy();
    let paused = client
        .pause_sandbox(PauseSandboxRequest {
            sandbox_id: "sbx".to_owned(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    let resumed = client
        .resume_sandbox(ResumeSandboxRequest {
            sandbox_id: "sbx".to_owned(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    for status in [paused, resumed] {
        assert!(std::error::Error::source(&status).is_none(), "{status:?}");
        assert_eq!(MutationOutcome::from_status(&status), None, "{status:?}");
        let failed = marked(async {
            note_node_mutation_failure(&status);
            Err::<(), _>(Status::internal("pause rolled back"))
        })
        .await;
        assert_eq!(
            outcome(failed),
            Some(MutationOutcome::Unknown),
            "{status:?}"
        );
    }
}

#[tokio::test]
async fn a_call_that_never_started_leaves_the_outcome_known() {
    let refused = pplx_space_common_grpc::refused_before_start(
        Status::unavailable("draining"),
        std::time::Duration::from_secs(1),
    );
    let failed = marked(async {
        note_node_mutation_failure(&refused);
        Err::<(), _>(Status::unavailable("resume refused"))
    })
    .await;
    assert_eq!(outcome(failed), Some(MutationOutcome::Known));
}

#[tokio::test]
async fn a_handlers_own_unknown_mark_and_a_success_are_kept() {
    let unknown = marked(async {
        Err::<(), _>(MutationOutcome::Unknown.mark(Status::internal("quarantined")))
    })
    .await;
    assert_eq!(outcome(unknown), Some(MutationOutcome::Unknown));

    let succeeded = marked(async {
        note_node_mutation_failure(&lost_connection());
        Ok::<_, Status>(())
    })
    .await;
    assert_eq!(succeeded.ok(), Some(()));
}

#[test]
fn a_note_outside_a_marked_handler_does_nothing() {
    note_node_mutation_failure(&lost_connection());
}
