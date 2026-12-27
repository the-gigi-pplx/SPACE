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
    let answered = marked(async {
        note_node_mutation_failure(&Status::unavailable("test pause failed"));
        Err::<(), _>(Status::internal("pause rolled back"))
    })
    .await;
    assert_eq!(outcome(answered), Some(MutationOutcome::Known));

    for lost in [
        lost_connection(),
        Status::deadline_exceeded("timed out"),
        Status::cancelled("cancelled"),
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
