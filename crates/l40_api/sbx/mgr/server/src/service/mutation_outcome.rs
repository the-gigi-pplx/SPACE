//! What a pause or a resume knows about its VM mutation when it fails.
//!
//! Node-manager runs a pause or a resume as work it owns, so the work goes
//! on when the call that started it loses its answer. A state probe after
//! that doesn't prove the work ended: the probe takes neither the work's
//! claim nor its VM lock, so it can see the VM as it was before. A pause or
//! a resume that lost a node-manager mutation's answer therefore fails as
//! of unknown outcome, whatever a probe saw after it
//! ([`MutationOutcome::Unknown`]). The gRPC service marks every other
//! failure as of known outcome.

use std::cell::Cell;

use pplx_space_common_grpc::MutationOutcome;
use tonic::Status;

tokio::task_local! {
    static ANSWER_LOST: Cell<bool>;
}

/// Run a pause's or a resume's handler, and mark its failure with what it
/// knows of the VM mutation: unknown if [`note_node_mutation_failure`]
/// noted a lost answer while it ran, or if the handler marked it so, and
/// known otherwise.
pub(super) async fn marked<T>(
    handler: impl std::future::Future<Output = Result<T, Status>>,
) -> Result<T, Status> {
    ANSWER_LOST
        .scope(Cell::new(false), async {
            let result = handler.await;
            let lost = ANSWER_LOST.with(Cell::get);
            result.map_err(|status| {
                if lost {
                    MutationOutcome::Unknown.mark(status)
                } else {
                    MutationOutcome::known_unless_marked(status)
                }
            })
        })
        .await
}

/// Note a node-manager pause or resume call that failed with `status`. Its
/// answer was lost unless the call never started (its connection never
/// opened, or node-manager refused it before starting) or node-manager
/// answered it. Node-manager marks its own failures as of known outcome,
/// so an unmarked `Unknown`, `Internal` or `Unavailable` wasn't its answer:
/// tonic makes those, with no source, from a response cut short (a stream
/// that ends without its message or its status) or an HTTP error status
/// on the way, and a node-manager from before G13 answers without a mark,
/// which during a rollout counts as lost too. A deadline, a cancel or a
/// failure with a local source (the transport's own error) counts as lost
/// whatever its mark. Outside [`marked`] this does nothing.
pub(crate) fn note_node_mutation_failure(status: &Status) {
    if answer_lost(status) {
        let _ = ANSWER_LOST.try_with(|lost| lost.set(true));
    }
}

fn answer_lost(status: &Status) -> bool {
    if pplx_space_common_grpc::is_client_connect_failure(status)
        || pplx_space_common_grpc::is_refused_before_start(status)
    {
        return false;
    }
    let mark = MutationOutcome::from_status(status);
    if std::error::Error::source(status).is_some() || mark == Some(MutationOutcome::Unknown) {
        return true;
    }
    match status.code() {
        tonic::Code::DeadlineExceeded | tonic::Code::Cancelled => true,
        tonic::Code::Unknown | tonic::Code::Internal | tonic::Code::Unavailable => {
            mark != Some(MutationOutcome::Known)
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests;
