//! ECW's adapter onto shared admission. Every ECW entry asks the golden
//! lifecycle's `admit` or `admit_access` whether it may run, as a native
//! entry does; this module only answers a refusal with the E2B code the
//! wire has always given for it. Nothing here decides admission.

use axum::http::StatusCode;
use pplx_space_golden_lifecycle::admission::{
    Access, AccessAdmission, Admission, Facts, Request, admit, admit_access,
};
use pplx_space_sandbox_model::SandboxLifecycle;

use super::{E2bApiError, Sandbox, SandboxResponse};
use crate::golden_lifecycle::admission::{UNFINISHED_CREATE_MESSAGE, seen_facts, view_facts};

/// A connect to the row the caller read: gone, a legacy `created` row's
/// unfinished create, and every row a connect doesn't wake, as E2B answers
/// them. A wake it needs, or a row still converging, is left to the wake.
pub(in crate::routes::e2b) fn teardown_lifecycle_connect_error(
    sandbox: &Sandbox,
) -> Option<E2bApiError> {
    let facts = seen_facts(sandbox)?;
    match admit_access(Access::Connect, &facts) {
        AccessAdmission::Gone => Some(not_found()),
        AccessAdmission::Invalid => Some(E2bApiError::new(
            StatusCode::PRECONDITION_FAILED,
            UNFINISHED_CREATE_MESSAGE,
        )),
        AccessAdmission::AtRest(lifecycle) => at_rest_refusal(lifecycle),
        AccessAdmission::Transitioning(SandboxLifecycle::Stopping) => {
            Some(E2bApiError::sandbox_not_ready())
        }
        AccessAdmission::Allowed
        | AccessAdmission::Wake(_)
        | AccessAdmission::Converging(_)
        | AccessAdmission::Transitioning(_) => None,
    }
}

/// A keepalive, timeout or connect check of the sandbox as its native view
/// shows it, the node's observation of the current execution included:
/// gone, and a sandbox at rest where nothing runs (stopped, failed or
/// quarantined). Anything else the entry's own path answers. The view
/// carries no lease, so a delete still open on a row its view doesn't yet
/// render as `deleting` doesn't refuse a timeout or a refresh, which answer
/// it `204` as on main; a connect refuses it first on the row it read.
pub(in crate::routes::e2b) fn observed_access_error(
    native: &SandboxResponse,
) -> Option<E2bApiError> {
    let state = &native.state_input;
    // An accepted delete and a tombstone decide the answer whatever the node
    // still reports; any other row is admitted where its view renders it.
    let stored_delete = state.is_deleting() || state.is_tombstone();
    let lifecycle = if stored_delete {
        state.stored_lifecycle().unwrap_or_default().to_string()
    } else {
        state.normalized_lifecycle()
    };
    let facts = view_facts(&lifecycle)?;
    match admit_access(Access::Connect, &facts) {
        // Only the row's own delete is: a node still reporting a delete
        // (`deleting`, `deleted`) of a row that isn't one is admitted, as on
        // main.
        AccessAdmission::Gone if stored_delete => Some(not_found()),
        AccessAdmission::Gone => None,
        AccessAdmission::AtRest(lifecycle) => at_rest_refusal(lifecycle),
        AccessAdmission::Allowed
        | AccessAdmission::Wake(_)
        | AccessAdmission::Converging(_)
        | AccessAdmission::Transitioning(_)
        | AccessAdmission::Invalid => None,
    }
}

/// A restore or resume of the row the caller read: a failed sandbox, which
/// no bring-up runs from, is the placement failure E2B reports. Every other
/// refusal the controller's own admission answers. The row's lifecycle is
/// admitted as if at rest: a hold or an open operation on a failed row
/// leaves it one no bring-up runs from, refused before the resume's
/// policy is written.
pub(in crate::routes::e2b) fn bring_up_error(sandbox: &Sandbox) -> Option<E2bApiError> {
    let lifecycle = seen_facts(sandbox)?.lifecycle?;
    (admit(Request::BringUp, &Facts::resting(lifecycle)) == Admission::Invalid
        && lifecycle == SandboxLifecycle::Failed)
        .then(E2bApiError::failed_to_place_sandbox)
}

/// Whether a resume of the row the caller read is refused before it
/// restores: the sandbox is gone, or failed ([`bring_up_error`]). A stopped
/// row, which a connect refuses, is one a resume restores.
pub(in crate::routes::e2b) fn bring_up_refused(sandbox: &Sandbox) -> bool {
    bring_up_error(sandbox).is_some()
        || seen_facts(sandbox)
            .is_some_and(|facts| admit_access(Access::Connect, &facts) == AccessAdmission::Gone)
}

/// A sandbox at rest that an access can't reach: a failed or quarantined
/// one failed placement, and a stopped one is not found.
fn at_rest_refusal(lifecycle: SandboxLifecycle) -> Option<E2bApiError> {
    match lifecycle {
        SandboxLifecycle::Failed | SandboxLifecycle::Quarantined => {
            Some(E2bApiError::failed_to_place_sandbox())
        }
        SandboxLifecycle::Stopped => Some(not_found()),
        _ => None,
    }
}

fn not_found() -> E2bApiError {
    E2bApiError::not_found("Sandbox")
}
