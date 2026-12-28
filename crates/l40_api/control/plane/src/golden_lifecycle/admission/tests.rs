use std::time::Duration;

use axum::http::StatusCode;
use pplx_space_golden_lifecycle::admission::{
    Access, AccessAdmission, Admission, Blocker, admit_access,
};
use pplx_space_golden_lifecycle::graph::OperationKind;
use pplx_space_sandbox_lifecycle::action::SandboxAction;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::lifecycle_lease::LeaseColumns;

use super::{answer, facts_seen, guarded_kind, opens_before_node_call, refusal, request_for};
use crate::controllers::ControllerRetryAfterCause;

/// Every admission maps to one answer: gone is not found, invalid a failed
/// precondition, an open operation or a converging lifecycle the typed
/// busy answer with its `Retry-After`, a hold a plain conflict, and an
/// allowed or done request no refusal.
#[test]
fn each_admission_maps_to_its_answer() {
    let id = SandboxId::new();
    let retry = Duration::from_secs(3);
    let busy = Some(ControllerRetryAfterCause::LifecycleOperationOpen);
    for (admission, want) in [
        (Admission::Allowed, None),
        (Admission::Done, None),
        (Admission::Gone, Some((StatusCode::NOT_FOUND, None, None))),
        (
            Admission::Invalid,
            Some((StatusCode::PRECONDITION_FAILED, None, None)),
        ),
        (
            Admission::Busy(Blocker::Hold),
            Some((StatusCode::CONFLICT, None, None)),
        ),
        (
            Admission::Busy(Blocker::Operation(OperationKind::Suspend)),
            Some((StatusCode::CONFLICT, Some(retry), busy)),
        ),
        (
            Admission::Busy(Blocker::Converging(SandboxLifecycle::Starting)),
            Some((StatusCode::CONFLICT, Some(retry), busy)),
        ),
    ] {
        let got = answer(id, admission, || "refused".to_owned(), retry).map(|error| {
            (
                error.status(),
                error.retry_after_header(),
                error.retry_after_cause(),
            )
        });
        assert_eq!(got, want, "{admission:?}");
    }
}

/// A refusal names what refused it: the open operation, the hold, the
/// lifecycle still converging, or the lifecycle the action doesn't run
/// from; a legacy `created` row is the unfinished create.
#[test]
fn a_refusal_names_what_refused_it() {
    let id = SandboxId::new();
    let action = SandboxAction::Pause;
    let message = |admission, lifecycle| {
        refusal(id, action, admission, lifecycle).map(|error| error.to_string())
    };
    assert_eq!(
        message(
            Admission::Busy(Blocker::Operation(OperationKind::Stop)),
            Some(SandboxLifecycle::Started)
        ),
        Some(format!("sandbox {id} has a stop operation open"))
    );
    assert_eq!(
        message(
            Admission::Busy(Blocker::Hold),
            Some(SandboxLifecycle::Started)
        ),
        Some(format!("sandbox {id} is held for an operator"))
    );
    assert_eq!(
        message(
            Admission::Busy(Blocker::Converging(SandboxLifecycle::Restoring)),
            Some(SandboxLifecycle::Restoring)
        ),
        Some(format!(
            "sandbox {id} is restoring with no operation open; retry once it settles"
        ))
    );
    assert_eq!(
        message(Admission::Invalid, Some(SandboxLifecycle::Stopped)),
        Some(format!(
            "sandbox {id} is stopped; pause doesn't run from there"
        ))
    );
    assert_eq!(
        message(Admission::Invalid, Some(SandboxLifecycle::Created)),
        Some(super::UNFINISHED_CREATE_MESSAGE.to_owned())
    );
    assert_eq!(
        message(Admission::Gone, None),
        Some(format!("sandbox {id} not found"))
    );
    assert_eq!(
        message(Admission::Done, Some(SandboxLifecycle::Paused)),
        None
    );
}

/// A guarded open is a pause's or a resume's, which open before their node
/// call and make the request of the same operation; a stop and a kill open
/// before theirs too, from any lifecycle.
#[test]
fn a_guarded_open_is_a_pause_or_a_resume() {
    use pplx_space_golden_lifecycle::admission::Request;
    for (action, kind) in [
        (SandboxAction::Pause, OperationKind::Pause),
        (SandboxAction::Resume, OperationKind::Resume),
    ] {
        assert_eq!(guarded_kind(action), Some(kind), "{action:?}");
        assert!(opens_before_node_call(action), "{action:?}");
        assert_eq!(request_for(action), Some(Request::Op(kind)), "{action:?}");
    }
    for action in [SandboxAction::Stop, SandboxAction::Kill] {
        assert_eq!(guarded_kind(action), None, "{action:?}");
        assert!(opens_before_node_call(action), "{action:?}");
        assert_eq!(
            request_for(action),
            Some(Request::Op(OperationKind::Stop)),
            "{action:?}"
        );
    }
}

/// An operation open of a kind this release can't read, as a newer release
/// may leave during a rolling deploy, doesn't lift what the lifecycle alone
/// refuses: a `deleting` row is still gone and a legacy `created` one still
/// invalid. Only a lifecycle this release can't read leaves no facts.
#[test]
fn an_unreadable_open_kind_keeps_the_lifecycle_refusals() {
    let columns = LeaseColumns {
        epoch: 3,
        op_kind: Some("teleport".to_owned()),
        op_join: None,
        hold_reason: None,
    };
    for (lifecycle, want) in [
        ("deleting", AccessAdmission::Gone),
        ("created", AccessAdmission::Invalid),
        ("started", AccessAdmission::Allowed),
    ] {
        let answered =
            facts_seen(lifecycle, Some(&columns)).map(|facts| admit_access(Access::Exec, &facts));
        assert_eq!(answered, Some(want), "{lifecycle}");
    }
    assert_eq!(facts_seen("teleporting", Some(&columns)), None);
}
