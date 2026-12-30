//! The control plane's half of the admission gate
//! (`pplx_space_golden_lifecycle::admission`): which request each action
//! makes, the one mapping from an admission to its answer, and the entry
//! points that answer from a row the caller already read, or from the row
//! a guarded open's refusal reads again.
//!
//! The mapping:
//!
//! - a sandbox that's gone ([`Admission::Gone`]) is `404`;
//! - an operation that doesn't run from the lifecycle
//!   ([`Admission::Invalid`]) is `412`, which a durable operation records
//!   as a failed precondition instead of requeueing it;
//! - a busy sandbox ([`Admission::Busy`]) is `409`: for an open operation
//!   or a lifecycle still converging, the typed busy answer, with a
//!   `Retry-After` and [`ControllerRetryAfterCause::LifecycleOperationOpen`],
//!   and for a hold a plain `409`, since only an operator clears it;
//! - an allowed or done request ([`Admission::Allowed`],
//!   [`Admission::Done`]) is no refusal. A repeat that's done runs as it
//!   does on main, except where a surface answers it as already done
//!   without running (the Native lifecycle operations).
//!
//! An entry point refuses only what's gone or invalid on the row it read.
//! What's busy there it leaves to the gate, which joins a wake to the same
//! wake or hands a captured suspend to a wake before it refuses, and to the
//! paths main lets a converging row through to.

use std::time::Duration;

use pplx_space_golden_lifecycle::admission::{
    self, Access, AccessAdmission, Admission, Blocker, Facts, Request,
};
use pplx_space_golden_lifecycle::graph::OperationKind;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_lifecycle::action::SandboxAction;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::lifecycle_lease as lease;

use crate::controllers::{ControllerError, ControllerRetryAfterCause};
use crate::models::Sandbox;

/// What a request on a legacy `created` row answers: a create that never
/// finished, which the reconciler discards rather than boots. Delete still
/// works.
pub(crate) const UNFINISHED_CREATE_MESSAGE: &str =
    "sandbox never finished being created; delete it and create a new one";

/// The request `action` makes of the admission gate, or `None` for one
/// that isn't a lifecycle operation.
pub(crate) fn request_for(action: SandboxAction) -> Option<Request> {
    use SandboxAction as A;
    match action {
        A::Start | A::Restore => Some(Request::BringUp),
        A::Wake | A::ImplicitWake(_) => Some(Request::Wake),
        A::Resume => Some(Request::Op(OperationKind::Resume)),
        A::Pause => Some(Request::Op(OperationKind::Pause)),
        A::Suspend => Some(Request::Op(OperationKind::Suspend)),
        A::Stop | A::Kill => Some(Request::Op(OperationKind::Stop)),
        A::Checkpoint
        | A::EnableSnapshots
        | A::DisableSnapshots
        | A::Stats
        | A::OpenPort
        | A::Rollback
        | A::Spaced
        | A::Update => None,
    }
}

/// What admission reads of a row the caller already read: its lifecycle,
/// and its lease columns when the read carried them. `None` when this
/// release can't read the row's lifecycle.
pub(crate) fn seen_facts(sandbox: &Sandbox) -> Option<Facts> {
    facts_seen(&sandbox.lifecycle, sandbox.lease.as_ref())
}

/// What admission reads of a sandbox's view rendered as `lifecycle`: the
/// lifecycle alone. A view carries no lease, so a surface that admits the
/// sandbox where its view renders it sees no open operation or hold.
pub(crate) fn view_facts(lifecycle: &str) -> Option<Facts> {
    facts_seen(lifecycle, None)
}

/// [`seen_facts`] from a stored lifecycle and lease columns.
fn facts_seen(lifecycle: &str, columns: Option<&lease::LeaseColumns>) -> Option<Facts> {
    match columns {
        Some(columns) => lease::seen_admission_facts(columns, lifecycle),
        None => lease::admission_facts(lifecycle, None, false),
    }
}

/// The answer for `admission`, `None` when it lets the request run.
/// `message` is the refusal's text, for a busy or an invalid answer;
/// `retry_after` is a busy answer's `Retry-After`.
pub(crate) fn answer(
    sandbox_id: SandboxId,
    admission: Admission,
    message: impl FnOnce() -> String,
    retry_after: Duration,
) -> Option<ControllerError> {
    match admission {
        Admission::Allowed | Admission::Done => None,
        Admission::Gone => Some(deleted(sandbox_id)),
        Admission::Invalid => Some(ControllerError::precondition_failed(message())),
        Admission::Busy(Blocker::Hold) => Some(ControllerError::conflict(message())),
        Admission::Busy(Blocker::Operation(_) | Blocker::Converging(_)) => Some(
            ControllerError::conflict(message())
                .with_retry_after_header(retry_after)
                .with_retry_after_cause(ControllerRetryAfterCause::LifecycleOperationOpen),
        ),
    }
}

/// [`answer`] with the refusal's own text and
/// [`super::BUSY_RETRY_AFTER`], for `action` on a row in `lifecycle`.
pub(crate) fn refusal(
    sandbox_id: SandboxId,
    action: SandboxAction,
    admission: Admission,
    lifecycle: Option<SandboxLifecycle>,
) -> Option<ControllerError> {
    let message = || match (admission, lifecycle) {
        (Admission::Busy(Blocker::Operation(open)), _) => {
            format!("sandbox {sandbox_id} has a {open} operation open")
        }
        (Admission::Busy(Blocker::Hold), _) => {
            format!("sandbox {sandbox_id} is held for an operator")
        }
        (Admission::Busy(Blocker::Converging(lifecycle)), _) => format!(
            "sandbox {sandbox_id} is {lifecycle} with no operation open; retry once it settles"
        ),
        (_, Some(SandboxLifecycle::Created)) => UNFINISHED_CREATE_MESSAGE.to_string(),
        (_, Some(lifecycle)) => {
            format!("sandbox {sandbox_id} is {lifecycle}; {action} doesn't run from there")
        }
        (_, None) => format!("sandbox {sandbox_id} not found"),
    };
    answer(sandbox_id, admission, message, super::BUSY_RETRY_AFTER)
}

/// Whether `action` opens its operation before its node call rather than
/// in its first write: the ones whose node call is one effect and whose
/// result is one write.
pub(crate) fn opens_before_node_call(action: SandboxAction) -> bool {
    matches!(
        action,
        SandboxAction::Pause | SandboxAction::Resume | SandboxAction::Stop | SandboxAction::Kill
    )
}

/// The operation `action` opens with a guarded write before its node call
/// ([`lease::opens_from`]), which admits the action itself: a refused open
/// answers from the row it reads again ([`refused_open`]), so the action
/// is admitted nowhere before it. A pause and a resume; a stop or a kill
/// opens from any lifecycle, as a teardown runs from any on main.
pub(crate) fn guarded_kind(action: SandboxAction) -> Option<OperationKind> {
    match action {
        SandboxAction::Pause => Some(OperationKind::Pause),
        SandboxAction::Resume => Some(OperationKind::Resume),
        _ => None,
    }
}

/// Admits `action` on the row the caller read, before the gate reads or
/// opens anything: no statement of its own. Refuses a sandbox that's gone
/// and a lifecycle the operation doesn't run from, or settles where it
/// doesn't. What's busy is left to the gate and the action's own path, as
/// on main. A guarded open ([`guarded_kind`]) admits its own action, and
/// an action with no row read is admitted by what the gate's read finds.
pub(crate) fn admit_entry(
    sandbox_id: SandboxId,
    sandbox: Option<&Sandbox>,
    action: SandboxAction,
) -> Result<(), ControllerError> {
    let Some(facts) = sandbox.and_then(seen_facts) else {
        return Ok(());
    };
    if guarded_kind(action).is_some() {
        return Ok(());
    }
    let admission = match request_for(action) {
        Some(request) => admission::admit(request, &facts),
        None if action == SandboxAction::Checkpoint => {
            access_admission(admission::admit_access(Access::Snapshot, &facts))
        }
        None => return Ok(()),
    };
    match admission {
        Admission::Gone | Admission::Invalid => {
            refusal(sandbox_id, action, admission, facts.lifecycle).map_or(Ok(()), Err)
        }
        Admission::Allowed | Admission::Done | Admission::Busy(_) => Ok(()),
    }
}

/// An access's refusals as the admission they answer like: gone, and a
/// legacy `created` row's invalid. Everything else the surface's own path
/// answers.
fn access_admission(access: AccessAdmission) -> Admission {
    match access {
        AccessAdmission::Gone => Admission::Gone,
        AccessAdmission::Invalid => Admission::Invalid,
        AccessAdmission::Allowed
        | AccessAdmission::Wake(_)
        | AccessAdmission::Converging(_)
        | AccessAdmission::Transitioning(_)
        | AccessAdmission::AtRest(_) => Admission::Allowed,
    }
}

/// Admits `access` on the row the caller read: refuses a sandbox an
/// accepted delete holds as not found, and a legacy `created` row as a
/// failed precondition, before anything could bring it up. The rest the
/// access's own path answers, a wake it needs included. No statement of
/// its own.
pub(crate) fn admit_access(access: Access, sandbox: &Sandbox) -> Result<(), ControllerError> {
    let Some(facts) = seen_facts(sandbox) else {
        return Ok(());
    };
    let admission = access_admission(admission::admit_access(access, &facts));
    let message = || match facts.lifecycle {
        Some(SandboxLifecycle::Created) => UNFINISHED_CREATE_MESSAGE.to_string(),
        _ => format!("sandbox {} can't serve {}", sandbox.id, access.as_str()),
    };
    answer(sandbox.id, admission, message, super::BUSY_RETRY_AFTER).map_or(Ok(()), Err)
}

/// The answer for `action`, whose guarded open before its node call
/// ([`lease::opens_from`]) found the row outside the lifecycles it lands
/// on: admission on the row as one read shows it now. An open operation,
/// a hold, a converging lifecycle, a lifecycle the operation doesn't run
/// from, or a sandbox that's gone answers as [`refusal`] maps it. A row
/// that admission would let run, or finds done, moved back after the open
/// missed it, a lost race the caller retries as contention; so is a row
/// this release can't read, or a read that fails. Reads by `until` when
/// the caller brings its own deadline.
pub(crate) async fn refused_open(
    db: &Db,
    sandbox_id: SandboxId,
    action: SandboxAction,
    kind: OperationKind,
    until: Option<tokio::time::Instant>,
) -> ControllerError {
    let read = match until {
        Some(until) => tokio::time::timeout_at(until, lease::refusal_facts(db, sandbox_id)).await,
        None => Ok(lease::refusal_facts(db, sandbox_id).await),
    };
    let Ok(read) = read else {
        return ControllerError::service_unavailable("the caller's lifecycle deadline elapsed");
    };
    let facts = match read {
        Ok(Some(row)) => row.admission(),
        Ok(None) => Some(Facts::default()),
        Err(error) => {
            tracing::warn!(%sandbox_id, op = kind.as_str(), %error, "golden lifecycle: refused row unreadable");
            None
        }
    };
    let Some(facts) = facts else {
        return ControllerError::lock_contention();
    };
    let admission = admission::admit(Request::Op(kind), &facts);
    refusal(sandbox_id, action, admission, facts.lifecycle)
        .unwrap_or_else(ControllerError::lock_contention)
}

/// The answer for an operation on a sandbox whose delete was accepted.
pub(crate) fn deleted(sandbox_id: SandboxId) -> ControllerError {
    ControllerError::not_found(format!("sandbox {sandbox_id} not found"))
}

#[cfg(test)]
mod tests;
