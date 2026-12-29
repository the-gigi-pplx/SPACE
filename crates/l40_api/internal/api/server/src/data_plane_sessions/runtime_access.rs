//! Whether a sandbox's runtime may be accessed now, and the retry advice when it may not.

use super::*;

pub(super) const SANDBOX_RUNTIME_CONVERGENCE_RETRY_AFTER_MS: u64 = 5_000;

pub(super) const POST_WAKE_LISTENER_REBIND_GRACE_SECS: f64 = 150.0;

pub(super) use pplx_space_sandbox_store::runtime_access::RuntimeAccessRecord as SandboxRuntimeAccessRow;

pub(crate) async fn sandbox_runtime_access(
    db: &Db,
    request: GetSandboxRuntimeAccessRequest,
) -> Result<GetSandboxRuntimeAccessResponse, Status> {
    let sandbox_id = required(&request.sandbox_id, "sandbox_id")?
        .parse::<SandboxId>()
        .map_err(|_| Status::invalid_argument("sandbox_id must be a UUID"))?;
    let row = fetch_sandbox_runtime_access_row(db, sandbox_id).await?;

    Ok(GetSandboxRuntimeAccessResponse {
        access: Some(sandbox_runtime_access_from_row(row)),
    })
}

pub(super) async fn fetch_sandbox_runtime_access_row(
    db: &Db,
    sandbox_id: SandboxId,
) -> Result<SandboxRuntimeAccessRow, Status> {
    pplx_space_sandbox_store::runtime_access::runtime_access(
        db,
        sandbox_id,
        POST_WAKE_LISTENER_REBIND_GRACE_SECS,
    )
    .await
    .map_err(|error| Status::internal(format!("get sandbox runtime access: {error}")))?
    .ok_or_else(|| Status::not_found("sandbox not found"))
}

pub(super) fn sandbox_runtime_access_from_row(
    row: SandboxRuntimeAccessRow,
) -> SandboxRuntimeAccess {
    let decision = runtime_access_decision(&row, files_exec_reads_open_delete());
    SandboxRuntimeAccess {
        decision: decision as i32,
        retry_after_ms: if decision == SandboxRuntimeAccessDecision::RetryableConverging {
            SANDBOX_RUNTIME_CONVERGENCE_RETRY_AFTER_MS
        } else {
            0
        },
    }
}

/// The data plane's decision for a file or process access, from what the
/// shared admission gate answers the row: a lifecycle this release can't
/// read is unknown; a sandbox at rest where nothing runs is unavailable; one
/// a wake brings up, or one coming up or settling from a start, is worth a
/// retry; anything else, a `deleting` or legacy `created` row included,
/// lets the runtime's own answer through. With `reads_open_delete`
/// ([`files_exec_reads_open_delete`]) a delete the lease shows accepted
/// makes the sandbox gone, so it never asks for a retry: what would have
/// been one lets the runtime's answer through, as `deleting` does, and a
/// sandbox at rest stays unavailable.
pub(super) fn runtime_access_decision(
    row: &SandboxRuntimeAccessRow,
    reads_open_delete: bool,
) -> SandboxRuntimeAccessDecision {
    use SandboxRuntimeAccessDecision as D;
    let Ok(lifecycle) = row
        .lifecycle
        .trim()
        .to_ascii_lowercase()
        .parse::<SandboxLifecycle>()
    else {
        return D::Unknown;
    };
    let settling = row.lifecycle_changed_recently;
    let decision = match data_plane_admission(lifecycle, settling, false) {
        AccessAdmission::AtRest(_) => D::TerminalUnavailable,
        AccessAdmission::Wake(_) | AccessAdmission::Converging(_) => D::RetryableConverging,
        AccessAdmission::Allowed
        | AccessAdmission::Transitioning(_)
        | AccessAdmission::Invalid
        | AccessAdmission::Gone => D::Ready,
    };
    let open_delete = reads_open_delete && row.op_kind.as_deref() == Some("delete");
    if decision == D::RetryableConverging
        && data_plane_admission(lifecycle, settling, open_delete) == AccessAdmission::Gone
    {
        D::Ready
    } else {
        decision
    }
}
