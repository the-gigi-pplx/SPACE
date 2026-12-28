use axum::http::StatusCode;
use pplx_space_accounts::OrgId;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};

#[cfg(test)]
use super::SandboxController;
#[cfg(test)]
use super::responses::update_and_fetch_post_wake_sandbox;
use super::{DEFAULT_BLOCKING_WAIT_TIMEOUT, sandbox_store_db_error, wake_completion};

/// A connect's wake met a suspend still finalizing: retryable, and retried
/// within the connect's own budget when it runs in the request.
const SUSPEND_FINALIZING: &str = "Suspend is still finalizing; retry connect";

/// A connect's wake that met a suspend still finalizing, typed so a retry
/// keys off its cause rather than its wording.
pub(super) fn suspend_finalizing() -> ControllerError {
    ControllerError::service_unavailable(SUSPEND_FINALIZING)
        .with_retry_after_header(std::time::Duration::from_secs(1))
        .with_retry_after_cause(ControllerRetryAfterCause::SuspendFinalizing)
}

pub(super) fn is_suspend_finalizing(error: &ControllerError) -> bool {
    error.retry_after_cause() == Some(ControllerRetryAfterCause::SuspendFinalizing)
}
use super::reconnect_hold::{record_reconnect_attempt, record_reconnect_substrate_error};
use crate::client_live_cap::{LiveHandoff, LiveReservation};
use crate::controllers::ControllerRetryAfterCause;
#[cfg(all(test, feature = "kubernetes"))]
use crate::controllers::substrate::Substrate;
use crate::controllers::substrate::{
    ActivationAttribution, ActivationClient, CapPolicy, ExecutionActivityKind, NodeApiTarget,
    RecoveryCharge, RuntimeClient, SubstrateAdapter, SubstrateError,
};
use crate::controllers::{
    ControllerError, db_contention_error, db_lock_wait_error, internal_error,
};
use crate::metrics::sandbox::api::{
    ReconnectOutcome, ReconnectReason, ReconnectTerminalPhase, SandboxApiMetricIdentity,
};
use crate::models::{Sandbox, SandboxActivationRequest};
use crate::reconcile_queue::{
    FinalizeSandboxDbDeleteError, finalize_sandbox_db_delete_user_initiated,
};
use pplx_space_events::{
    SandboxEvent, SandboxEventDetails, SandboxEventSource, SandboxEventTrigger, SandboxEventType,
};
#[cfg(test)]
use pplx_space_net_common::NetworkPolicyV1;
#[cfg(test)]
use pplx_space_node_model::NodeDrain;
use pplx_space_node_model::{NodeManagedBy, NodeRole, SubstrateKind};
use pplx_space_postgres_pool::{Db, DbError, DbErrorKind};
use pplx_space_public_api::{OperationId, OperationKind, PublicSandboxId};
use pplx_space_public_operation_store::operations::{
    earliest_active_on_sandbox, other_active_on_sandbox,
};
use pplx_space_sandbox_store as sandbox_store;
use pplx_space_sandbox_store::StoredSandboxLifecycle::Live;
use pplx_space_sandbox_store::delete::{
    has_active_execution, lock_delete_precondition, mark_deleting,
};
use pplx_space_sandbox_store::fork_source_lifecycle::{
    active_fork_source_operation_exists, lock_fork_source_lifecycle,
};
use pplx_space_sandbox_store::lifecycle_lease::{self, Settle};
use pplx_space_sbx_mgr_client::proto::{
    CreateSnapshotRequest, KillRequest, PauseRequest, ResumeRequest, SnapshotType, StatsRequest,
    StopRequest, WakeRequest,
};
#[cfg(test)]
use pplx_space_sql_locator::sql;
use pplx_space_state_reconciliation::ReconcileFacet;
use reconnect::{reconnect_admission_refusal_outcome, resolve_activation_options};
#[cfg(test)]
use std::time::Duration;
use user_admission::{UserLifecycleRequest, admit_user_lifecycle};

pub use pplx_space_sandbox_lifecycle::action::{SandboxAction, SandboxLifecycleStatus};
#[cfg(test)]
pub(crate) use pplx_space_sandbox_lifecycle::drain_gate::drain_refusal;
#[cfg(test)]
pub(super) use pplx_space_sandbox_lifecycle::drain_gate::fetch_active_node_drain_state;
pub(super) use pplx_space_sandbox_lifecycle::drain_gate::{
    ensure_access_path_not_blocked_by_drain, ensure_resolved_node_not_draining,
    ensure_stop_admitted_by_drain, ensure_stop_admitted_by_v2_drain,
};

const FINALIZE_SANDBOX_DB_DELETE_ATTEMPTS: usize = 4;
const FINALIZE_SANDBOX_DB_DELETE_BASE_DELAY_MS: u64 = 50;

/// Why a cluster delete proceeded to remove the Postgres row without a confirmed
/// node-local teardown. The cluster delete is intentionally best-effort about the
/// node RPC (a dead node must not make a sandbox undeletable), so when it fails
/// the node can be left with an orphaned local sandbox row + on-disk snapshot
/// that no cluster row points at — the genesis of the cold-eviction reupload
/// "cluster-api has no row" loop. Coarse, derived from the substrate error
/// variant; enough to break the rate down by cause in telemetry.
fn cluster_delete_miss_reason(err: &SubstrateError) -> &'static str {
    match err {
        // No assigned/reachable worker — e.g. no node holds its local state (on
        // Direct, the first of `active_node_id` and `target_node_id` that is
        // set does not name a registered worker), or the node is unreachable.
        // The node was never contacted, so any local state definitely
        // survives.
        SubstrateError::Unavailable { .. }
        | SubstrateError::Unschedulable { .. }
        | SubstrateError::GpuCapacityUnavailable { .. } => "node_unavailable",
        // The node was reached but the delete RPC failed / timed out / was
        // cancelled — local teardown is unconfirmed.
        SubstrateError::Failed { .. } => "node_delete_failed",
        SubstrateError::RetainedFilesystemOnlyCopy { .. } => "retained_filesystem_only_copy",
        SubstrateError::NodeDeleteNotAdmitted { .. } => "node_delete_not_admitted",
        SubstrateError::Timeout { .. } => "node_delete_timeout",
        SubstrateError::Cancelled { .. } => "node_delete_cancelled",
        // The node had no such sandbox — local state is already gone (not an
        // orphan); recorded for completeness so it doesn't inflate the orphan rate.
        SubstrateError::NotFound { .. } => "node_already_absent",
        // Its own bucket rather than `other`. Before contention was classified
        // this arrived as `Failed` and read as `node_delete_failed`, which was
        // never accurate — no delete RPC failed, a control-plane statement
        // lost a lock race — but `other` loses the signal entirely, and this
        // is one of the reasons the `lock_timeout` rollout needs to see.
        SubstrateError::LockContention { .. } => "lock_contention",
        _ => "other",
    }
}

fn cluster_delete_must_defer_control_plane(err: &SubstrateError) -> bool {
    matches!(
        err,
        SubstrateError::SuspendInFlight { .. }
            | SubstrateError::RetainedFilesystemOnlyCopy { .. }
            | SubstrateError::NodeDeleteNotAdmitted { .. }
    )
}

fn record_dormant_activation_if_needed(
    sandbox: &Sandbox,
    metric_identity: SandboxApiMetricIdentity,
    action: SandboxAction,
) {
    let (idle_since, age_source) = match sandbox.last_used_at {
        Some(last_used_at) => (
            last_used_at,
            crate::metrics::sandbox::api::DormantActivationAgeSource::LastUsedAt,
        ),
        None => (
            sandbox.updated_at,
            crate::metrics::sandbox::api::DormantActivationAgeSource::UpdatedAt,
        ),
    };

    crate::metrics::sandbox::api::dormant_activation(
        crate::metrics::sandbox::api::DormantActivation {
            identity: metric_identity,
            action: action.as_str(),
            from_lifecycle: sandbox.lifecycle.as_str(),
            idle_age_secs: idle_age_secs(time::OffsetDateTime::now_utc(), idle_since),
            age_source,
        },
    );
}

fn idle_age_secs(now: time::OffsetDateTime, idle_since: time::OffsetDateTime) -> u64 {
    now.unix_timestamp()
        .checked_sub(idle_since.unix_timestamp())
        .and_then(|secs| u64::try_from(secs).ok())
        .unwrap_or(0)
}

fn emit_api_sandbox_event(
    sandbox_id: SandboxId,
    event_type: Option<SandboxEventType>,
    action: SandboxAction,
    details: SandboxEventDetails,
) {
    if let Some(event_type) = event_type {
        SandboxEvent::new(sandbox_id, event_type, SandboxEventSource::Api)
            .emit_with(details.action(action.as_str()));
    }
}

/// The finalize path opens a transaction, takes the fork-source advisory
/// lock, then locks the sandbox row `FOR UPDATE` — every one of which can
/// abort with `55P03` once the application role carries a `lock_timeout`,
/// where it previously blocked until the peer transaction committed. Those
/// aborts are exactly what the retry loop is for: the wait was bounded, not
/// refused.
fn is_retryable_finalize_sandbox_db_delete_error(err: &DbError) -> bool {
    matches!(err.kind(), DbErrorKind::Io | DbErrorKind::PoolTimedOut) || err.is_lock_contention()
}

/// Single source of truth for the 409 response body when the
/// in-flight-suspend gate refuses a DELETE. Used both at the
/// pre-flight check (before runtime teardown) and at the locked
/// check inside the finalize transaction.
///
/// Neither check emits `DeleteFailed`, because the caller settles the
/// outcome. The native delete executor may wait for the upload and retry, and
/// emits it only when it fails the delete. Fork terminal cleanup retries the
/// delete and emits none.
fn in_flight_suspend_upload_conflict(
    check: crate::controllers::SnapshotUploadCheck,
    idle_for: std::time::Duration,
) -> ControllerError {
    ControllerError::snapshot_upload_in_flight(
        crate::controllers::SnapshotUploadInFlight::new(check, idle_for),
        "sandbox has a suspend-snapshot upload in flight; \
         retry the DELETE after the snapshot finalizes",
    )
}

fn memory_drop_in_progress() -> ControllerError {
    ControllerError::service_unavailable(
        "a memory drop of the sandbox is in progress; retry the DELETE after it finishes",
    )
}

fn fork_in_progress_conflict() -> ControllerError {
    ControllerError::conflict(
        "sandbox has a fork operation in progress; retry the DELETE after the fork completes",
    )
}

pub(crate) struct IdleDeleteGuard {
    pub(crate) idle_since: time::OffsetDateTime,
    pub(crate) org_id: OrgId,
    pub(crate) operation_id: OperationId,
}

async fn begin_delete_against_active_fork(
    db: &Db,
    sandbox_id: SandboxId,
    idle_guard: Option<IdleDeleteGuard>,
) -> Result<Option<pplx_space_sandbox_model::SandboxLifecycle>, ControllerError> {
    let mut guard = db.begin().await.map_err(|error| {
        // Classified like the advisory-lock acquisition on the next line,
        // which would otherwise be unreachable on a contended `begin`. A
        // `BEGIN` takes no locks, so in practice this fails on pool
        // acquisition — which `db_contention_error` deliberately keeps a 500 —
        // but exempting a statement because it "cannot" contend rests on a
        // property no reader of this line can see.
        let mapped = db_contention_error("failed to serialize sandbox deletion", &error);
        if !mapped.is_lock_contention() {
            tracing::error!(%sandbox_id, %error, "failed to begin sandbox delete guard");
        }
        mapped
    })?;
    lock_fork_source_lifecycle(&mut guard, sandbox_id)
        .await
        .map_err(|error| db_contention_error("failed to lock sandbox delete lifecycle", &error))?;
    let active_fork = active_fork_source_operation_exists(&mut guard, sandbox_id)
        .await
        .map_err(|error| {
            db_contention_error("fork precheck failed before sandbox DELETE", &error)
        })?;
    if active_fork {
        return Err(fork_in_progress_conflict());
    }
    let read_error =
        |error| db_contention_error("failed to read sandbox lifecycle before delete", &error);
    let previous_lifecycle = if let Some(IdleDeleteGuard {
        idle_since,
        org_id,
        operation_id,
    }) = idle_guard
    {
        let Some(row) = lock_delete_precondition(&mut guard, sandbox_id)
            .await
            .map_err(read_error)?
        else {
            return Ok(None);
        };
        match (row.managed_by, row.lifecycle) {
            // A committed mark is durable intent: a guarded delete completes
            // it, unless an unconditional delete is still active, which
            // completes its own.
            (SubstrateKind::Kubernetes, Live(SandboxLifecycle::Deleting))
                if earliest_active_on_sandbox(
                    &mut guard,
                    org_id,
                    OperationKind::DeleteSandbox,
                    &PublicSandboxId::from(sandbox_id).to_string(),
                )
                .await
                .map_err(read_error)?
                .is_none() =>
            {
                return Ok(Some(SandboxLifecycle::Deleting));
            }
            (SubstrateKind::Kubernetes, Live(SandboxLifecycle::Suspended))
                if row.lifecycle_changed_at == idle_since
                    && row
                        .auto_lifecycle
                        .delete_stage_delay_secs()
                        .is_some_and(|delay| {
                            u64::try_from(row.lifecycle_age_secs).is_ok_and(|age| age >= delay)
                        })
                    && !has_active_execution(&mut guard, sandbox_id)
                        .await
                        .map_err(read_error)?
                    && !other_active_on_sandbox(
                        &mut guard,
                        org_id,
                        &PublicSandboxId::from(sandbox_id).to_string(),
                        &[],
                        operation_id,
                    )
                    .await
                    .map_err(read_error)? =>
            {
                Some(SandboxLifecycle::Suspended)
            }
            _ => {
                return Err(ControllerError::new(
                    StatusCode::PRECONDITION_FAILED,
                    "sandbox no longer matches an eligible suspended observation",
                ));
            }
        }
    } else {
        sandbox_store::row_locks::lock_lifecycle(&mut guard, sandbox_id)
            .await
            .map_err(read_error)?
            .map(|lifecycle| {
                lifecycle.parse::<SandboxLifecycle>().map_err(|error| {
                    tracing::error!(%sandbox_id, %error, "sandbox has invalid lifecycle before delete");
                    ControllerError::internal("sandbox has invalid lifecycle")
                })
            })
            .transpose()?
    };
    // Read under the row lock just taken, so a seal can't land in between. A
    // drop's seal lapses within a minute if its drop dies, so the caller can
    // retry rather than fail the delete.
    if pplx_space_sandbox_store::memory_drop::sealed(&mut guard, sandbox_id)
        .await
        .map_err(|error| db_contention_error("failed to read the memory drop seal", &error))?
    {
        return Err(memory_drop_in_progress());
    }
    // The suspend-upload check runs here, under the row lock and after the
    // fork check, before the mark that opens the delete: a failing check
    // rolls the transaction back, so no delete opens and nothing is marked,
    // and the caller answers `409`. A suspend can't start an upload once the
    // mark commits, since its operation can't open while the delete's is.
    if let Some(idle_for) =
        pplx_space_snapshot_store::upload::in_flight_idle_for(&mut guard, sandbox_id)
            .await
            .map_err(|error| db_contention_error("failed to check snapshot state", &error))?
    {
        tracing::info!(
            %sandbox_id,
            "rejecting sandbox DELETE before its mark: suspend-snapshot upload in flight"
        );
        return Err(in_flight_suspend_upload_conflict(
            crate::controllers::SnapshotUploadCheck::Preflight,
            idle_for,
        ));
    }
    mark_deleting(&mut guard, sandbox_id)
        .await
        .map_err(|error| db_contention_error("failed to persist sandbox delete intent", &error))?;
    guard
        .commit()
        .await
        .map_err(|error| db_contention_error("failed to release sandbox delete guard", &error))?;
    Ok(previous_lifecycle)
}

/// Retry wrapper around the user-facing finalize path. The serialization
/// failure / deadlock retry is for transient DB contention; the
/// `InFlightSuspendUpload` variant is **not** retryable — that error
/// means the snapshot upload is still happening and the user needs to
/// wait for it. Surfacing it after even one transient retry would be a
/// lie about how many times we actually consulted the DB state.
async fn finalize_sandbox_db_delete_user_initiated_resilient(
    db: &Db,
    sandbox_id: SandboxId,
) -> Result<(), FinalizeSandboxDbDeleteError> {
    let mut delay_ms = FINALIZE_SANDBOX_DB_DELETE_BASE_DELAY_MS;

    for attempt in 1..=FINALIZE_SANDBOX_DB_DELETE_ATTEMPTS {
        match finalize_sandbox_db_delete_user_initiated(db, sandbox_id).await {
            Ok(()) => return Ok(()),
            Err(FinalizeSandboxDbDeleteError::Db(err))
                if attempt < FINALIZE_SANDBOX_DB_DELETE_ATTEMPTS =>
            {
                if !is_retryable_finalize_sandbox_db_delete_error(&err) {
                    return Err(FinalizeSandboxDbDeleteError::from(err));
                }
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    attempt,
                    max_attempts = FINALIZE_SANDBOX_DB_DELETE_ATTEMPTS,
                    error = %err,
                    "sandbox DB delete finalization failed; retrying"
                );
                tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                delay_ms *= 2;
            }
            Err(err) => return Err(err),
        }
    }

    unreachable!("sandbox delete finalization loop must return before exhausting attempts")
}

fn post_wake_lifecycle_allows_started_update(lifecycle: SandboxLifecycle) -> bool {
    !matches!(
        lifecycle,
        SandboxLifecycle::Failed
            | SandboxLifecycle::Quarantined
            | SandboxLifecycle::Stopped
            | SandboxLifecycle::Stopping
            | SandboxLifecycle::Deleting
    )
}

fn wake_lifecycle_allows_started_update(lifecycle: &str) -> bool {
    let lifecycle = lifecycle.trim().to_ascii_lowercase();
    match lifecycle.parse::<SandboxLifecycle>() {
        Ok(lifecycle) => post_wake_lifecycle_allows_started_update(lifecycle),
        Err(_) => !pplx_space_sandbox_model::is_tombstone(&lifecycle),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WakeLifecycleCompletion {
    Completed,
    SupersededBySuspend,
    Lost,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PublishedSuspendFence {
    Enforced,
    DirectRestoreBaseline,
}

impl PublishedSuspendFence {
    fn for_capabilities(
        capabilities: crate::controllers::substrate::SubstrateCapabilities,
    ) -> Self {
        if capabilities.caller_completes_claimed_restore {
            Self::Enforced
        } else {
            Self::DirectRestoreBaseline
        }
    }
}

/// Complete a wake only while no newer suspend owns the lifecycle.
///
/// A suspend claim can land after the node finishes waking but before this
/// control-plane write. In that case the node-side wake succeeded, so callers
/// may continue, but this stale completion must not replace `suspending` with
/// `started`. A substrate whose restore-shaped wakes claim `restoring` before
/// the node call and leave `restoring -> started` to this CAS (Kubernetes)
/// also fences a finalized `suspended` state. On Kubernetes the restore's
/// owner usually committed `started` already (see
/// `SubstrateCapabilities::caller_completes_claimed_restore`); this CAS then
/// rewrites `started` and completes. Direct does not: its
/// worker-local wake leaves its pre-wake lifecycle (`suspended`, or
/// `restoring` kept by an earlier lease restore) for this CAS to advance, and
/// its lease restore writes `started` before returning.
/// Other CAS losses retain the existing error behavior. The CAS itself is
/// [`sandbox_store::wake::complete_wake`].
async fn complete_wake_lifecycle(
    db: &Db,
    sandbox_id: SandboxId,
    published_suspend_fence: PublishedSuspendFence,
) -> Result<WakeLifecycleCompletion, DbError> {
    let completed = sandbox_store::wake::complete_wake(
        db,
        sandbox_id,
        published_suspend_fence == PublishedSuspendFence::Enforced,
    )
    .await?;
    if completed {
        return Ok(WakeLifecycleCompletion::Completed);
    }

    let lifecycle = sandbox_store::get(db, sandbox_id)
        .await
        .map_err(sandbox_store_db_error)?
        .map(|record| record.lifecycle);
    if lifecycle.as_deref().is_some_and(|lifecycle| {
        matches!(
            lifecycle.trim().to_ascii_lowercase().as_str(),
            "suspending" | "suspended"
        )
    }) {
        return Ok(WakeLifecycleCompletion::SupersededBySuspend);
    }
    Ok(WakeLifecycleCompletion::Lost)
}

/// Classify the cluster-activation cost of *implicitly* waking a sandbox from
/// its currently-observed lifecycle. Covers the data-plane access path
/// (`access_runtime_client`) and the control-plane `control_runtime_client`
/// wake — the sites that spend a real node slot (and often a Kubernetes pod)
/// without going through an explicit lifecycle action.
///
/// Mirrors the explicit-action [`SandboxAction::activation_class`] granularity:
/// only dormant states that (re)occupy a node slot are charged — `suspended`
/// loads a snapshot ([`ClusterActivationClass::Restore`]), while `created` and
/// `stopped` cold-boot a fresh execution ([`ClusterActivationClass::Cold`]).
/// (The direct substrate's sbx-mgr implicit-wake path starts both `created` and
/// `stopped` on guest access, and the explicit `Start`/`Wake` path already
/// charges both as cold — so the implicit path must too.) `paused` keeps the VM
/// resident (cheap in-place resume, no new slot) and every live lifecycle is a
/// no-op reconnect — neither spends a shared activation token.
fn implicit_activation_class(
    lifecycle: SandboxLifecycle,
) -> Option<crate::cluster_admission::ClusterActivationClass> {
    // Delegate to the explicit-action mapping so the implicit access/control-wake
    // cost of a given dormant lifecycle can never drift from what an explicit
    // `Wake` of the same lifecycle charges — that divergence is the precise
    // inconsistency this limiter exists to close.
    SandboxAction::Wake.activation_class(Some(lifecycle))
}

/// The substrate charge for an implicit activation of `sandbox` (an access,
/// opening a port, a rollback, the spaced control path): it acts for the
/// sandbox's recorded client. Its live cap counts as `Reserved` only when this
/// request holds a reservation for a dormant sandbox (`live`), which the
/// charge carries so a detached wake can take it over; otherwise it's checked
/// where a pod gets created. A live sandbox creates a pod only if its running
/// pod is gone, and a request that skipped the entry reservation (a
/// mid-stream reconnect) may still rebuild one.
pub(super) fn implicit_activation_charge(
    admission: Option<&std::sync::Arc<crate::cluster_admission::ClusterSandboxAdmission>>,
    sandbox: &Sandbox,
    live: &LiveHandoff,
) -> RecoveryCharge {
    let cap = match sandbox.lifecycle.parse::<SandboxLifecycle>() {
        Ok(lifecycle) if live.is_held() && implicit_activation_class(lifecycle).is_some() => {
            CapPolicy::Reserved
        }
        _ => CapPolicy::Check,
    };
    RecoveryCharge::enforce(
        admission,
        cap,
        ActivationAttribution::inherit(sandbox.activating_client_id.as_ref()),
    )
    .with_live(live)
}

/// Reserve the live slot of an activation of `sandbox_id` charged before the
/// substrate runs (`CapPolicy::Reserved`). `Ok(None)` when no limiter is
/// configured, the activation has no client id, or no cap applies.
pub(super) async fn reserve_live_cap(
    admission: Option<&std::sync::Arc<crate::cluster_admission::ClusterSandboxAdmission>>,
    sandbox_id: SandboxId,
    attribution: &ActivationAttribution,
) -> Result<Option<LiveReservation>, ControllerError> {
    let (Some(admission), Some(client)) = (admission, attribution.key().pod_label(None)) else {
        return Ok(None);
    };
    // Boxed: the callers' futures are already large, and tests build them
    // unoptimized.
    Box::pin(admission.live_cap().reserve(&client, sandbox_id))
        .await
        .map_err(live_cap_controller_error)
}

/// A client at its live cap: a `429` with the jittered `Retry-After`, and no
/// cluster-backpressure cause, so the async dispatcher retries it against its
/// attempt budget.
pub(super) fn live_cap_controller_error(
    refusal: crate::client_live_cap::LiveCapRefusal,
) -> ControllerError {
    ControllerError::live_cap_refused(refusal.message, Some(refusal.retry_after))
}

/// The activation is admitted and its substrate call comes next, which may
/// create a pod even if it then fails: any later drop lets the member lapse.
fn substrate_may_create(mut live: Option<LiveReservation>) -> Option<LiveReservation> {
    if let Some(live) = live.as_mut() {
        live.pod_may_exist();
    }
    live
}

/// A pod exists or may exist (the activation succeeded, joined one that did,
/// or got past its runtime's creation): let its pending member lapse within
/// one TTL.
pub(super) fn keep_live(live: Option<LiveReservation>) {
    if let Some(live) = live {
        live.keep();
    }
}

/// Charge cluster activation admission for a sandbox about to be implicitly
/// woken from its observed lifecycle. A `None` handle (limiter not configured)
/// is a no-op, and an unparseable lifecycle fails open (no charge) — the
/// substrate remains the correctness gate. Fail-open on Redis errors is
/// inherited from [`crate::cluster_admission::ClusterSandboxAdmission::admit_activation`].
///
/// A dormant sandbox gets a new runtime for certain, so its live slot is
/// reserved first (`CapPolicy::Reserved`), before any token is spent. Hold the
/// returned reservation until the wake ends, and keep it if the wake succeeds.
async fn charge_implicit_activation(
    admission: Option<&std::sync::Arc<crate::cluster_admission::ClusterSandboxAdmission>>,
    sandbox: &Sandbox,
) -> Result<Option<LiveReservation>, ControllerError> {
    let Some(cluster_admission) = admission else {
        return Ok(None);
    };
    let Ok(lifecycle) = sandbox.lifecycle.parse::<SandboxLifecycle>() else {
        return Ok(None);
    };
    let Some(class) = implicit_activation_class(lifecycle) else {
        return Ok(None);
    };
    let live = reserve_live_cap(
        admission,
        sandbox.id,
        &ActivationAttribution::inherit(sandbox.activating_client_id.as_ref()),
    )
    .await?;

    cluster_admission
        .admit_activation(class)
        .await
        .map_err(ControllerError::from)?;
    Ok(substrate_may_create(live))
}

/// Access-path admission charge. The substrate honors the sandbox's auto-wake
/// policy and rejects a policy-disallowed implicit wake *before* doing any
/// work, so a disallowed access must not spend a token either.
pub(super) async fn charge_implicit_access_activation(
    admission: Option<&std::sync::Arc<crate::cluster_admission::ClusterSandboxAdmission>>,
    sandbox: &Sandbox,
    activity: ExecutionActivityKind,
) -> Result<Option<LiveReservation>, ControllerError> {
    if !activity.allows_implicit_wake(&sandbox.auto_lifecycle) {
        return Ok(None);
    }
    charge_implicit_activation(admission, sandbox).await
}

/// Control-plane wake admission charge for `control_runtime_client`. Its
/// operator-style `wake_execution` bypasses auto-wake policy, so there is no
/// policy gate here — the lifecycle classification alone decides the charge.
pub(super) async fn charge_control_wake_activation(
    admission: Option<&std::sync::Arc<crate::cluster_admission::ClusterSandboxAdmission>>,
    sandbox: &Sandbox,
) -> Result<Option<LiveReservation>, ControllerError> {
    charge_implicit_activation(admission, sandbox).await
}

impl super::lifecycle_controller::LifecycleController {
    /// Resumes the resident VM in place. `in_flight` is set while the
    /// resume call to the node is out, so a caller that cuts this off can
    /// tell whether the VM may be resuming.
    async fn resume_resident(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        options: crate::controllers::substrate::ActivationOptions,
        in_flight: &std::sync::atomic::AtomicBool,
    ) -> Result<Option<pplx_space_substrate::AppliedSandboxResources>, ControllerError> {
        use pplx_space_sbx_mgr_client::proto::{SandboxLifecycleState, StateRequest};
        let id = sandbox.id;
        let mut client = self.reachable_runtime_client_or_unavailable(id).await?;
        let request = self
            .resume_request_with_current_policy(db, id, &mut client, options)
            .await?;
        let generation = sandbox.active_execution_generation;
        if request.expected_execution_generation != generation {
            return Err(ControllerError::service_unavailable(
                "resident generation changed",
            ));
        }
        in_flight.store(true, std::sync::atomic::Ordering::SeqCst);
        let resumed = client.resume_sandbox(request).await;
        in_flight.store(false, std::sync::atomic::Ordering::SeqCst);
        let error = match resumed {
            Ok(response) => {
                return Ok(pplx_space_substrate::AppliedSandboxResources::from_proto(
                    response.into_inner().effective_shape,
                ));
            }
            Err(error) if node_call_outcome_unknown(&error) => {
                return Err(node_call_failed(error));
            }
            Err(error) => error,
        };
        if error.code() == tonic::Code::FailedPrecondition {
            // A peer may have resumed this execution under the worker's wake lock.
            let query = StateRequest {
                sandbox_ids: vec![id.to_string()],
            };
            let state = client.sandbox_state(query).await?.into_inner();
            if matches!(state.sandboxes.as_slice(), [vm] if vm.sandbox_id == id.to_string()
                && vm.execution_generation == generation && vm.runtime_alive && !vm.state_degraded
                && vm.cleanup.is_none() && vm.lifecycle() == SandboxLifecycleState::Started)
            {
                // State proves a peer resumed the VM, not its applied limits.
                return Ok(None);
            }
        }
        Err(error.into())
    }

    async fn resume_request_with_current_policy(
        &self,
        db: &Db,
        id: SandboxId,
        client: &mut crate::controllers::substrate::RuntimeClient,
        activation: crate::controllers::substrate::ActivationOptions,
    ) -> Result<ResumeRequest, ControllerError> {
        client
            .require_activation_policy_support(activation.ready_timeout)
            .await?;
        let response = client
            .sandbox_state(pplx_space_sbx_mgr_client::proto::StateRequest {
                sandbox_ids: vec![id.to_string()],
            })
            .await?
            .into_inner();
        let generation = response
            .sandboxes
            .into_iter()
            .find(|row| row.sandbox_id == id.to_string())
            .ok_or_else(|| ControllerError::service_unavailable("resident execution is not known"))?
            .execution_generation;
        let policy = pplx_space_sandbox_store::auto_lifecycle_policy(db, id)
            .await
            .map_err(|error| {
                db_contention_error(
                    "failed to reload resume policy",
                    &sandbox_store_db_error(error),
                )
            })?
            .ok_or_else(|| ControllerError::not_found("sandbox"))?;
        Ok(ResumeRequest {
            sandbox_id: id.to_string(),
            blocking: activation.blocking,
            ready_timeout_secs: Some(activation.ready_timeout.as_secs() as u32),
            activation_auto_lifecycle: Some(policy.into()),
            expected_execution_generation: generation,
        })
    }

    /// Non-recovering runtime client for read / in-place paths that must never
    /// recreate a pod (stats, list-snapshots, pause, checkpoint). A missing
    /// runtime is a retryable 503, not a silent, uncharged pod recreation.
    pub(super) async fn reachable_runtime_client_or_unavailable(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<RuntimeClient, ControllerError> {
        self.substrate
            .reachable_runtime_client(sandbox_id)
            .await?
            .ok_or_else(|| {
                ControllerError::service_unavailable("sandbox runtime is not currently reachable")
            })
    }

    pub(super) async fn admit_cluster_activation(
        &self,
        class: crate::cluster_admission::ClusterActivationClass,
    ) -> Result<(), ControllerError> {
        let Some(admission) = self.cluster_admission.as_ref() else {
            return Ok(());
        };
        admission
            .admit_activation(class)
            .await
            .map_err(ControllerError::from)
    }

    /// [`Self::admit_cluster_activation`] for a cold create, the one activation
    /// that always builds a new pod kube-scheduler places, which the slot check
    /// also reads.
    pub(super) async fn admit_cluster_cold_create(&self) -> Result<(), ControllerError> {
        let Some(admission) = self.cluster_admission.as_ref() else {
            return Ok(());
        };
        admission
            .admit_cold_create()
            .await
            .map_err(ControllerError::from)
    }

    /// Admit an explicit action charged at entry: reserve its live slot
    /// first, so a client at its cap is refused before it spends a cluster
    /// token, then charge the cluster bucket. The reservation is `None` when
    /// the action isn't charged here or no cap applies; hold it until the
    /// action ends, and keep it if the action succeeds.
    async fn admit_action_cluster_activation(
        &self,
        action: SandboxAction,
        lifecycle: Option<SandboxLifecycle>,
        sandbox_id: SandboxId,
        attribution: &ActivationAttribution,
    ) -> Result<Option<LiveReservation>, ControllerError> {
        let Some(class) = action.activation_class(lifecycle) else {
            return Ok(None);
        };
        let live =
            reserve_live_cap(self.cluster_admission.as_ref(), sandbox_id, attribution).await?;
        self.admit_cluster_activation(class).await?;
        Ok(substrate_may_create(live))
    }

    /// Snapshot `sandbox_id`'s pending live-cap entries before a teardown's
    /// substrate call, for [`Self::forget_live_sandbox`] once it confirms.
    pub(super) async fn live_teardown(
        &self,
        sandbox_id: SandboxId,
    ) -> Option<crate::client_live_cap::LiveTeardown> {
        match self.cluster_admission.as_ref() {
            Some(admission) => {
                Some(Box::pin(admission.live_cap().teardown_snapshot(sandbox_id)).await)
            }
            None => None,
        }
    }

    /// Stop counting the entries `teardown` snapshotted once the sandbox's
    /// pods are deleted, so a client that tears sandboxes down doesn't stay
    /// counted for them until they lapse. An entry a later activation added
    /// isn't in the snapshot, so it keeps counting.
    pub(super) async fn forget_live_sandbox(
        &self,
        teardown: Option<crate::client_live_cap::LiveTeardown>,
    ) {
        if let (Some(admission), Some(teardown)) = (self.cluster_admission.as_ref(), teardown) {
            Box::pin(admission.live_cap().forget(teardown)).await;
        }
    }

    /// Deferred activation charge for lease-claiming wakes/restores. When
    /// the sandbox enters as `suspended` or `restoring`, admission is
    /// charged by the restore-lease claim-winner inside the substrate
    /// instead of at request entry: coalesced followers never spend a
    /// token, and a lease takeover always does.
    fn defers_to_restore_claim(lifecycle: Option<SandboxLifecycle>) -> bool {
        matches!(
            lifecycle,
            Some(SandboxLifecycle::Suspended) | Some(SandboxLifecycle::Restoring)
        )
    }

    /// The substrate charge for an explicit lifecycle action on a sandbox
    /// observed in `lifecycle`:
    ///
    /// - entering `suspended` or `restoring`, the restore-lease winner
    ///   charges it ([`Self::defers_to_restore_claim`]);
    /// - otherwise, an action [`Self::action_after`] charged at entry is paid;
    /// - a wake whose supersede of a captured suspend is pending
    ///   ([`pplx_space_sandbox_store::lifecycle_lease::supersede_is_pending`])
    ///   enforces it too: it restores the capture to a new pod, and the
    ///   substrate charges it before the supersede opens;
    /// - an action on a live lifecycle isn't charged, and can create a pod
    ///   only if the running one is gone.
    fn action_charge(
        &self,
        (sandbox_id, action): (SandboxId, SandboxAction),
        lifecycle: Option<SandboxLifecycle>,
        attribution: &ActivationAttribution,
    ) -> RecoveryCharge {
        let supersedes = matches!(action, SandboxAction::Wake | SandboxAction::ImplicitWake(_))
            && lifecycle == Some(SandboxLifecycle::Suspending)
            && pplx_space_sandbox_store::lifecycle_lease::supersede_is_pending(sandbox_id);
        if Self::defers_to_restore_claim(lifecycle) || supersedes {
            RecoveryCharge::enforce(
                self.cluster_admission.as_ref(),
                CapPolicy::ReserveAtClaim,
                attribution.clone(),
            )
        } else if action.activation_class(lifecycle).is_some() {
            RecoveryCharge::paid(
                self.cluster_admission.as_ref(),
                CapPolicy::Reserved,
                attribution.clone(),
            )
        } else {
            RecoveryCharge::exempt(
                self.cluster_admission.as_ref(),
                CapPolicy::Check,
                attribution.clone(),
            )
        }
    }
}

async fn run_stop_or_kill(
    client: &mut RuntimeClient,
    action: SandboxAction,
    sandbox_id: SandboxId,
) -> Result<(), ControllerError> {
    let id_str = sandbox_id.to_string();
    match action {
        SandboxAction::Stop => {
            client
                .stop_sandbox(StopRequest {
                    sandbox_id: id_str,
                    template_filter: None,
                    blocking: true,
                    immediate_kill: false,
                })
                .await
                .map_err(ControllerError::from)?;
            Ok(())
        }
        SandboxAction::Kill => {
            client
                .kill_sandbox(KillRequest {
                    sandbox_id: id_str,
                    signal: 9,
                    blocking: true,
                })
                .await
                .map_err(ControllerError::from)?;
            Ok(())
        }
        _ => unreachable!("run_stop_or_kill caller guards Stop | Kill"),
    }
}

impl super::lifecycle_controller::LifecycleController {
    async fn delete_observed_sandbox(&self, db: &Db, id: SandboxId) -> Result<(), ControllerError> {
        let observed = pplx_space_sandbox_teardown::direct::observed_reads::observed_states(
            db,
            &[id],
            ReconcileFacet::NetworkPolicy.as_str(),
        )
        .await
        .map_err(|err| db_contention_error("query sandbox observed state", &err))?;
        let observed = observed
            .iter()
            .rfind(|row| row.sandbox_id == id)
            .ok_or_else(|| ControllerError::not_found("Sandbox not found"))?;

        let target = NodeApiTarget {
            // Missing or unparseable defaults to `Space`. Harmless: neither
            // substrate's delete path reads it, only `role` and the address
            // fields below.
            managed_by: observed
                .node_managed_by
                .as_deref()
                .and_then(|value| NodeManagedBy::parse(value).ok())
                .unwrap_or(NodeManagedBy::Space),
            role: observed
                .node_role
                .as_deref()
                .and_then(|value| NodeRole::parse(value).ok())
                .unwrap_or(NodeRole::Worker),
            direct_endpoint: observed.node_api_endpoint.as_deref(),
            substrate_node_id: observed
                .substrate_node_id
                .as_deref()
                .or(observed.node_name.as_deref()),
        };

        self.substrate
            .delete_observed_execution(id, &target)
            .await
            .map_err(ControllerError::from)?;

        tracing::info!(
            sandbox_id = %id,
            pool_template = observed.pool_template.as_deref().unwrap_or(""),
            node_id = ?observed.node_id,
            "deleted observed-only sandbox"
        );
        Ok(())
    }

    pub async fn delete(
        &self,
        db: &Db,
        id: SandboxId,
        sandbox: Option<&Sandbox>,
    ) -> Result<(), ControllerError> {
        // Snapshotted before the teardown, so only entries that predate it
        // are forgotten.
        let teardown = self.live_teardown(id).await;
        if sandbox.is_none() {
            let deleted = self.delete_observed_sandbox(db, id).await;
            if deleted.is_ok() {
                self.forget_live_sandbox(teardown).await;
            }
            return deleted;
        }

        let deleted = self.substrate.delete_execution(id).await;
        // Only a confirmed teardown, or a node that had no such sandbox,
        // uncounts it: after a failed one its pod may still exist, so its
        // pending member stays to lapse.
        if matches!(deleted, Ok(()) | Err(SubstrateError::NotFound { .. })) {
            self.forget_live_sandbox(teardown).await;
        }
        if let Err(err) = deleted {
            if cluster_delete_must_defer_control_plane(&err) {
                return Err(ControllerError::from(err));
            }
            tracing::warn!(
                sandbox_id = %id,
                reason = cluster_delete_miss_reason(&err),
                error = %err,
                "cluster delete removing sandbox DB row without confirmed node-local teardown; \
                 node may retain an orphaned local sandbox row + snapshot (no cluster row)"
            );
        }
        Ok(())
    }

    pub async fn delete_control_plane(
        &self,
        db: &Db,
        id: SandboxId,
        sandbox: Option<&Sandbox>,
    ) -> Result<(), ControllerError> {
        self.delete_control_plane_with_guard(db, id, sandbox, None)
            .await
    }

    pub(crate) async fn delete_control_plane_with_guard(
        &self,
        db: &Db,
        id: SandboxId,
        sandbox: Option<&Sandbox>,
        idle_guard: Option<IdleDeleteGuard>,
    ) -> Result<(), ControllerError> {
        let event_sandbox_id = id;
        let delete_started = std::time::Instant::now();
        SandboxEvent::new(
            event_sandbox_id,
            SandboxEventType::DeleteRequested,
            SandboxEventSource::Api,
        )
        .emit_with(
            SandboxEventDetails::default()
                .action("delete")
                .reason("api_delete")
                .trigger(SandboxEventTrigger::User),
        );

        // Publish delete intent while holding the same lifecycle lock as fork
        // admission. New forks are denied from this commit through runtime
        // teardown, closing the precheck/remote-delete race. The fork and
        // suspend-upload checks run in the same transaction, before the mark
        // that opens the delete, so neither refuses a delete after it opened.
        let phase_started = std::time::Instant::now();
        tracing::info!(sandbox_id = %id, phase = "persist_delete_intent", result = "started", "sandbox delete phase started");
        let guarded = idle_guard.is_some();
        let delete_intent = begin_delete_against_active_fork(db, id, idle_guard).await;
        tracing::info!(sandbox_id = %id, phase = "persist_delete_intent", result = if delete_intent.is_ok() { "completed" } else { "failed" }, elapsed_ms = phase_started.elapsed().as_millis(), "sandbox delete phase completed");
        let previous_lifecycle = match delete_intent {
            Ok(previous_lifecycle) => previous_lifecycle,
            Err(error) => {
                if error.snapshot_upload_in_flight_details().is_some() {
                    if !guarded {
                        Box::pin(self.promote_pending_suspends(db, id)).await;
                    }
                } else if error.status() != StatusCode::CONFLICT
                    && error.status() != StatusCode::PRECONDITION_FAILED
                {
                    SandboxEvent::new(
                        event_sandbox_id,
                        SandboxEventType::DeleteFailed,
                        SandboxEventSource::Api,
                    )
                    .emit_with(
                        SandboxEventDetails::default()
                            .action("delete")
                            .reason("persist_delete_intent_failed")
                            .error(error.to_string())
                            .trigger(SandboxEventTrigger::User),
                    );
                }
                return Err(error);
            }
        };
        if guarded && previous_lifecycle.is_none() {
            return Ok(());
        }
        self.complete_marked_delete(db, id, sandbox, guarded)
            .await?;
        tracing::info!(sandbox_id = %id, phase = "delete_control_plane", result = "completed", elapsed_ms = delete_started.elapsed().as_millis(), "sandbox delete reached authoritative finality");
        Ok(())
    }

    /// Tears down a sandbox whose `deleting` mark has committed, then deletes
    /// its row. A failure leaves the row `deleting` and the delete's
    /// operation open: nothing reverts the mark, and the golden reconciler
    /// retries the teardown once the operation's deadline passes
    /// ([`Self::retry_marked_delete`]).
    async fn complete_marked_delete(
        &self,
        db: &Db,
        id: SandboxId,
        sandbox: Option<&Sandbox>,
        guarded: bool,
    ) -> Result<(), ControllerError> {
        let event_sandbox_id = id;
        let phase_started = std::time::Instant::now();
        tracing::info!(sandbox_id = %id, phase = "substrate_teardown", result = "started", "sandbox delete phase started");
        let delete_result = self.delete(db, id, sandbox).await;
        tracing::info!(sandbox_id = %id, phase = "substrate_teardown", result = if delete_result.is_ok() { "completed" } else { "failed" }, elapsed_ms = phase_started.elapsed().as_millis(), "sandbox delete phase completed");
        if let Err(err) = delete_result {
            SandboxEvent::new(
                event_sandbox_id,
                SandboxEventType::DeleteFailed,
                SandboxEventSource::Api,
            )
            .emit_with(
                SandboxEventDetails::default()
                    .action("delete")
                    .reason("delete_execution_failed")
                    .error(err.to_string())
                    .trigger(SandboxEventTrigger::User),
            );
            return Err(err);
        }
        let phase_started = std::time::Instant::now();
        tracing::info!(sandbox_id = %id, phase = "database_finalization", result = "started", "sandbox delete phase started");
        let finalization = finalize_sandbox_db_delete_user_initiated_resilient(db, id).await;
        tracing::info!(sandbox_id = %id, phase = "database_finalization", result = if finalization.is_ok() { "completed" } else { "failed" }, elapsed_ms = phase_started.elapsed().as_millis(), "sandbox delete phase completed");
        if let Err(err) = finalization {
            return Err(match err {
                // A `BeginArtifactBackup` that predates the mark finished
                // after the check before it. The runtime is gone and the row
                // stays `deleting`; the reconciler's retry finalizes it once
                // the upload does.
                FinalizeSandboxDbDeleteError::InFlightSuspendUpload { idle_for } => {
                    if !guarded {
                        Box::pin(self.promote_pending_suspends(db, id)).await;
                    }
                    tracing::info!(
                        sandbox_id = %id,
                        "sandbox DELETE finalization waits: \
                         suspend-snapshot upload landed mid-delete"
                    );
                    in_flight_suspend_upload_conflict(
                        crate::controllers::SnapshotUploadCheck::Locked,
                        idle_for,
                    )
                }
                FinalizeSandboxDbDeleteError::ForkInProgress => fork_in_progress_conflict(),
                FinalizeSandboxDbDeleteError::Db(err) => {
                    SandboxEvent::new(
                        event_sandbox_id,
                        SandboxEventType::DeleteFailed,
                        SandboxEventSource::Api,
                    )
                    .emit_with(
                        SandboxEventDetails::default()
                            .action("delete")
                            .reason("db_delete_failed")
                            .error(err.to_string())
                            .logged_by_caller()
                            .trigger(SandboxEventTrigger::User),
                    );
                    tracing::error!(
                        sandbox_id = %id,
                        error = %err,
                        "failed to finalize sandbox DB delete"
                    );
                    // Exhausting the retry budget does not make contention
                    // permanent — it means the peer held the row longer than
                    // four bounded attempts, and a later retry can still win.
                    // Classifying only the individual statements left this
                    // exit reporting the whole delete as a 500, so a caller
                    // that hit sustained contention was told to stop trying.
                    db_contention_error("failed to delete sandbox record", &err)
                }
            });
        }
        SandboxEvent::new(
            event_sandbox_id,
            SandboxEventType::DeleteCompleted,
            SandboxEventSource::Api,
        )
        .emit_with(
            SandboxEventDetails::default()
                .action("delete")
                .reason("api_delete")
                .trigger(SandboxEventTrigger::User),
        );
        Ok(())
    }

    /// The golden reconciler's retry of a delete whose teardown or
    /// finalization failed after its mark: it runs fenced at the
    /// reconciler's epoch, and only on a row still `deleting`. `Ok` when the
    /// row is gone (this retry or another actor deleted it).
    pub(crate) async fn retry_marked_delete(
        &self,
        db: &Db,
        id: SandboxId,
    ) -> Result<(), ControllerError> {
        let sandbox = pplx_space_substrate::fetch_sandbox(db, id)
            .await
            .map_err(|err| db_contention_error("failed to fetch sandbox", &err))?;
        let Some(sandbox) = sandbox else {
            return Ok(());
        };
        if sandbox.lifecycle.trim() != SandboxLifecycle::Deleting.as_str() {
            return Err(ControllerError::conflict(format!(
                "sandbox {id} is {}, not deleting",
                sandbox.lifecycle
            )));
        }
        self.complete_marked_delete(db, id, Some(&sandbox), false)
            .await
    }

    /// Discards a create that failed or expired: the rollback its graph
    /// names, which deletes the row and tears down the pod (Absent). It runs
    /// fenced at the create's epoch, in the API's create scope or at the
    /// reconciler's takeover: one write marks the row `deleting` under the
    /// create's operation, then delete's teardown and finalization run once.
    /// The row is deleted only after a confirmed teardown (or a node that had
    /// no such sandbox), or when it names no node and no execution, which a
    /// failed substrate create leaves only once it cleaned up after itself
    /// ([`DiscardView::names_no_execution`](sandbox_store::create::DiscardView)).
    /// That reading needs a substrate call that returned, so only the
    /// create's own request reads it ([`CreateDiscard`]): a takeover's create
    /// may have died inside the call, before the substrate recorded a node
    /// it reached, so it always tears down and quarantines when it can't.
    /// After a failed substrate call, a row that still names a node or an
    /// execution isn't torn down here at all: the substrate's own cleanup
    /// chose to leave it (Kubernetes keeps an execution whose Kueue delete
    /// it couldn't confirm), so the create stays open and the reconciler's
    /// takeover discards it after the deadline, as main leaves such a row
    /// to its reconcilers.
    /// Any other failure leaves the row `deleting` and the
    /// operation open, so the reconciler quarantines it at its deadline: a
    /// pod may still be on a node. `Ok` when the row is gone, including a row
    /// an earlier discard already deleted, which this one leaves alone.
    ///
    /// The teardown isn't fenced by the row's incarnation: once the row is
    /// gone, a retry may insert the same ID and start a new pod. So the
    /// create's own request runs its discard only before the create's
    /// deadline and drops it there, before the reconciler can take the
    /// create over and delete the row; the reconciler bounds its own.
    pub(crate) async fn discard_create(
        &self,
        db: &Db,
        id: SandboxId,
        caller: CreateDiscard,
    ) -> Result<(), ControllerError> {
        let substrate_returned = caller != CreateDiscard::Takeover;
        let mut tx = db
            .begin()
            .await
            .map_err(|error| db_contention_error("failed to begin create discard", &error))?;
        let Some(view) = sandbox_store::create::discard_view(&mut tx, id)
            .await
            .map_err(|error| db_contention_error("failed to read failed create's row", &error))?
        else {
            return Ok(());
        };
        // The request's own discard owns the row only until the deadline.
        let own_window = match view.seconds_to_deadline {
            Some(left) if substrate_returned => {
                if left <= 0.0 {
                    return Err(ControllerError::service_unavailable(
                        "sandbox create passed its deadline; the reconciler discards it",
                    ));
                }
                Some(std::time::Duration::from_secs_f64(left))
            }
            _ => None,
        };
        let nothing_to_tear_down = substrate_returned && view.names_no_execution;
        if caller == CreateDiscard::FailedSubstrateCall && !nothing_to_tear_down {
            return Err(ControllerError::service_unavailable(
                "the failed sandbox create left work on a node; the reconciler discards it \
                 after the create's deadline",
            ));
        }
        mark_deleting(&mut tx, id).await.map_err(|error| {
            db_contention_error("failed to mark failed create deleting", &error)
        })?;
        tx.commit()
            .await
            .map_err(|error| db_contention_error("failed to commit create discard mark", &error))?;
        let discard = async {
            let teardown = self.live_teardown(id).await;
            if nothing_to_tear_down {
                self.forget_live_sandbox(teardown).await;
            } else {
                match self.substrate.delete_execution(id).await {
                    Ok(()) | Err(SubstrateError::NotFound { .. }) => {
                        self.forget_live_sandbox(teardown).await;
                    }
                    Err(err) => return Err(ControllerError::from(err)),
                }
            }
            finalize_sandbox_db_delete_user_initiated_resilient(db, id)
                .await
                .map_err(|err| match err {
                    FinalizeSandboxDbDeleteError::Db(err) => {
                        db_contention_error("failed to delete discarded create", &err)
                    }
                    other => ControllerError::internal(format!(
                        "failed to delete discarded create: {other}"
                    )),
                })
        };
        match own_window {
            Some(window) => tokio::time::timeout(window, discard).await.map_err(|_| {
                ControllerError::service_unavailable(
                    "sandbox create's discard reached the create's deadline; the reconciler \
                     discards it",
                )
            })?,
            None => discard.await,
        }
    }

    /// Run a lifecycle action. `spent` is how much of its blocking budget the
    /// caller already used (a wake that waited on the lifecycle gate), which
    /// a wake's substrate timeout leaves out; other callers pass zero.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn action_after(
        &self,
        db: &Db,
        id: SandboxId,
        sandbox: Option<&Sandbox>,
        metric_identity: SandboxApiMetricIdentity,
        action: SandboxAction,
        (activation, activating_client): (Option<SandboxActivationRequest>, ActivationClient),
        spent: std::time::Duration,
    ) -> Result<serde_json::Value, ControllerError> {
        let Some(sandbox) = sandbox else {
            admit_user_lifecycle(id, UserLifecycleRequest::Action(action));
            return self
                .untracked_action(id, metric_identity, action, activation, activating_client)
                .await;
        };
        let options = (activation, activating_client);
        let action =
            self.tracked_action(db, sandbox, metric_identity, action, options, None, spent);
        Box::pin(action).await
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn tracked_action(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        action: SandboxAction,
        (activation, activating_client): (Option<SandboxActivationRequest>, ActivationClient),
        connect_start: Option<std::time::Instant>,
        spent: std::time::Duration,
    ) -> Result<serde_json::Value, ControllerError> {
        let id = sandbox.id;
        admit_user_lifecycle(id, UserLifecycleRequest::Action(action));
        // Resolved once, from the row this action loaded, so the charge and
        // the pod label agree even if pod tracking moves the record meanwhile.
        let attribution = ActivationAttribution::resolve(
            activating_client,
            sandbox.activating_client_id.as_ref(),
        );
        // Classify at entry; callers that join another activation clear this.
        let entry_lifecycle = sandbox.lifecycle.parse::<SandboxLifecycle>().ok();
        let mut requested_kind = action.requested_size_kind(entry_lifecycle);
        // The body's early returns leave this block, so the sample below sees
        // every outcome.
        let result: Result<serde_json::Value, ControllerError> = Box::pin(async {
            let typed_id = id;
            let reconnect_started_at = std::time::Instant::now();
            // A connect's resume reads the drain within its budget: the read
            // commits nothing, so cutting it off leaves nothing behind.
            if action.affects_lifecycle()
                && let Err(err) = within_connect_budget(
                    connect_start.filter(|_| matches!(action, SandboxAction::Resume)),
                    ensure_resolved_node_not_draining(db, id, action),
                )
                .await
            {
                if matches!(action, SandboxAction::Wake | SandboxAction::ImplicitWake(_)) {
                    record_reconnect_attempt(
                        metric_identity,
                        sandbox.lifecycle.as_str(),
                        ReconnectOutcome::Rejected,
                        ReconnectTerminalPhase::Api,
                        ReconnectReason::DrainBlocked,
                        reconnect_started_at,
                    );
                }
                return Err(err);
            }

            // A pause or a checkpoint answers to its node's drain before its
            // open and its `*_requested` event, as a stop does below.
            if action.pause_or_checkpoint() {
                ensure_resolved_node_not_draining(db, id, action).await?;
            }
            // A stop or kill answers to the node's v2 drain here, before its
            // `*_requested` event, so a refused stop leaves none on each retry
            // of its operation. The drain state the same read returns picks the
            // Stop arm's runtime client below, so a stop reads the gate once,
            // as it did.
            let stop_drain_state = if matches!(action, SandboxAction::Stop | SandboxAction::Kill) {
                Some(ensure_stop_admitted_by_v2_drain(db, id, action).await?)
            } else {
                None
            };

            // Validate activation options before admission and the requested event:
            // a malformed request (e.g. `ready_timeout_secs=0`) must be rejected
            // without spending a token or leaving an orphaned `*_requested` event.
            // Only Start/Restore/Resume carry these; for other actions `activation`
            // is `None`, so this resolves to defaults and never errors.
            let activation_options = resolve_activation_options(activation.as_ref(), true)?;

            // Stop, kill, pause and resume hold their operation before the
            // node call, which they can't take back: an operation racing one
            // is refused as busy instead of opening between the call and the
            // result, which would leave the VM stopped, paused or running
            // under the other operation, and the result is the closing write
            // at the epoch it opened. The open is a commit of its own, after
            // the request's own checks and before the `*_requested` event, so
            // one refused as busy leaves none. Outside an operation's scope
            // it opens nothing.
            if opens_before_node_call(action) {
                open_before_node_call(db, id, action, entry_lifecycle, connect_start).await?;
            }

            // Gate cluster activation admission BEFORE emitting the `*_requested`
            // event. A rejected or backpressured activation must not leave an
            // orphaned requested event with no terminal outcome: the async
            // operation dispatcher re-drives the action on every requeue, so an
            // early requested-without-terminal would repeat indefinitely. Admission
            // is a rate-limit decision on the lifecycle observed at request entry,
            // not a consistency guard for races with other lifecycle writers. For
            // Wake the terminal-lifecycle check runs first — a Wake the guard
            // rejects must not spend a shared token or draw a 429 either.
            let live = match action {
                SandboxAction::Start | SandboxAction::Restore => {
                    let lifecycle = sandbox.lifecycle.parse::<SandboxLifecycle>().ok();
                    // Restore-shaped starts defer admission to the restore-lease
                    // claim-winner too. Direct has no lease and spends the same
                    // policy at its substrate entry.
                    if Self::defers_to_restore_claim(lifecycle) {
                        None
                    } else {
                        self.admit_action_cluster_activation(
                            action,
                            lifecycle,
                            typed_id,
                            &attribution,
                        )
                        .await?
                    }
                }
                SandboxAction::Wake | SandboxAction::ImplicitWake(_) => {
                    if !wake_lifecycle_allows_started_update(sandbox.lifecycle.as_str()) {
                        record_reconnect_attempt(
                            metric_identity,
                            sandbox.lifecycle.as_str(),
                            ReconnectOutcome::Rejected,
                            ReconnectTerminalPhase::Api,
                            ReconnectReason::TerminalLifecycle,
                            reconnect_started_at,
                        );
                        return Err(ControllerError::conflict(format!(
                            "sandbox cannot be woken while lifecycle is {}",
                            sandbox.lifecycle
                        )));
                    }
                    let lifecycle =
                        sandbox
                            .lifecycle
                            .parse::<SandboxLifecycle>()
                            .map_err(|error| {
                                ControllerError::internal(format!(
                                    "sandbox has invalid lifecycle: {error}"
                                ))
                            })?;
                    // A restore-eligible wake (suspended/restoring) defers the
                    // activation charge to the substrate RecoveryCharge path, whose
                    // rejections surface as SubstrateError and are recorded there;
                    // only the up-front admission charge is handled here. A
                    // cluster-activation 429/backpressure here is the
                    // control-plane-saturation signature the retry-storm alert
                    // exists to catch, so record it on the reconnect series (the
                    // classifier records a cluster-activation 429 as
                    // exhausted/wait_budget and a live-cap refusal as
                    // rejected/rate_limited) before returning — otherwise a storm
                    // throttled by the cluster limiter is invisible to the monitor.
                    if Self::defers_to_restore_claim(Some(lifecycle)) {
                        None
                    } else {
                        match self
                            .admit_action_cluster_activation(
                                action,
                                Some(lifecycle),
                                typed_id,
                                &attribution,
                            )
                            .await
                        {
                            Ok(live) => live,
                            Err(err) => {
                                let (outcome, terminal_phase, reason) =
                                    reconnect_admission_refusal_outcome(&err);
                                record_reconnect_attempt(
                                    metric_identity,
                                    sandbox.lifecycle.as_str(),
                                    outcome,
                                    terminal_phase,
                                    reason,
                                    reconnect_started_at,
                                );
                                return Err(err);
                            }
                        }
                    }
                }
                _ => None,
            };
            // The substrate charge carries it, so a wake that goes on after
            // this request ends (a detached restore leader) takes it over.
            let live = LiveHandoff::new(live);

            let id_str = id.to_string();
            let body =
                serde_json::json!({"ok": true, "action": action.as_str(), "sandbox_id": id_str});
            emit_api_sandbox_event(
                typed_id,
                action.requested_event(),
                action,
                SandboxEventDetails::default()
                    .lifecycle_state(sandbox.lifecycle.as_str())
                    .placement(sandbox.placement.as_str()),
            );
            // A suspend snapshots the entries it may forget before its
            // substrate call, so a wake that reserves once it commits keeps
            // counting.
            let mut suspend_teardown = None;
            let mut effective_shape = None;
            let result: Result<
                (Option<SandboxLifecycleStatus>, serde_json::Value),
                ControllerError,
            > = match action {
                SandboxAction::Start => {
                    let activation = activation_options;
                    let execution = match self
                        .substrate
                        .start_execution(
                            metric_identity,
                            typed_id,
                            activation,
                            self.action_charge(
                                (typed_id, action),
                                sandbox.lifecycle.parse::<SandboxLifecycle>().ok(),
                                &attribution,
                            )
                            .with_live(&live),
                        )
                        .await
                    {
                        Ok(execution) => execution,
                        Err(err) => {
                            crate::metrics::sandbox::api::lifecycle_error(
                                id,
                                metric_identity,
                                "substrate",
                            );
                            emit_api_sandbox_event(
                                typed_id,
                                action.failed_event(),
                                action,
                                SandboxEventDetails::default()
                                    .reason("substrate")
                                    .error(err.to_string()),
                            );
                            return Err(ControllerError::from(err));
                        }
                    };
                    if !execution.completion.should_finalize_lifecycle() {
                        // Joined an activation that's already finishing: its
                        // pod exists, so this member lapses as on success.
                        live.keep();
                        requested_kind = None;
                        return Ok(body);
                    }
                    settle_best_effort(db, id, Settle::StartedOnNode).await?;
                    self.substrate
                        .complete_activation_lease(typed_id, execution.lease_completion)
                        .await;
                    effective_shape = execution.effective_shape;
                    Ok((Some(SandboxLifecycleStatus::Started), body))
                }
                SandboxAction::Wake | SandboxAction::ImplicitWake(_) => {
                    let reconnect_initial_lifecycle = sandbox.lifecycle.as_str();
                    // Cancellation shield: once the wake is dispatched, the
                    // node finishes the restore whether or not the caller
                    // stays connected — but the `restoring -> started` CAS
                    // below lives in this request future and dies with it.
                    // Charge the fence and admission to the same request, keeping
                    // the response margin for the access idle deadline update.
                    let remaining = DEFAULT_BLOCKING_WAIT_TIMEOUT
                        .saturating_sub(
                            connect_start
                                .map_or(std::time::Duration::ZERO, |start| start.elapsed()),
                        )
                        .saturating_sub(spent);
                    if remaining.is_zero() {
                        return Err(ControllerError::service_unavailable(
                            "connect deadline elapsed",
                        ));
                    }
                    // Armed here, defused on every explicit exit; a Drop
                    // while armed is a cancelled request, and the guard
                    // spawns a bounded redrive that hydrates the execution
                    // and runs a routability-fenced completion CAS.
                    let mut completion_guard = wake_completion::WakeCompletionGuard::unarmed(
                        id,
                        crate::metrics::sandbox::api::WakeCompletionAction::Wake,
                    );
                    if sandbox
                        .lifecycle
                        .parse::<SandboxLifecycle>()
                        .is_ok_and(|lc| {
                            wake_completion::shield_applies(self.substrate.capabilities(), lc, id)
                        })
                    {
                        completion_guard.arm(wake_completion::wake_completion_redrive(
                            db.clone(),
                            self.substrate.clone(),
                            id,
                            crate::metrics::sandbox::api::WakeCompletionAction::Wake,
                            wake_completion::redrive_budget(),
                        ));
                    }
                    let execution = match self
                        .substrate
                        .wake_execution(
                            metric_identity,
                            sandbox,
                            remaining,
                            action.wake_activity(),
                            self.action_charge(
                                (typed_id, action),
                                sandbox.lifecycle.parse::<SandboxLifecycle>().ok(),
                                &attribution,
                            )
                            .with_live(&live),
                        )
                        .await
                    {
                        Ok(execution) => execution,
                        Err(err) => {
                            // The handler survived to observe the error — the
                            // shield is for cancellation only; error paths keep
                            // their existing retry semantics.
                            completion_guard.defuse();
                            record_reconnect_substrate_error(
                                metric_identity,
                                reconnect_initial_lifecycle,
                                &err,
                                reconnect_started_at,
                            );
                            crate::metrics::sandbox::api::lifecycle_error(
                                id,
                                metric_identity,
                                "substrate",
                            );
                            emit_api_sandbox_event(
                                typed_id,
                                action.failed_event(),
                                action,
                                SandboxEventDetails::default()
                                    .reason("substrate")
                                    .error(err.to_string()),
                            );
                            if matches!(err, SubstrateError::SuspendInFlight { .. }) {
                                Box::pin(self.settle_finalizing_suspend(db, id)).await;
                            }
                            if matches!(err, SubstrateError::SuspendInFlight { .. }) {
                                // A connect in the request retries it on its
                                // own budget. Every other caller keeps the
                                // substrate's answer, typed by its cause, so
                                // a waiter on the operation that retries it
                                // (an ECW connect on the shared executor)
                                // waits the finalization out, as that connect
                                // does, rather than answering at once.
                                return Err(if connect_start.is_some() {
                                    suspend_finalizing()
                                } else {
                                    ControllerError::from(err).with_retry_after_cause(
                                        ControllerRetryAfterCause::SuspendFinalizing,
                                    )
                                });
                            }
                            return Err(ControllerError::from(err));
                        }
                    };
                    if !execution.completion.should_finalize_lifecycle() {
                        // As for Start: a joined activation's pod exists.
                        live.keep();
                        completion_guard.defuse();
                        requested_kind = None;
                        record_reconnect_attempt(
                            metric_identity,
                            reconnect_initial_lifecycle,
                            ReconnectOutcome::WakeSubmitted,
                            ReconnectTerminalPhase::Ready,
                            ReconnectReason::Ok,
                            reconnect_started_at,
                        );
                        return Ok(body);
                    }
                    // Same race as the explicit `Restore` arm below: a wake
                    // on a `suspended` sandbox goes through
                    // `prepare_wake_sandbox → begin_restore_lifecycle`, which
                    // flips the row to `restoring`. If the transient-lifecycle
                    // sweeper runs during a slow substrate wake and flips the
                    // row to `failed` (and tears down the rebuilt pod), the
                    // unconditional write this used to perform would resurrect
                    // the row as `started` with no backing execution. CAS-guard
                    // on teardown/terminal lifecycles — states the wake
                    // completion must never overwrite if a stop, delete, or
                    // newer suspend wins while substrate work is in flight.
                    let published_suspend_fence =
                        PublishedSuspendFence::for_capabilities(self.substrate.capabilities());
                    let mut cas_result =
                        complete_wake_lifecycle(db, id, published_suspend_fence).await;
                    // Fenced at an open whose transaction rolled back: open
                    // again and complete at the epoch that lands.
                    if matches!(cas_result, Ok(WakeLifecycleCompletion::Lost)) {
                        match lifecycle_lease::reopen_after_rollback(db, id).await {
                            Ok(true) => {
                                cas_result =
                                    complete_wake_lifecycle(db, id, published_suspend_fence).await;
                            }
                            Ok(false) => {}
                            Err(err) if lifecycle_lease::is_fence_refusal(&err) => {}
                            Err(err) => cas_result = Err(err),
                        }
                    }
                    // Explicit exit either way from here (Ok, cas-lost, or DB
                    // error surfaced to the caller): the handler is alive to
                    // decide, so cancellation recovery must not fire.
                    completion_guard.defuse();
                    let completion = cas_result.map_err(|err| {
                        db_contention_error("post-wake lifecycle update failed", &err)
                    })?;
                    if completion == WakeLifecycleCompletion::SupersededBySuspend {
                        record_reconnect_attempt(
                            metric_identity,
                            reconnect_initial_lifecycle,
                            ReconnectOutcome::WakeInProgress,
                            ReconnectTerminalPhase::Restore,
                            ReconnectReason::RestoreInFlight,
                            reconnect_started_at,
                        );
                        return Ok(body);
                    }
                    if completion == WakeLifecycleCompletion::Lost {
                        record_reconnect_attempt(
                            metric_identity,
                            reconnect_initial_lifecycle,
                            ReconnectOutcome::WakeFailed,
                            ReconnectTerminalPhase::Api,
                            ReconnectReason::PostWakeCasLost,
                            reconnect_started_at,
                        );
                        crate::metrics::sandbox::api::lifecycle_error(
                            id,
                            metric_identity,
                            "post_wake_cas_lost",
                        );
                        emit_api_sandbox_event(
                            typed_id,
                            Some(SandboxEventType::LifecycleTransitionCasLost),
                            action,
                            SandboxEventDetails::default()
                                .reason("post_wake_cas_lost")
                                .target_state("started")
                                .rows_affected("0"),
                        );
                        return Err(ControllerError::internal(
                            "sandbox wake lost the lifecycle CAS — the transient-lifecycle \
                                 sweeper or another supervisor flipped the row to a terminal \
                                 state (likely 'failed') while the substrate wake was in flight. \
                                 The substrate work this request started has been undone by the \
                                 sweeper's cleanup; the sandbox needs to be recreated rather than \
                                 retried, since wake_execution rejects terminal-lifecycle rows",
                        ));
                    }
                    record_reconnect_attempt(
                        metric_identity,
                        reconnect_initial_lifecycle,
                        ReconnectOutcome::WakeSubmitted,
                        ReconnectTerminalPhase::Ready,
                        ReconnectReason::Ok,
                        reconnect_started_at,
                    );
                    record_dormant_activation_if_needed(sandbox, metric_identity, action);
                    // Run port-exposure reconciliation here (was the
                    // post-result block's job for `Some(Started)`) and
                    // return `(None, body)` so the post-result block doesn't
                    // re-issue an `UPDATE sandboxes SET lifecycle =
                    // 'started'` on the row we just CAS'd.
                    self.reconcile_open_sandbox_port_exposures_best_effort(db, id)
                        .await;
                    let details = started_event_details(execution.effective_shape);
                    emit_api_sandbox_event(typed_id, action.completed_event(), action, details);
                    Ok((None, body))
                }
                SandboxAction::Restore => {
                    let activation = activation_options;
                    // Same cancellation shield as the Wake arm: the
                    // completion CAS below dies with a dropped request
                    // future while the node finishes the restore anyway.
                    let mut completion_guard = wake_completion::WakeCompletionGuard::unarmed(
                        id,
                        crate::metrics::sandbox::api::WakeCompletionAction::Restore,
                    );
                    if sandbox
                        .lifecycle
                        .parse::<SandboxLifecycle>()
                        .is_ok_and(|lc| {
                            wake_completion::shield_applies(self.substrate.capabilities(), lc, id)
                        })
                    {
                        completion_guard.arm(wake_completion::wake_completion_redrive(
                            db.clone(),
                            self.substrate.clone(),
                            id,
                            crate::metrics::sandbox::api::WakeCompletionAction::Restore,
                            wake_completion::redrive_budget(),
                        ));
                    }
                    let restore_outcome = match self
                        .substrate
                        .restore_execution(
                            metric_identity,
                            typed_id,
                            activation,
                            self.action_charge(
                                (typed_id, action),
                                sandbox.lifecycle.parse::<SandboxLifecycle>().ok(),
                                &attribution,
                            )
                            .with_live(&live),
                        )
                        .await
                    {
                        Ok(outcome) => outcome,
                        Err(err) => {
                            completion_guard.defuse();
                            crate::metrics::sandbox::api::lifecycle_error(
                                id,
                                metric_identity,
                                "substrate",
                            );
                            emit_api_sandbox_event(
                                typed_id,
                                action.failed_event(),
                                action,
                                SandboxEventDetails::default()
                                    .reason("substrate")
                                    .error(err.to_string()),
                            );
                            return Err(ControllerError::from(err));
                        }
                    };
                    if !restore_outcome.completion.should_finalize_lifecycle() {
                        completion_guard.defuse();
                        requested_kind = None;
                        return Ok(body);
                    }
                    // Refuse to overwrite a terminal, teardown, or newer
                    // suspend lifecycle.
                    // We can't guard on `lifecycle = 'restoring'` alone
                    // because the two substrates reach this CAS from different
                    // lifecycles: the Kubernetes substrate's
                    // `begin_restore_lifecycle` flips
                    // `suspended -> restoring` before the substrate call, so
                    // the row sits in `restoring` during the slow part; the
                    // direct substrate's `restore_execution` claims
                    // `restoring` under its own lease and writes `started`
                    // itself before returning, so the row is already
                    // `started` here. The terminal-state exclusion is the only
                    // predicate that catches "sweeper landed" uniformly across
                    // substrates. On race-loss we surface a 5xx so the caller
                    // re-issues rather than silently observing a `started` row
                    // pointing at a deleted execution.
                    //
                    // Known gap on Direct (also the Wake arm's lease-restore
                    // fallback): this CAS runs with `DirectRestoreBaseline`,
                    // which does not fence `suspended`. Direct's suspend writes
                    // no `suspending` claim, only `suspended` after its node
                    // call, so a suspend whose `suspended` write lands after
                    // the lease restore's `started` write and before this CAS
                    // is overwritten back to `started`. The lease write is not
                    // guarded on lifecycle either, so a `suspended` written
                    // after the restore placed the row `on_node` (for a remote
                    // restore, that span includes the source cleanup call) is
                    // overwritten by that write.
                    let published_suspend_fence =
                        PublishedSuspendFence::for_capabilities(self.substrate.capabilities());
                    let cas_result = complete_wake_lifecycle(db, id, published_suspend_fence).await;
                    // Explicit exit either way from here — see the Wake arm.
                    completion_guard.defuse();
                    let completion = cas_result.map_err(|err| {
                        db_contention_error("post-restore lifecycle update failed", &err)
                    })?;
                    if completion == WakeLifecycleCompletion::SupersededBySuspend {
                        return Ok(body);
                    }
                    if completion == WakeLifecycleCompletion::Lost {
                        crate::metrics::sandbox::api::lifecycle_error(
                            id,
                            metric_identity,
                            "post_restore_cas_lost",
                        );
                        emit_api_sandbox_event(
                            typed_id,
                            Some(SandboxEventType::LifecycleTransitionCasLost),
                            action,
                            SandboxEventDetails::default()
                                .reason("post_restore_cas_lost")
                                .target_state("started")
                                .rows_affected("0"),
                        );
                        return Err(ControllerError::internal(
                            "sandbox restore lost the lifecycle CAS — the transient-lifecycle \
                                 sweeper or another supervisor flipped the row to a terminal state \
                                 (likely 'failed') while the substrate restore was in flight. The \
                                 substrate work this request started has been undone by the \
                                 sweeper's cleanup; the sandbox needs to be recreated rather than \
                                 retried, since restore_execution rejects terminal-lifecycle rows",
                        ));
                    }
                    record_dormant_activation_if_needed(sandbox, metric_identity, action);
                    // Same shape as the Wake arm above: run port-exposure
                    // reconciliation here and return `(None, body)` so the
                    // post-result block doesn't re-issue the `lifecycle =
                    // 'started'` write.
                    self.reconcile_open_sandbox_port_exposures_best_effort(db, id)
                        .await;
                    emit_api_sandbox_event(
                        typed_id,
                        action.completed_event(),
                        action,
                        started_event_details(restore_outcome.effective_shape),
                    );
                    Ok((None, body))
                }
                SandboxAction::Suspend => {
                    suspend_teardown = self.live_teardown(typed_id).await;
                    match self.substrate.suspend_execution(typed_id).await {
                        Ok(_) => {}
                        Err(err) => {
                            crate::metrics::sandbox::api::lifecycle_error(
                                id,
                                metric_identity,
                                "substrate",
                            );
                            emit_api_sandbox_event(
                                typed_id,
                                action.failed_event(),
                                action,
                                SandboxEventDetails::default()
                                    .reason("substrate")
                                    .error(err.to_string()),
                            );
                            return Err(ControllerError::from(err));
                        }
                    }
                    Ok((Some(SandboxLifecycleStatus::Suspended), body))
                }
                // Snapshot-policy actions are DB-only — handle them before
                // acquiring a runtime client. On k8s, `runtime_client` would
                // `ensure_pod_exists` for a recoverable-live sandbox whose
                // pod IP is gone and re-pin the pod to `target_node_id` on
                // the draining node, racing the reconciler for no work the
                // snapshot-policy update actually needs.
                SandboxAction::EnableSnapshots | SandboxAction::DisableSnapshots => {
                    let desired = matches!(action, SandboxAction::EnableSnapshots);
                    let body = self
                        .set_snapshots_enabled_desired(db, sandbox, desired)
                        .await?;
                    Ok((None, body))
                }
                // `stop` / `kill` need to behave differently depending on
                // whether the resolved node is draining:
                //
                // * **Healthy node** (no drain phase): use the regular
                //   recovering `runtime_client`. On k8s this is the only
                //   path that recovers a Pending / ContainerCreating pod
                //   so the cleanup RPC can actually run; otherwise an
                //   ordinary "stop a sandbox whose pod was evicted"
                //   request would 503 and leave the sandbox stuck
                //   `started` until an external reconciler intervenes.
                // * **Draining node**: use the non-recovering
                //   `reachable_runtime_client` so the cleanup path can't
                //   itself trigger `ensure_pod_exists` on the cordoned
                //   source node (racing the drain reconciler). When the
                //   runtime is unreachable we return 503 instead of
                //   optimistically marking the sandbox stopped: an earlier
                //   version that decided from the pod-IP lookup conflated
                //   "pod gone" with "pod Pending / no IP yet" and falsely
                //   reported success on a still-running VM.
                //
                // This branch keys on the drain *phase* only, not the mode. A
                // gentle drain still cordons the node, so `ensure_pod_exists`
                // there would create a pod that can never be scheduled — the
                // non-recovering client is right in both modes. Unlike the
                // 409 gates, refusing to recover a pod here does not deny the
                // user their sandbox; it returns 503 for a cleanup whose pod
                // is already gone.
                SandboxAction::Stop | SandboxAction::Kill => {
                    // Read at the entry's stop gate.
                    let drain_state = stop_drain_state.flatten();
                    if drain_state.is_some() {
                        let maybe_client =
                            self.substrate.reachable_runtime_client(typed_id).await?;
                        let mut client = match maybe_client {
                            Some(client) => client,
                            None => {
                                return Err(ControllerError::service_unavailable(format!(
                                    "sandbox runtime is currently unreachable for {action}; \
                                         retry once the worker recovers or the drain reconciler \
                                         migrates the sandbox"
                                )));
                            }
                        };
                        run_stop_or_kill(&mut client, action, typed_id).await?;
                        Ok((Some(SandboxLifecycleStatus::Stopped), body))
                    } else {
                        let mut client = self
                            .substrate
                            .runtime_client(
                                typed_id,
                                // A rebuild as a side effect of a stop acts
                                // for the sandbox's recorded client.
                                RecoveryCharge::exempt(
                                    self.cluster_admission.as_ref(),
                                    CapPolicy::Skip,
                                    ActivationAttribution::inherit(
                                        sandbox.activating_client_id.as_ref(),
                                    ),
                                ),
                            )
                            .await?;
                        run_stop_or_kill(&mut client, action, typed_id).await?;
                        Ok((Some(SandboxLifecycleStatus::Stopped), body))
                    }
                }
                // `pause` and `checkpoint` preserve in-place state — they only
                // make sense against a live pod, so they use the non-recovering
                // `reachable_runtime_client`: a missing pod surfaces as 503
                // rather than pointlessly recreating a pod just to pause/snapshot
                // it (which would also be an uncharged activation and race the
                // drain reconciler). `resume` can legitimately recreate a lost
                // pod (restore machinery), which is a fresh activation, so it
                // charges recovery admission.
                SandboxAction::Pause | SandboxAction::Checkpoint | SandboxAction::Resume => {
                    match action {
                        SandboxAction::Pause => {
                            let mut client = self
                                .reachable_runtime_client_or_unavailable(typed_id)
                                .await?;
                            client
                                .pause_sandbox(PauseRequest {
                                    sandbox_id: id_str.clone(),
                                })
                                .await
                                .map(|_| (Some(SandboxLifecycleStatus::Paused), body))
                                .map_err(node_call_failed)
                        }
                        SandboxAction::Resume if connect_start.is_some() => {
                            // A connect's budget bounds its resume's node
                            // calls here, not the gate around them: the
                            // resume opened before them, and a gate dropped
                            // after that open couldn't close it. Cut off
                            // while the resume call is out, the node may
                            // still be resuming the VM (its work outlives a
                            // waiter that goes), so the operation is left
                            // open for the reconciler rather than closed as
                            // failed, which would let another operation open
                            // while the VM thaws. Cut off before that call
                            // or after it answered, the resume fails and the
                            // gate closes it.
                            let remaining = DEFAULT_BLOCKING_WAIT_TIMEOUT.saturating_sub(
                                connect_start
                                    .map_or(std::time::Duration::ZERO, |start| start.elapsed()),
                            );
                            let in_flight = std::sync::atomic::AtomicBool::new(false);
                            let resume = Box::pin(self.resume_resident(
                                db,
                                sandbox,
                                activation_options,
                                &in_flight,
                            ));
                            tokio::time::timeout(remaining, resume)
                                .await
                                .unwrap_or_else(|_| {
                                    if in_flight.load(std::sync::atomic::Ordering::SeqCst) {
                                        lifecycle_lease::leave_open_for_reconciler();
                                    }
                                    Err(ControllerError::service_unavailable(
                                        "connect deadline elapsed",
                                    ))
                                })
                                .map(|shape| {
                                    effective_shape = shape;
                                    (Some(SandboxLifecycleStatus::Started), body)
                                })
                        }
                        SandboxAction::Resume => {
                            let activation = activation_options;
                            let mut client = self
                                .substrate
                                .runtime_client(
                                    typed_id,
                                    RecoveryCharge::enforce(
                                        self.cluster_admission.as_ref(),
                                        CapPolicy::Check,
                                        attribution.clone(),
                                    ),
                                )
                                .await?;
                            let request = self
                                .resume_request_with_current_policy(
                                    db,
                                    typed_id,
                                    &mut client,
                                    activation,
                                )
                                .await?;
                            client
                                .resume_sandbox(request)
                                .await
                                .map(|resp| {
                                    effective_shape =
                                        pplx_space_substrate::AppliedSandboxResources::from_proto(
                                            resp.into_inner().effective_shape,
                                        );
                                    (Some(SandboxLifecycleStatus::Started), body)
                                })
                                .map_err(node_call_failed)
                        }
                        SandboxAction::Checkpoint => {
                            let mut client = self
                                .reachable_runtime_client_or_unavailable(typed_id)
                                .await?;
                            client
                                .create_sandbox_snapshot(CreateSnapshotRequest {
                                    sandbox_id: id_str.clone(),
                                    r#type: SnapshotType::Full.into(),
                                    label: None,
                                    creation_identity: None,
                                    source: None,
                                })
                                .await
                                .map(|_| (None, body))
                                .map_err(ControllerError::from)
                        }
                        _ => unreachable!("outer match guards Pause | Checkpoint | Resume"),
                    }
                }
                SandboxAction::Stats
                | SandboxAction::OpenPort
                | SandboxAction::Rollback
                | SandboxAction::Spaced
                | SandboxAction::Update => {
                    return Err(ControllerError::bad_request(format!(
                        "Unknown action: {action}"
                    )));
                }
            };

            let (status, body) = match result {
                Ok(result) => result,
                Err(err) => {
                    emit_api_sandbox_event(
                        typed_id,
                        action.failed_event(),
                        action,
                        SandboxEventDetails::default()
                            .reason("controller")
                            .error(err.to_string()),
                    );
                    return Err(err);
                }
            };
            // The activation succeeded, so its pod exists: the member lapses
            // within one TTL, covering the reflectors' watch delay.
            live.keep();
            // A suspend deletes the pod, so the sandbox stops counting. A stop's
            // pod ends with its VM; its pending member is left to lapse within
            // one TTL, covering the reflectors' watch delay until the pod reads
            // as ended.
            if status == Some(SandboxLifecycleStatus::Suspended) {
                self.forget_live_sandbox(suspend_teardown).await;
            }
            if let Some(status) = status {
                // The result write is the closing one, so a connect's budget
                // doesn't cut it off: that would leave the operation open
                // until its deadline. It waits for the row's lock as any
                // statement does, up to `statement_timeout`.
                if let Some(result) = post_action_result(action, self.substrate.capabilities()) {
                    settle_best_effort(db, id, result).await?;
                }
                if status == SandboxLifecycleStatus::Started {
                    record_dormant_activation_if_needed(sandbox, metric_identity, action);
                    // Best effort and after the close, so a connect's resume
                    // spends at most what's left of its budget on it, as it
                    // did inside the connect's timeout before.
                    let reconciled = async {
                        self.reconcile_open_sandbox_port_exposures_best_effort(db, id)
                            .await;
                        Ok(())
                    };
                    let resume_connect =
                        connect_start.filter(|_| matches!(action, SandboxAction::Resume));
                    if within_connect_budget(resume_connect, reconciled)
                        .await
                        .is_err()
                    {
                        tracing::warn!(
                            sandbox_id = %id,
                            "port exposure reconcile cut off at the connect's budget"
                        );
                    }
                }
                let mut details = SandboxEventDetails::default().with_to_state(status.as_str());
                if let Some(shape) = effective_shape {
                    details = details.applied_shape(shape.vcpu, shape.memory_mib);
                }
                emit_api_sandbox_event(typed_id, action.completed_event(), action, details);
            }
            Ok(body)
        })
        .await;
        requested_size_metrics::record_lifecycle_action(
            requested_kind,
            metric_identity.surface,
            sandbox,
            &result,
        );
        result
    }

    async fn untracked_action(
        &self,
        id: SandboxId,
        metric_identity: SandboxApiMetricIdentity,
        action: SandboxAction,
        activation: Option<SandboxActivationRequest>,
        activating_client: ActivationClient,
    ) -> Result<serde_json::Value, ControllerError> {
        let typed_id = id;
        let id_str = id.to_string();
        // No sandbox was loaded, so an inheriting activation leaves the record
        // for the substrate to read when it builds the pod.
        let attribution = match activating_client {
            ActivationClient::Inherit => ActivationAttribution::inherit_unresolved(),
            client => ActivationAttribution::resolve(client, None),
        };

        let status = match action {
            SandboxAction::Start => {
                let activation = resolve_activation_options(activation.as_ref(), true)?;
                let live = LiveHandoff::new(
                    self.admit_action_cluster_activation(action, None, typed_id, &attribution)
                        .await?,
                );
                // No row was loaded, so an inheriting action reserved nothing
                // at entry: its cap is then checked where the pod is created.
                let cap = if live.is_held() {
                    CapPolicy::Reserved
                } else {
                    CapPolicy::Check
                };
                self.substrate
                    .start_execution(
                        metric_identity,
                        typed_id,
                        activation,
                        RecoveryCharge::paid(
                            self.cluster_admission.as_ref(),
                            cap,
                            attribution.clone(),
                        )
                        .with_live(&live),
                    )
                    .await
                    .map_err(ControllerError::from)?;
                live.keep();
                SandboxLifecycleStatus::Started
            }
            SandboxAction::Wake | SandboxAction::ImplicitWake(_) => {
                // The worker serves Wake only on its internal surface. With no
                // row there is no start context to send.
                self.substrate
                    .runtime_client(
                        typed_id,
                        RecoveryCharge::exempt(
                            self.cluster_admission.as_ref(),
                            CapPolicy::Check,
                            attribution.clone(),
                        ),
                    )
                    .await?
                    .internal_client()
                    .wake_sandbox(WakeRequest {
                        implicit_wake_source: action
                            .wake_activity()
                            .map_or(0, ExecutionActivityKind::wake_source),
                        sandbox_id: id_str.clone(),
                        blocking: true,
                        start_context: None,
                        target_state: 0,
                        runtime_upgrade: None,
                    })
                    .await?;
                SandboxLifecycleStatus::Started
            }
            SandboxAction::Restore => {
                let activation = resolve_activation_options(activation.as_ref(), true)?;
                let live = LiveHandoff::new(
                    self.admit_action_cluster_activation(action, None, typed_id, &attribution)
                        .await?,
                );
                let cap = if live.is_held() {
                    CapPolicy::Reserved
                } else {
                    CapPolicy::Check
                };
                self.substrate
                    .restore_execution(
                        metric_identity,
                        typed_id,
                        activation,
                        RecoveryCharge::paid(
                            self.cluster_admission.as_ref(),
                            cap,
                            attribution.clone(),
                        )
                        .with_live(&live),
                    )
                    .await
                    .map_err(ControllerError::from)?;
                live.keep();
                SandboxLifecycleStatus::Started
            }
            SandboxAction::Suspend => {
                self.substrate
                    .suspend_execution(typed_id)
                    .await
                    .map_err(ControllerError::from)?;
                SandboxLifecycleStatus::Suspended
            }
            SandboxAction::Stop => {
                let mut client = self
                    .substrate
                    .runtime_client(
                        typed_id,
                        RecoveryCharge::exempt(
                            self.cluster_admission.as_ref(),
                            CapPolicy::Skip,
                            attribution.clone(),
                        ),
                    )
                    .await?;
                client
                    .stop_sandbox(StopRequest {
                        sandbox_id: id_str.clone(),
                        template_filter: None,
                        blocking: true,
                        immediate_kill: false,
                    })
                    .await?;
                SandboxLifecycleStatus::Stopped
            }
            SandboxAction::Pause => {
                let mut client = self
                    .substrate
                    .runtime_client(
                        typed_id,
                        RecoveryCharge::exempt(
                            self.cluster_admission.as_ref(),
                            CapPolicy::Skip,
                            attribution.clone(),
                        ),
                    )
                    .await?;
                client
                    .pause_sandbox(PauseRequest {
                        sandbox_id: id_str.clone(),
                    })
                    .await?;
                SandboxLifecycleStatus::Paused
            }
            SandboxAction::Resume => {
                let mut client = self
                    .substrate
                    .runtime_client(
                        typed_id,
                        RecoveryCharge::exempt(
                            self.cluster_admission.as_ref(),
                            CapPolicy::Check,
                            attribution.clone(),
                        ),
                    )
                    .await?;
                let activation = resolve_activation_options(activation.as_ref(), true)?;
                client
                    .resume_sandbox(ResumeRequest {
                        activation_auto_lifecycle: None,
                        expected_execution_generation: None,
                        sandbox_id: id_str.clone(),
                        blocking: activation.blocking,
                        ready_timeout_secs: Some(activation.ready_timeout.as_secs() as u32),
                    })
                    .await?;
                SandboxLifecycleStatus::Started
            }
            SandboxAction::Kill => {
                let mut client = self
                    .substrate
                    .runtime_client(
                        typed_id,
                        RecoveryCharge::exempt(
                            self.cluster_admission.as_ref(),
                            CapPolicy::Skip,
                            attribution.clone(),
                        ),
                    )
                    .await?;
                client
                    .kill_sandbox(KillRequest {
                        sandbox_id: id_str.clone(),
                        signal: 9,
                        blocking: true,
                    })
                    .await?;
                SandboxLifecycleStatus::Stopped
            }
            SandboxAction::Checkpoint => {
                let mut client = self
                    .substrate
                    .runtime_client(
                        typed_id,
                        RecoveryCharge::exempt(
                            self.cluster_admission.as_ref(),
                            CapPolicy::Skip,
                            attribution.clone(),
                        ),
                    )
                    .await?;
                client
                    .create_sandbox_snapshot(CreateSnapshotRequest {
                        sandbox_id: id_str.clone(),
                        r#type: SnapshotType::Full.into(),
                        label: None,
                        creation_identity: None,
                        source: None,
                    })
                    .await?;
                SandboxLifecycleStatus::Unknown
            }
            SandboxAction::EnableSnapshots
            | SandboxAction::DisableSnapshots
            | SandboxAction::Stats
            | SandboxAction::OpenPort
            | SandboxAction::Rollback
            | SandboxAction::Spaced
            | SandboxAction::Update => {
                return Err(ControllerError::bad_request(format!(
                    "Unknown action: {action}"
                )));
            }
        };

        Ok(serde_json::json!({
            "ok": true,
            "action": action.as_str(),
            "sandbox_id": id_str,
            "status": status.as_str(),
        }))
    }

    pub async fn stats(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        id: SandboxId,
    ) -> Result<pplx_space_sbx_mgr_client::proto::StatsResponse, ControllerError> {
        // `runtime_client` on the k8s substrate recovers a missing pod for
        // recoverable-live lifecycles, which would re-pin the pod to
        // `target_node_id` on a draining node. Gate before the call so a
        // stats request can't sneak past the drain guard.
        ensure_access_path_not_blocked_by_drain(db, sandbox, SandboxAction::Stats).await?;
        // Reading stats must never recreate a pod — use the non-recovering client.
        let mut client = self.reachable_runtime_client_or_unavailable(id).await?;
        let stats = client
            .sandbox_stats(StatsRequest {
                sandbox_id: id.to_string(),
            })
            .await?
            .into_inner();

        let _ = sandbox;

        Ok(stats)
    }
}

/// Opens `action`'s operation before its node call
/// ([`opens_before_node_call`]). A pause or a resume opens only from a
/// lifecycle its result may be written over ([`Settle::opens_from`]): one
/// whose row another operation stopped, suspended or started restoring
/// after the request read it, or that's gone, opens nothing and is refused
/// here as a retryable conflict, before its node call, and its retry
/// answers from the row as it is. A stop or a kill opens over any
/// lifecycle.
///
/// A connect's in-place resume spends at most what's left of its budget
/// getting there: its wait for a connection and its open are cut off here
/// at the deadline, before anything commits, and each of its row-lock waits
/// is bounded in the database too ([`lifecycle_lease::open_pending_in`]).
/// The commit runs outside the cutoff, so no open is dropped with its
/// commit in flight. The open is a keyed row update with no work of its
/// own, so a wait that reaches `statement_timeout` is the same lost race as
/// one that reaches `lock_timeout`, and both are answered as retryable
/// contention.
///
/// An open that finds the row outside the lifecycles it opens from answers
/// with what the lease shows ([`crate::golden_lifecycle::missed_open_refusal`]):
/// the operation or hold that moved it there, as the gate's refused open
/// does. When nothing holds it, a request that read the row (`entry`)
/// stopped or suspended fails for good with a `412`, and one that read it
/// in a lifecycle it opens from lost a race and gets retryable contention.
async fn open_before_node_call(
    db: &Db,
    id: SandboxId,
    action: SandboxAction,
    entry: Option<SandboxLifecycle>,
    connect_start: Option<std::time::Instant>,
) -> Result<(), ControllerError> {
    let failed = |error: &DbError| {
        db_lock_wait_error(
            &format!("failed to open the {action} lifecycle operation"),
            error,
        )
    };
    let from = match action {
        SandboxAction::Pause => Settle::Paused.opens_from(),
        SandboxAction::Resume => Settle::Started.opens_from(),
        _ => {
            return lifecycle_lease::open_pending_now(db, id)
                .await
                .map_err(|error| failed(&error));
        }
    };
    if !lifecycle_lease::open_must_run(id) {
        return Ok(());
    }
    match connect_start.filter(|_| matches!(action, SandboxAction::Resume)) {
        None => lifecycle_lease::open_pending_now_from(db, id, &from)
            .await
            .map_err(|error| failed(&error))?,
        Some(start) => {
            let begun = async { db.begin().await.map_err(|error| failed(&error)) };
            let mut tx = within_connect_budget(Some(start), begun).await?;
            let lock_wait = connect_budget_left(start);
            if lock_wait.is_zero() {
                // Dropping `tx` rolls back a transaction that wrote nothing.
                return Err(connect_deadline_elapsed());
            }
            // Cut off, the open is pending again and dropping `tx` rolls
            // back what it wrote, none of it committed.
            let opened = async {
                lifecycle_lease::open_pending_in(&mut tx, id, lock_wait, &from)
                    .await
                    .map_err(|error| failed(&error))
            };
            within_connect_budget(Some(start), opened).await?;
            tx.commit().await.map_err(|error| failed(&error))?;
        }
    }
    if lifecycle_lease::open_must_run(id) {
        tracing::info!(
            sandbox_id = %id,
            %action,
            "lifecycle operation not opened: the row left the lifecycles it opens from"
        );
        let kind = match action {
            SandboxAction::Pause => pplx_space_golden_lifecycle::graph::OperationKind::Pause,
            _ => pplx_space_golden_lifecycle::graph::OperationKind::Resume,
        };
        let until =
            connect_start.map(|start| tokio::time::Instant::now() + connect_budget_left(start));
        if let Some(refusal) =
            crate::golden_lifecycle::missed_open_refusal(db, id, kind, until).await
        {
            return Err(refusal);
        }
        // Nothing holds the row. A request that read it stopped,
        // suspended, failed or quarantined was never one this action runs
        // on, and no retry makes it one, so it fails for good with a `412`,
        // which a durable operation records as a failed precondition instead
        // of requeueing it. A row that moved there after the request read it
        // is a lost race the caller retries.
        if let Some(
            entry @ (SandboxLifecycle::Stopped
            | SandboxLifecycle::Suspended
            | SandboxLifecycle::Failed
            | SandboxLifecycle::Quarantined),
        ) = entry
        {
            return Err(ControllerError::new(
                StatusCode::PRECONDITION_FAILED,
                format!("sandbox {id} is {entry}; {action} needs a resident VM"),
            ));
        }
        return Err(ControllerError::lock_contention());
    }
    Ok(())
}

/// Whether a pause or a resume call to the node that failed with `status`
/// may still be changing the VM.
///
/// Sandbox-manager marks every pause and resume failure it answers with
/// what it knows of the VM mutation
/// ([`MutationOutcome`](pplx_space_common_grpc::MutationOutcome)), and that
/// mark decides: `unknown` when a node-manager answer was lost or it
/// couldn't see what the VM did, `known` otherwise, a deadline it answered
/// included.
///
/// A failure with no mark wasn't sandbox-manager's answer, or came from a
/// sandbox-manager from before G13. Its answer was lost on the way, so the
/// node's work may still be running, when it's a deadline or a cancel, a
/// transport failure on this side (an error of the transport's own in the
/// status's source chain, an HTTP/2 reset or a load-shedding
/// `ResourceExhausted` included), a relay's lost connection, or a bare `Unknown`,
/// `Internal` or `Unavailable`: a transport makes those from a connection
/// lost under the call (node-api's dropped connection to sandbox-manager,
/// or an HTTP/2 stream reset), and a sandbox-manager from before G13
/// answers with them without saying whether the VM changed, so during a
/// rollout or a rollback each counts as lost. So does a bare `Aborted`: a
/// sandbox-manager from before G13 answers one when the rollback or the
/// quarantine write after a lost node-manager answer is superseded. So does
/// a bare `ResourceExhausted`: a node API from before G13 relays an HTTP/2
/// `ENHANCE_YOUR_CALM` reset from sandbox-manager as one, its source lost on
/// the way. A call that never left (its
/// connection never opened), or that the node marked as refused before it
/// started or before its handoff to a successor, did nothing. The message
/// text proves nothing: sandbox-manager answers with a transport error's
/// text when its own dial to the node-manager fails, before anything runs.
///
/// Any other failure is an answer from the node, whose handler has
/// returned, so nothing is still changing the VM. That answer doesn't say
/// whether the VM changed before it (sandbox-manager can fail a state
/// write after pausing or thawing it), which leaves the row where it was,
/// as a failed pause or resume did before it opened first.
fn node_call_outcome_unknown(status: &tonic::Status) -> bool {
    use pplx_space_native_files::FileCallFailure as _;
    if let Some(outcome) = pplx_space_common_grpc::MutationOutcome::from_status(status) {
        return outcome == pplx_space_common_grpc::MutationOutcome::Unknown;
    }
    if pplx_space_common_grpc::is_client_connect_failure(status) {
        return false;
    }
    let failure = pplx_space_native_files::WorkerFailure::from_status(status);
    if failure.is_refused_before_start() || failure.is_refused_for_successor() {
        return false;
    }
    matches!(
        status.code(),
        tonic::Code::DeadlineExceeded
            | tonic::Code::Cancelled
            | tonic::Code::Unknown
            | tonic::Code::Internal
            | tonic::Code::Unavailable
            | tonic::Code::Aborted
            | tonic::Code::ResourceExhausted
    ) || failure.is_transport_lost()
        || pplx_space_common_grpc::is_transport_made(status)
}

/// The error for a pause or a resume call to the node that failed with
/// `status`. One whose outcome is unknown ([`node_call_outcome_unknown`])
/// leaves its operation, which opened before the call, open for the
/// reconciler rather than closed as failed: the node may still be pausing
/// or resuming the VM, and closing would let another operation open over
/// it. Outside an operation that leaves nothing.
fn node_call_failed(status: tonic::Status) -> ControllerError {
    if node_call_outcome_unknown(&status) {
        lifecycle_lease::leave_open_for_reconciler();
    }
    ControllerError::from(status)
}

/// What's left of the budget of a connect that started at `start`.
fn connect_budget_left(start: std::time::Instant) -> std::time::Duration {
    DEFAULT_BLOCKING_WAIT_TIMEOUT.saturating_sub(start.elapsed())
}

fn connect_deadline_elapsed() -> ControllerError {
    ControllerError::service_unavailable("connect deadline elapsed")
}

/// `work` cut off at what's left of the budget of a connect that started at
/// `connect_start`, for work that commits nothing, so dropping it leaves
/// nothing behind. Outside a connect, `work` as it is.
async fn within_connect_budget<T>(
    connect_start: Option<std::time::Instant>,
    work: impl std::future::Future<Output = Result<T, ControllerError>>,
) -> Result<T, ControllerError> {
    let Some(start) = connect_start else {
        return work.await;
    };
    tokio::time::timeout(connect_budget_left(start), work)
        .await
        .unwrap_or_else(|_| Err(connect_deadline_elapsed()))
}

/// Whether `action` opens its operation before its node call
/// ([`open_before_node_call`]) rather than in its first write:
/// the ones whose node call is one effect and whose result is one write.
fn opens_before_node_call(action: SandboxAction) -> bool {
    matches!(
        action,
        SandboxAction::Stop | SandboxAction::Kill | SandboxAction::Pause | SandboxAction::Resume
    )
}

/// The result a successful run of `action` writes after its substrate call.
/// `None` for the actions that write none there: start's arm already wrote
/// its own ([`Settle::StartedOnNode`]), wake and restore run their own
/// completion, a suspend on a substrate whose suspend commits the lifecycle
/// itself writes none (`SubstrateCapabilities::suspend_commits_lifecycle`),
/// and the rest leave the lifecycle alone.
pub(crate) fn post_action_result(
    action: SandboxAction,
    capabilities: crate::controllers::substrate::SubstrateCapabilities,
) -> Option<Settle> {
    match action {
        SandboxAction::Resume => Some(Settle::Started),
        SandboxAction::Pause => Some(Settle::Paused),
        SandboxAction::Stop | SandboxAction::Kill => Some(Settle::Stopped),
        SandboxAction::Suspend => {
            (!capabilities.suspend_commits_lifecycle).then_some(Settle::Suspended)
        }
        SandboxAction::Start
        | SandboxAction::Wake
        | SandboxAction::ImplicitWake(_)
        | SandboxAction::Restore
        | SandboxAction::Checkpoint
        | SandboxAction::EnableSnapshots
        | SandboxAction::DisableSnapshots
        | SandboxAction::Stats
        | SandboxAction::OpenPort
        | SandboxAction::Rollback
        | SandboxAction::Spaced
        | SandboxAction::Update => None,
    }
}

/// The operation's result write ([`lifecycle_lease::settle`]), after its node
/// work succeeded. A refusal is another writer winning (the reconciler took
/// the operation over), which the gate reports when it can't close the
/// lease, so it's logged here and the call goes on. A database error is
/// retried once; if the write still fails, the node's effect isn't
/// recorded, so the operation is left open for the reconciler (the gate
/// closes nothing) and the call fails rather than report a success.
pub(crate) async fn settle_best_effort(
    db: &Db,
    id: SandboxId,
    result: Settle,
) -> Result<(), ControllerError> {
    let mut attempt = lifecycle_lease::settle(db, id, result).await;
    if let Err(err) = &attempt {
        tracing::warn!(
            sandbox_id = %id,
            lifecycle = %result.lifecycle(),
            error = %err,
            "sandbox lifecycle result write failed; retrying once"
        );
        attempt = lifecycle_lease::settle(db, id, result).await;
    }
    if let Ok(false) = attempt {
        // Fenced at an open whose transaction rolled back: open again and
        // write it at the epoch that lands.
        match lifecycle_lease::reopen_after_rollback(db, id).await {
            Ok(true) => attempt = lifecycle_lease::settle(db, id, result).await,
            Ok(false) => {}
            // Another operation opened meanwhile: it owns the row.
            Err(err) if lifecycle_lease::is_fence_refusal(&err) => {}
            Err(err) => attempt = Err(err),
        }
    }
    match attempt {
        Ok(true) => Ok(()),
        Ok(false) => {
            tracing::info!(
                sandbox_id = %id,
                lifecycle = %result.lifecycle(),
                "sandbox lifecycle result refused: another writer owns the row"
            );
            Ok(())
        }
        Err(err) => {
            // A deferred operation whose result was to be its one write
            // hasn't opened yet: open it now, on its own, so the lease left
            // for the reconciler records the operation it repairs.
            if lifecycle_lease::open_is_pending(id)
                && let Err(error) = lifecycle_lease::open_pending_now(db, id).await
            {
                tracing::warn!(
                    sandbox_id = %id,
                    lifecycle = %result.lifecycle(),
                    %error,
                    "sandbox lifecycle result write failed and its lease didn't open"
                );
            }
            lifecycle_lease::leave_open_for_reconciler();
            Err(internal_error(
                "sandbox lifecycle result write failed; the reconciler repairs the operation",
                err,
            ))
        }
    }
}

mod control_runtime;
mod port_reconcile;
pub(super) use pplx_space_sandbox_lifecycle::reconnect;
pub(super) use pplx_space_sandbox_lifecycle::requested_size_metrics;
pub mod user_admission {
    #[cfg(test)]
    pub(crate) use pplx_space_sandbox_lifecycle::user_admission::recorded;
    pub use pplx_space_sandbox_lifecycle::user_admission::{
        UserLifecycleRequest, admit_user_lifecycle,
    };
}

#[cfg(test)]
mod tests;

fn started_event_details(
    effective_shape: Option<pplx_space_substrate::AppliedSandboxResources>,
) -> SandboxEventDetails {
    let shape = effective_shape.unwrap_or_default();
    SandboxEventDetails::default()
        .with_to_state("started")
        .placement("on_node")
        .applied_shape(shape.vcpu, shape.memory_mib)
}

#[cfg(test)]
mod restore_effective_shape_tests;

// Postgres-backed tests for the DB helpers. These pin down the contract every
// caller of `ensure_resolved_node_not_draining` / `fetch_active_node_drain_phase`
// relies on: a drain-phase node referenced via *either* `active_node_id` or
// `target_node_id` must surface a 409 / `Some(phase)`. Plain `cargo test` skips
// these require Docker because the shared fixture starts a Postgres testcontainer.
#[cfg(test)]
mod drain_guard_postgres_tests;

#[cfg(test)]
mod wake_completion_postgres_tests;

/// A successful start drops a stopped rootfs's disk pin, and only that.
#[cfg(test)]
mod start_pin_postgres_tests;

#[cfg(test)]
mod characterization_tests;

#[cfg(all(test, feature = "kubernetes"))]
mod kubernetes_suspend_tests;

// Coverage-gap acknowledgment: `LifecycleController::control_runtime_client`'s
// ordering invariant (drain check must run before any substrate call that can
// implicit-recover a pod) is not unit-testable here because the `Substrate`
// enum dispatches to concrete `direct::DirectSubstrate` / kubernetes impls and
// isn't injectable from outside the controllers module. The fix is verifiable
// by reading the function body — the gate is the first statement. Building a
// substrate mock so this can be asserted is tracked separately.

/// Who discards a create ([`LifecycleController::discard_create`]), and what
/// its substrate call left to read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CreateDiscard {
    /// The reconciler's takeover of an expired create.
    Takeover,
    /// The create's own request, after its substrate create failed.
    FailedSubstrateCall,
    /// The create's own request, after its substrate create returned.
    Request,
}
