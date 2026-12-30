//! [`SandboxController`]'s one-line delegates to [`LifecycleController`], so
//! its callers keep calling the controller: one for every `pub` method, and
//! for every other method that code outside the lifecycle calls through the
//! controller.

use super::SandboxController;
use super::lifecycle::{IdleDeleteGuard, SandboxAction};
#[cfg(doc)]
use super::lifecycle_controller::LifecycleController;
use super::updates::{AccessIdleTimeoutOutcome, AutoLifecycleTouchOutcome};
use crate::controllers::ControllerError;
use crate::controllers::substrate::{ActivationClient, RuntimeClient};
use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use crate::models::{Sandbox, SandboxActivationRequest};
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_golden_lifecycle::graph::OperationKind;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sbx_mgr_client::proto::access_idle_update::Operation as AccessIdleOperation;

/// The stored lifecycle the golden-lifecycle gate maps a wake from.
fn stored_lifecycle(sandbox: Option<&Sandbox>) -> Option<SandboxLifecycle> {
    sandbox.and_then(|sandbox| sandbox.lifecycle.parse().ok())
}

/// Admits `action` from the row the caller read
/// ([`crate::golden_lifecycle::admission::admit_entry`]), before the gate
/// reads or opens anything. A wake it refuses is recorded as a reconnect
/// the API rejected for its lifecycle.
fn admit_entry(
    id: SandboxId,
    sandbox: Option<&Sandbox>,
    identity: SandboxApiMetricIdentity,
    action: SandboxAction,
) -> Result<(), ControllerError> {
    use crate::metrics::sandbox::api::{ReconnectOutcome, ReconnectReason, ReconnectTerminalPhase};
    let started = std::time::Instant::now();
    let admitted = crate::golden_lifecycle::admission::admit_entry(id, sandbox, action);
    if let (Err(_), Some(sandbox), SandboxAction::Wake | SandboxAction::ImplicitWake(_)) =
        (&admitted, sandbox, action)
    {
        super::record_reconnect_attempt(
            identity,
            sandbox.lifecycle.as_str(),
            ReconnectOutcome::Rejected,
            ReconnectTerminalPhase::Api,
            ReconnectReason::TerminalLifecycle,
            started,
        );
    }
    admitted
}

impl SandboxController {
    /// Forwards to `LifecycleController::admit_cluster_cold_create`.
    ///
    /// [`LifecycleController::admit_cluster_activation`] for a cold create,
    /// the one activation that always builds a new pod kube-scheduler places,
    /// which the slot check also reads.
    pub(super) async fn admit_cluster_cold_create(&self) -> Result<(), ControllerError> {
        self.lifecycle.admit_cluster_cold_create().await
    }

    /// Forwards to `LifecycleController::delete`.
    pub async fn delete(
        &self,
        db: &Db,
        id: SandboxId,
        sandbox: Option<&Sandbox>,
    ) -> Result<(), ControllerError> {
        let delete = self.lifecycle.delete(db, id, sandbox);
        self.golden_lifecycle
            .guard_seen(
                db,
                id,
                sandbox.and_then(|s| s.seen_lease(id)),
                Some(OperationKind::Delete),
                delete,
            )
            .await
    }

    /// Forwards to `LifecycleController::delete_control_plane`.
    pub async fn delete_control_plane(
        &self,
        db: &Db,
        id: SandboxId,
        sandbox: Option<&Sandbox>,
    ) -> Result<(), ControllerError> {
        let delete = self.lifecycle.delete_control_plane(db, id, sandbox);
        self.golden_lifecycle
            .guard_seen(
                db,
                id,
                sandbox.and_then(|s| s.seen_lease(id)),
                Some(OperationKind::Delete),
                delete,
            )
            .await
    }

    /// Forwards to `LifecycleController::delete_control_plane_with_guard`.
    pub(crate) async fn delete_control_plane_with_guard(
        &self,
        db: &Db,
        id: SandboxId,
        sandbox: Option<&Sandbox>,
        idle_guard: Option<IdleDeleteGuard>,
    ) -> Result<(), ControllerError> {
        let delete = self
            .lifecycle
            .delete_control_plane_with_guard(db, id, sandbox, idle_guard);
        self.golden_lifecycle
            .guard_seen(
                db,
                id,
                sandbox.and_then(|s| s.seen_lease(id)),
                Some(OperationKind::Delete),
                delete,
            )
            .await
    }

    /// Forwards to `LifecycleController::retry_marked_delete`, outside the
    /// gate: the golden reconciler calls it fenced at the epoch its takeover
    /// won.
    pub(crate) async fn retry_marked_delete(
        &self,
        db: &Db,
        id: SandboxId,
    ) -> Result<(), ControllerError> {
        self.lifecycle.retry_marked_delete(db, id).await
    }

    /// Forwards to `LifecycleController::action_after`.
    #[allow(
        clippy::too_many_arguments,
        reason = "forwards LifecycleController::action_after's parameters"
    )]
    pub async fn action(
        &self,
        db: &Db,
        id: SandboxId,
        sandbox: Option<&Sandbox>,
        metric_identity: SandboxApiMetricIdentity,
        action: SandboxAction,
        activation: Option<SandboxActivationRequest>,
        activating_client: ActivationClient,
    ) -> Result<serde_json::Value, ControllerError> {
        admit_entry(id, sandbox, metric_identity, action)?;
        let kind = self
            .golden_lifecycle
            .operation_for(action, stored_lifecycle(sandbox));
        // Resolve the activation options before the gate, as the action
        // itself does first: a malformed request is refused even when it
        // would join another wake, and a join waits only the caller's own
        // ready timeout.
        let options = pplx_space_sandbox_lifecycle::reconnect::resolve_activation_options(
            activation.as_ref(),
            true,
        )?;
        let join_key = join_key(action, options.blocking);
        let lifecycle = &self.lifecycle;
        let run = move |activation, spent| {
            Box::pin(lifecycle.action_after(
                db,
                id,
                sandbox,
                metric_identity,
                action,
                (activation, activating_client),
                spent,
            ))
        };
        // Only a wake joins and waits within the caller's ready timeout; a
        // suspend or a stop keeps its substrate's own budget.
        if !kind.is_some_and(crate::golden_lifecycle::is_wake) {
            return self
                .golden_lifecycle
                .guard_seen(
                    db,
                    id,
                    sandbox.and_then(|s| s.seen_lease(id)),
                    kind,
                    run(activation, std::time::Duration::ZERO),
                )
                .await;
        }
        // A wake that starts after a failed join only waits what's left of
        // the caller's ready timeout.
        let wake = move |left| {
            let spent = options.ready_timeout.saturating_sub(left);
            run(within_left(activation, options.ready_timeout, left), spent)
        };
        let seen = sandbox.and_then(|s| s.seen_lease(id));
        let joined = move || joined_wake_body(id, action);
        // Only a wake's substrate wake hands a captured suspend over to it,
        // and only with the supersede on.
        if self.golden_lifecycle.supersedes(action) {
            return self
                .golden_lifecycle
                .guard_waking_seen(
                    db,
                    id,
                    seen,
                    kind,
                    join_key,
                    wake,
                    options.ready_timeout,
                    joined,
                )
                .await;
        }
        self.golden_lifecycle
            .guard_joining_seen(
                db,
                id,
                seen,
                kind,
                join_key,
                wake,
                options.ready_timeout,
                joined,
            )
            .await
    }

    /// A wake or resume run through the golden gate on the budget left from
    /// `started`: it supersedes a suspend whose capture
    /// landed and answers busy to one still capturing. A resume here is the
    /// resident one, fenced to the row's execution generation, for a VM the
    /// node proved paused in place.
    async fn gated_wake(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        identity: SandboxApiMetricIdentity,
        action: SandboxAction,
        client: ActivationClient,
        started: std::time::Instant,
    ) -> Result<(), ControllerError> {
        let gate = &self.golden_lifecycle;
        let stored = stored_lifecycle(Some(sandbox));
        let tracked = self.lifecycle.tracked_action(
            db,
            sandbox,
            identity,
            action,
            (None, client),
            Some(started),
            std::time::Duration::ZERO,
        );
        // A join waits only as long as the connect's own budget has left.
        let within = super::DEFAULT_BLOCKING_WAIT_TIMEOUT.saturating_sub(started.elapsed());
        // The tracked action already spends from `started`.
        let seen = sandbox.seen_lease(sandbox.id);
        let kind = gate.operation_for(action, stored);
        let joined = move || joined_wake_body(sandbox.id, action);
        let wake = move |_| Box::pin(tracked);
        if gate.supersedes(action) {
            gate.guard_waking_seen(
                db,
                sandbox.id,
                seen,
                kind,
                join_key(action, true),
                wake,
                within,
                joined,
            )
            .await
            .map(drop)
        } else {
            gate.guard_joining_seen(
                db,
                sandbox.id,
                seen,
                kind,
                join_key(action, true),
                wake,
                within,
                joined,
            )
            .await
            .map(drop)
        }
    }

    /// Resumes a VM a wake's suspend proof found paused in place on its
    /// pod: the resident, generation-fenced resume, for any product's wake,
    /// on the budget left from `started`.
    #[allow(
        clippy::too_many_arguments,
        reason = "the resume's caller, budget and fallback"
    )]
    pub(crate) async fn resume_paused_in_place(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        identity: SandboxApiMetricIdentity,
        client: ActivationClient,
        if_gone: IfResidentGone,
        reports_reconnect: bool,
        started: std::time::Instant,
    ) -> Result<(), ControllerError> {
        use crate::metrics::sandbox::api::{
            ReconnectOutcome as Outcome, ReconnectReason as Reason, ReconnectTerminalPhase as Phase,
        };
        let resumed = self.resume_or_wake(db, sandbox, identity, client, started, if_gone);
        let (result, reported) = Box::pin(resumed).await;
        // A wake's resident resume is its reconnect, reported as the
        // connect's own resident arm reports it, unless a fallback wake
        // already reported it.
        if reports_reconnect && !reported {
            let (outcome, phase, reason) = if result.is_err() {
                (Outcome::WakeFailed, Phase::Api, Reason::Unavailable)
            } else {
                (Outcome::WakeSubmitted, Phase::Ready, Reason::Ok)
            };
            let initial = &sandbox.lifecycle;
            super::record_reconnect_attempt(identity, initial, outcome, phase, reason, started);
        }
        result
    }

    /// The resident resume of a VM proven paused in place, or, when the
    /// proof went stale before the resume reached it (its suspend went on
    /// to finish and retired the pod, or a peer's wake moved the row on), a
    /// wake of the row as it now is, as `if_gone` allows: never for a
    /// resume, which only ever reaches a resident. The resident is gone only
    /// on the row's word: a suspend finalizes the row in the transaction
    /// that retires its pod, so a pod it retired has always moved the row
    /// on first. Neither an error's text nor a failed dial is proof; the
    /// resume's error answers then, and a retry resumes the resident.
    /// Also answers whether a fallback wake ran, which reports its own
    /// reconnect, so the caller doesn't report the attempt twice.
    async fn resume_or_wake(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        identity: SandboxApiMetricIdentity,
        client: ActivationClient,
        started: std::time::Instant,
        if_gone: IfResidentGone,
    ) -> (Result<(), ControllerError>, bool) {
        let resume = self.gated_wake(
            db,
            sandbox,
            identity,
            SandboxAction::Resume,
            client.clone(),
            started,
        );
        let Err(err) = Box::pin(resume).await else {
            return (Ok(()), false);
        };
        if if_gone == IfResidentGone::Fail {
            return (Err(err), false);
        }
        // The look is held to what is left of the connect's budget, like
        // the resume was: a pool that can't hand out a connection answers
        // the resume's error, not the pool's longer acquire timeout.
        let left = pplx_space_sandbox_lifecycle::DEFAULT_BLOCKING_WAIT_TIMEOUT
            .saturating_sub(started.elapsed());
        let look = async {
            let fresh = super::fetch_sandbox(db, sandbox.id).await.ok().flatten()?;
            row_moved_on(sandbox, &fresh).then_some(fresh)
        };
        let Ok(Some(fresh)) = tokio::time::timeout(left, look).await else {
            return (Err(err), false);
        };
        tracing::info!(
            sandbox_id = %sandbox.id,
            %err,
            "a resident proven paused was gone by its resume; waking the row as it now is"
        );
        // The row as it now is is admitted again, as the wake it falls back
        // to: a row stopped or torn down meanwhile is refused as such.
        if let Some(action) = if_gone.admitted_as()
            && let Err(refused) =
                crate::golden_lifecycle::admission::admit_entry(fresh.id, Some(&fresh), action)
        {
            return (Err(refused), false);
        }
        let wake = self.gated_wake(db, &fresh, identity, SandboxAction::Wake, client, started);
        (Box::pin(wake).await, true)
    }

    /// Forwards to `LifecycleController::stats`.
    pub async fn stats(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        id: SandboxId,
    ) -> Result<pplx_space_sbx_mgr_client::proto::StatsResponse, ControllerError> {
        self.lifecycle.stats(db, sandbox, id).await
    }

    /// Forwards to `LifecycleController::control_runtime_client`.
    pub(crate) async fn control_runtime_client(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        action: SandboxAction,
    ) -> Result<RuntimeClient, ControllerError> {
        self.lifecycle
            .control_runtime_client(db, sandbox, action)
            .await
    }

    /// Forwards to `LifecycleController::set_snapshots_enabled_desired`.
    pub async fn set_snapshots_enabled_desired(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        enabled: bool,
    ) -> Result<serde_json::Value, ControllerError> {
        self.lifecycle
            .set_snapshots_enabled_desired(db, sandbox, enabled)
            .await
    }

    /// Forwards to `LifecycleController::set_auto_lifecycle_policy`.
    pub async fn set_auto_lifecycle_policy(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        policy: AutoLifecyclePolicy,
    ) -> Result<(), ControllerError> {
        self.lifecycle
            .set_auto_lifecycle_policy(db, sandbox, policy)
            .await
    }

    /// Forwards to `LifecycleController::set_access_idle_timeout`.
    ///
    /// Persist timeout intent. A call that leaves the normalized policy
    /// unchanged and matches any `expected_policy` is decided from one unlocked
    /// read when that read settles runtime presence: created, paused or
    /// suspended (stored only), or started with a known execution generation
    /// (runtime reset). Such a call is ordered before any writer still holding
    /// the sandbox row lock. Every other call reads under the row lock, so its
    /// absence decision serializes with execution acquisition. The request
    /// budget includes the transaction and any observation of an already-owned
    /// activation; this never starts one.
    pub(crate) async fn set_access_idle_timeout(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        timeout_secs: u32,
        observed_at: prost_types::Timestamp,
        deadline: tokio::time::Instant,
        expected_policy: Option<&AutoLifecyclePolicy>,
    ) -> Result<AccessIdleTimeoutOutcome, ControllerError> {
        self.lifecycle
            .set_access_idle_timeout(
                db,
                sandbox,
                timeout_secs,
                observed_at,
                deadline,
                expected_policy,
            )
            .await
    }

    /// Forwards to `LifecycleController::update_access_idle_deadline`.
    pub(crate) async fn update_access_idle_deadline(
        &self,
        sandbox: &Sandbox,
        observed_at: prost_types::Timestamp,
        deadline: tokio::time::Instant,
        operation: AccessIdleOperation,
    ) -> Result<(), ControllerError> {
        self.lifecycle
            .update_access_idle_deadline(sandbox, observed_at, deadline, operation)
            .await
    }

    /// Forwards to `LifecycleController::touch_auto_lifecycle_access_if_started`.
    pub(crate) async fn touch_auto_lifecycle_access_if_started(
        &self,
        sandbox: &Sandbox,
        observed_at: prost_types::Timestamp,
    ) -> Result<AutoLifecycleTouchOutcome, ControllerError> {
        self.lifecycle
            .touch_auto_lifecycle_access_if_started(sandbox, observed_at)
            .await
    }

    /// Forwards to `LifecycleController::rollback`.
    pub async fn rollback(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        id: SandboxId,
        snapshot_name: String,
        auto_restart: bool,
    ) -> Result<serde_json::Value, ControllerError> {
        self.lifecycle
            .rollback(db, sandbox, id, snapshot_name, auto_restart)
            .await
    }

    /// Forwards to `LifecycleController::discard_create`, outside the
    /// gate: the golden reconciler calls it fenced at the epoch its takeover
    /// of an expired create won.
    pub(crate) async fn discard_create(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
    ) -> Result<(), ControllerError> {
        self.lifecycle
            .discard_create(db, sandbox_id, super::lifecycle::CreateDiscard::Takeover)
            .await
    }

    /// Discards a create that failed in this request
    /// (`LifecycleController::discard_create`): deletes the row and tears
    /// down the pod (Absent). When that fails, or a failed substrate call
    /// left work on a node, a plain create's operation stays open for the
    /// reconciler, which discards or quarantines the row at its deadline,
    /// and this request's activation lease is completed. A restoring create
    /// (`restoring`: a fork restored as a new sandbox, whose insert opened a
    /// `restore`) isn't left open: the gate closes its `restore` as failed,
    /// as before H, and the restore's own repairs take the row from there.
    /// Returns whether the row is gone.
    pub(super) async fn discard_failed_create(
        &self,
        db: &Db,
        id: SandboxId,
        lease: Option<pplx_space_substrate::ActivationLeaseCompletion>,
        caller: super::lifecycle::CreateDiscard,
        restoring: bool,
    ) -> bool {
        use pplx_space_substrate::SubstrateAdapter;
        match self.lifecycle.discard_create(db, id, caller).await {
            Ok(()) => true,
            Err(error) => {
                tracing::warn!(
                    sandbox_id = %id, %error, restoring,
                    "failed create's discard failed; a plain create's operation stays open \
                     for the reconciler, a restoring one's closes as failed"
                );
                if !restoring {
                    pplx_space_sandbox_store::lifecycle_lease::leave_open_for_reconciler();
                }
                self.lifecycle
                    .substrate
                    .complete_activation_lease(id, lease)
                    .await;
                false
            }
        }
    }
}

/// The answer of a wake that joined the same wake open and found it landed
/// ([`crate::golden_lifecycle::Gate::guard_joining`]): the body the action answers with
/// once it succeeds.
/// What a wake does, for the gate's join: its action, and whether it waits
/// for the guest's readiness. A blocking wake doesn't join one that returns
/// before the guest is ready, nor the other way around.
/// What a wake joins on: its action, the activity of an implicit one (each
/// activity has its own wake policy, so an implicit wake only joins one for
/// the same activity, never an explicit wake), and whether it blocks.
fn join_key(action: SandboxAction, blocking: bool) -> String {
    let what = match action {
        SandboxAction::ImplicitWake(activity) => format!("{}/{activity:?}", action.as_str()),
        _ => action.as_str().to_owned(),
    };
    if blocking {
        what
    } else {
        format!("{what}/nonblocking")
    }
}

/// `activation` with its ready timeout cut to `left` of the caller's
/// budget, once the gate spent some of it. Whole seconds, rounded up, and
/// at least one: the request's own unit and floor.
fn within_left(
    activation: Option<SandboxActivationRequest>,
    ready_timeout: std::time::Duration,
    left: std::time::Duration,
) -> Option<SandboxActivationRequest> {
    if left >= ready_timeout {
        return activation;
    }
    let secs = left.as_secs() + u64::from(left.subsec_nanos() > 0);
    Some(SandboxActivationRequest {
        blocking: activation.and_then(|activation| activation.blocking),
        ready_timeout_secs: Some(u32::try_from(secs.max(1)).unwrap_or(u32::MAX)),
    })
}

fn joined_wake_body(id: SandboxId, action: SandboxAction) -> serde_json::Value {
    serde_json::json!({"ok": true, "action": action.as_str(), "sandbox_id": id.to_string()})
}

/// Whether `fresh` is no longer the row `proven` was: its lifecycle or its
/// execution (generation, pod) changed, so evidence about `proven`'s
/// resident no longer speaks for it.
pub(super) fn row_moved_on(proven: &Sandbox, fresh: &Sandbox) -> bool {
    fresh.lifecycle != proven.lifecycle
        || fresh.active_execution_generation != proven.active_execution_generation
        || fresh.active_pod_uid != proven.active_pod_uid
}

/// What a resident resume does when the resident it was proven to have is
/// gone by the time the resume reaches it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum IfResidentGone {
    /// Answer the resume's error: an explicit resume never starts or
    /// restores.
    Fail,
    /// Wake the row as it now is, as shared admission admits a wake of it:
    /// a row stopped or torn down meanwhile is refused as a connect refuses
    /// it.
    Wake,
}

impl IfResidentGone {
    /// The action a fallback wake of the row as it now is is admitted as:
    /// the wake it dispatches.
    pub(crate) fn admitted_as(self) -> Option<SandboxAction> {
        match self {
            Self::Fail => None,
            Self::Wake => Some(SandboxAction::Wake),
        }
    }

    /// The fallback a lifecycle operation's resident resume takes: a wake
    /// keeps waking; a resume stays a resume.
    pub(crate) fn for_action(action: pplx_space_public_api::SandboxLifecycleAction) -> Self {
        match action {
            pplx_space_public_api::SandboxLifecycleAction::Wake => Self::Wake,
            _ => Self::Fail,
        }
    }
}
