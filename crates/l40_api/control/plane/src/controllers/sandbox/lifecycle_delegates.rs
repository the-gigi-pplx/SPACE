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

/// What a wake of a legacy `created` row answers.
pub(crate) const UNFINISHED_CREATE_MESSAGE: &str =
    "sandbox never finished being created; delete it and create a new one";

/// Refuses a lifecycle action on a legacy `created` row before the gate
/// opens anything or the node is called: one that would bring it up (start,
/// wake, resume, restore) and one that would move its runtime (pause,
/// suspend, checkpoint, stop, kill), whose settle no longer matches a
/// `created` row, so the node's result couldn't be recorded. Rollback isn't
/// an action here; its own route refuses the same way.
/// `created` isn't a golden state, and a row still holding it is a create
/// that never finished, which the reconciler discards rather than boots. A
/// `409` with no `Retry-After`, since retrying can't help; delete still
/// works.
pub(crate) fn refuse_unfinished_create(
    lifecycle: Option<SandboxLifecycle>,
    action: SandboxAction,
) -> Result<(), ControllerError> {
    use SandboxAction as A;
    let moves_the_runtime = matches!(
        action,
        A::Start
            | A::Wake
            | A::ImplicitWake(_)
            | A::Resume
            | A::Restore
            | A::Pause
            | A::Suspend
            | A::Checkpoint
            | A::Stop
            | A::Kill
    );
    if lifecycle == Some(SandboxLifecycle::Created) && moves_the_runtime {
        return Err(ControllerError::conflict(UNFINISHED_CREATE_MESSAGE));
    }
    Ok(())
}

/// [`refuse_unfinished_create`] for an implicit wake (spaced access, a port
/// exposure, a control verb's fallback wake): they bypass
/// [`SandboxController::action`] and would otherwise bring a legacy
/// `created` row up with no activation charge, since `created` no longer
/// counts as a wake.
pub(crate) fn refuse_access_to_unfinished_create(sandbox: &Sandbox) -> Result<(), ControllerError> {
    refuse_unfinished_create(stored_lifecycle(Some(sandbox)), SandboxAction::Wake)
}

/// How long an in-request connect retries a wake that met a suspend still
/// finalizing, from the connect's start: the hold the connect gave it before.
const SUSPEND_FINALIZING_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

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
        refuse_unfinished_create(stored_lifecycle(sandbox), action)?;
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

    /// A connect's settlement of a `started` or `paused` row's suspend
    /// upload ([`Self::settle_pending_suspend`]), held to what is left of the
    /// connect's budget, which a wake this connect answered from first may
    /// have mostly spent. A settlement that fails refuses the reconnect,
    /// recorded here, before any attempt reports it.
    pub(crate) async fn settle_connect_suspend(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        (identity, started): (SandboxApiMetricIdentity, std::time::Instant),
        paused_too: bool,
        pinned: Option<super::upload_priority::PinnedUpload>,
    ) -> Result<
        Option<(
            Sandbox,
            Option<pplx_space_sbx_mgr_client::proto::SandboxLifecycleState>,
        )>,
        ControllerError,
    > {
        let left = pplx_space_sandbox_lifecycle::DEFAULT_BLOCKING_WAIT_TIMEOUT
            .saturating_sub(started.elapsed());
        tokio::time::timeout(
            left,
            self.settle_pending_suspend_pinned(db, sandbox, paused_too, pinned),
        )
        .await
        .unwrap_or_else(|_| Err(super::lifecycle::suspend_finalizing()))
        .inspect_err(|_| {
            use crate::metrics::sandbox::api::{
                ReconnectOutcome, ReconnectReason, ReconnectTerminalPhase,
            };
            super::record_reconnect_attempt(
                identity,
                &sandbox.lifecycle,
                ReconnectOutcome::Rejected,
                ReconnectTerminalPhase::Api,
                ReconnectReason::Unavailable,
                started,
            );
        })
    }

    /// An ECW connect's wake, run in the request: through the golden gate,
    /// which supersedes a suspend whose capture landed and answers busy to
    /// one still capturing, on the connect's own budget. A suspend still
    /// finalizing is retried, as a wake operation is redelivered, for up to
    /// [`SUSPEND_FINALIZING_WAIT`] of that budget.
    pub(crate) async fn connect_wake(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        identity: SandboxApiMetricIdentity,
        in_place: Option<pplx_space_sbx_mgr_client::proto::SandboxLifecycleState>,
        client: ActivationClient,
        started: std::time::Instant,
    ) -> Result<(), ControllerError> {
        let mut current = std::borrow::Cow::Borrowed(sandbox);
        let mut in_place = in_place;
        // A suspend proof that fails refuses the reconnect here, before any
        // attempt reports it.
        let settled = if in_place.is_none() {
            // A paused row's upload the route settled before it renewed the
            // grant; a `started` row settles here unless its proof came in.
            self.settle_connect_suspend(db, sandbox, (identity, started), false, None)
                .await?
        } else {
            None
        };
        if let Some((fresh, proof)) = settled {
            // A proven resident runs its own arm: a VM paused in place
            // resumes on its node, and a running one is only kept alive.
            in_place = proof;
            current = std::borrow::Cow::Owned(fresh);
        }
        // The row a wait handed back may have stopped meanwhile.
        refuse_unless_connect_may_wake(&current)?;
        let mut delay = std::time::Duration::from_millis(100);
        // An upload seen in flight earns one more try once it stops being
        // so: it may just have committed, which the next wake settles. The
        // first finalizing answer is itself such a sighting.
        let mut was_uploading = true;
        let deadline =
            tokio::time::Instant::now() + SUSPEND_FINALIZING_WAIT.saturating_sub(started.elapsed());
        // The reconnect reports of the attempt last retried past: the
        // connect reports only its last attempt, which a return reports.
        let mut retried: Option<super::reconnect_hold::Held> = None;
        // The upload of the suspend a try met in flight, for its execution:
        // a rollback moves the lifecycle stamp past its registration, so
        // only the copy read here still names it afterwards.
        let mut pinned: Option<super::upload_priority::PinnedUpload> = None;
        loop {
            let (result, held) = super::reconnect_hold::held(self.connect_wake_once(
                db,
                &current,
                identity,
                in_place,
                client.clone(),
                started,
            ))
            .await;
            if let Some(superseded) = retried.take() {
                superseded.discard();
            }
            match result {
                Err(err)
                    if super::lifecycle::is_suspend_finalizing(&err)
                        && tokio::time::Instant::now() + delay < deadline =>
                {
                    retried = Some(held);
                    let generation = current.active_execution_generation;
                    if let Ok(Ok(Some(upload))) = tokio::time::timeout_at(
                        deadline,
                        pplx_space_snapshot_store::upload::reconnect_upload(
                            db, current.id, generation,
                        ),
                    )
                    .await
                    {
                        pinned = Some((upload, generation));
                    }
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(std::time::Duration::from_secs(1));
                    // The retry's lookups are held to what is left of the
                    // wait, as the wait itself is: past it, the finalizing
                    // answer stands.
                    let looked = tokio::time::timeout_at(deadline, async {
                        let fresh = super::fetch_sandbox(db, sandbox.id).await.ok()??;
                        let settling =
                            super::lifecycle_controller::LifecycleController::suspend_still_settling(
                                db, &fresh,
                            )
                            .await;
                        Some((fresh, settling))
                    })
                    .await;
                    let Ok(Some((fresh, settling))) = looked else {
                        return Err(err);
                    };
                    if !(settling || was_uploading) {
                        return Err(err);
                    }
                    was_uploading = settling;
                    let mut fresh = fresh;
                    // A proof is of the row it was asked of: once that row
                    // moved on (its suspend committed, or another execution
                    // took over), the next try wakes the row as it now is,
                    // or proves it afresh below.
                    if in_place.is_some() && row_moved_on(&current, &fresh) {
                        in_place = None;
                    }
                    // A suspend that rolled back meanwhile leaves a `started`
                    // row, on the same execution and pod, whose VM may be
                    // paused in place: only the node's proof, asked again of
                    // the fresh row within what is left of the budget,
                    // resumes it rather than a generic wake. A successor
                    // execution, or a wake already open on the sandbox, is
                    // another wake's, which this one joins.
                    // A proof the budget cuts short stays the retryable
                    // finalizing answer: an unproven row never takes it.
                    if in_place.is_none()
                        && rolled_back_in_place(sandbox, &fresh)
                        && tokio::time::timeout_at(
                            deadline,
                            no_lifecycle_operation_open(db, &fresh),
                        )
                        .await
                        .map_err(|_| super::lifecycle::suspend_finalizing())??
                        && let Some((settled, proof)) = tokio::time::timeout_at(
                            deadline,
                            self.settle_pending_suspend_pinned(db, &fresh, false, pinned),
                        )
                        .await
                        .map_err(|_| super::lifecycle::suspend_finalizing())??
                    {
                        in_place = proof;
                        fresh = settled;
                    }
                    refuse_unless_connect_may_wake(&fresh)?;
                    current = std::borrow::Cow::Owned(fresh);
                }
                result => return result,
            }
        }
    }

    async fn connect_wake_once(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        identity: SandboxApiMetricIdentity,
        in_place: Option<pplx_space_sbx_mgr_client::proto::SandboxLifecycleState>,
        client: ActivationClient,
        started: std::time::Instant,
    ) -> Result<(), ControllerError> {
        use crate::metrics::sandbox::api::{
            ReconnectOutcome as Outcome, ReconnectReason as Reason, ReconnectTerminalPhase as Phase,
        };
        use AutoLifecycleTouchOutcome::{AlreadyCurrent, Applied, Disabled};
        use pplx_space_sbx_mgr_client::proto::SandboxLifecycleState;
        let stored = stored_lifecycle(Some(sandbox));
        refuse_unfinished_create(stored, SandboxAction::Wake)?;
        let run = |action| self.gated_wake(db, sandbox, identity, action, client.clone(), started);
        let now = std::time::SystemTime::now();
        let result = match in_place {
            Some(SandboxLifecycleState::Started) => self
                .touch_auto_lifecycle_access_if_started(sandbox, now.into())
                .await
                .and_then(|outcome| match outcome {
                    Applied | AlreadyCurrent | Disabled => Ok(()),
                    _ => Err(ControllerError::service_unavailable(
                        "resident keepalive failed",
                    )),
                }),
            // The resume opens its operation before its node calls, so the
            // connect's budget isn't a timeout around the gate, which would
            // drop the gate after the open and leave the operation open
            // until its deadline. It bounds the gate's reads (`within`
            // above), the open's wait for the row's lock and the node calls
            // (the resume's own arm), and the gate closes what opened.
            Some(SandboxLifecycleState::Paused) => {
                let (result, reported) = Box::pin(self.resume_or_wake(
                    db,
                    sandbox,
                    identity,
                    client.clone(),
                    started,
                    IfResidentGone::WakeUnlessStopped,
                ))
                .await;
                // A fallback wake reported its own reconnect.
                if reported {
                    return result;
                }
                result
            }
            _ => return Box::pin(run(SandboxAction::Wake)).await,
        };
        let (outcome, phase, reason) = if result.is_err() {
            (Outcome::WakeFailed, Phase::Api, Reason::Unavailable)
        } else if in_place == Some(SandboxLifecycleState::Started) {
            (Outcome::Connected, Phase::NoWake, Reason::NoWakeNeeded)
        } else {
            (Outcome::WakeSubmitted, Phase::Ready, Reason::Ok)
        };
        use super::record_reconnect_attempt as record;
        let initial = &sandbox.lifecycle;
        record(identity, initial, outcome, phase, reason, started);
        result
    }

    /// A wake or resume run in the request through the golden gate, on the
    /// budget left from `started`: it supersedes a suspend whose capture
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
    /// pod: the resident, generation-fenced resume a connect runs, for any
    /// product's wake.
    pub(crate) async fn resume_paused_in_place(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        identity: SandboxApiMetricIdentity,
        client: ActivationClient,
        if_gone: IfResidentGone,
        reports_reconnect: bool,
    ) -> Result<(), ControllerError> {
        use crate::metrics::sandbox::api::{
            ReconnectOutcome as Outcome, ReconnectReason as Reason, ReconnectTerminalPhase as Phase,
        };
        let started = std::time::Instant::now();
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
        if if_gone == IfResidentGone::WakeUnlessStopped
            && let Err(refused) = refuse_unless_connect_may_wake(&fresh)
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

/// A connect's wake refuses a row a stop, delete or failure reached while
/// it waited: waking it would start it. The route answers the refusal as it
/// would have answered the row up front.
fn refuse_unless_connect_may_wake(sandbox: &Sandbox) -> Result<(), ControllerError> {
    if super::connect_may_wake(&sandbox.lifecycle) {
        Ok(())
    } else {
        Err(ControllerError::not_found("sandbox"))
    }
}

/// What a resident resume does when the resident it was proven to have is
/// gone by the time the resume reaches it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum IfResidentGone {
    /// Answer the resume's error: an explicit resume never starts or
    /// restores.
    Fail,
    /// Wake the row as it now is, whatever its state.
    Wake,
    /// Wake the row as it now is unless it was stopped or torn down, which
    /// a connect refuses.
    WakeUnlessStopped,
}

impl IfResidentGone {
    /// The fallback a lifecycle operation's resident resume takes: a wake
    /// keeps waking, under its caller's policy; a resume stays a resume.
    pub(crate) fn for_action(
        action: pplx_space_public_api::SandboxLifecycleAction,
        wake_may_start: bool,
    ) -> Self {
        match action {
            pplx_space_public_api::SandboxLifecycleAction::Wake if wake_may_start => Self::Wake,
            pplx_space_public_api::SandboxLifecycleAction::Wake => Self::WakeUnlessStopped,
            _ => Self::Fail,
        }
    }
}

/// Whether `fresh` is `original`'s execution back on `started` with the same
/// pod, as a suspend that rolled back leaves it.
fn rolled_back_in_place(original: &Sandbox, fresh: &Sandbox) -> bool {
    fresh.lifecycle == "started"
        && original.lifecycle != "started"
        && fresh.active_execution_generation == original.active_execution_generation
        && fresh.active_pod_uid.is_some()
        && fresh.active_pod_uid == original.active_pod_uid
}

/// Whether no lifecycle operation is open on `sandbox`'s lease: one that is
/// open is another caller's wake, which a generic wake joins.
async fn no_lifecycle_operation_open(db: &Db, sandbox: &Sandbox) -> Result<bool, ControllerError> {
    use pplx_space_sandbox_store::lifecycle_lease::{Peeked, peek};
    match peek(db, sandbox.id).await {
        Ok(peeked) => Ok(peeked == Peeked::Free),
        Err(error) => {
            tracing::warn!(sandbox_id = %sandbox.id, %error, "failed to read lifecycle lease");
            Err(super::lifecycle::suspend_finalizing())
        }
    }
}
