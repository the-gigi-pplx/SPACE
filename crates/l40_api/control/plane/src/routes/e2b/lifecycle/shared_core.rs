//! ECW verbs on the public operation engine: the route records the same
//! lifecycle operation a native caller's would, as [`ApiProduct::Ecw`], runs
//! it inline in this process when admission claims it, and waits for its
//! outcome before it answers on the E2B wire ("submit, then wait inline").
//! The shared executor runs the action, sets its activation and stop stamps
//! and charges the activation to the caller's `X-Client-ID`; the route keeps
//! only what the E2B wire needs (its shapes, the connect keepalive and
//! timeout extension).
//!
//! Each verb moves behind its own deploy-time switch ([`EcwSharedCore`]),
//! off by default; off, the verb runs in the request as before. A switch
//! goes on only once every API and dispatcher process runs a release that
//! reads [`ApiProduct::Ecw`] and the payload's `client_id`. That release,
//! with its switches off, is also the rollback floor: a release older than
//! it reads no `ecw` row, so rolling back past it takes every switch off,
//! a drain of queued and running `ecw` operations to zero, and the removal
//! of the retained `ecw` rows first.

use std::time::{Duration, Instant};

use pplx_space_accounts::OrgId;
use pplx_space_public_api::{
    OperationId, OperationState, PublicErrorCode, PublicSandboxId,
    SandboxLifecycleAction as PublicSandboxLifecycleAction,
};
use pplx_space_public_api_http::metrics::{ResponseKind, ResponseOrigin};
use pplx_space_sandbox_model::SandboxId;

use super::{E2bApiError, StatusCode, e2b_operation_failure};
use crate::inline_operations::{InlineAnswer, Settled};
use crate::metrics::operations::InlineAdmissionPath;
use crate::metrics::sandbox::api::{ClientIdTag, SandboxApiMetricIdentity};
use crate::models::Sandbox;
use crate::public_operations::{ApiProduct, CreatePublicOperationResult, PublicOperationStore};
use crate::public_sandbox_operations::SandboxLifecycleOperationPayload;
use crate::routes::AppState;

/// `pause` runs as a `SuspendSandbox` operation and `connect`'s wake as a
/// `WakeSandbox` one. One switch for both: a pause in the request can't
/// order itself behind a wake on the shared core, so the two move
/// together.
pub const PAUSE_CONNECT_ENV: &str = "SPACE_ECW_SHARED_CORE_PAUSE_CONNECT";
/// `DELETE` records its operation as [`ApiProduct::Ecw`] rather than as an
/// actorless native one.
pub const DELETE_ENV: &str = "SPACE_ECW_SHARED_CORE_DELETE";

/// The `reason` an operation expired past its age deadline records.
const OPERATION_DEADLINE_EXCEEDED: &str = "operation_deadline_exceeded";
/// How often a request waiting on an operation another process runs reads
/// its state.
const OPERATION_POLL: Duration = Duration::from_millis(50);
/// The longest a waiter's polls back off to, so many joiners of one slow
/// operation read it a few times a second each rather than twenty.
const OPERATION_POLL_MAX: Duration = Duration::from_millis(250);

/// The answer when an operation outlasts the request's wait: it keeps
/// running, and a retry joins it.
const IN_PROGRESS_RETRY_AFTER: Duration = Duration::from_secs(1);

/// An ECW verb that can run on the shared core.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EcwVerb {
    /// `pause` and `connect`'s wake.
    PauseConnect,
    Delete,
}

/// Which ECW verbs run on the shared core: one deploy-time env switch for
/// pause and connect and one for delete, each off by default, read once at startup. [`Self::enabled`] is the
/// one accessor every route reads, so a flag store can replace the env
/// later without touching the routes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EcwSharedCore {
    pause_connect: bool,
    delete: bool,
}

impl EcwSharedCore {
    pub fn from_env() -> Self {
        Self {
            pause_connect: pplx_space_env_vars::env_flag_var(PAUSE_CONNECT_ENV, false),
            delete: pplx_space_env_vars::env_flag_var(DELETE_ENV, false),
        }
    }

    /// Every verb on, for tests.
    #[cfg(test)]
    pub fn all() -> Self {
        Self {
            pause_connect: true,
            delete: true,
        }
    }

    pub fn enabled(&self, verb: EcwVerb) -> bool {
        match verb {
            EcwVerb::PauseConnect => self.pause_connect,
            EcwVerb::Delete => self.delete,
        }
    }

    /// The product a verb's operations are recorded as.
    pub fn product(&self, verb: EcwVerb) -> ApiProduct {
        if self.enabled(verb) {
            ApiProduct::Ecw
        } else {
            ApiProduct::Native
        }
    }
}

/// The end of an ECW request's wait budget for a request that began at
/// `started`: admission and the wait both stop there.
pub(in crate::routes::e2b) fn wait_deadline(started: Instant) -> tokio::time::Instant {
    tokio::time::Instant::from_std(
        started + pplx_space_sandbox_lifecycle::DEFAULT_BLOCKING_WAIT_TIMEOUT,
    )
}

/// A backstop on how long a connect's client concurrency slot is kept past
/// the request for a wake it left outstanding, well past the operation
/// driver's age deadline: the hold otherwise lasts until the wake ends,
/// renewing the slot's lease as it goes.
const SLOT_HOLD_MAX: Duration = Duration::from_secs(4 * 60 * 60);
/// How often a kept slot reads whether its wakes have ended.
const SLOT_HOLD_POLL: Duration = Duration::from_secs(1);
/// How long a kept slot waits to see a wake whose admission or claim
/// commit was in flight when the request ended: one that never shows by
/// then was rolled back.
const SLOT_COMMIT_GRACE: Duration = Duration::from_secs(30);

tokio::task_local! {
    static ACTIVATION_SLOT: ActivationSlot;
}

/// A connect's client concurrency slot, kept for as long as a wake it
/// started on the shared core stays outstanding: in the request a wake
/// ends with it, but an operation can outlive the request (its waiter's
/// budget ran out, or the client went away), and the slot that admitted
/// it is released only once it ends, so short-lived requests can't run
/// more activations at once than the client's cap.
#[derive(Default)]
pub(in crate::routes::e2b) struct ActivationSlot {
    held: std::sync::Mutex<SlotHeld>,
}

#[derive(Default)]
struct SlotHeld {
    guard: Option<crate::client_concurrency::ClientConcurrencyGuard>,
    /// The wakes this request is admitting or started and hasn't seen end.
    outstanding: Vec<Outstanding>,
    /// The limiter's refusal of a connect let through only to join its
    /// client's outstanding wake: it starts no work of its own, and answers
    /// this where it would.
    join_only: Option<E2bApiError>,
    /// The wake such a connect joins, found before it renewed anything.
    join_target: Option<OperationId>,
}

/// A wake a kept slot covers.
enum Outstanding {
    /// Its admission hadn't answered: a wake of the sandbox shows if it
    /// committed.
    Admitting {
        store: PublicOperationStore,
        org_id: OrgId,
        target_id: String,
        /// Its canonical activation client: a wake joins only that
        /// client's, so another client's wake isn't this one.
        client_id: String,
        /// When its admission began, less a clock margin: a wake requested
        /// before it is another request's, which a canceled admission
        /// doesn't hold a slot for.
        since: time::OffsetDateTime,
    },
    /// The operation it created, which may still be committing.
    Admitted {
        store: PublicOperationStore,
        org_id: OrgId,
        target_id: String,
        operation_id: OperationId,
    },
}

impl Outstanding {
    fn target_id(&self) -> &str {
        match self {
            Self::Admitting { target_id, .. } | Self::Admitted { target_id, .. } => target_id,
        }
    }

    /// What a read shows of the wake.
    async fn read(&self) -> WakeSeen {
        match self {
            Self::Admitting {
                store,
                org_id,
                target_id,
                client_id,
                since,
            } => match store
                .active_ecw_wake(*org_id, target_id, Some(client_id), Some(*since))
                .await
            {
                Ok(Some(_)) => WakeSeen::Active,
                Ok(None) => WakeSeen::Missing,
                Err(_) => WakeSeen::Unread,
            },
            Self::Admitted {
                store,
                org_id,
                operation_id,
                ..
            } => match store.fetch_operation(*org_id, *operation_id).await {
                Ok(Some(operation))
                    if matches!(
                        operation.state,
                        OperationState::Queued | OperationState::Running
                    ) =>
                {
                    WakeSeen::Active
                }
                Ok(Some(_)) => WakeSeen::Ended,
                Ok(None) => WakeSeen::Missing,
                Err(_) => WakeSeen::Unread,
            },
        }
    }

    /// Keep `guard`'s slot until the wake ends, or `until`, renewing its
    /// lease at once and a third of the way through each; `false` once the
    /// limiter let the slot go. A failed read (or renewal) keeps it and
    /// tries again; a wake not yet visible (its commit in flight) gets the
    /// commit grace to show.
    async fn hold(
        &self,
        guard: &crate::client_concurrency::ClientConcurrencyGuard,
        until: tokio::time::Instant,
    ) -> bool {
        let renew_every = guard
            .lease()
            .map_or(SLOT_HOLD_POLL, |lease| (lease / 3).max(SLOT_HOLD_POLL));
        // Renewed at once: the request may have used most of its lease.
        let mut renew_at = tokio::time::Instant::now();
        let mut seen = false;
        let grace = tokio::time::Instant::now() + SLOT_COMMIT_GRACE;
        while tokio::time::Instant::now() < until {
            // Renewed before the read, and the read bounded by the next
            // renewal, so a slow database can't let the lease lapse.
            if tokio::time::Instant::now() >= renew_at {
                match guard.renew().await {
                    Ok(true) => renew_at = tokio::time::Instant::now() + renew_every,
                    Ok(false) => return false,
                    Err(_) => {}
                }
            }
            let read_until = renew_at.max(tokio::time::Instant::now() + SLOT_HOLD_POLL);
            let seen_now = tokio::time::timeout_at(read_until.min(until), self.read())
                .await
                .unwrap_or(WakeSeen::Unread);
            match seen_now {
                WakeSeen::Active => seen = true,
                WakeSeen::Ended => return true,
                WakeSeen::Missing if seen || tokio::time::Instant::now() >= grace => return true,
                WakeSeen::Missing | WakeSeen::Unread => {}
            }
            tokio::time::sleep(SLOT_HOLD_POLL).await;
        }
        true
    }
}

/// What a kept slot's read shows of a wake.
enum WakeSeen {
    /// Queued or running.
    Active,
    /// Terminal.
    Ended,
    /// No visible wake: not committed yet, rolled back, or (by sandbox)
    /// ended.
    Missing,
    /// The read failed.
    Unread,
}

impl ActivationSlot {
    /// Run `request` with a slot it may keep for its wakes.
    pub(in crate::routes::e2b) async fn scope<F: std::future::Future>(request: F) -> F::Output {
        ACTIVATION_SLOT.scope(Self::default(), request).await
    }

    /// Keep `guard` for the request's wakes, when it runs in [`Self::scope`]
    /// and holds a limiter slot; otherwise it is handed back for the caller
    /// to hold.
    pub(in crate::routes::e2b) fn keep(
        guard: crate::client_concurrency::ClientConcurrencyGuard,
    ) -> Option<crate::client_concurrency::ClientConcurrencyGuard> {
        let mut guard = Some(guard);
        if guard
            .as_ref()
            .is_some_and(crate::client_concurrency::ClientConcurrencyGuard::holds_slot)
        {
            let _ = ACTIVATION_SLOT.try_with(|slot| {
                if let Ok(mut held) = slot.held.lock() {
                    held.guard = guard.take();
                }
            });
        }
        guard
    }

    /// Let the request through the limiter's `refusal` only to join its
    /// client's outstanding wakes: one it would start answers `refusal`.
    pub(in crate::routes::e2b) fn join_only(refusal: E2bApiError) {
        let _ = ACTIVATION_SLOT.try_with(|slot| {
            if let Ok(mut held) = slot.held.lock() {
                held.join_only = Some(refusal);
            }
        });
    }

    /// Join `operation_id`, the wake a connect let through only to join
    /// found before renewing anything.
    pub(in crate::routes::e2b) fn bind_join(operation_id: OperationId) {
        let _ = ACTIVATION_SLOT.try_with(|slot| {
            if let Ok(mut held) = slot.held.lock() {
                held.join_target = Some(operation_id);
            }
        });
    }

    fn join_target() -> Option<OperationId> {
        ACTIVATION_SLOT
            .try_with(|slot| slot.held.lock().ok().and_then(|held| held.join_target))
            .ok()
            .flatten()
    }

    /// The refusal a request let through only to join answers in place of
    /// new work.
    pub(in crate::routes::e2b) fn refusal() -> Option<E2bApiError> {
        ACTIVATION_SLOT
            .try_with(|slot| {
                slot.held
                    .lock()
                    .ok()
                    .and_then(|held| held.join_only.clone())
            })
            .ok()
            .flatten()
    }

    /// Record `wake`: admitting before admission commits anything, then
    /// the operation admission created in that mark's place. A wake the
    /// request created earlier for the sandbox stays tracked.
    fn track(wake: Outstanding) {
        let _ = ACTIVATION_SLOT.try_with(|slot| {
            if let Ok(mut held) = slot.held.lock()
                && held.guard.is_some()
            {
                Self::unmark(&mut held, wake.target_id());
                held.outstanding.push(wake);
            }
        });
    }

    /// This admission for `target_id` created no wake: drop its mark, but
    /// not a wake the request created earlier.
    fn not_admitted(target_id: &str) {
        let _ = ACTIVATION_SLOT.try_with(|slot| {
            if let Ok(mut held) = slot.held.lock() {
                Self::unmark(&mut held, target_id);
            }
        });
    }

    fn unmark(held: &mut SlotHeld, target_id: &str) {
        held.outstanding.retain(|tracked| {
            !matches!(tracked, Outstanding::Admitting { .. }) || tracked.target_id() != target_id
        });
    }

    /// The request saw the wake of `target_id` end.
    fn ended(target_id: &str) {
        let _ = ACTIVATION_SLOT.try_with(|slot| {
            if let Ok(mut held) = slot.held.lock() {
                held.outstanding
                    .retain(|tracked| tracked.target_id() != target_id);
            }
        });
    }
}

impl Drop for ActivationSlot {
    fn drop(&mut self) {
        let held = std::mem::take(
            self.held
                .get_mut()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
        let (Some(guard), false) = (held.guard, held.outstanding.is_empty()) else {
            return;
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let outstanding = held.outstanding;
        runtime.spawn(async move {
            let until = tokio::time::Instant::now() + SLOT_HOLD_MAX;
            for wake in &outstanding {
                if !wake.hold(&guard, until).await {
                    break;
                }
            }
            drop(guard);
        });
    }
}

/// The ECW wake of `sandbox` a connect of `client_id` would join (in
/// admission's queue order), for a connect the client limiter refused to
/// join instead.
pub(in crate::routes::e2b) async fn joinable_wake(
    state: &AppState,
    sandbox: &Sandbox,
    client_id: Option<&str>,
) -> Option<OperationId> {
    let client = pplx_space_accounts::ClientId::from_header(client_id);
    let store = PublicOperationStore::new(state.pool.clone());
    let target_id = PublicSandboxId::from(sandbox.id).to_string();
    let lookup = store.joinable_ecw_wake(sandbox.org_id, &target_id, client.as_str());
    tokio::time::timeout(JOINABLE_WAKE_READ, lookup)
        .await
        .ok()
        .and_then(Result::ok)
        .flatten()
}

/// How far a kept slot's admitting mark looks back past its admission's
/// start, for the clock between this process and the database.
const ADMITTING_CLOCK_MARGIN: Duration = Duration::from_secs(1);

/// How long a refused connect reads for a wake to join before answering
/// the refusal.
const JOINABLE_WAKE_READ: Duration = Duration::from_secs(2);

/// What is left of a request's wait budget from `started` for the action
/// it runs after a hold: none to pass while the hold took under a second,
/// so the action keeps its own default, else the whole seconds left; a
/// budget spent answers in progress, and a retry starts afresh.
pub(in crate::routes::e2b) fn remaining_activation(
    started: Instant,
) -> Result<Option<pplx_space_sandbox_lifecycle::reconnect::SandboxActivationRequest>, E2bApiError>
{
    let elapsed = started.elapsed();
    if elapsed < std::time::Duration::from_secs(1) {
        return Ok(None);
    }
    let left = pplx_space_sandbox_lifecycle::DEFAULT_BLOCKING_WAIT_TIMEOUT.saturating_sub(elapsed);
    match u32::try_from(left.as_secs()) {
        Ok(0) | Err(_) => Err(in_progress()),
        Ok(secs) => Ok(Some(
            pplx_space_sandbox_lifecycle::reconnect::SandboxActivationRequest {
                blocking: None,
                ready_timeout_secs: Some(secs),
            },
        )),
    }
}

/// Run `action` on `sandbox` as an ECW lifecycle operation and wait for its
/// outcome until `deadline`, the end of the request's wait budget. `tags`
/// carries the client class and ID the route resolved, which the operation
/// records so whichever process runs it reports the same.
///
/// It joins the sandbox's active operation of the same kind (two connects
/// share one wake, two pauses one suspend), and otherwise records a new one,
/// which admission claims for this process when nothing else for the sandbox
/// is queued or running and a permit is free. Anything else waits for the
/// dispatcher: a missing permit or the organization's inline limit never
/// turns into a 429.
pub(in crate::routes::e2b) async fn run_lifecycle(
    state: &AppState,
    sandbox_org: OrgId,
    sandbox_id: SandboxId,
    action: PublicSandboxLifecycleAction,
    client_id: Option<&str>,
    tags: SandboxApiMetricIdentity,
    deadline: tokio::time::Instant,
) -> Result<Ran, E2bApiError> {
    let public_sandbox_id = PublicSandboxId::from(sandbox_id);
    let target_id = public_sandbox_id.to_string();
    let activation_client = pplx_space_accounts::ClientId::from_header(client_id)
        .as_str()
        .to_owned();
    let payload = SandboxLifecycleOperationPayload {
        sandbox_id: public_sandbox_id,
        action,
        rollback: None,
        wake_activity: None,
        delete_if_idle: None,
        // The canonical activation client, as the executor reads it back
        // (`unknown` for a missing, invalid or reserved header): a wake joins
        // only one for the same client, so two callers admission counts as
        // one client share it.
        client_id: Some(activation_client.clone()),
        // Its tag as the route resolved it, never the raw header: an
        // unlisted caller's stays `unknown`.
        metric_client_id: (tags.client_id != ClientIdTag::UNKNOWN)
            .then(|| tags.client_id.as_str().to_owned()),
        metric_client_class: Some(tags.client_class.as_str().to_owned()),
    }
    .into_json();
    let store = PublicOperationStore::new(state.pool.clone());
    let path = InlineAdmissionPath::EcwLifecycle;
    // A wake keeps the connect's client slot until it ends, here or past
    // the request.
    let wake = matches!(action, PublicSandboxLifecycleAction::Wake);
    let recorded = if wake && let Some(refusal) = ActivationSlot::refusal() {
        // Let through the limiter only to join its client's wake, the one
        // it found before renewing anything; with none bound, it answers
        // the limiter's refusal.
        let Some(operation_id) = ActivationSlot::join_target() else {
            return Err(refusal);
        };
        crate::public_operations::CreateInlinePublicOperationResult::NotCreated(
            CreatePublicOperationResult::Existing(operation_id),
        )
    } else {
        if wake {
            ActivationSlot::track(Outstanding::Admitting {
                store: store.clone(),
                org_id: sandbox_org,
                target_id: target_id.clone(),
                client_id: activation_client,
                since: time::OffsetDateTime::now_utc() - ADMITTING_CLOCK_MARGIN,
            });
        }
        // The request's budget bounds admission too: it may wait on the
        // sandbox's operation lock. Admission cut short commits nothing, or
        // only an operation left queued (its commit was in flight), which the
        // dispatcher runs and a retry joins; a claim handed to the runner
        // commits and runs in its own task either way.
        let admitted = tokio::time::timeout_at(
            deadline,
            store
                // The caller's scope check authorized it; the operation is
                // anchored under the sandbox's owning organization, as an ECW
                // delete is.
                .create_or_join_active_sandbox_operation_claimed_if_sole_active(
                    ApiProduct::Ecw,
                    sandbox_org,
                    action.operation_kind(),
                    &target_id,
                    payload,
                    crate::public_operations::request_traceparent(),
                    state.inline_lifecycle.claim_offer(path),
                ),
        )
        .await
        .map_err(|_| admission_past_budget(sandbox_id, action))?;
        // A store error may follow a commit whose answer was lost: the wake
        // stays tracked as admitting.
        let recorded = admitted.map_err(|error| not_accepted(sandbox_id, &error))?;
        // Admission answered: the slot follows that operation, even while a
        // claim handed to the runner is still committing it.
        let admitted_id = {
            use crate::public_operations::CreateInlinePublicOperationResult as Inline;
            match &recorded {
                Inline::Claimed(claim) => Some(claim.operation().id),
                Inline::Queued(operation_id, _) => Some(*operation_id),
                Inline::NotCreated(_) => None,
            }
        };
        match admitted_id {
            Some(operation_id) if wake => ActivationSlot::track(Outstanding::Admitted {
                store: store.clone(),
                org_id: sandbox_org,
                target_id: target_id.clone(),
                operation_id,
            }),
            Some(_) => {}
            // Nothing created, or another request's wake joined.
            None => ActivationSlot::not_admitted(&target_id),
        }
        recorded
    };
    let Settled {
        recorded,
        execution,
        answer,
    } = tokio::time::timeout_at(
        deadline,
        state
            .inline_lifecycle
            .settle_with_execution(path, &store, recorded),
    )
    .await
    .map_err(|_| admission_past_budget(sandbox_id, action))?
    .map_err(|error| not_accepted(sandbox_id, &error))?;
    // A request that created the operation owns it; one that joined
    // answers from it, but leaves it to its owner.
    let owned = matches!(recorded, CreatePublicOperationResult::Created(_));
    let operation_id = match recorded {
        CreatePublicOperationResult::Created(operation_id)
        | CreatePublicOperationResult::Existing(operation_id) => operation_id,
        CreatePublicOperationResult::IdempotencyConflict { .. }
        | CreatePublicOperationResult::AdmissionDenied => {
            return Err(E2bApiError::internal("Internal server error"));
        }
    };
    // A wake this request joined stamps its own activation intent now,
    // before it waits, and only while that wake is active: a stop queued
    // behind it can't have finished, so the stamp never lands after one.
    if !owned && wake {
        let stamp = joined_activation(&state.pool, sandbox_id, operation_id, &target_id);
        let stamp_deadline = deadline.min(tokio::time::Instant::now() + JOINED_STAMP_BUDGET);
        if tokio::time::timeout_at(stamp_deadline, stamp)
            .await
            .is_err()
        {
            tracing::warn!(%sandbox_id, %operation_id, "joined wake activation stamp timed out");
        }
    }
    // Whether the operation was last seen executing: a wake still converging
    // when the budget ends answers as one whose readiness wait ran out.
    let executing = std::sync::atomic::AtomicBool::new(false);
    let wait = async {
        // This process runs it: its task ends with the execution, which has
        // recorded the outcome, or handed the operation to the dispatcher.
        executing.store(execution.is_some(), std::sync::atomic::Ordering::Relaxed);
        let recorded = match execution {
            Some(execution) => execution.await.unwrap_or_else(|error| {
                tracing::warn!(%operation_id, %sandbox_id, %error, "inline ecw operation task ended abnormally");
                false
            }),
            None => false,
        };
        // A failure this process's execution recorded under its own claim
        // answers as the in-request path translated it, once the store
        // holds it: a failure is terminal, so no later attempt can have
        // replaced it. A claim that went stale, or an outcome that didn't
        // persist, leaves the operation to the dispatcher, whose record
        // answers instead.
        let mut inline = answer
            .filter(|_| recorded)
            .and_then(|mut answer| answer.try_recv().ok())
            .and_then(|answer| inline_failure(&answer));
        // A requeue answers from the latest requeue event, whoever ran its
        // attempt (this process included), so a later attempt's disposition
        // is never answered with an earlier one's: each requeue moves
        // `updated_at`.
        let mut requeue_seen = None;
        let mut events_after = None;
        let mut attempts = Attempts::default();
        // Polls back off, and the last lands just before the deadline, so a
        // result recorded late in the budget still answers.
        let mut poll = OPERATION_POLL;
        let mut back_off = || {
            let now = tokio::time::Instant::now();
            let last_read = deadline
                .checked_sub(OPERATION_POLL)
                .filter(|&last| last > now)
                .unwrap_or(deadline);
            let next = (now + poll).min(last_read);
            poll = (poll * 2).min(OPERATION_POLL_MAX);
            tokio::time::sleep_until(next)
        };
        loop {
            let operation = store
                .fetch_operation(sandbox_org, operation_id)
                .await
                .map_err(|error| {
                    tracing::warn!(%operation_id, %sandbox_id, %error, "failed to observe ecw operation");
                    in_progress()
                })?
                .ok_or_else(|| E2bApiError::internal("Internal server error"))?;
            executing.store(
                operation.state == OperationState::Running,
                std::sync::atomic::Ordering::Relaxed,
            );
            if let Some(error) = inline.take()
                && operation.state == OperationState::Failed
            {
                return Err(error);
            }
            if matches!(
                operation.state,
                OperationState::Succeeded
                    | OperationState::Failed
                    | OperationState::Canceled
                    | OperationState::Expired
            ) {
                ActivationSlot::ended(&target_id);
            }
            match operation.state {
                OperationState::Succeeded => {
                    return Ok(Ran::of(operation.result.as_ref(), owned));
                }
                OperationState::Failed | OperationState::Canceled | OperationState::Expired => {
                    return Err(lifecycle_failure(
                        operation.terminal_error_code,
                        operation.terminal_error.as_ref(),
                        &operation.progress_message,
                    ));
                }
                OperationState::Queued if requeue_seen != Some(operation.updated_at) => {
                    // Observed, and its events read past, only once they
                    // were read and settled.
                    match observe_requeue(
                        &store,
                        sandbox_org,
                        operation_id,
                        owned,
                        &mut events_after,
                        &mut attempts,
                    )
                    .await
                    {
                        Ok(Some(answer)) => return Err(answer),
                        Ok(None) => requeue_seen = Some(operation.updated_at),
                        // A failed read or cancel is retried at the next
                        // poll, from the same cursor.
                        Err(()) => {}
                    }
                    back_off().await;
                }
                OperationState::Queued | OperationState::Running => {
                    back_off().await;
                }
                OperationState::Other(_) => {
                    return Err(E2bApiError::internal("Internal server error"));
                }
            }
        }
    };
    match tokio::time::timeout_at(deadline, wait).await {
        Ok(result) => result,
        Err(_) => {
            tracing::warn!(
                %operation_id,
                %sandbox_id,
                action = action.as_str(),
                "ecw operation remains in progress after the request's wait budget"
            );
            Err(past_budget(
                action,
                executing.load(std::sync::atomic::Ordering::Relaxed),
            ))
        }
    }
}

/// The answer to a request whose budget ended before its operation did. A
/// wake still executing answers as the in-request connect did when its
/// readiness wait, bounded by the same budget, ran out: the SDK's
/// recoverable sandbox timeout. Anything else is still in progress.
fn past_budget(action: PublicSandboxLifecycleAction, executing: bool) -> E2bApiError {
    if executing && matches!(action, PublicSandboxLifecycleAction::Wake) {
        E2bApiError::sandbox_timeout()
            .with_classification(ResponseOrigin::Cluster, ResponseKind::Timeout)
    } else {
        in_progress()
    }
}

/// How a lifecycle operation succeeded: by reaching the runtime, for this
/// request's operation or for one it joined, or by finding its target state
/// already reached, without a runtime call. The execution reports under its
/// operation's identity, so a joiner reports its own request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::routes::e2b) enum Ran {
    Dispatched,
    Joined,
    AlreadyCompleted,
}

impl Ran {
    fn of(result: Option<&pplx_space_public_api::PublicOperationResult>, owned: bool) -> Self {
        let already = match result {
            Some(pplx_space_public_api::PublicOperationResult::Sandbox(result)) => result
                .controller_response
                .as_ref()
                .and_then(|response| response.get("already_completed"))
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false),
            _ => false,
        };
        if already {
            Self::AlreadyCompleted
        } else if owned {
            Self::Dispatched
        } else {
            Self::Joined
        }
    }
}

/// One look at a queued operation's events past `events_after`: the answer
/// its latest requeue gives, once a refusal this request owns was ended
/// (see [`settle_refusal`]), or `None` to keep observing it. The cursor and
/// the attempt history move on only once the events were read and settled.
async fn observe_requeue(
    store: &PublicOperationStore,
    org_id: OrgId,
    operation_id: OperationId,
    owned: bool,
    events_after: &mut Option<i64>,
    attempts: &mut Attempts,
) -> Result<Option<E2bApiError>, ()> {
    let mut read = attempts.clone();
    let (cursor, requeue) =
        requeued_answer(store, org_id, operation_id, *events_after, &mut read).await?;
    let answer = match requeue {
        Some(requeue) => {
            let ends = owned && !read.may_have_dispatched;
            // A claim or a later attempt got there first, or an earlier
            // attempt may still land: its record answers.
            settle_refusal(store, org_id, operation_id, ends, &requeue)
                .await?
                .then_some(requeue.answer)
        }
        None => None,
    };
    *events_after = cursor;
    *attempts = read;
    Ok(answer)
}

/// The E2B answer to the latest requeue of `operation_id` since
/// `events_after`, if its cause has one: a rate limit's 429 with the
/// requeue's `Retry-After` (its stored progress is the controller's message,
/// as the request answered it), and a node RPC timeout the SDK's retryable
/// timeout. Any other requeue, or one whose events can't be read, is waited
/// out.
async fn requeued_answer(
    store: &PublicOperationStore,
    org_id: OrgId,
    operation_id: OperationId,
    mut events_after: Option<i64>,
    attempts: &mut Attempts,
) -> Result<(Option<i64>, Option<Requeue>), ()> {
    use pplx_space_public_api::PublicOperationEventType;
    // Every page since the last look, so only a requeue that is still the
    // operation's latest disposition answers: a claim or completion
    // recorded after it, between the state read and this one, leaves the
    // operation to be observed on.
    let mut latest = None;
    loop {
        let Some(events) = store
            .fetch_operation_events(org_id, operation_id, events_after, REQUEUE_EVENTS_PAGE)
            .await
            .map_err(
                |error| tracing::warn!(%operation_id, %error, "failed to read ecw operation events"),
            )?
        else {
            // Gone: the operation's own read answers that.
            return Ok((events_after, None));
        };
        let Some(last) = events.last() else {
            break;
        };
        events_after = Some(last.sequence);
        for event in &events {
            attempts.record(event.event_type, &event.event);
        }
        latest = (last.event_type == PublicOperationEventType::Requeued)
            .then(|| (last.event.clone(), last.sequence));
        if events.len() < REQUEUE_EVENTS_PAGE_LEN {
            break;
        }
    }
    // The requeue's own message, which the event carries with its cause:
    // the operation's progress message may already be a later attempt's.
    let requeue = latest.and_then(|(event, sequence)| {
        Some(Requeue {
            answer: caused_answer(&event, REQUEUED_MESSAGE)?,
            event,
            sequence,
        })
    });
    Ok((events_after, requeue))
}

/// What an operation's history, read so far, says about its attempts:
/// whether any of them may have reached the node. A typed refusal (a rate
/// limit from admission or the live cap, the gate's busy answer, recorded
/// with `refused_before_dispatch`) proves only that its own attempt didn't,
/// so a refused operation is ended only when every claim, the latest
/// included, was refused that way. A requeue recorded without that proof
/// (a node's bare 429, an older executor's) or with any other cause (a
/// timeout after dispatch), or a claim taken while an earlier one never
/// recorded its disposition (a lease that lapsed mid-call), leaves a
/// mutation that may still land, and the operation is observed to its own
/// end instead.
#[derive(Clone, Default)]
struct Attempts {
    claim_open: bool,
    may_have_dispatched: bool,
}

impl Attempts {
    fn record(
        &mut self,
        event_type: pplx_space_public_api::PublicOperationEventType,
        event: &serde_json::Value,
    ) {
        use crate::public_sandbox_operations::{LIFECYCLE_BUSY_CAUSE, RATE_LIMITED_CAUSE};
        use pplx_space_public_api::PublicOperationEventType;
        match event_type {
            PublicOperationEventType::Claimed => {
                self.may_have_dispatched |= self.claim_open;
                self.claim_open = true;
            }
            PublicOperationEventType::Requeued => {
                // Its cause alone isn't proof: a node's bare 429 may have
                // landed. Only the executor's typed refusal is.
                let refused = matches!(
                    event.get("cause").and_then(serde_json::Value::as_str),
                    Some(RATE_LIMITED_CAUSE | LIFECYCLE_BUSY_CAUSE)
                ) && event
                    .get(crate::public_sandbox_operations::REFUSED_BEFORE_DISPATCH)
                    .and_then(serde_json::Value::as_bool)
                    == Some(true);
                self.may_have_dispatched |= !refused;
                self.claim_open = false;
            }
            _ => {}
        }
    }
}

/// A requeue that answers: its answer, its event and the event's sequence.
struct Requeue {
    answer: E2bApiError,
    event: serde_json::Value,
    sequence: i64,
}

/// Whether a requeue whose `event` answers may be answered. A rate limit or
/// the gate's busy refusal refused the attempt before anything opened or
/// any node call, so the operation is ended first if this request owns it,
/// and the dispatcher never wakes or pauses the sandbox after its caller
/// was told 429 or 409. Its terminal error is the requeue's, which answers
/// any joiner the same way. A claim that got there first leaves it running
/// (`false`), as does an earlier attempt that may have reached the node
/// (`owned` is then false: nothing ends it); a timeout's requeue stays queued for the dispatcher, whose
/// retry or the reconciler settles what the node did.
async fn settle_refusal(
    store: &PublicOperationStore,
    org_id: OrgId,
    operation_id: OperationId,
    owned: bool,
    requeue: &Requeue,
) -> Result<bool, ()> {
    let event = &requeue.event;
    use crate::public_sandbox_operations::{LIFECYCLE_BUSY_CAUSE, RATE_LIMITED_CAUSE};
    let cause = event.get("cause").and_then(serde_json::Value::as_str);
    if !matches!(cause, Some(RATE_LIMITED_CAUSE | LIFECYCLE_BUSY_CAUSE)) {
        return Ok(true);
    }
    // A joiner can't end what its owner may still be waiting on: it waits
    // for the operation's own disposition instead.
    if !owned {
        return Ok(false);
    }
    let message = event
        .get("message")
        .and_then(serde_json::Value::as_str)
        .unwrap_or(REQUEUED_MESSAGE)
        .to_owned();
    store
        .cancel_unclaimed_operation(
            org_id,
            operation_id,
            requeue.sequence,
            &message,
            PublicErrorCode::OperationFailed,
            event.clone(),
        )
        .await
        .map_err(
            |error| tracing::warn!(%operation_id, %error, "failed to end refused ecw operation"),
        )
}

/// What a requeue answers when its event carries no message of its own.
const REQUEUED_MESSAGE: &str = "sandbox operation rate limited; retry later";

/// How many events one read for a requeue takes; an operation records a
/// handful per attempt.
const REQUEUE_EVENTS_PAGE: i64 = 100;
const REQUEUE_EVENTS_PAGE_LEN: usize = 100;

/// The E2B answer a stored `cause` has (a requeue event's, or a terminal
/// error's once the retries ran out): a node RPC timeout is the SDK's
/// retryable timeout, and a rate limit its 429 with the recorded
/// `retry_after_secs` (at least a second) and the event's own `message`,
/// else `fallback`. Any other cause has none.
fn caused_answer(event: &serde_json::Value, fallback: &str) -> Option<E2bApiError> {
    let cause = event.get("cause").and_then(serde_json::Value::as_str)?;
    let timeout_origin = match cause {
        crate::public_sandbox_operations::NODE_RPC_TIMEOUT_CAUSE => Some(ResponseOrigin::Node),
        crate::public_sandbox_operations::CONVERGENCE_TIMEOUT_CAUSE => {
            Some(ResponseOrigin::Cluster)
        }
        _ => None,
    };
    if let Some(origin) = timeout_origin {
        return Some(
            E2bApiError::sandbox_timeout().with_classification(origin, ResponseKind::Timeout),
        );
    }
    let (status, kind) = match cause {
        crate::public_sandbox_operations::RATE_LIMITED_CAUSE => {
            (StatusCode::TOO_MANY_REQUESTS, ResponseKind::Admission)
        }
        // The gate's typed busy refusal, as the in-request path answered it.
        crate::public_sandbox_operations::LIFECYCLE_BUSY_CAUSE => {
            (StatusCode::CONFLICT, ResponseKind::BackendStatus)
        }
        _ => return None,
    };
    let retry_after = event
        .get("retry_after_secs")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(1)
        .max(1);
    Some(
        E2bApiError::new(
            status,
            event
                .get("message")
                .and_then(serde_json::Value::as_str)
                .unwrap_or(fallback),
        )
        .with_classification(ResponseOrigin::Cluster, kind)
        .with_retry_after(Duration::from_secs(retry_after)),
    )
}

/// The E2B answer to an inline execution that failed, as the in-request
/// path translated its controller error: a 429 first, as the operation
/// records it, then the error's own translation (its timeouts, lock
/// contention and SDK-recoverable refusals). Anything else answers from the
/// store.
fn inline_failure(answer: &InlineAnswer) -> Option<E2bApiError> {
    if answer.result.state != OperationState::Failed {
        return None;
    }
    let error = answer
        .cause
        .as_ref()?
        .downcast_ref::<crate::controllers::ControllerError>()?;
    Some(
        super::super::translate::rate_limited_e2b_error(error)
            .unwrap_or_else(|| super::super::translate::controller_error(error.clone())),
    )
}

/// A lifecycle operation's terminal failure on the E2B wire, with the
/// translations the in-request path makes for the SDK: a sandbox found not
/// running, or one that can't wake for access, is the retryable timeout the
/// SDK recovers from, not a 409 or 412.
fn lifecycle_failure(
    code: Option<PublicErrorCode>,
    terminal_error: Option<&serde_json::Value>,
    progress_message: &str,
) -> E2bApiError {
    // Whoever ran it, a node RPC or convergence timeout answers the SDK's
    // retryable timeout and a rate limit its 429, as the in-request path
    // did, also once the retries the operation took for them ran out.
    let message = terminal_error
        .and_then(|json| json.get("message"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or(progress_message);
    // An operation that expired past its age deadline before it started (or
    // between deferred retries) never finished: a retry submits it again,
    // whatever cause its last attempt carried.
    if terminal_error
        .and_then(|json| json.get("reason"))
        .and_then(serde_json::Value::as_str)
        == Some(OPERATION_DEADLINE_EXCEEDED)
    {
        return in_progress();
    }
    if let Some(answer) = terminal_error.and_then(|json| caused_answer(json, message)) {
        return answer;
    }
    // Causes a requeue waited out, until the retries ran out, answered as
    // the in-request translation answered the controller's error: its
    // contention, its 503 with any hint, and a 500 generically, wherever
    // the operation ran.
    use crate::public_sandbox_operations::{
        INTERNAL_CAUSE, LOCK_CONTENDED_CAUSE, UNAVAILABLE_CAUSE,
    };
    let cause = terminal_error
        .and_then(|json| json.get("cause"))
        .and_then(serde_json::Value::as_str);
    match cause {
        Some(LOCK_CONTENDED_CAUSE) => return E2bApiError::lock_contention(),
        Some(UNAVAILABLE_CAUSE) => {
            let unavailable = E2bApiError::new(StatusCode::SERVICE_UNAVAILABLE, message)
                .with_classification(ResponseOrigin::Cluster, ResponseKind::BackendStatus);
            let retry_after = terminal_error
                .and_then(|json| json.get("retry_after_secs"))
                .and_then(serde_json::Value::as_u64);
            return match retry_after {
                Some(secs) => unavailable.with_retry_after(Duration::from_secs(secs.max(1))),
                None => unavailable,
            };
        }
        Some(INTERNAL_CAUSE) => {
            tracing::warn!(%message, "ecw lifecycle operation failed");
            return E2bApiError::new(StatusCode::INTERNAL_SERVER_ERROR, "Internal server error")
                .with_classification(ResponseOrigin::Cluster, ResponseKind::BackendStatus);
        }
        _ => {}
    }
    let mut failure = e2b_operation_failure(code, terminal_error, progress_message);
    if failure.status == StatusCode::INTERNAL_SERVER_ERROR {
        // The stored message is the controller's, which may carry internal
        // diagnostics; the in-request path answered it generically too.
        tracing::warn!(message = %failure.message, "ecw lifecycle operation failed");
        failure.message = "Internal server error".to_string();
    }
    if super::super::translate::is_sdk_recoverable_lifecycle_failure(failure.status, message) {
        return E2bApiError::sandbox_timeout()
            .with_classification(ResponseOrigin::Cluster, ResponseKind::RouteNotReady);
    }
    failure
}

/// Wait, until `deadline`, for every suspend recorded on the sandbox
/// before the connect, so a connect lands after a pause recorded before it, even
/// one whose waiter already answered: until a suspend opens, the row reads
/// as it did before (or as an earlier operation leaves it), and a
/// keepalive or a joined restore would be undone by it. `reread` reads the
/// row again. The wait holds while any suspend is queued, and while one
/// runs that hasn't opened its own suspend on the row (a suspend open
/// there under another operation's key doesn't count); it ends with the
/// row once none is queued and any running one is open, which the connect
/// settles as any other suspend, the supersede included. Another
/// operation's move of the row doesn't end it. A wait that outlasts the
/// budget, its reads included, answers in progress, and a retry waits
/// again. Any product's queued suspend holds it, native ones included:
/// each lands on the row before a connect that reads it after.
/// A row shared admission refuses a connect to isn't held: the connect
/// answers it as admission maps it.
pub(in crate::routes::e2b) async fn await_pending_suspend<F, Fut>(
    db: &pplx_space_postgres_pool::Db,
    sandbox: Sandbox,
    deadline: tokio::time::Instant,
    reread: F,
) -> Result<Sandbox, E2bApiError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<Sandbox, E2bApiError>>,
{
    hold_for_suspends(db, sandbox, deadline, reread, false).await
}

/// [`await_pending_suspend`] for a resume, which doesn't settle a suspend
/// the way a connect does but restores after it: it holds until every
/// earlier suspend has ended or a restore superseded it, not only until
/// it opens, so a suspend whose executor died after committing can't be
/// reclaimed after the restore and undo it.
pub(in crate::routes::e2b) async fn await_ended_suspends<F, Fut>(
    db: &pplx_space_postgres_pool::Db,
    sandbox: Sandbox,
    deadline: tokio::time::Instant,
    reread: F,
) -> Result<Sandbox, E2bApiError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<Sandbox, E2bApiError>>,
{
    hold_for_suspends(db, sandbox, deadline, reread, true).await
}

async fn hold_for_suspends<F, Fut>(
    db: &pplx_space_postgres_pool::Db,
    sandbox: Sandbox,
    deadline: tokio::time::Instant,
    mut reread: F,
    until_ended: bool,
) -> Result<Sandbox, E2bApiError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<Sandbox, E2bApiError>>,
{
    let target_id = PublicSandboxId::from(sandbox.id).to_string();
    let (org_id, sandbox_id) = (sandbox.org_id, sandbox.id);
    let ahead = || async {
        pplx_space_sandbox_store::lifecycle_lease::supersede::suspends_ahead(
            db,
            sandbox_id,
            org_id,
            &target_id,
            pplx_space_public_api::PUBLIC_OPERATION_ID_PREFIX,
        )
        .await
        .map(|(queued, unopened, unsettled, epoch)| {
            (queued || unopened || (until_ended && unsettled), epoch)
        })
        .map_err(|error| {
            tracing::warn!(%sandbox_id, %error, "failed to read pending suspend operation");
            in_progress()
        })
    };
    let wait = async {
        let mut poll = OPERATION_POLL;
        loop {
            let (pending, epoch) = ahead().await?;
            // The row is read after the queue, so a suspend that ended or
            // opened before the queue read shows in it: the connect goes on
            // from a row no older than what the queue says. The queue is
            // read again after the row, so a suspend whose open rolled back
            // in between, to retry, is waited for rather than missed.
            // The lease's epoch is compared across the two queue reads, so
            // a suspend that rolled back and reopened between them, which
            // the row read in between missed, is waited for again.
            let current = reread().await?;
            if !pending && ahead().await? == (false, epoch) {
                return Ok(current);
            }
            // A row the verb refuses is answered as it is: a resume's
            // bring-up admission, which restores a stopped row, or a
            // connect's.
            let refused = if until_ended {
                super::bring_up_refused(&current)
            } else {
                super::teardown_lifecycle_connect_error(&current).is_some()
            };
            if refused {
                return Ok(current);
            }
            tokio::time::sleep(poll).await;
            poll = (poll * 2).min(OPERATION_POLL_MAX);
        }
    };
    tokio::time::timeout_at(deadline, wait)
        .await
        .unwrap_or_else(|_| {
            tracing::warn!(%sandbox_id, "connect outlasted a pending suspend operation");
            Err(in_progress())
        })
}

/// Wait, until `deadline`, while an ECW wake of `sandbox` is queued or
/// running, for a pause that runs in the request while another process's
/// connect may run on the shared core (only in the window a switch
/// rollout leaves between replicas): a wake that lost its claim would
/// otherwise be reclaimed after the pause and undo it. With no wake
/// pending the pause runs as on main. A wake still pending at the
/// deadline, or a failed read, answers the retryable in-progress `503`,
/// since the pause can't be ordered after it.
pub(in crate::routes::e2b) async fn await_pending_wake(
    db: &pplx_space_postgres_pool::Db,
    sandbox: &Sandbox,
    deadline: tokio::time::Instant,
) -> Result<(), E2bApiError> {
    let target_id = PublicSandboxId::from(sandbox.id).to_string();
    let (org_id, sandbox_id) = (sandbox.org_id, sandbox.id);
    let store = PublicOperationStore::new(db.clone());
    let wait = async {
        let mut poll = OPERATION_POLL;
        loop {
            match store.active_ecw_wake(org_id, &target_id, None, None).await {
                Ok(None) => return Ok(()),
                Ok(Some(_)) => {}
                Err(error) => {
                    tracing::warn!(%sandbox_id, %error, "failed to read pending wake operation");
                    return Err(in_progress());
                }
            }
            tokio::time::sleep(poll).await;
            poll = (poll * 2).min(OPERATION_POLL_MAX);
        }
    };
    tokio::time::timeout_at(deadline, wait)
        .await
        .unwrap_or_else(|_| {
            tracing::warn!(%sandbox_id, "pause outlasted a pending wake operation");
            Err(in_progress())
        })
}

pub(in crate::routes::e2b) fn in_progress() -> E2bApiError {
    E2bApiError::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "Sandbox operation is still in progress; retry the request",
    )
    .with_classification(ResponseOrigin::Api, ResponseKind::RouteNotReady)
    .with_retry_after(IN_PROGRESS_RETRY_AFTER)
}

/// Admission that outlasted the request's budget: nothing it recorded runs
/// without the dispatcher, and a retry joins whatever it did record.
fn admission_past_budget(
    sandbox_id: SandboxId,
    action: PublicSandboxLifecycleAction,
) -> E2bApiError {
    tracing::warn!(
        %sandbox_id,
        action = action.as_str(),
        "ecw operation admission outlasted the request's wait budget"
    );
    in_progress()
}

/// Admission's failure: nothing durable was recorded, so a retry is safe.
fn not_accepted(
    sandbox_id: SandboxId,
    error: &crate::public_operations::PublicOperationStoreError,
) -> E2bApiError {
    tracing::error!(%sandbox_id, %error, "failed to record ecw lifecycle operation");
    E2bApiError::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "Sandbox operation was not accepted; retry the request",
    )
    .with_classification(ResponseOrigin::Api, ResponseKind::Internal)
    .with_retry_after(IN_PROGRESS_RETRY_AFTER)
}

/// How long a joining connect spends on its best-effort activation stamp,
/// its database calls included, before it goes on to observe the wake.
const JOINED_STAMP_BUDGET: Duration = Duration::from_secs(2);

/// A connect that joined another's wake still stamps its own activation
/// intent, as joining an in-flight restore did in the request: the
/// runtime-upgrade fence reads the latest one. Warn-only, like that join.
async fn joined_activation(
    db: &pplx_space_postgres_pool::Db,
    sandbox_id: SandboxId,
    operation_id: OperationId,
    target_id: &str,
) {
    use pplx_space_sandbox_store::external_lifecycle_timestamps::{
        JoiningStamp, record_external_activated_joining,
    };
    // The sandbox row is skipped while another writer holds it, so the
    // stamp never waits on it holding the wake's lock: it retries briefly,
    // backing off, for its own short budget, then lets the wait go on.
    const RETRY_MAX: Duration = Duration::from_millis(250);
    let give_up = tokio::time::Instant::now() + JOINED_STAMP_BUDGET;
    let mut retry = Duration::from_millis(25);
    loop {
        let stamped =
            record_external_activated_joining(db, sandbox_id, operation_id.as_uuid(), target_id);
        match stamped.await {
            Ok(JoiningStamp::Stamped | JoiningStamp::WakeEnded) => return,
            Ok(JoiningStamp::RowBusy) if tokio::time::Instant::now() + retry < give_up => {
                tokio::time::sleep(retry).await;
                retry = (retry * 2).min(RETRY_MAX);
            }
            Ok(JoiningStamp::RowBusy) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    "sandbox row stayed busy; skipped the joining activation timestamp"
                );
                return;
            }
            Err(error) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    %error,
                    "failed to record external sandbox activation timestamp while joining a wake"
                );
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests;
