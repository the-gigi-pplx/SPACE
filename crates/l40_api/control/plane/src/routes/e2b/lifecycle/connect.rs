use pplx_space_public_api_http::metrics::{ResponseKind, ResponseOrigin};
use pplx_space_sandbox_model::SandboxLifecycle;
use pplx_space_sbx_mgr_client::proto::SandboxLifecycleState;
use pplx_space_snapshot_store::upload::SuspendUpload;

use super::shared_core::{self, EcwVerb};
use super::{
    AppState, AuthOrg, ConnectSandboxRequestE2b, ConnectTouchRecovery, E2bApiError,
    ECW_DEFAULT_TEMPLATE_ID, Extension, HeaderMap, Json, LiveKeepaliveTouchOutcome, MatchedEcwHost,
    Path, Sandbox, SandboxApiMetricIdentity, SandboxResponse, SandboxResponseE2b, State,
    build_sandbox_response, client_slot_result, connect_touch_recovery, controller_error,
    deliver_keepalive_touch, ecw_access_scope, federated_grant_required, federated_owner_ref,
    fetch_scoped_sandbox, observed_access_error, optional_request_federated_service_grant,
    persist_request_grant, record_e2b_connect_activation, request_activation_client,
    request_client_id, should_touch_on_connect, should_wake_on_connect,
    teardown_lifecycle_connect_error, touch_observed_at_now,
};

const CONNECT_UNREACHABLE_TOUCH_RETRY_ATTEMPTS: usize = 2;

/// The rows as a wake left them, which the connect's keepalive and answer
/// use instead of what it first read, refused if a teardown landed since.
///
/// Only a wake that didn't reach the runtime (`reached` false) is refused on
/// a terminal node observation: after a restore, the node's cached status
/// from before the suspend may still read terminal until it publishes anew.
async fn reread_woken(
    state: &AppState,
    scope: &super::SandboxAccessScope,
    sandbox_id: &str,
    reached: bool,
) -> Result<(Sandbox, SandboxResponse), E2bApiError> {
    let sandbox = fetch_scoped_sandbox(state, scope, sandbox_id).await?;
    if let Some(err) = teardown_lifecycle_connect_error(&sandbox) {
        return Err(err);
    }
    let native = state
        .sandbox_controller
        .tracked_response(&state.pool, sandbox.clone())
        .await
        .map_err(controller_error)?;
    if let Some(err) = stored_teardown_error(&sandbox, &native) {
        return Err(err);
    }
    // A wake that found the row already woken didn't reach the runtime, so
    // a terminal answer from its node refuses the connect, as on admission.
    if !reached && let Some(err) = observed_access_error(&native) {
        return Err(err);
    }
    Ok((sandbox, native))
}

/// The teardown answer for a stop or delete the native view's own read saw
/// land after the row was read, as the initial connect answers one.
fn stored_teardown_error(sandbox: &Sandbox, native: &SandboxResponse) -> Option<E2bApiError> {
    let stored = native.state_input.stored_lifecycle()?;
    if stored == sandbox.lifecycle {
        return None;
    }
    let mut newer = sandbox.clone();
    stored.clone_into(&mut newer.lifecycle);
    teardown_lifecycle_connect_error(&newer)
}

/// A settled row, its native view, any proven resident state, and whether
/// an upload was settled.
type SettledForWake = (
    Sandbox,
    SandboxResponse,
    Option<SandboxLifecycleState>,
    bool,
);

/// A wake of a `started`, `paused` or finalizing `suspending` row settles
/// its pending suspend upload first, as the connect fence did: the wake goes on from the settled row,
/// refused if a teardown or terminal state landed meanwhile, with the
/// resident state the node proved, so it isn't probed again, and whether
/// there was an upload to settle. A `suspended` or `restoring` row has its
/// committed upload promoted, unwaited; other rows go on as they are.
async fn settle_for_wake(
    state: &AppState,
    target: (&super::SandboxAccessScope, &str),
    sandbox: Sandbox,
    native: SandboxResponse,
    (identity, started): (SandboxApiMetricIdentity, std::time::Instant),
) -> Result<SettledForWake, E2bApiError> {
    let settled = match sandbox.lifecycle.parse() {
        Ok(SandboxLifecycle::Suspending) => {
            match settle_finalizing(state, target, &sandbox, (identity, started)).await? {
                // A suspend that rolled back leaves a started (or paused)
                // row whose upload is settled in turn, so a VM paused in
                // place on its pod is resumed on the node's proof. The
                // rollback moves the row's lifecycle stamp past the
                // capture's registration, so the upload the wait saw is
                // carried, for the same execution, rather than looked up
                // again.
                Some((fresh, pinned))
                    if matches!(
                        fresh.lifecycle.parse(),
                        Ok(SandboxLifecycle::Started | SandboxLifecycle::Paused)
                    ) =>
                {
                    let pinned = pinned.map(|upload| (upload, sandbox.active_execution_generation));
                    let proven = state
                        .sandbox_controller
                        .settle_connect_suspend(
                            &state.pool,
                            &fresh,
                            (identity, started),
                            true,
                            pinned,
                        )
                        .await
                        .map_err(fence_error)?;
                    Some(proven.unwrap_or((fresh, None)))
                }
                other => other.map(|(fresh, _)| (fresh, None)),
            }
        }
        Ok(SandboxLifecycle::Started | SandboxLifecycle::Paused) => state
            .sandbox_controller
            .settle_connect_suspend(&state.pool, &sandbox, (identity, started), true, None)
            .await
            .map_err(fence_error)?,
        Ok(SandboxLifecycle::Suspended | SandboxLifecycle::Restoring) => {
            state
                .sandbox_controller
                .promote_committed_suspend(&state.pool, sandbox.id)
                .await;
            return Ok((sandbox, native, None, false));
        }
        _ => return Ok((sandbox, native, None, false)),
    };
    let Some((settled_row, proof)) = settled else {
        return Ok((sandbox, native, None, false));
    };
    // The settle may have watched a pause's suspend commit before its
    // operation recorded the outcome (its executor may have died in
    // between, to be reclaimed): the queue is read again, so the connect
    // lands after that pause rather than being undone by its retry. A row
    // the hold moved on, or whose resident changed, carries no proof the
    // settle took, nor does one a lifecycle operation moved meanwhile (a
    // suspend that rolled back to `started` on the same execution bumped
    // the lease epoch, and may have left the VM paused in place).
    let fresh = if teardown_lifecycle_connect_error(&settled_row).is_none() {
        let (scope, sandbox_id) = target;
        shared_core::await_pending_suspend(
            &state.pool,
            settled_row.clone(),
            shared_core::wait_deadline(started),
            || fetch_scoped_sandbox(state, scope, sandbox_id),
        )
        .await?
    } else {
        settled_row.clone()
    };
    let proof = proof.filter(|_| {
        fresh.lifecycle == settled_row.lifecycle
            && fresh.active_execution_generation == settled_row.active_execution_generation
            && fresh.active_node_id == settled_row.active_node_id
            && fresh.active_pod_uid == settled_row.active_pod_uid
            && fresh.active_activation_attempt_id == settled_row.active_activation_attempt_id
            && fresh.lease.as_ref().map(|lease| lease.epoch)
                == settled_row.lease.as_ref().map(|lease| lease.epoch)
    });
    if let Some(err) = teardown_lifecycle_connect_error(&fresh) {
        return Err(err);
    }
    let native = state
        .sandbox_controller
        .tracked_response(&state.pool, fresh.clone())
        .await
        .map_err(controller_error)?;
    if let Some(err) = observed_access_error(&native) {
        return Err(err);
    }
    Ok((fresh, native, proof, true))
}

/// A suspend settlement's error, a finalizing one classified as the connect
/// fence classified its retryable 503: a route not ready yet.
fn fence_error(err: crate::controllers::ControllerError) -> E2bApiError {
    let finalizing = err.retry_after_cause()
        == Some(crate::controllers::ControllerRetryAfterCause::SuspendFinalizing);
    let error = controller_error(err);
    if finalizing {
        error.with_classification(ResponseOrigin::Cluster, ResponseKind::RouteNotReady)
    } else {
        error
    }
}

/// The longest a connect waits on a `suspending` row's upload, as the
/// connect fence did, before answering the retryable finalizing 503.
const SUSPEND_FINALIZE_BUDGET: std::time::Duration = std::time::Duration::from_secs(30);

/// A `suspending` row finalizing a suspend no longer open is settled first,
/// as the fence settled it: its upload is waited on (an open suspend isn't
/// while the supersede is on; the wake supersedes it) until the row moves
/// on or the upload is gone.
/// Returns the re-read row once it changed, `None` if nothing was pending
/// and the row is as read. A suspend that rolled back since the row was
/// read moved its lifecycle stamp past the upload's registration, so the
/// row is read again to go on from the newer one.
async fn settle_finalizing(
    state: &AppState,
    (scope, sandbox_id): (&super::SandboxAccessScope, &str),
    sandbox: &Sandbox,
    (identity, started): (SandboxApiMetricIdentity, std::time::Instant),
) -> Result<Option<(Sandbox, Option<SuspendUpload>)>, E2bApiError> {
    let wait = async {
        let UploadWait::Pending(mut pinned) = suspend_upload_wait(state, sandbox).await else {
            let fresh = fetch_scoped_sandbox(state, scope, sandbox_id).await?;
            let moved = fresh.lifecycle != sandbox.lifecycle
                || fresh.active_execution_generation != sandbox.active_execution_generation;
            return Ok(moved.then_some((fresh, None)));
        };
        #[cfg(all(test, feature = "kubernetes"))]
        crate::controllers::sandbox::test_signals::suspend_settle_entered(sandbox.id);
        let mut delay = std::time::Duration::from_millis(100);
        let mut next_hint = tokio::time::Instant::now();
        loop {
            // Helped along as the fence did: a gone pod is retired, and the
            // upload's priority raised, every few seconds.
            if tokio::time::Instant::now() >= next_hint {
                state
                    .sandbox_controller
                    .help_finalizing_suspend(&state.pool, sandbox.id)
                    .await;
                next_hint = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(std::time::Duration::from_secs(1));
            let fresh = fetch_scoped_sandbox(state, scope, sandbox_id).await?;
            if fresh.lifecycle != sandbox.lifecycle
                || fresh.active_execution_generation != sandbox.active_execution_generation
            {
                return Ok(Some((fresh, pinned)));
            }
            match suspend_upload_wait(state, &fresh).await {
                UploadWait::Pending(upload) => pinned = upload.or(pinned),
                // A rollback after the read moved the lifecycle stamp past
                // the upload's registration: the row is read again, so a
                // rolled-back suspend's started row is settled with the pin.
                UploadWait::Settled => {
                    let settled = fetch_scoped_sandbox(state, scope, sandbox_id).await?;
                    return Ok(Some((settled, pinned)));
                }
            }
        }
    };
    let left = pplx_space_sandbox_lifecycle::DEFAULT_BLOCKING_WAIT_TIMEOUT
        .saturating_sub(started.elapsed())
        .min(SUSPEND_FINALIZE_BUDGET);
    match tokio::time::timeout(left, wait).await {
        Ok(settled) => settled,
        Err(_) => {
            crate::controllers::sandbox::record_reconnect_attempt(
                identity,
                &sandbox.lifecycle,
                crate::metrics::sandbox::api::ReconnectOutcome::Rejected,
                crate::metrics::sandbox::api::ReconnectTerminalPhase::Api,
                crate::metrics::sandbox::api::ReconnectReason::Unavailable,
                started,
            );
            Err(fence_error(
                crate::controllers::sandbox::lifecycle::suspend_finalizing(),
            ))
        }
    }
}

/// Whether a `suspending` row's upload is pending, as [`suspend_upload_wait`]
/// reads it.
#[cfg(test)]
async fn suspend_upload_pending(state: &AppState, sandbox: &Sandbox) -> bool {
    matches!(
        suspend_upload_wait(state, sandbox).await,
        UploadWait::Pending(_)
    )
}

/// What a connect waits on for a `suspending` row: a pending upload (the
/// one it read, unless the read failed), or nothing.
enum UploadWait {
    Pending(Option<SuspendUpload>),
    Settled,
}

/// Whether a `suspending` row's upload is pending with no suspend open, and
/// which; an unreadable answer counts as pending, as the fence waited then.
/// With the supersede off
/// ([`crate::golden_lifecycle::Gate::supersedes_captured_suspends`]), an
/// open suspend doesn't release the wait either: the connect waits on its
/// upload, as before the supersede.
async fn suspend_upload_wait(state: &AppState, sandbox: &Sandbox) -> UploadWait {
    if state
        .sandbox_controller
        .golden_lifecycle()
        .supersedes_captured_suspends()
        && matches!(
            pplx_space_sandbox_store::lifecycle_lease::supersede::open_suspend(
                &state.pool,
                sandbox.id
            )
            .await,
            Ok(Some(_))
        )
    {
        return UploadWait::Settled;
    }
    match pplx_space_snapshot_store::upload::reconnect_upload(
        &state.pool,
        sandbox.id,
        sandbox.active_execution_generation,
    )
    .await
    {
        Ok(None) => UploadWait::Settled,
        Ok(Some(upload)) => UploadWait::Pending(Some(upload)),
        Err(_) => UploadWait::Pending(None),
    }
}

/// The timeout a connect answers once its keepalive retries are spent
/// without reaching the runtime, reported as a rejected reconnect.
fn touch_unavailable(
    identity: SandboxApiMetricIdentity,
    sandbox: &Sandbox,
    started: std::time::Instant,
) -> E2bApiError {
    crate::controllers::sandbox::record_reconnect_attempt(
        identity,
        &sandbox.lifecycle,
        crate::metrics::sandbox::api::ReconnectOutcome::Rejected,
        crate::metrics::sandbox::api::ReconnectTerminalPhase::Api,
        crate::metrics::sandbox::api::ReconnectReason::Unavailable,
        started,
    );
    E2bApiError::sandbox_timeout()
        .with_classification(ResponseOrigin::Cluster, ResponseKind::RouteNotReady)
}

const CONNECT_UNREACHABLE_TOUCH_RETRY_DELAY: std::time::Duration =
    std::time::Duration::from_millis(50);
const CONNECT_V2_DEFAULT_TIMEOUT_SECS: u32 = 300;

pub(in crate::routes::e2b) async fn connect_sandbox_v2(
    state: State<AppState>,
    host: MatchedEcwHost,
    org: Extension<AuthOrg>,
    federated: Option<Extension<crate::middleware::auth::AuthFederatedOwner>>,
    sandbox_id: Path<String>,
    headers: HeaderMap,
    body: Option<crate::e2b::E2bJson<ConnectSandboxRequestE2b>>,
) -> Result<Json<SandboxResponseE2b>, E2bApiError> {
    // V2 supplies a five-minute minimum; legacy omission remains an activity-only touch.
    let mut request = body
        .map(|crate::e2b::E2bJson(request)| request)
        .unwrap_or_default();
    let timeout = request.timeout.unwrap_or(CONNECT_V2_DEFAULT_TIMEOUT_SECS);
    if timeout == 0 {
        return Err(E2bApiError::bad_request("Timeout must be greater than 0"));
    }
    request.timeout = Some(timeout);
    connect_sandbox(
        state,
        host,
        org,
        federated,
        sandbox_id,
        headers,
        Some(crate::e2b::E2bJson(request)),
    )
    .await
}

pub(in crate::routes::e2b) async fn connect_sandbox(
    state: State<AppState>,
    host: MatchedEcwHost,
    org: Extension<AuthOrg>,
    federated: Option<Extension<crate::middleware::auth::AuthFederatedOwner>>,
    sandbox_id: Path<String>,
    headers: HeaderMap,
    body: Option<crate::e2b::E2bJson<ConnectSandboxRequestE2b>>,
) -> Result<Json<SandboxResponseE2b>, E2bApiError> {
    tracing::Span::current().record(
        "client_class",
        state
            .client_classification
            .classify(request_client_id(&headers).as_deref())
            .as_str(),
    );
    validate_connect_request(body.as_ref().map(|crate::e2b::E2bJson(request)| *request))?;
    let observed_at = touch_observed_at_now()?;
    let wake_trace = crate::wake_trace::WakeTrace::new();
    // The client's slot is kept past the request for a wake it leaves
    // outstanding on the shared core.
    shared_core::ActivationSlot::scope(crate::wake_trace::scope(
        Some(wake_trace),
        // Keep the large reconnect state machine out of the task-local wrapper's
        // stack frame (including on small integration-test thread stacks).
        Box::pin(connect_sandbox_inner(
            state,
            host,
            org,
            federated,
            sandbox_id,
            headers,
            body,
            observed_at,
        )),
    ))
    .await
}

pub(in crate::routes::e2b) fn validate_connect_request(
    request: Option<ConnectSandboxRequestE2b>,
) -> Result<(), E2bApiError> {
    if matches!(request, Some(request) if request.memory == Some(false)) {
        return Err(E2bApiError::bad_request(
            "unsupported sandbox connect parameter: memory=false",
        ));
    }
    Ok(())
}

// Mirrors the route extractors, retaining one acceptance timestamp across wake.
#[allow(clippy::too_many_arguments)]
pub(in crate::routes::e2b) async fn connect_sandbox_inner(
    State(state): State<AppState>,
    MatchedEcwHost(ecw_host_pair): MatchedEcwHost,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    federated: Option<Extension<crate::middleware::auth::AuthFederatedOwner>>,
    Path(sandbox_id): Path<String>,
    headers: HeaderMap,
    body: Option<crate::e2b::E2bJson<ConnectSandboxRequestE2b>>,
    observed_at: prost_types::Timestamp,
) -> Result<Json<SandboxResponseE2b>, E2bApiError> {
    let wake_trace = crate::wake_trace::current().unwrap_or_else(crate::wake_trace::WakeTrace::new);
    let reconnect_started_at = std::time::Instant::now();
    let client_id = request_client_id(&headers);
    // Reserve a per-client concurrency slot before touching the control plane.
    // Held for the whole handler and released on return, or, on the shared
    // core, kept (and renewed) until a wake it left outstanding ends.
    let client_slot = state
        .client_concurrency
        .try_acquire(
            crate::metrics::sandbox::api::client_limit::Operation::Reconnect,
            client_id.as_deref(),
        )
        .await;
    // Stamp the coarse client class and the limiter's bounded client id onto
    // the metric identity once. They flow through every reconnect emission
    // this handler drives — the route-level rejections below and the
    // controller wake path — so the retry-storm alert can split interactive
    // from cron traffic and name the allowlisted caller behind a storm.
    let reconnect_identity = SandboxApiMetricIdentity::ecw("connect")
        .with_client_class(state.client_classification.classify(client_id.as_deref()))
        .with_client_id(client_slot.client_id());
    // In enforce mode the per-client limiter rejects here, before any
    // control-plane work — and that is exactly the retry-storm traffic.
    // Record it on the authoritative reconnect series (carrying the client
    // class) so the retry-storm alert isn't blind to the rejected fraction
    // once enforcement is on. The lifecycle isn't known yet (the sandbox
    // hasn't been fetched), so it tags as `unknown`.
    let rate_limited = |err: E2bApiError| {
        crate::controllers::sandbox::record_reconnect_attempt(
            reconnect_identity,
            "",
            crate::metrics::sandbox::api::ReconnectOutcome::Rejected,
            crate::metrics::sandbox::api::ReconnectTerminalPhase::Api,
            crate::metrics::sandbox::api::ReconnectReason::RateLimited,
            reconnect_started_at,
        );
        err
    };
    // On the shared core a refused connect may still join the wake its
    // client left outstanding (whose kept slot it would otherwise wait
    // behind); anything else answers the refusal, as it always did.
    let (_client_slot, refused) = match client_slot_result(client_slot) {
        Ok(slot) => (shared_core::ActivationSlot::keep(slot), None),
        Err(err) if state.ecw_shared_core.enabled(EcwVerb::PauseConnect) => (None, Some(err)),
        Err(err) => return Err(rate_limited(err)),
    };
    let federated_owner = federated_owner_ref(&federated);
    // Reconnects renew the persisted federated grant when the request
    // carries one, so long-lived sessions that reconnect without ever calling
    // refresh keep a fresh grant. Parsed before the fetch (matching refresh):
    // an invalid grant is unauthorized regardless of the sandbox.
    let federated_service_grant = optional_request_federated_service_grant(
        &headers,
        federated_owner,
        federated_grant_required(),
    )
    .map_err(|err| refused.clone().map_or(err, rate_limited))?;
    let scope = ecw_access_scope(&org, &federated);
    let mut sandbox = fetch_scoped_sandbox(&state, &scope, &sandbox_id)
        .await
        .map_err(|err| refused.clone().map_or(err, rate_limited))?;
    if let Some(refusal) = refused {
        if shared_core::joinable_wake(&state, &sandbox, client_id.as_deref())
            .await
            .is_none()
        {
            return Err(rate_limited(refusal));
        }
        shared_core::ActivationSlot::join_only(refusal);
    }
    // A pause recorded before this connect lands first, whether or not its
    // waiter is still there: until its suspend opens, the row reads as it
    // did before (or as an earlier restore leaves it), and a keepalive or a
    // joined restore now would be undone by it. The connect goes on from
    // the row the suspend leaves. Any product's queued suspend holds it;
    // with none recorded, a connect goes on as before.
    if teardown_lifecycle_connect_error(&sandbox).is_none() {
        sandbox = shared_core::await_pending_suspend(
            &state.pool,
            sandbox,
            shared_core::wait_deadline(reconnect_started_at),
            || fetch_scoped_sandbox(&state, &scope, &sandbox_id),
        )
        .await?;
    }
    // Informational only: log the connecting client so it shows in Datadog.
    // Never gates control-plane behavior. Metadata persistence is intentionally
    // deferred for now.
    if let Some(client_id) = client_id.as_deref() {
        tracing::info!(
            sandbox_id = %sandbox.id,
            client_id = %client_id,
            "ecw sandbox connect client id",
        );
    }
    let native = match state
        .sandbox_controller
        .tracked_response(&state.pool, sandbox.clone())
        .await
    {
        Ok(native) => native,
        Err(err) => return Err(controller_error(err)),
    };
    if let Some(err) = observed_access_error(&native) {
        crate::controllers::sandbox::record_reconnect_attempt(
            reconnect_identity,
            &sandbox.lifecycle,
            crate::metrics::sandbox::api::ReconnectOutcome::Rejected,
            crate::metrics::sandbox::api::ReconnectTerminalPhase::Api,
            crate::metrics::sandbox::api::ReconnectReason::TerminalLifecycle,
            reconnect_started_at,
        );
        return Err(err);
    }
    if let Some(err) = teardown_lifecycle_connect_error(&sandbox) {
        return Err(err);
    }
    // A connect into a suspending sandbox is a wake too, rather than a touch
    // of a runtime being suspended: with the supersede on, the golden gate
    // supersedes a suspend whose capture landed and answers busy to one
    // still capturing; with it off, the connect first waits on the suspend's
    // upload. A wake that meets one still finalizing settles it and retries.
    let needs_wake = matches!(sandbox.lifecycle.parse(), Ok(SandboxLifecycle::Suspending))
        || should_wake_on_connect(&sandbox, &native);
    // A `started` or `paused` row's suspend upload settles before the grant
    // is renewed, as the fence once did, so a connect its settlement
    // refuses, or whose row a teardown took meanwhile, renews nothing.
    let (sandbox, native, in_place, settled) = if needs_wake {
        settle_for_wake(
            &state,
            (&scope, &sandbox_id),
            sandbox,
            native,
            (reconnect_identity, reconnect_started_at),
        )
        .await?
    } else {
        (sandbox, native, None, false)
    };
    // A settled row may be one a concurrent restore already brought back:
    // only a proven resident, a suspending row or one still needing a wake
    // is woken; the rest gets the ordinary keepalive.
    let needs_wake = needs_wake
        && (!settled
            || in_place.is_some()
            || matches!(sandbox.lifecycle.parse(), Ok(SandboxLifecycle::Suspending))
            || should_wake_on_connect(&sandbox, &native));
    // A connect let through the limiter only to join its client's wake
    // binds it here and joins it in the wake below. One with nothing left
    // to wake, a wake it would run in the request, or no wake left to join
    // answers the limiter's refusal, before it renews or touches anything.
    if let Some(refusal) = shared_core::ActivationSlot::refusal() {
        let joinable = if needs_wake && !connect_wakes_in_request(&sandbox) {
            shared_core::joinable_wake(&state, &sandbox, client_id.as_deref()).await
        } else {
            None
        };
        let Some(operation_id) = joinable else {
            return Err(rate_limited(refusal));
        };
        shared_core::ActivationSlot::bind_join(operation_id);
    }
    // Renewed only once the lifecycle checks pass (and a finalizing suspend
    // settled), so a renewal error cannot preempt their answer and a refused
    // sandbox gets no newer grant, yet before the wake, whose restore may
    // need it to unwrap the rootfs key.
    // Warn-and-continue, unlike refresh: renewal on connect is opportunistic
    // (the headers are optional here during the ramp) and a transient store
    // failure must not kill a reconnect that would otherwise succeed. Refresh
    // remains the enforced renewal path and still propagates.
    if let Err(error) = persist_request_grant(
        &state,
        &sandbox,
        federated_owner,
        federated_service_grant.as_ref(),
    )
    .await
    {
        tracing::warn!(
            sandbox_id = %sandbox.id,
            %error,
            "failed to renew the federated service grant on connect; refresh remains the enforced path"
        );
    }

    let mut touched_by_wake = false;
    let mut wake_attempted = false;
    // Whether a wake of this connect's reached the controller, which then
    // reported the reconnect: one a peer's wake answered didn't.
    let mut wake_reported = false;
    let (sandbox, native) = if needs_wake {
        wake_attempted = true;
        wake_trace.wake_required();
        let woken = wake_for_connect(
            &state,
            &scope,
            &sandbox_id,
            &sandbox,
            (reconnect_identity, reconnect_started_at),
            client_id.as_deref(),
            in_place,
        );
        let (dispatched, reread) = match woken.await {
            Ok(woken) => woken,
            Err(err) => {
                wake_trace.failed();
                return Err(err);
            }
        };
        wake_trace.wake_completed();
        // A wake that found the sandbox already running didn't reach the
        // runtime, so the connect still owes it its keepalive.
        touched_by_wake = dispatched;
        wake_reported = dispatched;
        reread.unwrap_or((sandbox, native))
    } else {
        (sandbox, native)
    };

    let current_policy = native
        .auto_lifecycle
        .as_ref()
        .unwrap_or(&sandbox.auto_lifecycle);
    let requested_timeout_secs = body.and_then(|crate::e2b::E2bJson(request)| request.timeout);
    let connect_should_touch =
        should_touch_on_connect(current_policy, requested_timeout_secs, &native);
    let mut refreshed_response = None;
    if connect_should_touch && !touched_by_wake {
        let mut retries_remaining = CONNECT_UNREACHABLE_TOUCH_RETRY_ATTEMPTS;
        // The rows a retry re-read, which the next touch and the response use.
        let mut retried: Option<(Sandbox, SandboxResponse)> = None;
        loop {
            let (touch_sandbox, touch_native) = retried
                .as_ref()
                .map_or((&sandbox, &native), |(sandbox, native)| (sandbox, native));
            let touch_outcome = deliver_keepalive_touch(
                &state,
                touch_sandbox,
                touch_native,
                observed_at,
                "connect",
            )
            .await?;
            if touch_outcome == LiveKeepaliveTouchOutcome::Delivered {
                refreshed_response = retried;
                break;
            }
            let sandbox = fetch_scoped_sandbox(&state, &scope, &sandbox_id).await?;
            if let Some(err) = teardown_lifecycle_connect_error(&sandbox) {
                return Err(err);
            }
            let native = match state
                .sandbox_controller
                .tracked_response(&state.pool, sandbox.clone())
                .await
            {
                Ok(native) => native,
                Err(err) => return Err(controller_error(err)),
            };
            // A wake this connect already saw answered isn't followed by
            // another behind a suspend that took the row since.
            if wake_attempted {
                refuse_overtaken(&sandbox, &native)?;
            }
            match connect_touch_recovery(touch_outcome, &sandbox, &native, retries_remaining) {
                ConnectTouchRecovery::Wake => {
                    // A recovery wake settles a pending suspend upload too;
                    // a row the settlement found already running again is
                    // touched again, within the same retries.
                    let before = (
                        sandbox.lifecycle.clone(),
                        sandbox.active_execution_generation,
                    );
                    let (sandbox, native, in_place, settled) = settle_for_wake(
                        &state,
                        (&scope, &sandbox_id),
                        sandbox,
                        native,
                        (reconnect_identity, reconnect_started_at),
                    )
                    .await?;
                    // A suspend that landed while the upload settled is
                    // not undone by a second wake either.
                    if settled && wake_attempted {
                        refuse_overtaken(&sandbox, &native)?;
                    }
                    // One the settlement found newly suspending goes through
                    // the wake gate, which supersedes or answers busy (or,
                    // with the supersede off, refuses it for the open
                    // suspend).
                    // Only a row the settlement found moved on (another
                    // execution, or a lifecycle that changed) skips the
                    // repair wake; an unchanged one still gets it.
                    let moved_on = sandbox.lifecycle != before.0
                        || sandbox.active_execution_generation != before.1;
                    if settled
                        && moved_on
                        && in_place.is_none()
                        && !matches!(sandbox.lifecycle.parse(), Ok(SandboxLifecycle::Suspending))
                        && !should_wake_on_connect(&sandbox, &native)
                    {
                        if retries_remaining == 0 {
                            return Err(touch_unavailable(
                                reconnect_identity,
                                &sandbox,
                                reconnect_started_at,
                            ));
                        }
                        retried = Some((sandbox, native));
                        retries_remaining -= 1;
                        continue;
                    }
                    wake_attempted = true;
                    wake_trace.wake_required();
                    let woken = wake_for_connect(
                        &state,
                        &scope,
                        &sandbox_id,
                        &sandbox,
                        (reconnect_identity, reconnect_started_at),
                        client_id.as_deref(),
                        in_place,
                    );
                    let (dispatched, reread) = match woken.await {
                        Ok(woken) => woken,
                        Err(err) => {
                            wake_trace.failed();
                            return Err(err);
                        }
                    };
                    wake_trace.wake_completed();
                    if dispatched {
                        wake_reported = true;
                        break;
                    }
                    // A peer's wake restored it without reaching the
                    // runtime for this connect: touch the sandbox it left,
                    // within the same retries, which bound these too.
                    if retries_remaining == 0 {
                        return Err(touch_unavailable(
                            reconnect_identity,
                            &sandbox,
                            reconnect_started_at,
                        ));
                    }
                    retried = reread;
                    retries_remaining -= 1;
                }
                ConnectTouchRecovery::Timeout => {
                    return Err(touch_unavailable(
                        reconnect_identity,
                        &sandbox,
                        reconnect_started_at,
                    ));
                }
                ConnectTouchRecovery::Continue => {
                    refreshed_response = Some((sandbox, native));
                    break;
                }
                ConnectTouchRecovery::Retry => {
                    retried = Some((sandbox, native));
                    retries_remaining -= 1;
                    tokio::time::sleep(CONNECT_UNREACHABLE_TOUCH_RETRY_DELAY).await;
                }
            }
        }
    }

    let (sandbox, native) = match refreshed_response {
        Some(refreshed) => refreshed,
        // Only a wake changes the rows last read; a delivered keepalive touch
        // updates the runtime alone. Reconnects to running sandboxes are the
        // common case, so skip reading the same rows again.
        None if !wake_attempted => (sandbox, native),
        // A stop or delete queued behind the wake answers as it would have
        // up front, rather than a woken sandbox's credentials.
        None => {
            let woken = reread_woken(&state, &scope, &sandbox_id, wake_reported).await?;
            refuse_overtaken(&woken.0, &woken.1)?;
            woken
        }
    };
    // A newer restore that overtook a wake isn't ready to answer with
    // credentials, whichever rows answer; the connect is retried to join it.
    let restoring = SandboxLifecycle::Restoring.as_str();
    if wake_attempted
        && (sandbox.lifecycle == restoring
            || native.state_input.stored_lifecycle() == Some(restoring))
    {
        return Err(shared_core::in_progress());
    }
    if let Some(timeout) = requested_timeout_secs {
        let until = prost_types::Timestamp {
            seconds: observed_at.seconds.saturating_add(i64::from(timeout)),
            nanos: observed_at.nanos,
        };
        state
            .sandbox_controller
            .update_access_idle_deadline(
                &sandbox,
                observed_at,
                tokio::time::Instant::from_std(reconnect_started_at)
                    + crate::controllers::substrate::NODE_RPC_TIMEOUT,
                pplx_space_sbx_mgr_client::proto::access_idle_update::Operation::ExtendUntil(until),
            )
            .await
            .map_err(controller_error)?;
    }
    let template_id = native
        .template
        .clone()
        .or_else(|| sandbox.template_id.clone())
        .unwrap_or_else(|| ECW_DEFAULT_TEMPLATE_ID.to_string());

    if !wake_reported {
        crate::controllers::sandbox::record_reconnect_attempt(
            reconnect_identity,
            &sandbox.lifecycle,
            crate::metrics::sandbox::api::ReconnectOutcome::Connected,
            crate::metrics::sandbox::api::ReconnectTerminalPhase::NoWake,
            crate::metrics::sandbox::api::ReconnectReason::NoWakeNeeded,
            reconnect_started_at,
        );
    }

    wake_trace.completed(sandbox.active_node_name.as_deref(), wake_attempted);
    Ok(Json(build_sandbox_response(
        &state.ecw_credential_keyring,
        &native,
        template_id,
        Some(ecw_host_pair.host),
        sandbox.ecw_credential_epoch,
    )))
}

/// The connect's wake: a `WakeSandbox` operation on the shared executor,
/// which stamps the activation, when the connect switch is on, and otherwise
/// the in-request wake this route ran before. Either one resumes a VM paused
/// in place on a `started` row, as a native wake would.
///
/// A `started` row this connect found unreachable or not started is a repair,
/// not a lifecycle change: the operation would read the row as running and
/// answer it done, so that one always runs the in-request wake, which
/// re-establishes the runtime. A `suspending` row's wake runs there too:
/// only that wake reaches the gate's supersede of a captured suspend, or
/// its typed busy answer before the capture.
/// A connect's wake, and whether it reached the runtime. One another
/// operation's wake answered leaves the rows as that wake left them, which
/// are re-read and returned. The operation reads a `started` row as woken
/// even when its node still reports the VM paused (a suspend that rolled
/// back leaves one): such a row gets the repair a connect that first found
/// it so runs, once. `in_place` is the resident state the connect's
/// settlement of `sandbox` proved, which its first wake uses as proven.
async fn wake_for_connect(
    state: &AppState,
    scope: &super::SandboxAccessScope,
    sandbox_id: &str,
    sandbox: &Sandbox,
    (identity, started): (SandboxApiMetricIdentity, std::time::Instant),
    client_id: Option<&str>,
    in_place: Option<SandboxLifecycleState>,
) -> Result<(bool, Option<(Sandbox, SandboxResponse)>), E2bApiError> {
    let ran = connect_wake(state, sandbox, identity, client_id, started, in_place).await?;
    if reached_runtime(ran, identity, sandbox, started) {
        return Ok((true, None));
    }
    let (sandbox, native) = reread_woken(state, scope, sandbox_id, false).await?;
    refuse_overtaken(&sandbox, &native)?;
    if !should_wake_on_connect(&sandbox, &native) {
        return Ok((false, Some((sandbox, native))));
    }
    let ran = connect_wake(state, &sandbox, identity, client_id, started, None).await?;
    if reached_runtime(ran, identity, &sandbox, started) {
        return Ok((true, Some((sandbox, native))));
    }
    // A peer finished the wake before this one ran: the rows it left are
    // read again rather than the ones before it. One that still needs a
    // wake (a started row whose node reports it paused, which this second
    // no-op didn't repair) is retried, not answered as connected.
    let (sandbox, native) = reread_woken(state, scope, sandbox_id, false).await?;
    refuse_overtaken(&sandbox, &native)?;
    if should_wake_on_connect(&sandbox, &native) {
        return Err(shared_core::in_progress());
    }
    Ok((false, Some((sandbox, native))))
}

/// A row a suspend took after this connect's wake answered, `suspending`
/// included: it is not woken again behind that suspend, nor answered as
/// connected, so the connect is retried. Only a `started` row (the
/// rolled-back suspend's, which the repair wakes) or a `restoring` one (a
/// peer's wake to join) goes on.
fn refuse_overtaken(sandbox: &Sandbox, native: &SandboxResponse) -> Result<(), E2bApiError> {
    use pplx_space_sandbox_model::SandboxLifecycle;
    let goes_on = [SandboxLifecycle::Started, SandboxLifecycle::Restoring]
        .iter()
        .any(|lifecycle| sandbox.lifecycle == lifecycle.as_str());
    // ECW shows a suspending row as running, so it is named outright.
    let suspending = sandbox.lifecycle == SandboxLifecycle::Suspending.as_str();
    // The native view reads the row again: a suspend that committed between
    // the two reads shows in its stored lifecycle, not the row's.
    let suspended_since = native.state_input.stored_lifecycle().is_some_and(|stored| {
        stored != sandbox.lifecycle
            && [
                SandboxLifecycle::Suspending,
                SandboxLifecycle::Suspended,
                SandboxLifecycle::Paused,
            ]
            .iter()
            .any(|lifecycle| stored == lifecycle.as_str())
    });
    if let Some(err) = stored_teardown_error(sandbox, native) {
        return Err(err);
    }
    if suspending || suspended_since || (should_wake_on_connect(sandbox, native) && !goes_on) {
        return Err(shared_core::in_progress());
    }
    Ok(())
}

/// Whether a wake reached the runtime, which reported the reconnect: one
/// this connect joined reported its owner's, so this one reports its own.
fn reached_runtime(
    ran: shared_core::Ran,
    identity: SandboxApiMetricIdentity,
    sandbox: &Sandbox,
    started: std::time::Instant,
) -> bool {
    use crate::metrics::sandbox::api::{ReconnectOutcome, ReconnectReason, ReconnectTerminalPhase};
    match ran {
        shared_core::Ran::Dispatched => true,
        shared_core::Ran::Joined => {
            crate::controllers::sandbox::record_reconnect_attempt(
                identity,
                &sandbox.lifecycle,
                ReconnectOutcome::WakeSubmitted,
                ReconnectTerminalPhase::Ready,
                ReconnectReason::Ok,
                started,
            );
            true
        }
        shared_core::Ran::AlreadyCompleted => false,
    }
}

async fn connect_wake(
    state: &AppState,
    sandbox: &Sandbox,
    identity: SandboxApiMetricIdentity,
    client_id: Option<&str>,
    started: std::time::Instant,
    in_place: Option<SandboxLifecycleState>,
) -> Result<shared_core::Ran, E2bApiError> {
    let woken = connect_wake_once(state, sandbox, identity, client_id, started, in_place).await;
    let Err(err) = woken else {
        return woken;
    };
    // A stop, delete or failure that landed while the wake waited or was
    // queued answers as it would have up front. The look is held to what is
    // left of the connect's budget, and skipped once none is.
    let left = pplx_space_sandbox_lifecycle::DEFAULT_BLOCKING_WAIT_TIMEOUT
        .saturating_sub(started.elapsed());
    if left.is_zero() {
        return Err(err);
    }
    let look = crate::controllers::sandbox::fetch_sandbox(&state.pool, sandbox.id);
    match tokio::time::timeout(left, look).await {
        Ok(Ok(Some(fresh))) => Err(teardown_lifecycle_connect_error(&fresh).unwrap_or(err)),
        Ok(Ok(None)) => Err(E2bApiError::not_found("Sandbox")),
        // With no row to answer from, a wake admission refused as invalid
        // (a row that stopped after the connect read it) answers not
        // found, as a stopped row does.
        Ok(Err(_)) | Err(_) => Err(unread_wake_refusal(err)),
    }
}

/// A wake's refusal, answered when the connect couldn't read the row
/// again: a wake admission refuses as invalid (`412`) only a row the
/// connect's first read admitted that moved where no wake runs from since,
/// a stopped one, which a connect answers not found.
fn unread_wake_refusal(err: E2bApiError) -> E2bApiError {
    if err.status == axum::http::StatusCode::PRECONDITION_FAILED {
        E2bApiError::not_found("Sandbox")
    } else {
        err
    }
}

/// A `started` row's repair, and a wake into an open suspend: the gate
/// supersedes a suspend that recorded its capture only for the wake it runs
/// in the request, while an operation would queue behind the suspend's own
/// and wait out its upload.
fn connect_wakes_in_request(sandbox: &Sandbox) -> bool {
    use pplx_space_sandbox_model::SandboxLifecycle;
    sandbox.lifecycle == SandboxLifecycle::Started.as_str()
        || sandbox.lifecycle == SandboxLifecycle::Suspending.as_str()
}

async fn connect_wake_once(
    state: &AppState,
    sandbox: &Sandbox,
    identity: SandboxApiMetricIdentity,
    client_id: Option<&str>,
    started: std::time::Instant,
    in_place: Option<SandboxLifecycleState>,
) -> Result<shared_core::Ran, E2bApiError> {
    let in_request = connect_wakes_in_request(sandbox);
    if in_request && let Some(refusal) = shared_core::ActivationSlot::refusal() {
        // Let through the limiter only to join a wake: this one it would
        // run itself.
        return Err(refusal);
    }
    if state.ecw_shared_core.enabled(EcwVerb::PauseConnect) && !in_request {
        return shared_core::run_lifecycle(
            state,
            sandbox.org_id,
            sandbox.id,
            pplx_space_public_api::SandboxLifecycleAction::Wake,
            client_id,
            identity,
            shared_core::wait_deadline(started),
        )
        .await;
    }
    record_e2b_connect_activation(&state.pool, sandbox.id, &sandbox.lifecycle).await?;
    state
        .sandbox_controller
        .connect_wake(
            &state.pool,
            sandbox,
            identity,
            in_place,
            request_activation_client(client_id),
            started,
        )
        .await
        .map(|()| shared_core::Ran::Dispatched)
        .map_err(controller_error)
}

#[cfg(test)]
mod tests;
