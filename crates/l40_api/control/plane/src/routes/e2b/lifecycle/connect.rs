use pplx_space_public_api_http::metrics::{ResponseKind, ResponseOrigin};
use pplx_space_sandbox_model::SandboxLifecycle;

use super::shared_core;
use super::{
    AppState, AuthOrg, ConnectSandboxRequestE2b, ConnectTouchRecovery, E2bApiError,
    ECW_DEFAULT_TEMPLATE_ID, Extension, HeaderMap, Json, LiveKeepaliveTouchOutcome, MatchedEcwHost,
    Path, Sandbox, SandboxApiMetricIdentity, SandboxResponse, SandboxResponseE2b, State,
    build_sandbox_response, client_slot_result, connect_touch_recovery, controller_error,
    deliver_keepalive_touch, ecw_access_scope, federated_grant_required, federated_owner_ref,
    fetch_scoped_sandbox, observed_access_error, optional_request_federated_service_grant,
    persist_request_grant, request_client_id, should_touch_on_connect, should_wake_on_connect,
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
    crate::wake_trace::scope(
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
    )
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
    // Held for the whole handler; released on return.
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
    let _client_slot = match client_slot_result(client_slot) {
        Ok(slot) => slot,
        Err(err) => {
            // In enforce mode the per-client limiter rejects here, before any
            // control-plane work — and that is exactly the retry-storm traffic.
            // Record it on the authoritative reconnect series (carrying the
            // client class) so the retry-storm alert isn't blind to the rejected
            // fraction once enforcement is on. The lifecycle isn't known yet
            // (the sandbox hasn't been fetched), so it tags as `unknown`.
            crate::controllers::sandbox::record_reconnect_attempt(
                reconnect_identity,
                "",
                crate::metrics::sandbox::api::ReconnectOutcome::Rejected,
                crate::metrics::sandbox::api::ReconnectTerminalPhase::Api,
                crate::metrics::sandbox::api::ReconnectReason::RateLimited,
                reconnect_started_at,
            );
            return Err(err);
        }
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
    )?;
    let scope = ecw_access_scope(&org, &federated);
    let mut sandbox = fetch_scoped_sandbox(&state, &scope, &sandbox_id).await?;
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
    // of a runtime being suspended. The wake operation settles what the
    // suspend left as any product's wake does: the gate supersedes a
    // suspend whose capture landed and answers busy to one still
    // capturing, a suspend still finalizing is retried, and a VM a
    // rolled-back suspend left paused in place is resumed on its node.
    let needs_wake = matches!(sandbox.lifecycle.parse(), Ok(SandboxLifecycle::Suspending))
        || should_wake_on_connect(&sandbox, &native);
    // Renewed only once the lifecycle checks pass, so a renewal error
    // cannot preempt their answer and a refused sandbox gets no newer grant,
    // yet before the wake, whose restore may need it to unwrap the rootfs
    // key.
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
                    // A runtime the touch couldn't reach is repaired by a
                    // wake, which settles a pending suspend upload too and
                    // goes through the gate for a row a suspend took since.
                    wake_attempted = true;
                    wake_trace.wake_required();
                    let woken = wake_for_connect(
                        &state,
                        &scope,
                        &sandbox_id,
                        &sandbox,
                        (reconnect_identity, reconnect_started_at),
                        client_id.as_deref(),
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

/// The connect's wake, a `WakeSandbox` operation on the shared executor,
/// and whether it reached the runtime. The executor settles a suspend the
/// row is under, supersedes a captured one, and resumes a VM paused in
/// place, as for a native wake, and repairs a `started` row's runtime. One
/// another operation's wake answered leaves the rows as that wake left
/// them, which are re-read and returned.
async fn wake_for_connect(
    state: &AppState,
    scope: &super::SandboxAccessScope,
    sandbox_id: &str,
    sandbox: &Sandbox,
    (identity, started): (SandboxApiMetricIdentity, std::time::Instant),
    client_id: Option<&str>,
) -> Result<(bool, Option<(Sandbox, SandboxResponse)>), E2bApiError> {
    let ran = connect_wake(state, sandbox, identity, client_id, started).await?;
    if reached_runtime(ran, identity, sandbox, started) {
        return Ok((true, None));
    }
    let (sandbox, native) = reread_woken(state, scope, sandbox_id, false).await?;
    refuse_overtaken(&sandbox, &native)?;
    if !should_wake_on_connect(&sandbox, &native) {
        return Ok((false, Some((sandbox, native))));
    }
    let ran = connect_wake(state, &sandbox, identity, client_id, started).await?;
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
) -> Result<shared_core::Ran, E2bApiError> {
    // A connect wakes a `started` row only when its runtime is unreachable,
    // not started or paused in place: a repair, which the operation runs
    // rather than answering the row running.
    let repair = sandbox.lifecycle == pplx_space_sandbox_model::SandboxLifecycle::Started.as_str();
    let woken = shared_core::run_lifecycle(
        state,
        sandbox.org_id,
        sandbox.id,
        pplx_space_public_api::SandboxLifecycleAction::Wake,
        client_id,
        identity,
        shared_core::wait_deadline(started),
        repair,
    )
    .await;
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

#[cfg(test)]
mod tests;
