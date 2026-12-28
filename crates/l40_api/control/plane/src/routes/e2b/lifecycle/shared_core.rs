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
//! reads [`ApiProduct::Ecw`] and the payload's `client_id`.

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
use crate::public_operation_driver::OperationExecutionResult;
use crate::public_operations::{
    ApiProduct, CreatePublicOperationResult, PublicOperationRequeueReason, PublicOperationStore,
};
use crate::public_sandbox_operations::SandboxLifecycleOperationPayload;
use crate::routes::AppState;

/// `pause` runs as a `SuspendSandbox` operation.
pub const PAUSE_ENV: &str = "SPACE_ECW_SHARED_CORE_PAUSE";
/// `connect`'s wake runs as a `WakeSandbox` operation.
pub const CONNECT_ENV: &str = "SPACE_ECW_SHARED_CORE_CONNECT";
/// `DELETE` records its operation as [`ApiProduct::Ecw`] rather than as an
/// actorless native one.
pub const DELETE_ENV: &str = "SPACE_ECW_SHARED_CORE_DELETE";

/// How often a request waiting on an operation another process runs reads
/// its state.
const OPERATION_POLL: Duration = Duration::from_millis(50);
/// The answer when an operation outlasts the request's wait: it keeps
/// running, and a retry joins it.
const IN_PROGRESS_RETRY_AFTER: Duration = Duration::from_secs(1);

/// An ECW verb that can run on the shared core.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EcwVerb {
    Pause,
    Connect,
    Delete,
}

/// Which ECW verbs run on the shared core: one deploy-time env switch per
/// verb, each off by default, read once at startup. [`Self::enabled`] is the
/// one accessor every route reads, so a flag store can replace the env
/// later without touching the routes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EcwSharedCore {
    pause: bool,
    connect: bool,
    delete: bool,
}

impl EcwSharedCore {
    pub fn from_env() -> Self {
        Self {
            pause: pplx_space_env_vars::env_flag_var(PAUSE_ENV, false),
            connect: pplx_space_env_vars::env_flag_var(CONNECT_ENV, false),
            delete: pplx_space_env_vars::env_flag_var(DELETE_ENV, false),
        }
    }

    /// Every verb on, for tests.
    #[cfg(test)]
    pub fn all() -> Self {
        Self {
            pause: true,
            connect: true,
            delete: true,
        }
    }

    pub fn enabled(&self, verb: EcwVerb) -> bool {
        match verb {
            EcwVerb::Pause => self.pause,
            EcwVerb::Connect => self.connect,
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
        client_id: Some(
            pplx_space_accounts::ClientId::from_header(client_id)
                .as_str()
                .to_owned(),
        ),
        // Its tag as the route resolved it, never the raw header: an
        // unlisted caller's stays `unknown`.
        metric_client_id: (tags.client_id != ClientIdTag::UNKNOWN)
            .then(|| tags.client_id.as_str().to_owned()),
        metric_client_class: Some(tags.client_class.as_str().to_owned()),
    }
    .into_json();
    let store = PublicOperationStore::new(state.pool.clone());
    let path = InlineAdmissionPath::EcwLifecycle;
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
    let recorded = admitted.map_err(|error| not_accepted(sandbox_id, &error))?;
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
    let operation_id = match recorded {
        CreatePublicOperationResult::Created(operation_id)
        | CreatePublicOperationResult::Existing(operation_id) => operation_id,
        CreatePublicOperationResult::IdempotencyConflict { .. }
        | CreatePublicOperationResult::AdmissionDenied => {
            return Err(E2bApiError::internal("Internal server error"));
        }
    };
    let wait = async {
        // This process runs it: its task ends with the execution, which has
        // recorded the outcome, or handed the operation to the dispatcher.
        let recorded = match execution {
            Some(execution) => execution.await.unwrap_or_else(|error| {
                tracing::warn!(%operation_id, %sandbox_id, %error, "inline ecw operation task ended abnormally");
                false
            }),
            None => false,
        };
        // What this process's execution answered decides the E2B answer
        // as the in-request path would have, once it recorded that outcome
        // under its own claim and the store still holds it: a claim that
        // went stale, or an outcome that didn't persist, leaves the
        // operation to the dispatcher, whose record answers instead. A
        // requeue it recorded isn't claimable again before its backoff, so
        // the store's queued state right after is that requeue.
        let mut inline = answer
            .filter(|_| recorded)
            .and_then(|mut answer| answer.try_recv().ok())
            .and_then(|answer| inline_answer(&answer).map(|error| (answer.result.state, error)));
        // Whoever ran the last attempt, its requeue's cause answers as the
        // inline answer would: each requeue moves `updated_at`.
        let mut requeue_seen = None;
        let mut events_after = None;
        loop {
            let operation = store
                .fetch_operation(sandbox_org, operation_id)
                .await
                .map_err(|error| {
                    tracing::warn!(%operation_id, %sandbox_id, %error, "failed to observe ecw operation");
                    in_progress()
                })?
                .ok_or_else(|| E2bApiError::internal("Internal server error"))?;
            if let Some((state, error)) = inline.take()
                && state == operation.state
            {
                return Err(error);
            }
            match operation.state {
                OperationState::Succeeded => return Ok(Ran::of(operation.result.as_ref())),
                OperationState::Failed | OperationState::Canceled | OperationState::Expired => {
                    return Err(lifecycle_failure(
                        operation.terminal_error_code,
                        operation.terminal_error.as_ref(),
                        &operation.progress_message,
                    ));
                }
                OperationState::Queued if requeue_seen != Some(operation.updated_at) => {
                    requeue_seen = Some(operation.updated_at);
                    if let Some(answered) =
                        requeued_answer(&store, sandbox_org, operation_id, &mut events_after).await
                    {
                        return Err(answered);
                    }
                    tokio::time::sleep(OPERATION_POLL).await;
                }
                OperationState::Queued | OperationState::Running => {
                    tokio::time::sleep(OPERATION_POLL).await;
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
            Err(in_progress())
        }
    }
}

/// How a lifecycle operation succeeded: by reaching the runtime, or by
/// finding its target state already reached, without a runtime call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::routes::e2b) enum Ran {
    Dispatched,
    AlreadyCompleted,
}

impl Ran {
    fn of(result: Option<&pplx_space_public_api::PublicOperationResult>) -> Self {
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
        } else {
            Self::Dispatched
        }
    }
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
    events_after: &mut Option<i64>,
) -> Option<E2bApiError> {
    use pplx_space_public_api::PublicOperationEventType;
    // Every page since the last look, so the latest requeue is the one
    // answered, however many an operation deferred without an attempt
    // recorded meanwhile.
    let mut latest = None;
    loop {
        let events = store
            .fetch_operation_events(org_id, operation_id, *events_after, REQUEUE_EVENTS_PAGE)
            .await
            .map_err(
                |error| tracing::warn!(%operation_id, %error, "failed to read ecw operation events"),
            )
            .ok()??;
        let Some(last) = events.last() else {
            break;
        };
        *events_after = Some(last.sequence);
        if let Some(requeued) = events
            .iter()
            .rev()
            .find(|event| event.event_type == PublicOperationEventType::Requeued)
        {
            latest = Some(requeued.event.clone());
        }
        if events.len() < REQUEUE_EVENTS_PAGE_LEN {
            break;
        }
    }
    // The requeue's own message, which the event carries with its cause:
    // the operation's progress message may already be a later attempt's.
    caused_answer(&latest?, REQUEUED_MESSAGE)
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
    if cause == crate::public_sandbox_operations::NODE_RPC_TIMEOUT_CAUSE {
        return Some(
            E2bApiError::sandbox_timeout()
                .with_classification(ResponseOrigin::Cluster, ResponseKind::Timeout),
        );
    }
    if cause != crate::public_sandbox_operations::RATE_LIMITED_CAUSE {
        return None;
    }
    let retry_after = event
        .get("retry_after_secs")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(1)
        .max(1);
    Some(
        E2bApiError::new(
            StatusCode::TOO_MANY_REQUESTS,
            event
                .get("message")
                .and_then(serde_json::Value::as_str)
                .unwrap_or(fallback),
        )
        .with_classification(ResponseOrigin::Cluster, ResponseKind::Admission)
        .with_retry_after(Duration::from_secs(retry_after)),
    )
}

/// The E2B answer to an inline execution that didn't succeed, if it has
/// one before the operation does: a failure is the controller error's own
/// translation (its timeouts, lock contention and SDK-recoverable refusals),
/// and a retry the answer the request gave at once: the SDK-recoverable
/// timeout for a node RPC or convergence timeout, and the 429 of a rate
/// limit or admission refusal (cluster activation admission, a client's
/// live cap). The operation stays queued for a retry to join. Any other
/// retry, a deferred wait included, is waited out.
fn inline_answer(answer: &InlineAnswer) -> Option<E2bApiError> {
    let cause = answer
        .cause
        .as_ref()
        .and_then(|cause| cause.downcast_ref::<crate::controllers::ControllerError>());
    match (answer.result.state.clone(), cause) {
        // A 429 first, as the operation records it, so a waiter in another
        // process answers the same.
        (OperationState::Failed, Some(error)) => Some(
            super::super::translate::rate_limited_e2b_error(error)
                .unwrap_or_else(|| super::super::translate::controller_error(error.clone())),
        ),
        // A wait a step handed back to the dispatcher is waited out: the
        // request's budget, not the step's grace, bounds it.
        (OperationState::Queued, Some(_))
            if answer.result.requeue_reason == PublicOperationRequeueReason::RetryDeferred =>
        {
            None
        }
        (OperationState::Queued, Some(error)) => {
            super::super::translate::queued_controller_answer(error)
        }
        _ => backpressured(&answer.result),
    }
}

/// The 429 a cluster activation admission rejection answers on the E2B
/// wire, when that is why an execution went back to the queue.
fn backpressured(answer: &OperationExecutionResult) -> Option<E2bApiError> {
    if answer.state != OperationState::Queued
        || answer.requeue_reason != PublicOperationRequeueReason::ActivationBackpressure
    {
        return None;
    }
    let error = E2bApiError::new(
        StatusCode::TOO_MANY_REQUESTS,
        answer.progress_message.clone(),
    )
    .with_classification(ResponseOrigin::Cluster, ResponseKind::Admission);
    Some(match answer.retry_after {
        Some(retry_after) => error.with_retry_after(retry_after),
        None => error,
    })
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
    if let Some(answer) = terminal_error.and_then(|json| caused_answer(json, message)) {
        return answer;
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

fn in_progress() -> E2bApiError {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::public_operation_driver::PublicOperationExecutionResult;

    /// A wake that cluster activation admission sent back to the queue
    /// answers 429 with its `Retry-After`, as the in-request path does; any
    /// other requeue is waited out.
    #[test]
    fn activation_backpressure_answers_429() {
        let backoff = Duration::from_secs(3);
        let answer = OperationExecutionResult::from(
            PublicOperationExecutionResult::retry("activation admission rejected", backoff)
                .with_backpressure(),
        );
        let error = backpressured(&answer).expect("backpressure answers 429");
        assert_eq!(error.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(error.kind, ResponseKind::Admission);
        assert_eq!(error.retry_after(), Some(backoff));

        let plain = OperationExecutionResult::from(PublicOperationExecutionResult::retry(
            "node busy",
            backoff,
        ));
        assert!(backpressured(&plain).is_none());
    }

    /// A controller error behind an inline execution answers as the
    /// in-request path translated it: a node RPC timeout that failed the
    /// operation is the SDK's retryable sandbox timeout, a live-cap 429 that
    /// sent it back to the queue is a 429 with `Retry-After`, and any other
    /// retry is waited out.
    #[test]
    fn an_inline_cause_answers_as_the_request_did() {
        use crate::controllers::ControllerError;
        let answered = |result: PublicOperationExecutionResult, error: ControllerError| {
            inline_answer(&InlineAnswer {
                result: result.into(),
                cause: Some(std::sync::Arc::new(error)),
            })
        };
        let failed = PublicOperationExecutionResult::failed(
            "sandbox lifecycle action failed",
            PublicErrorCode::OperationFailed,
            serde_json::json!({ "message": "node rpc timed out" }),
        );
        let timeout = answered(
            failed,
            ControllerError::new(StatusCode::GATEWAY_TIMEOUT, "node rpc timed out"),
        )
        .expect("a failure answers");
        assert_eq!(timeout.status, E2bApiError::sandbox_timeout().status);

        let backoff = Duration::from_secs(5);
        let live_cap = answered(
            PublicOperationExecutionResult::retry("live cap", backoff),
            ControllerError::rate_limited("live sandbox cap reached")
                .with_retry_after_header(backoff),
        )
        .expect("a rate limit answers");
        assert_eq!(live_cap.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(live_cap.retry_after(), Some(backoff));

        assert!(
            answered(
                PublicOperationExecutionResult::retry("busy", backoff),
                ControllerError::service_unavailable("node busy"),
            )
            .is_none()
        );
    }

    /// A requeue another process recorded answers as the inline answer
    /// would: a rate limit is its 429 with the requeue's `Retry-After` and
    /// the controller's message, and a node RPC timeout the SDK's retryable
    /// timeout. Any other requeue is waited out.
    #[test]
    fn a_requeue_cause_answers_as_the_inline_answer() {
        use crate::public_sandbox_operations::{NODE_RPC_TIMEOUT_CAUSE, RATE_LIMITED_CAUSE};
        let event = |cause: Option<&str>| {
            let mut event = serde_json::json!({ "state": "queued", "retry_after_secs": 4 });
            if let (Some(cause), Some(fields)) = (cause, event.as_object_mut()) {
                fields.insert("cause".to_owned(), cause.into());
            }
            event
        };
        let limited = caused_answer(&event(Some(RATE_LIMITED_CAUSE)), "live sandbox cap reached")
            .expect("a rate limit answers");
        assert_eq!(limited.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(limited.message, "live sandbox cap reached");
        assert_eq!(limited.retry_after(), Some(Duration::from_secs(4)));
        let timed_out = caused_answer(&event(Some(NODE_RPC_TIMEOUT_CAUSE)), "deadline exceeded")
            .expect("a timeout answers");
        assert_eq!(timed_out.status, E2bApiError::sandbox_timeout().status);
        let mut own = event(Some(RATE_LIMITED_CAUSE));
        if let Some(fields) = own.as_object_mut() {
            fields.insert("message".to_owned(), "org activation limit reached".into());
        }
        let own = caused_answer(&own, "a later attempt's progress").expect("a rate limit answers");
        assert_eq!(
            own.message, "org activation limit reached",
            "a requeue answers with its own message, not the operation's latest"
        );
        assert!(caused_answer(&event(None), "sandbox lifecycle lock is held").is_none());
        assert!(caused_answer(&event(Some("node_draining_v2")), "draining").is_none());
    }

    /// A rate limit whose retries ran out terminalizes as an internal
    /// failure that keeps its cause and hint: its waiter answers the 429
    /// with the recorded `Retry-After` and the controller's message, not a
    /// generic 500. A timeout's does the same with the SDK's timeout.
    #[test]
    fn a_terminalized_retry_answers_as_its_cause() {
        use crate::public_sandbox_operations::{NODE_RPC_TIMEOUT_CAUSE, RATE_LIMITED_CAUSE};
        let terminal = serde_json::json!({
            "cause": RATE_LIMITED_CAUSE,
            "retry_after_secs": 7,
            "message": "live sandbox cap reached",
        });
        let limited = lifecycle_failure(
            Some(PublicErrorCode::Internal),
            Some(&terminal),
            "retry budget exhausted",
        );
        assert_eq!(limited.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(limited.message, "live sandbox cap reached");
        assert_eq!(limited.retry_after(), Some(Duration::from_secs(7)));
        let terminal = serde_json::json!({ "cause": NODE_RPC_TIMEOUT_CAUSE, "message": "x" });
        let timed_out = lifecycle_failure(Some(PublicErrorCode::Internal), Some(&terminal), "x");
        assert_eq!(timed_out.status, E2bApiError::sandbox_timeout().status);
        let terminal = serde_json::json!({ "message": "boom at 10.0.0.1" });
        let internal = lifecycle_failure(Some(PublicErrorCode::Internal), Some(&terminal), "x");
        assert_eq!(internal.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(internal.message, "Internal server error");
    }

    /// A wait a step handed back to the dispatcher (a restore claim still
    /// fenced past the deferral grace) is waited out inline, and its record
    /// answers a joiner as no timeout either.
    #[tokio::test]
    async fn a_deferred_wait_is_waited_out() {
        use crate::controllers::ControllerError;
        let deferral = crate::retry_deferral::RetryDeferral::new();
        let mut answer = crate::retry_deferral::scope(Some(deferral.clone()), async {
            assert!(crate::retry_deferral::defer_retry_wait("test"));
            crate::public_sandbox_operations::ecw_wake_answer_for_test(
                ControllerError::service_unavailable(
                    "restore claim is unavailable; deferring the retry to the caller",
                )
                .with_retry_after(Duration::from_secs(1)),
            )
            .await
        })
        .await;
        assert_eq!(answer.result.state, OperationState::Queued);
        let recorded = answer
            .result
            .terminal_error_json
            .as_ref()
            .and_then(|json| json.get("cause"));
        assert_eq!(recorded, None, "a deferred wait records no timeout cause");
        crate::public_operation_driver::label_deferred_retry(&mut answer.result, Some(&deferral));
        assert_eq!(
            answer.result.requeue_reason,
            PublicOperationRequeueReason::RetryDeferred
        );
        assert!(
            inline_answer(&answer).is_none(),
            "a deferred wait is waited out"
        );
    }

    /// Through the executor's own conversion, a controller error answers an
    /// inline ECW wake as the in-request path did: node RPC timeouts, bare or
    /// budget-exhausted, and convergence waits are the SDK's retryable
    /// timeout, rate limits and admission refusals 429 with `Retry-After`,
    /// and a refusal the SDK recovers from its timeout too. Lock contention
    /// and a busy node are waited out, and an internal failure never answers
    /// its diagnostics.
    #[tokio::test]
    async fn a_controller_error_answers_an_inline_wake_as_the_request_did() {
        use crate::controllers::ControllerError;
        use crate::controllers::ControllerRetryAfterCause;
        let backoff = Duration::from_secs(4);
        let timeout = Some(E2bApiError::sandbox_timeout().status);
        let rate_limited = Some(StatusCode::TOO_MANY_REQUESTS);
        let cases = [
            (
                "node rpc 504",
                ControllerError::new(StatusCode::GATEWAY_TIMEOUT, "deadline exceeded"),
                timeout,
            ),
            (
                "node rpc 408",
                ControllerError::new(StatusCode::REQUEST_TIMEOUT, "cancelled"),
                timeout,
            ),
            (
                "converging",
                ControllerError::service_unavailable("restore in flight").with_retry_after(backoff),
                timeout,
            ),
            (
                "live cap",
                ControllerError::rate_limited("live sandbox cap reached")
                    .with_retry_after_header(backoff),
                rate_limited,
            ),
            (
                "activation admission",
                ControllerError::rate_limited("activation shed")
                    .with_retry_after_header(backoff)
                    .with_retry_after_cause(ControllerRetryAfterCause::ClusterActivationAdmission),
                rate_limited,
            ),
            (
                "not running",
                ControllerError::conflict("sandbox is not running"),
                timeout,
            ),
            ("lock contention", ControllerError::lock_contention(), None),
            (
                "node busy",
                ControllerError::service_unavailable("node busy").with_retry_after_header(backoff),
                None,
            ),
            (
                // As the substrate answers it, typed by the controller: a
                // connect waits the finalization out.
                "suspend finalizing",
                ControllerError::service_unavailable("suspend in flight")
                    .with_retry_after(backoff)
                    .with_retry_after_cause(ControllerRetryAfterCause::SuspendFinalizing),
                None,
            ),
            (
                // A 429 is a rate limit whatever hint it carries, as the
                // operation records it for a waiter elsewhere.
                "rate limit with a convergence hint",
                ControllerError::rate_limited("live sandbox cap reached").with_retry_after(backoff),
                rate_limited,
            ),
        ];
        for (label, error, expected) in cases {
            let answer = crate::public_sandbox_operations::ecw_wake_answer_for_test(error).await;
            let answered = inline_answer(&answer);
            assert_eq!(
                answered.as_ref().map(|error| error.status),
                expected,
                "{label}"
            );
            if expected == rate_limited {
                let answered = answered.expect("a rate limit answers");
                assert_eq!(answered.retry_after(), Some(backoff), "{label}");
            }
        }
        // Nor does its record answer a joiner as a timeout.
        let finalizing = crate::public_sandbox_operations::ecw_wake_answer_for_test(
            ControllerError::service_unavailable("suspend in flight")
                .with_retry_after(backoff)
                .with_retry_after_cause(ControllerRetryAfterCause::SuspendFinalizing),
        )
        .await
        .result;
        assert_eq!(finalizing.state, OperationState::Queued);
        let recorded = finalizing
            .terminal_error_json
            .as_ref()
            .and_then(|json| json.get("cause"));
        assert_eq!(recorded, None, "a finalizing suspend records no cause");
        let secret = "substrate pod sandbox-abc on 10.0.0.7 refused";
        let answer = crate::public_sandbox_operations::ecw_wake_answer_for_test(
            ControllerError::internal(secret),
        )
        .await;
        if let Some(answered) = inline_answer(&answer) {
            assert!(!answered.message.contains(secret), "{}", answered.message);
        }
        for status in [StatusCode::REQUEST_TIMEOUT, StatusCode::GATEWAY_TIMEOUT] {
            // A dispatcher's or joiner's answer, read from the stored result.
            let stored = crate::public_sandbox_operations::ecw_wake_answer_for_test(
                ControllerError::new(status, "deadline exceeded"),
            )
            .await
            .result;
            let failed = lifecycle_failure(
                stored
                    .terminal_error_code
                    .or(Some(PublicErrorCode::Internal)),
                stored.terminal_error_json.as_ref(),
                &stored.progress_message,
            );
            assert_eq!(
                failed.status,
                E2bApiError::sandbox_timeout().status,
                "{status}"
            );
        }
        let stored = crate::public_sandbox_operations::ecw_wake_answer_for_test(
            ControllerError::rate_limited("live sandbox cap reached")
                .with_retry_after_header(backoff),
        )
        .await
        .result;
        let cause = stored
            .terminal_error_json
            .as_ref()
            .and_then(|json| json.get("cause"))
            .and_then(serde_json::Value::as_str);
        assert_eq!(
            cause,
            Some(crate::public_sandbox_operations::RATE_LIMITED_CAUSE)
        );
        // A 429 with a retry hint is still a rate limit, and its record
        // keeps the hint for the retry that terminalizes it.
        let stored = crate::public_sandbox_operations::ecw_wake_answer_for_test(
            ControllerError::rate_limited("live sandbox cap reached").with_retry_after(backoff),
        )
        .await
        .result;
        let terminal = stored.terminal_error_json.as_ref();
        assert_eq!(
            terminal
                .and_then(|json| json.get("cause"))
                .and_then(serde_json::Value::as_str),
            Some(crate::public_sandbox_operations::RATE_LIMITED_CAUSE)
        );
        let failed = lifecycle_failure(Some(PublicErrorCode::Internal), terminal, "exhausted");
        assert_eq!(failed.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(failed.retry_after(), Some(backoff));
        let terminal = serde_json::json!({ "message": secret });
        let failed = lifecycle_failure(Some(PublicErrorCode::Internal), Some(&terminal), secret);
        assert_eq!(failed.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(!failed.message.contains(secret), "{}", failed.message);
    }

    /// The SDK-recoverable translations hold when an operation, not the
    /// request, ran the action.
    #[test]
    fn a_failed_lifecycle_operation_keeps_the_sdk_translations() {
        let timeout = E2bApiError::sandbox_timeout().status;
        for (code, message, expected) in [
            (PublicErrorCode::Conflict, "sandbox is not running", timeout),
            (
                PublicErrorCode::FailedPrecondition,
                "sandbox cannot wake for access: no snapshot",
                timeout,
            ),
            (
                PublicErrorCode::Conflict,
                "sandbox is busy",
                StatusCode::CONFLICT,
            ),
            (
                PublicErrorCode::FailedPrecondition,
                "restore context is missing",
                StatusCode::PRECONDITION_FAILED,
            ),
        ] {
            let terminal = serde_json::json!({ "message": message });
            let error = lifecycle_failure(Some(code.clone()), Some(&terminal), "failed");
            assert_eq!(error.status, expected, "{code:?} {message}");
        }
    }
}
