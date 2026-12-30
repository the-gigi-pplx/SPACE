use super::*;
use crate::public_operation_driver::PublicOperationExecutionResult;
use crate::public_operations::PublicOperationRequeueReason;

/// What the waiter answers for an execution's outcome: a failure the
/// inline translation, and a requeue its event as the store records it
/// (the carried cause with the requeue's own message and backoff).
fn waiter_answer(answer: &InlineAnswer) -> Option<E2bApiError> {
    let result = &answer.result;
    if result.state != OperationState::Queued {
        return inline_failure(answer);
    }
    let mut event = serde_json::json!({
        "state": "queued",
        "retry_after_secs": result.retry_after.map_or(0, |after| after.as_secs()),
    });
    if let (Some(cause), Some(fields)) = (
        result
            .terminal_error_json
            .as_ref()
            .and_then(|json| json.get("cause"))
            .filter(|cause| cause.is_string()),
        event.as_object_mut(),
    ) {
        fields.insert("cause".to_owned(), cause.clone());
        fields.insert("message".to_owned(), result.progress_message.clone().into());
    }
    caused_answer(&event, REQUEUED_MESSAGE)
}

/// A wake that cluster activation admission sent back to the queue
/// answers 429 with its `Retry-After` from its requeue's record, as the
/// in-request path does.
#[tokio::test]
async fn activation_backpressure_answers_429() {
    use crate::controllers::{ControllerError, ControllerRetryAfterCause};
    let backoff = Duration::from_secs(3);
    let answer = crate::public_sandbox_operations::ecw_wake_answer_for_test(
        ControllerError::rate_limited("activation shed")
            .with_retry_after_header(backoff)
            .with_retry_after_cause(ControllerRetryAfterCause::ClusterActivationAdmission),
    )
    .await;
    assert_eq!(
        answer.result.requeue_reason,
        PublicOperationRequeueReason::ActivationBackpressure
    );
    let error = waiter_answer(&answer).expect("backpressure answers 429");
    assert_eq!(error.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(error.kind, ResponseKind::Admission);
    assert_eq!(error.retry_after(), Some(backoff));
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
        inline_failure(&InlineAnswer {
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

    // A retry is never answered inline: its requeue's record answers,
    // whichever attempt was the latest.
    let backoff = Duration::from_secs(5);
    assert!(
        answered(
            PublicOperationExecutionResult::retry("live cap", backoff),
            ControllerError::rate_limited("live sandbox cap reached")
                .with_retry_after_header(backoff),
        )
        .is_none()
    );
}

/// A requeue's record answers as the in-request path did: a rate limit is its 429 with the requeue's `Retry-After` and
/// the controller's message, and a node RPC timeout the SDK's retryable
/// timeout. Any other requeue is waited out.
#[test]
fn a_requeue_cause_answers_as_the_request_did() {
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
    assert_eq!(
        timed_out.origin,
        ResponseOrigin::Node,
        "a bare node timeout is the node's"
    );
    let converging = crate::public_sandbox_operations::CONVERGENCE_TIMEOUT_CAUSE;
    let converging = caused_answer(&event(Some(converging)), "still converging")
        .expect("a convergence timeout answers");
    assert_eq!(converging.status, E2bApiError::sandbox_timeout().status);
    assert_eq!(converging.origin, ResponseOrigin::Cluster);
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
    let lock = crate::public_sandbox_operations::LOCK_CONTENDED_CAUSE;
    assert!(caused_answer(&event(Some(lock)), "contended").is_none());
}

/// The gate's busy refusal answers as the in-request path translated it:
/// its `409` with the refusal's message and `Retry-After`.
#[test]
fn a_busy_refusal_answers_the_gates_409() {
    let event = serde_json::json!({
        "state": "queued",
        "retry_after_secs": 1,
        "cause": crate::public_sandbox_operations::LIFECYCLE_BUSY_CAUSE,
        "message": "another lifecycle operation is open",
    });
    let busy = caused_answer(&event, REQUEUED_MESSAGE).expect("a busy refusal answers");
    assert_eq!(busy.status, StatusCode::CONFLICT);
    assert_eq!(busy.message, "another lifecycle operation is open");
    assert_eq!(busy.retry_after(), Some(Duration::from_secs(1)));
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
    let terminal = serde_json::json!({
        "cause": crate::public_sandbox_operations::LOCK_CONTENDED_CAUSE,
        "message": "x",
    });
    let contended = lifecycle_failure(Some(PublicErrorCode::Internal), Some(&terminal), "x");
    assert_eq!(contended.status, E2bApiError::lock_contention().status);
    assert!(contended.retry_after().is_some());
    let terminal = serde_json::json!({
        "cause": crate::public_sandbox_operations::UNAVAILABLE_CAUSE,
        "retry_after_secs": 3,
        "message": "backend unavailable",
    });
    let unavailable = lifecycle_failure(Some(PublicErrorCode::Internal), Some(&terminal), "x");
    assert_eq!(unavailable.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(unavailable.message, "backend unavailable");
    assert_eq!(unavailable.retry_after(), Some(Duration::from_secs(3)));
    let terminal = serde_json::json!({
        "cause": crate::public_sandbox_operations::INTERNAL_CAUSE,
        "message": "load snapshot failed: failed to restore vcpus",
    });
    let internal = lifecycle_failure(
        Some(PublicErrorCode::FailedPrecondition),
        Some(&terminal),
        "x",
    );
    assert_eq!(internal.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(internal.message, "Internal server error");
    let terminal = serde_json::json!({ "message": "boom at 10.0.0.1" });
    let internal = lifecycle_failure(Some(PublicErrorCode::Internal), Some(&terminal), "x");
    assert_eq!(internal.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(internal.message, "Internal server error");
}

/// An operation that requeued past its age deadline answers the retryable
/// in-progress `503` even when its last attempt carried a cause: a retry
/// submits it again.
#[test]
fn an_expired_operation_answers_in_progress_whatever_it_carried() {
    use crate::public_sandbox_operations::{
        LIFECYCLE_BUSY_CAUSE, NODE_RPC_TIMEOUT_CAUSE, RATE_LIMITED_CAUSE,
    };
    for cause in [
        RATE_LIMITED_CAUSE,
        LIFECYCLE_BUSY_CAUSE,
        NODE_RPC_TIMEOUT_CAUSE,
    ] {
        let terminal = serde_json::json!({
            "reason": OPERATION_DEADLINE_EXCEEDED,
            "cause": cause,
            "retry_after_secs": 7,
            "message": "x",
        });
        let failed = lifecycle_failure(Some(PublicErrorCode::Internal), Some(&terminal), "x");
        assert_eq!(failed.status, in_progress().status, "{cause}");
    }
}

/// A wake refused for an open suspend (the supersede off) waits it out:
/// its result records no timeout cause a waiter would answer early, only,
/// when the refusal came before any runtime call, that it dispatched
/// nothing.
#[tokio::test]
async fn a_wake_refused_for_an_open_suspend_records_no_timeout() {
    use crate::public_sandbox_operations::LIFECYCLE_WAIT_CAUSE;
    for (before_dispatch, expected) in [(false, None), (true, Some(LIFECYCLE_WAIT_CAUSE))] {
        let refused = crate::golden_lifecycle::suspend_in_flight(
            pplx_space_sandbox_model::SandboxId::new(),
            before_dispatch,
        );
        assert!(refused.is_refused_behind_lifecycle_operation());
        let stored = crate::public_sandbox_operations::ecw_wake_answer_for_test(refused)
            .await
            .result;
        let cause = stored
            .terminal_error_json
            .as_ref()
            .and_then(|json| json.get("cause"))
            .and_then(serde_json::Value::as_str);
        assert_eq!(cause, expected);
        let event = serde_json::json!({ "cause": cause });
        assert!(caused_answer(&event, "a suspend is in flight").is_none());
    }
}

/// A wait a step handed back to the dispatcher (a restore claim still
/// fenced past the deferral grace) is waited out inline, and its record
/// answers a joiner as no timeout either.
#[tokio::test]
async fn a_deferred_wait_is_waited_out() {
    use crate::controllers::ControllerError;
    let deferral = crate::retry_deferral::RetryDeferral::new();
    let answer = crate::retry_deferral::scope(Some(deferral), async {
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
    assert!(
        waiter_answer(&answer).is_none(),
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
        let answered = waiter_answer(&answer);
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
    if let Some(answered) = waiter_answer(&answer) {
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
        ControllerError::rate_limited("live sandbox cap reached").with_retry_after_header(backoff),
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

/// A wake another request's operation ran reaches the runtime for this one
/// too, but under the owner's report, so it answers as joined.
#[test]
fn a_joined_operation_answers_joined() {
    assert_eq!(Ran::of(None, true), Ran::Dispatched);
    assert_eq!(Ran::of(None, false), Ran::Joined);
}

/// A wake still executing when the request's budget ends answers the SDK's
/// recoverable timeout, as the in-request connect's bounded readiness wait
/// did; a queued wake, or a pause, is still in progress.
#[test]
fn a_wake_executing_past_the_budget_answers_the_sdk_timeout() {
    let timeout = E2bApiError::sandbox_timeout().status;
    let in_progress = in_progress().status;
    assert_eq!(
        past_budget(PublicSandboxLifecycleAction::Wake, true).status,
        timeout
    );
    assert_eq!(
        past_budget(PublicSandboxLifecycleAction::Wake, false).status,
        in_progress
    );
    assert_eq!(
        past_budget(PublicSandboxLifecycleAction::Suspend, true).status,
        in_progress
    );
}

/// A queued operation the dispatcher expired past its age deadline never
/// ran, so its waiter answers the retryable in-progress 503, not a 500.
#[test]
fn an_expired_operation_answers_retryable() {
    let terminal = serde_json::json!({
        "reason": "operation_deadline_exceeded",
        "max_age_seconds": 1800,
        "kind": "wake_sandbox",
        "attempts": 0,
    });
    let expired = lifecycle_failure(
        Some(PublicErrorCode::OperationFailed),
        Some(&terminal),
        "Operation did not reach a terminal result within 30m; inspect the target state before retrying.",
    );
    assert_eq!(expired.status, in_progress().status);
    assert!(expired.retry_after().is_some());
}

/// A refusal proves only its own attempt never reached the node: a refused
/// operation may be ended only while every claim before it was refused too.
#[test]
fn a_refusal_after_an_ambiguous_attempt_is_not_ended() {
    use pplx_space_public_api::PublicOperationEventType::{Claimed, Created, Requeued};
    let busy = serde_json::json!({ "cause": "lifecycle_busy", "refused_before_dispatch": true });
    let limited = serde_json::json!({ "cause": "rate_limited", "refused_before_dispatch": true });
    let bare_limited = serde_json::json!({ "cause": "rate_limited" });
    let suspend_wait =
        serde_json::json!({ "cause": "lifecycle_wait", "refused_before_dispatch": true });
    let timeout = serde_json::json!({ "cause": "node_rpc_timeout" });
    let none = serde_json::json!({});
    let history = |events: &[(
        pplx_space_public_api::PublicOperationEventType,
        &serde_json::Value,
    )]| {
        let mut attempts = Attempts::default();
        for (event_type, event) in events {
            attempts.record(*event_type, event);
        }
        attempts.may_have_dispatched
    };
    assert!(!history(&[
        (Created, &none),
        (Claimed, &none),
        (Requeued, &busy)
    ]));
    assert!(!history(&[
        (Created, &none),
        (Claimed, &none),
        (Requeued, &limited),
        (Claimed, &none),
        (Requeued, &busy),
    ]));
    assert!(
        !history(&[
            (Created, &none),
            (Claimed, &none),
            (Requeued, &suspend_wait),
            (Claimed, &none),
            (Requeued, &limited),
        ]),
        "a wait for a suspend that refused the wake first dispatched nothing"
    );
    assert!(
        history(&[
            (Created, &none),
            (Claimed, &none),
            (Requeued, &timeout),
            (Claimed, &none),
            (Requeued, &busy),
        ]),
        "a timed-out attempt may still land"
    );
    assert!(
        history(&[
            (Created, &none),
            (Claimed, &none),
            (Requeued, &bare_limited)
        ]),
        "a node's bare 429 may have landed"
    );
    assert!(
        history(&[
            (Created, &none),
            (Claimed, &none),
            (Claimed, &none),
            (Requeued, &busy),
        ]),
        "a claim whose disposition was never recorded may still land"
    );
}

/// The waiter's look at a persisted requeue, as `run_lifecycle` takes it: a
/// busy refusal its owner meets is answered 409 and the operation ended, so
/// the dispatcher never wakes the sandbox after the caller was told so. A
/// joiner, a claim that got there first, or an earlier attempt that may
/// have reached the node leaves the operation to its own end.
#[tokio::test]
async fn a_persisted_refusal_is_ended_only_by_its_owner_and_only_when_unambiguous()
-> pplx_space_test_env::TestResult {
    use crate::public_operations::{
        ClaimLimits, ClaimPublicOperations, CreatePublicOperation, ReleaseClaimedPublicOperation,
    };
    use pplx_space_public_api::{OperationKind, OperationTargetType};
    let Some(test_db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let store = PublicOperationStore::new(test_db.pool.clone());
    let org_id = OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID);
    let busy = serde_json::json!({ "cause": "lifecycle_busy", "refused_before_dispatch": true });
    let bare_limited = serde_json::json!({ "cause": "rate_limited", "retry_after_secs": 1 });
    let timeout = serde_json::json!({ "cause": "node_rpc_timeout" });
    // A wake whose attempts end with `causes` in turn, each claimed then
    // released with its cause; `claim_last` claims it once more after.
    let wake = async |causes: &[&serde_json::Value], claim_last: bool| {
        let sandbox_id = PublicSandboxId::new();
        let target_id = sandbox_id.to_string();
        let payload = SandboxLifecycleOperationPayload {
            sandbox_id,
            action: PublicSandboxLifecycleAction::Wake,
            rollback: None,
            wake_activity: None,
            delete_if_idle: None,
            client_id: None,
            metric_client_id: None,
            metric_client_class: None,
            repair: false,
        }
        .into_json();
        let CreatePublicOperationResult::Created(id) = store
            .create_operation(CreatePublicOperation {
                org_id,
                actor_user_id: None,
                api_product: ApiProduct::Ecw,
                kind: OperationKind::WakeSandbox,
                target_type: Some(OperationTargetType::Sandbox),
                target_id: Some(&target_id),
                payload_json: payload,
                idempotency: None,
                traceparent: None,
            })
            .await?
        else {
            return Err("the wake was not created".into());
        };
        let claim = async || {
            store
                .claim_operations(ClaimPublicOperations {
                    limits: ClaimLimits::any(1),
                    claim_stale_after: Duration::from_secs(60),
                    claimable_kinds: &[OperationKind::WakeSandbox],
                })
                .await
        };
        for cause in causes {
            let claimed = claim().await?;
            store
                .release_claimed_operation(ReleaseClaimedPublicOperation {
                    claim_token: claimed.claim_token,
                    operation_id: id,
                    progress_message: "sandbox busy".to_string(),
                    retry_after: Duration::ZERO,
                    count_attempt: true,
                    undo_first_start: false,
                    cancel_if_superseded: false,
                    carried_error: Some((*cause).clone()),
                })
                .await?;
        }
        if claim_last {
            claim().await?;
        }
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(id)
    };
    let look = async |id, owned| {
        let mut cursor = None;
        let mut attempts = Attempts::default();
        let answer = observe_requeue(&store, org_id, id, owned, &mut cursor, &mut attempts)
            .await
            .map_err(|()| "the look failed")?;
        let state = store
            .fetch_operation(org_id, id)
            .await?
            .ok_or("the operation exists")?
            .state;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>((answer.map(|error| error.status), state))
    };

    let refused = wake(&[&busy], false).await?;
    assert_eq!(
        look(refused, false).await?,
        (None, OperationState::Queued),
        "a joiner leaves its owner's operation be"
    );
    assert_eq!(
        look(refused, true).await?,
        (Some(StatusCode::CONFLICT), OperationState::Canceled),
        "its owner answers the gate's 409 and ends it"
    );
    let after_timeout = wake(&[&timeout, &busy], false).await?;
    assert_eq!(
        look(after_timeout, true).await?,
        (None, OperationState::Queued),
        "a timed-out attempt may still land"
    );
    let unproven = wake(&[&bare_limited], false).await?;
    assert_eq!(
        look(unproven, true).await?,
        (None, OperationState::Queued),
        "a 429 with no proof it was refused before dispatch may still land"
    );
    let reclaimed = wake(&[&busy], true).await?;
    assert_eq!(
        look(reclaimed, true).await?,
        (None, OperationState::Running),
        "a claim that got there first runs on"
    );
    Ok(())
}

/// A connect waits out a suspend recorded before it: while the suspend is
/// queued it waits, to the budget's in-progress answer, even on a
/// suspending row or once an earlier restore moved the row; it goes on
/// once the running suspend opened, and at once with no suspend pending.
/// A stopped row ends a connect's wait but not a resume's, which restores
/// it.
#[tokio::test]
async fn a_connect_waits_out_an_earlier_pending_suspend() -> pplx_space_test_env::TestResult {
    use crate::public_operations::CreatePublicOperation;
    use pplx_space_public_api::{OperationKind, OperationTargetType};
    let Some(test_db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let store = PublicOperationStore::new(test_db.pool.clone());
    let db = pplx_space_postgres_pool::Db::from(test_db.pool.clone());
    let mut sandbox = crate::routes::e2b::tests::test_sandbox();
    sandbox.org_id = OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID);
    sandbox.lifecycle = "started".to_owned();
    let soon = || tokio::time::Instant::now() + Duration::from_millis(400);
    let unmoved = sandbox.clone();
    let same = || {
        let row = unmoved.clone();
        async move { Ok(row) }
    };

    let free = await_pending_suspend(&db, sandbox.clone(), soon(), same)
        .await
        .map_err(|error| format!("{}", error.status))?;
    assert_eq!(
        free.lifecycle, "started",
        "no suspend pending goes on at once"
    );

    let sandbox_id = PublicSandboxId::from(sandbox.id);
    let target_id = sandbox_id.to_string();
    let payload = SandboxLifecycleOperationPayload {
        sandbox_id,
        action: PublicSandboxLifecycleAction::Pause,
        rollback: None,
        wake_activity: None,
        delete_if_idle: None,
        client_id: None,
        metric_client_id: None,
        metric_client_class: None,
        repair: false,
    }
    .into_json();
    let CreatePublicOperationResult::Created(suspend_id) = store
        .create_operation(CreatePublicOperation {
            org_id: sandbox.org_id,
            actor_user_id: None,
            api_product: ApiProduct::Ecw,
            kind: OperationKind::SuspendSandbox,
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some(&target_id),
            payload_json: payload.clone(),
            idempotency: None,
            traceparent: None,
        })
        .await?
    else {
        return Err("the suspend was not created".into());
    };

    let waited = await_pending_suspend(&db, sandbox.clone(), soon(), same).await;
    assert_eq!(
        waited
            .map(|row| row.lifecycle)
            .map_err(|error| error.status),
        Err(StatusCode::SERVICE_UNAVAILABLE),
        "a queued suspend on an unmoved row is waited out to the budget"
    );

    let mut restored = sandbox.clone();
    restored.lifecycle = "restoring".to_owned();
    let waited = await_pending_suspend(&db, restored.clone(), soon(), || {
        let mut row = restored.clone();
        row.lifecycle = "started".to_owned();
        async move { Ok(row) }
    })
    .await;
    assert_eq!(
        waited
            .map(|row| row.lifecycle)
            .map_err(|error| error.status),
        Err(StatusCode::SERVICE_UNAVAILABLE),
        "a restore that lands meanwhile doesn't end the wait"
    );

    let torn_down = await_pending_suspend(&db, sandbox.clone(), soon(), || {
        let mut row = sandbox.clone();
        row.lifecycle = "deleting".to_owned();
        async move { Ok(row) }
    })
    .await
    .map_err(|error| format!("{}", error.status))?;
    assert_eq!(
        torn_down.lifecycle, "deleting",
        "a row torn down meanwhile is answered as it is"
    );

    let stopped = || {
        let mut row = sandbox.clone();
        row.lifecycle = "stopped".to_owned();
        async move { Ok(row) }
    };
    let connect_stopped = await_pending_suspend(&db, sandbox.clone(), soon(), stopped)
        .await
        .map_err(|error| format!("{}", error.status))?;
    assert_eq!(
        connect_stopped.lifecycle, "stopped",
        "a stopped row, which a connect refuses, is answered at once"
    );
    let resume_stopped = await_ended_suspends(&db, sandbox.clone(), soon(), stopped).await;
    assert_eq!(
        resume_stopped
            .map(|row| row.lifecycle)
            .map_err(|error| error.status),
        Err(StatusCode::SERVICE_UNAVAILABLE),
        "a resume restores a stopped row, so it waits the earlier suspend out"
    );

    let mut suspending = sandbox.clone();
    suspending.lifecycle = "suspending".to_owned();
    let behind_open = await_pending_suspend(&db, suspending.clone(), soon(), || {
        let row = suspending.clone();
        async move { Ok(row) }
    })
    .await;
    assert_eq!(
        behind_open
            .map(|row| row.lifecycle)
            .map_err(|error| error.status),
        Err(StatusCode::SERVICE_UNAVAILABLE),
        "a suspend still queued is waited out on a suspending row too"
    );

    store
        .claim_operations(crate::public_operations::ClaimPublicOperations {
            limits: crate::public_operations::ClaimLimits::any(1),
            claim_stale_after: Duration::from_secs(60),
            claimable_kinds: &[OperationKind::SuspendSandbox],
        })
        .await?;
    let unopened = await_pending_suspend(&db, sandbox.clone(), soon(), same).await;
    assert_eq!(
        unopened
            .map(|row| row.lifecycle)
            .map_err(|error| error.status),
        Err(StatusCode::SERVICE_UNAVAILABLE),
        "a running suspend that hasn't moved the row is waited out"
    );
    sqlx::query(pplx_space_sql_locator::sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, managed_by, lifecycle, placement, network_policy_generation,
             op_kind, op_owner, op_origin, op_opened_at, op_deadline, op_key
         )
         VALUES ($1, $2, $3, 'space', 'suspending', 'on_node', 1,
                 'suspend', 'api', 'started', NOW(), NOW() + INTERVAL '1 hour', 'op_other')"
    ))
    .bind(sandbox.id)
    .bind(pplx_space_db_test_fixtures::SEED_USER_ID)
    .bind(pplx_space_db_test_fixtures::SEED_ORG_ID)
    .execute(&test_db.pool)
    .await?;
    let earlier = await_pending_suspend(&db, sandbox.clone(), soon(), || {
        let row = suspending.clone();
        async move { Ok(row) }
    })
    .await;
    assert_eq!(
        earlier
            .map(|row| row.lifecycle)
            .map_err(|error| error.status),
        Err(StatusCode::SERVICE_UNAVAILABLE),
        "a suspend open under another operation's key isn't the running one's"
    );
    sqlx::query(pplx_space_sql_locator::sql!(
        "UPDATE sandboxes SET op_key = $2 WHERE id = $1"
    ))
    .bind(sandbox.id)
    .bind(suspend_id.to_string())
    .execute(&test_db.pool)
    .await?;
    let moved = await_pending_suspend(&db, sandbox.clone(), soon(), || {
        let row = suspending.clone();
        async move { Ok(row) }
    })
    .await
    .map_err(|error| format!("{}", error.status))?;
    assert_eq!(
        moved.lifecycle, "suspending",
        "the connect goes on from the row the suspend moved"
    );

    // A suspend a restore superseded, requeued after its claim was
    // reclaimed, won't suspend again and isn't waited on.
    let CreatePublicOperationResult::Created(requeued_id) = store
        .create_operation(CreatePublicOperation {
            org_id: sandbox.org_id,
            actor_user_id: None,
            api_product: ApiProduct::Ecw,
            kind: OperationKind::SuspendSandbox,
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some(&target_id),
            payload_json: payload,
            idempotency: None,
            traceparent: None,
        })
        .await?
    else {
        return Err("the requeued suspend was not created".into());
    };
    sqlx::query(pplx_space_sql_locator::sql!(
        "UPDATE sandboxes SET op_superseded_keys = ARRAY[$2] WHERE id = $1"
    ))
    .bind(sandbox.id)
    .bind(requeued_id.to_string())
    .execute(&test_db.pool)
    .await?;
    let superseded = await_pending_suspend(&db, suspending.clone(), soon(), || {
        let row = suspending.clone();
        async move { Ok(row) }
    })
    .await
    .map_err(|error| format!("{}", error.status))?;
    assert_eq!(
        superseded.lifecycle, "suspending",
        "a superseded queued suspend isn't waited on"
    );
    Ok(())
}
/// An action after a hold waits only what the hold left of the budget: its
/// own default after a short hold, the seconds left after a long one, and
/// an in-progress answer once the budget is spent.
#[test]
fn an_action_after_a_hold_waits_what_the_budget_left() {
    let budget = pplx_space_sandbox_lifecycle::DEFAULT_BLOCKING_WAIT_TIMEOUT;
    let now = Instant::now();
    assert!(matches!(remaining_activation(now), Ok(None)));
    let Some(long_ago) = now.checked_sub(budget / 2) else {
        return;
    };
    let left = remaining_activation(long_ago)
        .ok()
        .flatten()
        .and_then(|request| request.ready_timeout_secs)
        .map(u64::from);
    assert!(
        left.is_some_and(|secs| secs > 0 && secs <= budget.as_secs() / 2 + 1),
        "{left:?}"
    );
    if let Some(spent) = now.checked_sub(budget) {
        assert_eq!(
            remaining_activation(spent)
                .map_err(|error| error.status)
                .err(),
            Some(StatusCode::SERVICE_UNAVAILABLE)
        );
    }
}

/// A suspend holds a connect whatever product recorded it: a native
/// caller's queued suspend is waited out like an ECW one.
#[tokio::test]
async fn a_native_pending_suspend_holds_a_connect() -> pplx_space_test_env::TestResult {
    use crate::public_operations::CreatePublicOperation;
    use pplx_space_public_api::{OperationKind, OperationTargetType};
    let Some(test_db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let store = PublicOperationStore::new(test_db.pool.clone());
    let db = pplx_space_postgres_pool::Db::from(test_db.pool.clone());
    let mut sandbox = crate::routes::e2b::tests::test_sandbox();
    sandbox.org_id = OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID);
    sandbox.lifecycle = "started".to_owned();
    let soon = || tokio::time::Instant::now() + Duration::from_millis(400);
    let unmoved = sandbox.clone();
    let same = || {
        let row = unmoved.clone();
        async move { Ok(row) }
    };
    let sandbox_id = PublicSandboxId::from(sandbox.id);
    let target_id = sandbox_id.to_string();
    let payload = SandboxLifecycleOperationPayload {
        sandbox_id,
        action: PublicSandboxLifecycleAction::Pause,
        rollback: None,
        wake_activity: None,
        delete_if_idle: None,
        client_id: None,
        metric_client_id: None,
        metric_client_class: None,
        repair: false,
    }
    .into_json();
    let CreatePublicOperationResult::Created(_) = store
        .create_operation(CreatePublicOperation {
            org_id: sandbox.org_id,
            actor_user_id: None,
            api_product: ApiProduct::Native,
            kind: OperationKind::SuspendSandbox,
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some(&target_id),
            payload_json: payload,
            idempotency: None,
            traceparent: None,
        })
        .await?
    else {
        return Err("the suspend was not created".into());
    };
    let waited = await_pending_suspend(&db, sandbox.clone(), soon(), same).await;
    assert_eq!(
        waited
            .map(|row| row.lifecycle)
            .map_err(|error| error.status),
        Err(StatusCode::SERVICE_UNAVAILABLE),
        "a queued native suspend is waited out to the budget"
    );
    Ok(())
}

/// At its budget a wake is held by a suspend when one requested ahead of it
/// is queued, or when its row's suspend upload is still pending (a drain's,
/// with no suspend operation); not by a pause requested after it.
#[tokio::test]
async fn a_wake_is_under_a_suspend_ahead_of_it_or_a_pending_upload()
-> pplx_space_test_env::TestResult {
    use crate::public_operations::CreatePublicOperation;
    use pplx_space_public_api::{OperationKind, OperationTargetType};
    use pplx_space_sandbox_model::SandboxLifecycle;
    let Some(test_db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let db = pplx_space_postgres_pool::Db::from(test_db.pool.clone());
    let pool = &test_db.pool;
    let store = PublicOperationStore::new(pool.clone());
    let org_id = OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID);
    let user_id = pplx_space_accounts::UserId::from_uuid(pplx_space_db_test_fixtures::SEED_USER_ID);
    let seed = |lifecycle: SandboxLifecycle| async move {
        let id = SandboxId::new();
        crate::test_support::seed_sandbox(
            pool,
            crate::test_support::SandboxSeed::new(id, user_id, org_id, lifecycle),
        )
        .await?;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(id)
    };
    let record = |id: SandboxId, kind: OperationKind| {
        let store = &store;
        async move {
            let target_id = PublicSandboxId::from(id).to_string();
            match store
                .create_operation(CreatePublicOperation {
                    org_id,
                    actor_user_id: None,
                    api_product: crate::public_operations::ApiProduct::Ecw,
                    kind,
                    target_type: Some(OperationTargetType::Sandbox),
                    target_id: Some(&target_id),
                    payload_json: serde_json::json!({}),
                    idempotency: None,
                    traceparent: None,
                })
                .await?
            {
                CreatePublicOperationResult::Created(operation_id) => {
                    Ok::<_, Box<dyn std::error::Error + Send + Sync>>(operation_id)
                }
                _ => Err("the operation is recorded".into()),
            }
        }
    };

    let id = seed(SandboxLifecycle::Started).await?;
    let wake = record(id, OperationKind::WakeSandbox).await?;
    assert!(
        !under_suspend(&db, org_id, id, wake).await,
        "nothing holds it"
    );
    record(id, OperationKind::SuspendSandbox).await?;
    assert!(
        !under_suspend(&db, org_id, id, wake).await,
        "a pause requested after the wake doesn't hold it"
    );

    let id = seed(SandboxLifecycle::Started).await?;
    record(id, OperationKind::SuspendSandbox).await?;
    let wake = record(id, OperationKind::WakeSandbox).await?;
    assert!(
        under_suspend(&db, org_id, id, wake).await,
        "a pause requested ahead of it does"
    );

    let id = seed(SandboxLifecycle::Paused).await?;
    let wake = record(id, OperationKind::WakeSandbox).await?;
    assert!(!under_suspend(&db, org_id, id, wake).await);
    sqlx::query(
        "UPDATE sandboxes SET lifecycle_changed_at = NOW() - INTERVAL '2 hours' WHERE id = $1",
    )
    .bind(id)
    .execute(pool)
    .await?;
    sqlx::query(
        "INSERT INTO snapshots (
             id, sandbox_id, type, state, artifact_kind, artifact_origin, local_artifact_id,
             timestamp
         )
         VALUES ($1, $2, 'full', 'creating', 'full', 'suspend', $3, NOW() - INTERVAL '1 hour')",
    )
    .bind(pplx_space_snapshot_model::SnapshotId::new())
    .bind(id)
    .bind(uuid::Uuid::now_v7())
    .execute(pool)
    .await?;
    assert!(
        under_suspend(&db, org_id, id, wake).await,
        "a pending upload holds it"
    );

    // A podless execution's retained backup, committed with no source node
    // to speak for it, holds nothing, as the executor's settle lets it go.
    let id = seed(SandboxLifecycle::Started).await?;
    let wake = record(id, OperationKind::WakeSandbox).await?;
    sqlx::query(
        "UPDATE sandboxes SET lifecycle_changed_at = NOW() - INTERVAL '2 hours' WHERE id = $1",
    )
    .bind(id)
    .execute(pool)
    .await?;
    sqlx::query(
        "INSERT INTO snapshots (
             id, sandbox_id, type, state, artifact_kind, artifact_origin, local_artifact_id,
             timestamp
         )
         VALUES ($1, $2, 'full', 'ready', 'full', 'suspend', $3, NOW() - INTERVAL '1 hour')",
    )
    .bind(pplx_space_snapshot_model::SnapshotId::new())
    .bind(id)
    .bind(uuid::Uuid::now_v7())
    .execute(pool)
    .await?;
    let sandbox = crate::controllers::sandbox::fetch_sandbox(&db, id)
        .await?
        .ok_or("the sandbox is seeded")?;
    assert!(
        pplx_space_snapshot_store::upload::reconnect_upload(
            &db,
            id,
            sandbox.active_execution_generation
        )
        .await?
        .is_some(),
        "the backup reads as the row's suspend upload"
    );
    assert!(
        !under_suspend(&db, org_id, id, wake).await,
        "a retained backup doesn't hold it"
    );
    Ok(())
}
