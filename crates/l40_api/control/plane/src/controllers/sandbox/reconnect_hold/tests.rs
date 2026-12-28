use super::*;

fn connected() {
    record_reconnect_attempt(
        SandboxApiMetricIdentity::ecw("connect"),
        "started",
        ReconnectOutcome::Connected,
        ReconnectTerminalPhase::NoWake,
        ReconnectReason::NoWakeNeeded,
        std::time::Instant::now(),
    );
}

/// An attempt run under `held` keeps its reports for its caller, which
/// emits them or discards them for a retry; outside one, nothing is held.
#[tokio::test]
async fn an_attempt_holds_its_reports_for_its_caller() {
    let ((), held) = held(async {
        connected();
        connected();
    })
    .await;
    assert_eq!(held.0.len(), 2);
    held.discard();
    connected();
    assert!(
        HELD.try_with(|_| ()).is_err(),
        "nothing is held outside an attempt"
    );
}
