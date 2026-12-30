//! The connect's answers to a wake's refusals.

use super::*;

/// A connect that couldn't read the row again answers a wake's `412` as
/// not found, as main's fresh re-read did, and passes every other refusal
/// through.
#[test]
fn an_unread_wake_refusal_answers_not_found() {
    use axum::http::StatusCode;
    let invalid = E2bApiError::new(StatusCode::PRECONDITION_FAILED, "Sandbox is not ready");
    assert_eq!(unread_wake_refusal(invalid).status, StatusCode::NOT_FOUND);
    for status in [
        StatusCode::CONFLICT,
        StatusCode::SERVICE_UNAVAILABLE,
        StatusCode::INTERNAL_SERVER_ERROR,
    ] {
        let err = E2bApiError::new(status, "refused");
        assert_eq!(unread_wake_refusal(err).status, status);
    }
}
