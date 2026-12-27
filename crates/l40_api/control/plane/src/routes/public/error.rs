//! The Native error contract lives in `pplx-space-public-api-http`; this
//! module answers api's own store and database errors.
//! `pplx-space-public-operation-engine` and `pplx-space-data-plane-sessions`
//! convert their own store errors.

pub use pplx_space_public_api_http::{
    PublicApiError, normalize_public_error_response, public_route_not_found, with_retry_after_hint,
};

#[cfg(test)]
pub(crate) use pplx_space_public_api_http::error_contract;

/// A retryable-contention response for `error`, or `None` if it is a real
/// failure. Logged here so a bounded lock wait lands at `warn` rather than the
/// `error` level a genuine fault deserves.
///
/// `pub(crate)` for the `PublicApiError`-shaped call sites outside this module
/// — the `/admin` session and authz middleware and the admin sandbox lookup —
/// which keep their own per-site `error!` (it carries the actor and target ids
/// this one does not) and so branch on this rather than going through
/// [`database_error`].
///
/// This and [`database_error`] take any [`crate::controllers::DbErrorLike`]:
/// a store's `DbError`, or a [`crate::routes::AuthLookupFailure`] from a
/// session user lookup.
pub(crate) fn lock_contention_error(
    error: &impl crate::controllers::DbErrorLike,
) -> Option<PublicApiError> {
    if !error.is_lock_contention() {
        return None;
    }
    tracing::warn!(error = %error, "public api statement lost a lock race; retryable");
    Some(PublicApiError::lock_contention())
}

/// The public answer for a failed database statement: a retryable 503 for a
/// lost lock race, otherwise a logged 500.
pub fn database_error(error: impl crate::controllers::DbErrorLike) -> PublicApiError {
    if let Some(contended) = lock_contention_error(&error) {
        return contended;
    }
    tracing::error!(error = %error, "public api database error");
    PublicApiError::internal()
}

/// The public `409` for a controller conflict. One the lifecycle lease
/// refused because another operation is open on the sandbox
/// ([`ControllerRetryAfterCause::LifecycleOperationOpen`]) is the typed busy
/// result ([`PublicApiError::sandbox_busy`]): retryable, with the
/// [`CONFLICT_REASON_SANDBOX_BUSY`] reason and the controller's
/// `Retry-After`. Nothing of the refused request was applied.
///
/// [`ControllerRetryAfterCause::LifecycleOperationOpen`]: crate::controllers::ControllerRetryAfterCause::LifecycleOperationOpen
/// [`CONFLICT_REASON_SANDBOX_BUSY`]: pplx_space_public_api::CONFLICT_REASON_SANDBOX_BUSY
pub(crate) fn conflict_error(error: &crate::controllers::ControllerError) -> PublicApiError {
    if error.retry_after_cause()
        == Some(crate::controllers::ControllerRetryAfterCause::LifecycleOperationOpen)
        && let Some(retry_after) = error.retry_after_header()
    {
        return PublicApiError::sandbox_busy(error.to_string(), retry_after);
    }
    PublicApiError::conflict(error.to_string())
}

#[cfg(test)]
mod tests;
