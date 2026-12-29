//! Reconnect reports an in-request retry holds back, so a connect that
//! retries a wake reports its last attempt's outcome once, not every
//! attempt it retried past.

use std::cell::RefCell;

use pplx_space_sandbox_lifecycle::reconnect as reported;

use crate::controllers::substrate::SubstrateError;
use crate::metrics::sandbox::api::{
    ReconnectOutcome, ReconnectReason, ReconnectTerminalPhase, SandboxApiMetricIdentity,
};

struct Report {
    identity: SandboxApiMetricIdentity,
    initial_lifecycle: String,
    outcome: ReconnectOutcome,
    terminal_phase: ReconnectTerminalPhase,
    reason: ReconnectReason,
    started_at: std::time::Instant,
}

impl Report {
    fn emit(self) {
        reported::record_reconnect_attempt(
            self.identity,
            &self.initial_lifecycle,
            self.outcome,
            self.terminal_phase,
            self.reason,
            self.started_at,
        );
    }
}

tokio::task_local! {
    static HELD: RefCell<Vec<Report>>;
}

/// Reports a reconnect attempt, or holds it for its caller when it runs
/// under [`held`].
pub(crate) fn record_reconnect_attempt(
    identity: SandboxApiMetricIdentity,
    initial_lifecycle: &str,
    outcome: ReconnectOutcome,
    terminal_phase: ReconnectTerminalPhase,
    reason: ReconnectReason,
    started_at: std::time::Instant,
) {
    let mut report = Some(Report {
        identity,
        initial_lifecycle: initial_lifecycle.to_owned(),
        outcome,
        terminal_phase,
        reason,
        started_at,
    });
    let _ = HELD.try_with(|held| held.borrow_mut().extend(report.take()));
    if let Some(report) = report {
        report.emit();
    }
}

/// Reports the reconnect outcome a substrate error has, as
/// [`record_reconnect_attempt`] does.
pub(crate) fn record_reconnect_substrate_error(
    identity: SandboxApiMetricIdentity,
    initial_lifecycle: &str,
    err: &SubstrateError,
    started_at: std::time::Instant,
) {
    let (outcome, terminal_phase, reason) =
        reported::reconnect_error_outcome(initial_lifecycle, err);
    record_reconnect_attempt(
        identity,
        initial_lifecycle,
        outcome,
        terminal_phase,
        reason,
        started_at,
    );
}

/// The reports one attempt held back: emitted when dropped, unless the
/// attempt was retried past.
#[must_use]
pub(crate) struct Held(Vec<Report>);

impl Held {
    /// Drops the reports of an attempt a retry supersedes.
    pub(crate) fn discard(mut self) {
        self.0.clear();
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        for report in self.0.drain(..) {
            report.emit();
        }
    }
}

/// Runs one attempt, holding back the reconnect reports it records in
/// this task.
pub(crate) async fn held<F: std::future::Future>(attempt: F) -> (F::Output, Held) {
    HELD.scope(RefCell::new(Vec::new()), async {
        let output = attempt.await;
        (output, Held(HELD.with(RefCell::take)))
    })
    .await
}

#[cfg(test)]
mod tests;
