//! Signals a test waits on instead of sleeping: points the controller
//! passes that the test can't observe from outside.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

use pplx_space_sandbox_model::SandboxId;

static SUSPEND_FINALIZING_RETRIES: LazyLock<Mutex<HashMap<SandboxId, usize>>> =
    LazyLock::new(Mutex::default);

/// A connect's wake met a suspend still finalizing and is about to retry.
pub(crate) fn suspend_finalizing_retried(id: SandboxId) {
    let mut retries = SUSPEND_FINALIZING_RETRIES
        .lock()
        .expect("signal mutex poisoned");
    *retries.entry(id).or_default() += 1;
}

/// Waits, for up to `within`, until a connect's wake of `id` has met a
/// suspend still finalizing and started retrying. Answers whether it did.
pub(crate) async fn await_suspend_finalizing_retry(id: SandboxId, within: Duration) -> bool {
    let seen = || {
        SUSPEND_FINALIZING_RETRIES
            .lock()
            .expect("signal mutex poisoned")
            .get(&id)
            .is_some_and(|count| *count > 0)
    };
    tokio::time::timeout(within, async {
        while !seen() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok()
}

static SUSPEND_SETTLE_ENTRIES: LazyLock<Mutex<HashMap<SandboxId, usize>>> =
    LazyLock::new(Mutex::default);

/// A connect's wake of a started row began waiting on its suspend.
pub(crate) fn suspend_settle_entered(id: SandboxId) {
    let mut entries = SUSPEND_SETTLE_ENTRIES
        .lock()
        .expect("signal mutex poisoned");
    *entries.entry(id).or_default() += 1;
}

/// How many waits on `id`'s suspend have begun.
pub(crate) fn suspend_settle_entries(id: SandboxId) -> usize {
    SUSPEND_SETTLE_ENTRIES
        .lock()
        .expect("signal mutex poisoned")
        .get(&id)
        .copied()
        .unwrap_or(0)
}

/// Waits, for up to `within`, until a wait on `id`'s suspend begins after
/// the `seen` already counted. Answers whether one did.
pub(crate) async fn await_suspend_settle_entry(
    id: SandboxId,
    seen: usize,
    within: Duration,
) -> bool {
    tokio::time::timeout(within, async {
        while suspend_settle_entries(id) <= seen {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok()
}
