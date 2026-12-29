//! Signals a test waits on instead of sleeping: points the controller
//! passes that the test can't observe from outside.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

use pplx_space_sandbox_model::SandboxId;

static SUSPEND_SETTLE_ENTRIES: LazyLock<Mutex<HashMap<SandboxId, usize>>> =
    LazyLock::new(Mutex::default);

/// A connect began waiting on the suspend of a started or suspending row.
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
