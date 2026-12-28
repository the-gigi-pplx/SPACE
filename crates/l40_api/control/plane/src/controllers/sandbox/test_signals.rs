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
