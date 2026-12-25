//! The error type lifecycle operations return, standing in for the control
//! plane's `ControllerError` so the C1 gate copied from
//! `crates/l40_api/control/plane/src/golden_lifecycle.rs` compiles unchanged.

use std::sync::atomic::{AtomicU64, Ordering};

/// Counters the copied gate and the operations bump.
pub mod counters {
    use super::AtomicU64;
    /// Gate refusals that became a `Conflict` (enforce) or ran anyway (shadow).
    pub static C1_REFUSED: AtomicU64 = AtomicU64::new(0);
    /// Wakes that joined an open wake of the same kind.
    pub static C1_JOINED: AtomicU64 = AtomicU64::new(0);
    /// `Contended` retries of a wake's lease acquire.
    pub static C1_CONTENDED: AtomicU64 = AtomicU64::new(0);
    /// Leases opened.
    pub static C1_OPENED: AtomicU64 = AtomicU64::new(0);
}

#[derive(Debug)]
pub enum ControllerError {
    /// A lease or document refused the operation before it started.
    Conflict(String),
    /// The lease store failed.
    Unavailable(String),
    /// A step lost a compare-and-set or found the row changed: the operation
    /// stopped without writing further. Counted as a conflict, not an error.
    Lost(&'static str),
    /// Anything else.
    Failed(String),
}

impl ControllerError {
    pub fn conflict(message: impl Into<String>) -> Self {
        Self::Conflict(message.into())
    }

    pub fn service_unavailable(message: impl Into<String>) -> Self {
        Self::Unavailable(message.into())
    }

    pub fn label(&self) -> &'static str {
        match self {
            Self::Conflict(_) => "conflict",
            Self::Unavailable(_) => "unavailable",
            Self::Lost(_) => "lost",
            Self::Failed(_) => "error",
        }
    }
}

impl<E: std::error::Error + Send + Sync + 'static> From<E> for ControllerError {
    fn from(error: E) -> Self {
        let mut message = error.to_string();
        let mut source = error.source();
        while let Some(inner) = source {
            message.push_str(": ");
            message.push_str(&inner.to_string());
            source = inner.source();
        }
        Self::Failed(message)
    }
}

pub fn bump(counter: &AtomicU64) {
    counter.fetch_add(1, Ordering::Relaxed);
}

/// Fix prototype: the pool the copied C1 gate opens and closes leases on.
/// Unset (the default), it's the operation's own pool. With
/// `PERF_C1_LEASE_ASYNC_COMMIT=1` it's a pool whose sessions commit with
/// `synchronous_commit = off`: WAL is still written in order, so any later
/// durable commit (the operation's own lifecycle writes) flushes the lease
/// write before it, and a crash loses at most a lease the operation never
/// durably acted on.
pub static LEASE_DB: std::sync::OnceLock<pplx_space_postgres_pool::Db> =
    std::sync::OnceLock::new();

#[allow(dead_code)]
pub fn lease_db(db: &pplx_space_postgres_pool::Db) -> &pplx_space_postgres_pool::Db {
    LEASE_DB.get().unwrap_or(db)
}

/// Fix prototype: a duration from `NAME` in milliseconds, or `default`.
#[allow(dead_code)]
pub fn env_ms(name: &str, default: std::time::Duration) -> std::time::Duration {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .map_or(default, std::time::Duration::from_millis)
}
