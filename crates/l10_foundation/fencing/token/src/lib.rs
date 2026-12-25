//! A fencing token scoped to the task that holds it.
//!
//! An actor that wins a fenced claim (a lease epoch, say) runs its work inside
//! [`scope`]. The writes and calls that work makes read the token with
//! [`current_for`] and carry it, so a store or a remote service can refuse
//! one that a newer claim has superseded, however many calls below the claim
//! it happens.
//!
//! It's a task-local, so work the scope spawns doesn't inherit it: detached
//! work re-enters it with [`current`] and [`scope`]. Outside any scope there is
//! no token, and a reader treats that as unfenced, which is what every caller
//! saw before tokens existed.

use std::fmt;
use std::future::Future;

use uuid::Uuid;

/// A fencing value for one key: the claim on `key` that `value` names. A
/// higher value supersedes a lower one for the same key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Token {
    pub key: Uuid,
    pub value: u64,
}

impl Token {
    pub fn new(key: Uuid, value: u64) -> Self {
        Self { key, value }
    }

    /// Parses [`Token`]'s display form, `<key>:<value>`. `None` for anything
    /// else, so a reader can ignore what it doesn't understand.
    pub fn parse(raw: &str) -> Option<Self> {
        let (key, value) = raw.trim().split_once(':')?;
        Some(Self {
            key: Uuid::parse_str(key).ok()?,
            value: value.parse().ok()?,
        })
    }
}

impl fmt::Display for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.key, self.value)
    }
}

/// The gRPC metadata key a client carries the current token under, in its
/// display form, so a remote service can keep a floor per key and refuse a
/// call from a superseded claim.
pub const GRPC_METADATA_KEY: &str = "x-space-fencing-token";

tokio::task_local! {
    static CURRENT: Option<Token>;
}

/// The token the current task runs under, if any.
pub fn current() -> Option<Token> {
    CURRENT.try_with(|token| *token).ok().flatten()
}

/// The current token's value when it's for `key`. `None` outside a scope or
/// under a token for another key: the caller is unfenced for `key`.
pub fn current_for(key: Uuid) -> Option<u64> {
    current()
        .filter(|token| token.key == key)
        .map(|token| token.value)
}

/// Runs `future` under `token`; `None` runs it unfenced, even inside an outer
/// scope.
pub fn scope<T>(token: Option<Token>, future: impl Future<Output = T>) -> impl Future<Output = T> {
    CURRENT.scope(token, future)
}

tokio::task_local! {
    static RELEASED: std::cell::Cell<bool>;
}

/// [`scope`], plus whether the work inside it released the claim its token
/// names itself ([`mark_released`]), so the caller has nothing left to
/// release.
pub async fn scope_releasing<T>(
    token: Option<Token>,
    future: impl Future<Output = T>,
) -> (T, bool) {
    RELEASED
        .scope(std::cell::Cell::new(false), async move {
            let output = scope(token, future).await;
            (output, RELEASED.with(std::cell::Cell::get))
        })
        .await
}

/// Records, for the enclosing [`scope_releasing`], that the claim was
/// released. Does nothing outside one.
pub fn mark_released() {
    let _ = RELEASED.try_with(|released| released.set(true));
}

tokio::task_local! {
    static CLAIMANT: Option<String>;
}

/// The name of the claimant the current task works for (a durable
/// operation's ID), if any: a claim it opens can tell a retry of its own
/// failed attempt from a new claimant. Unrelated to the token; set by the
/// caller that knows the claimant, read by the one that claims.
pub fn claimant() -> Option<String> {
    CLAIMANT.try_with(Clone::clone).ok().flatten()
}

/// Runs `future` on behalf of `claimant`; `None` runs it with no claimant.
pub fn claimant_scope<T>(
    claimant: Option<String>,
    future: impl Future<Output = T>,
) -> impl Future<Output = T> {
    CLAIMANT.scope(claimant, future)
}

#[cfg(test)]
mod tests;
