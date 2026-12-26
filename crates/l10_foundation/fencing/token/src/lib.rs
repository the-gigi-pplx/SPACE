//! A fencing token scoped to the task that holds it.
//!
//! An actor that wins a fenced claim (a lease epoch, say) runs its work inside
//! [`scope`]. The writes and calls that work makes read the token with
//! [`current_for`] and carry it, so a store or a remote service can refuse
//! one that a newer claim has superseded, however many calls below the claim
//! it happens.
//!
//! It's a task-local, so work the scope spawns doesn't inherit it: detached
//! work re-enters it with [`handle`] and [`enter`], and shares it from then
//! on. A claim the scope's opener defers to the work itself
//! ([`scope_attached`]) sets the token once it lands ([`set`]), for every task
//! in the scope. Outside any scope there is no token, and a reader treats
//! that as unfenced, which is what every caller saw before tokens existed.

use std::any::Any;
use std::fmt;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};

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

/// A value no claim holds. A store fences writes at it so they match
/// nothing until a claim lands. It's local to the scope: a client never
/// carries it, and a remote service reads it as no token, so it can't raise
/// a floor no real claim reaches.
pub const UNHELD: u64 = u64::MAX;

/// The gRPC metadata key a client carries the current token under, in its
/// display form, so a remote service can keep a floor per key and refuse a
/// call from a superseded claim.
pub const GRPC_METADATA_KEY: &str = "x-space-fencing-token";

/// What one scope's work runs under: its token, and what the scope's opener
/// attached for the work to find ([`attachment`]). Every task that re-enters
/// the scope ([`handle`], [`enter`]) shares it, so a token set once the
/// claim lands ([`set`]) fences all of them from then on.
#[derive(Clone, Default)]
pub struct Handle(Arc<Slot>);

#[derive(Default)]
struct Slot {
    token: Mutex<Option<Token>>,
    attachment: Option<Arc<dyn Any + Send + Sync>>,
}

impl Handle {
    fn new(token: Option<Token>, attachment: Option<Arc<dyn Any + Send + Sync>>) -> Self {
        Self(Arc::new(Slot {
            token: Mutex::new(token),
            attachment,
        }))
    }

    fn token(&self) -> Option<Token> {
        *self.0.token.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl fmt::Debug for Handle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Handle")
            .field("token", &self.token())
            .field("attached", &self.0.attachment.is_some())
            .finish()
    }
}

tokio::task_local! {
    static CURRENT: Handle;
}

/// The token the current task runs under, if any.
pub fn current() -> Option<Token> {
    CURRENT.try_with(Handle::token).ok().flatten()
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
    CURRENT.scope(Handle::new(token, None), future)
}

/// Runs `future` unfenced, with `attachment` for the work inside it to find
/// ([`attachment`]): a claim the scope's opener defers to that work, which
/// sets the token once the claim lands ([`set`]).
pub fn scope_attached<T>(
    attachment: Arc<dyn Any + Send + Sync>,
    future: impl Future<Output = T>,
) -> impl Future<Output = T> {
    CURRENT.scope(Handle::new(None, Some(attachment)), future)
}

/// The current scope, for detached work to re-enter with [`enter`]. `None`
/// outside any scope.
pub fn handle() -> Option<Handle> {
    CURRENT.try_with(Clone::clone).ok()
}

/// Runs `future` in the scope `handle` names, sharing its token and
/// attachment with every other task in it; `None` runs it unfenced.
pub fn enter<T>(
    handle: Option<Handle>,
    future: impl Future<Output = T>,
) -> impl Future<Output = T> {
    CURRENT.scope(handle.unwrap_or_default(), future)
}

/// Sets the current scope's token, for every task in it: the deferred claim
/// landed ([`scope_attached`]). `false` outside any scope.
pub fn set(token: Token) -> bool {
    CURRENT
        .try_with(|handle| {
            *handle
                .0
                .token
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(token);
        })
        .is_ok()
}

/// What the current scope's opener attached ([`scope_attached`]), if any.
pub fn attachment() -> Option<Arc<dyn Any + Send + Sync>> {
    CURRENT
        .try_with(|handle| handle.0.attachment.clone())
        .ok()
        .flatten()
}

tokio::task_local! {
    static RELEASED: std::cell::Cell<bool>;
}

async fn releasing<T>(handle: Handle, future: impl Future<Output = T>) -> (T, bool) {
    RELEASED
        .scope(std::cell::Cell::new(false), async move {
            let output = CURRENT.scope(handle, future).await;
            (output, RELEASED.with(std::cell::Cell::get))
        })
        .await
}

/// [`scope`], plus whether the work inside it released the claim its token
/// names itself ([`mark_released`]), so the caller has nothing left to
/// release.
pub async fn scope_releasing<T>(
    token: Option<Token>,
    future: impl Future<Output = T>,
) -> (T, bool) {
    releasing(Handle::new(token, None), future).await
}

/// [`scope_attached`], plus whether the work inside it released its claim,
/// as [`scope_releasing`] reports it.
pub async fn scope_releasing_attached<T>(
    attachment: Arc<dyn Any + Send + Sync>,
    future: impl Future<Output = T>,
) -> (T, bool) {
    releasing(Handle::new(None, Some(attachment)), future).await
}

/// [`enter`], plus whether the work inside it released its claim, as
/// [`scope_releasing`] reports it.
pub async fn enter_releasing<T>(
    handle: Option<Handle>,
    future: impl Future<Output = T>,
) -> (T, bool) {
    releasing(handle.unwrap_or_default(), future).await
}

/// Records, for the enclosing [`scope_releasing`], that the claim was
/// released. Does nothing outside one.
pub fn mark_released() {
    let _ = RELEASED.try_with(|released| released.set(true));
}

/// Whether the work in the enclosing [`scope_releasing`] has released its
/// claim so far ([`mark_released`]); `false` outside one.
pub fn released() -> bool {
    RELEASED.try_with(std::cell::Cell::get).unwrap_or(false)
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
