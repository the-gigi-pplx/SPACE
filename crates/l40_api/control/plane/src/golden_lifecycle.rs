//! The golden lifecycle's API half (`docs/transmuter/c1-golden-lifecycle`):
//! the lease gate around every lifecycle operation, and the reconciler that
//! classifies sandboxes and repairs expired operations.
//!
//! The lease is the only lifecycle serialization. An operation that spans a
//! node call (start, stop, suspend, restore, delete) opens the lease first: a
//! refusal (another operation open, an operator hold) fails the request with
//! `409 Conflict` before the operation starts, except that a wake that finds
//! the same wake open joins it instead (see [`joins`]), and answers once it
//! lands without running again ([`Gate::guard_joining`]). The operation then
//! runs fenced at its epoch: once a takeover or a newer operation bumps the
//! epoch, its lifecycle writes match nothing (`lifecycle_lease::fenced`), and
//! the node RPCs it makes carry the epoch for the worker to refuse. Its final
//! write closes the lease in the same statement, so the gate only closes an
//! operation that failed or that ended without such a write.
//!
//! A pause or a resume is one node call and one write, so it doesn't open
//! the lease. Before the node call the gate reads the lease once, without a
//! lock, and refuses with `409 Conflict` while an operation is open or a
//! hold is set, so neither pauses or resumes a VM another operation owns or
//! an operator froze. Its write then lands only while that still holds: one
//! read instead of an acquire and a close.
//!
//! An engine retry of a public operation whose attempt failed reopens the
//! lease at the same epoch: the operation ID is the lease's key.

use std::future::Future;
use std::time::Duration;

use pplx_space_golden_lifecycle::classify::Bounds;
use pplx_space_golden_lifecycle::graph::OperationKind;
use pplx_space_golden_lifecycle::lease::{Epoch, Outcome};
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_lifecycle::action::SandboxAction;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::lifecycle_lease::{self as lease, Acquired};

use crate::controllers::ControllerError;

pub mod reconciler;

pub const OP_DEADLINE_ENV: &str = "SPACE_GOLDEN_LIFECYCLE_OP_DEADLINE_SECS";
pub const RECONCILE_INTERVAL_ENV: &str = "SPACE_GOLDEN_LIFECYCLE_RECONCILE_INTERVAL_SECS";
pub const LAG_ENV: &str = "SPACE_GOLDEN_LIFECYCLE_LAG_SECS";

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    #[error("{0} must be a positive whole number of seconds, not {1:?}")]
    Seconds(&'static str, String),
}

/// The gate's and the reconciler's settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    /// How long an operation may stay open before the reconciler may take it
    /// over (a suspend twice that, see [`Self::deadline_for`]). Also the
    /// deadline a takeover gives the reconciler.
    pub op_deadline: Duration,
    pub reconcile_interval: Duration,
    /// The classifier's bounds on legal deviations.
    pub bounds: Bounds,
    /// How many sandboxes one census and one expired scan read.
    pub scan_limit: i64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            op_deadline: Duration::from_secs(300),
            reconcile_interval: Duration::from_secs(10),
            bounds: Bounds::default(),
            scan_limit: 1000,
        }
    }
}

fn seconds(
    lookup: &impl Fn(&str) -> Option<String>,
    name: &'static str,
    default: Duration,
) -> Result<Duration, ConfigError> {
    match lookup(name) {
        None => Ok(default),
        Some(raw) => match raw.trim().parse::<u64>() {
            Ok(secs) if secs > 0 => Ok(Duration::from_secs(secs)),
            _ => Err(ConfigError::Seconds(name, raw)),
        },
    }
}

impl Config {
    /// How long an operation of `kind` may stay open. A suspend gets twice
    /// [`Self::op_deadline`]: its durability wait alone may take the whole
    /// default, and the handoff and final write come after it.
    pub fn deadline_for(&self, kind: OperationKind) -> Duration {
        match kind {
            OperationKind::Suspend => self.op_deadline.saturating_mul(2),
            _ => self.op_deadline,
        }
    }

    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        let default = Self::default();
        Ok(Self {
            op_deadline: seconds(&lookup, OP_DEADLINE_ENV, default.op_deadline)?,
            reconcile_interval: seconds(
                &lookup,
                RECONCILE_INTERVAL_ENV,
                default.reconcile_interval,
            )?,
            bounds: Bounds {
                lag: seconds(&lookup, LAG_ENV, default.bounds.lag)?,
                ..default.bounds
            },
            scan_limit: default.scan_limit,
        })
    }

    /// The environment's settings; a malformed value logs and falls back to
    /// the defaults rather than failing the process.
    pub fn from_env_or_default() -> Self {
        Self::from_env().unwrap_or_else(|error| {
            tracing::error!(%error, "golden lifecycle: bad configuration; using the defaults");
            Self::default()
        })
    }
}

/// The operation `action` opens on a sandbox stored as `lifecycle`, if it's a
/// lifecycle operation. A wake (explicit, implicit, or a start) resolves to
/// the start or restore its lifecycle allows (a restoring row's to the
/// restore, and a paused row's to a start, since it runs the start path, not
/// the resume action's single call). On a sandbox that's already started it resolves to a start
/// too: that wake isn't a no-op (a started-sandbox recovery redispatches its
/// wake, and a Kubernetes start recreates a missing pod), so it mustn't run
/// while another operation or a hold owns the sandbox. A connect that finds
/// the guest running in place touches it without a wake and opens nothing.
///
/// Every other lifecycle a wake can meet (a transitional row, or one the
/// caller didn't load or can't read) opens a start too, so the wake never
/// runs past an open operation or a hold; the action itself still decides
/// whether that lifecycle can start, and the acquire refuses a lifecycle
/// this release can't read.
pub fn operation_for(
    action: SandboxAction,
    lifecycle: Option<SandboxLifecycle>,
) -> Option<OperationKind> {
    match action {
        SandboxAction::Suspend => Some(OperationKind::Suspend),
        SandboxAction::Restore => Some(OperationKind::Restore),
        SandboxAction::Resume => Some(OperationKind::Resume),
        SandboxAction::Pause => Some(OperationKind::Pause),
        SandboxAction::Stop | SandboxAction::Kill => Some(OperationKind::Stop),
        // A wake on a restoring row is a restore retry or reclaim (the
        // controller treats `restoring` as restore-eligible), so it goes
        // through the restore lease like any other restore.
        SandboxAction::Start | SandboxAction::Wake | SandboxAction::ImplicitWake(_) => {
            match lifecycle {
                Some(SandboxLifecycle::Restoring) => Some(OperationKind::Restore),
                // The single-call resume is the `Resume` action's. A wake or
                // a start of a paused row runs the start path (a route
                // reservation, a node call and a receipt on Direct), so it
                // opens a start and stays fenced.
                Some(SandboxLifecycle::Paused) => Some(OperationKind::Start),
                Some(lifecycle) => {
                    Some(OperationKind::for_wake(lifecycle).unwrap_or(OperationKind::Start))
                }
                None => Some(OperationKind::Start),
            }
        }
        SandboxAction::Checkpoint
        | SandboxAction::EnableSnapshots
        | SandboxAction::DisableSnapshots
        | SandboxAction::Stats
        | SandboxAction::OpenPort
        | SandboxAction::Rollback
        | SandboxAction::Spaced
        | SandboxAction::Update => None,
    }
}

/// Wraps lifecycle operations in the lease.
#[derive(Debug, Clone, Default)]
pub struct Gate {
    config: Config,
    owner: String,
}

impl Gate {
    pub fn new(config: Config) -> Self {
        let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "local".to_owned());
        Self {
            config,
            owner: format!("api/{host}/{}", std::process::id()),
        }
    }

    pub fn from_env() -> Self {
        Self::new(Config::from_env_or_default())
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    /// Who this process's leases name as their owner.
    pub fn owner(&self) -> &str {
        &self.owner
    }

    /// Runs `operation` under the lease for `kind`. With `kind` `None` (not a
    /// lifecycle operation) it runs unfenced. A pause or a resume (see the
    /// module docs) also runs unfenced, but only once a read of the lease
    /// finds no operation open and no hold set, and its lifecycle write lands
    /// only while that still holds.
    ///
    /// The lease opens with one conditional write that bumps the epoch (or,
    /// for a retry of the public operation whose attempt failed, keeps it).
    /// The operation's final write closes it under that epoch; if the
    /// operation failed, or ended without one, the gate closes it. If the
    /// reconciler took the operation over meanwhile, every write the
    /// operation makes, its close included, matches nothing, and the
    /// reconciler's repair stands.
    pub async fn guard<T, F>(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        kind: Option<OperationKind>,
        operation: F,
    ) -> Result<T, ControllerError>
    where
        F: Future<Output = Result<T, ControllerError>>,
    {
        self.run(
            db,
            sandbox_id,
            kind,
            |_| operation,
            None::<(String, fn() -> T, Duration)>,
        )
        .await
    }

    /// [`Self::guard`] for a wake that may join the same wake open (see
    /// [`joins`]) instead of being refused. Once the joined wake lands
    /// (`started`, nothing open, no hold), the joiner answers with
    /// `joined()` and doesn't run `operation`: the sandbox is already where
    /// the operation would take it, and replaying it would redo its node
    /// calls (a second restore, a second route reservation) for nothing.
    ///
    /// `join_key` is what the wake does (its action): a wake only joins one
    /// that opened with the same key, since two wakes of one kind can still
    /// differ (a Direct start of a suspended sandbox boots it, a restore
    /// selects a snapshot), and only once the joined operation closed
    /// successfully.
    ///
    /// The join waits at most `within`, the caller's remaining blocking
    /// budget, or the lease's deadline if that's sooner. Once the budget is
    /// what ran out, the joiner answers `503` with the deadline elapsed, as
    /// the caller's own wait would.
    ///
    /// `operation` builds the wake from what's left of `within` when it
    /// starts, so a wake that runs after a failed join only gets the rest of
    /// the caller's budget, under its substrate's own timeout handling.
    #[allow(
        clippy::too_many_arguments,
        reason = "the join's key, budget and answer are separate inputs of one call"
    )]
    pub async fn guard_joining<T, O, F, J>(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        kind: Option<OperationKind>,
        join_key: impl Into<String>,
        operation: O,
        within: Duration,
        joined: J,
    ) -> Result<T, ControllerError>
    where
        O: FnOnce(Duration) -> F,
        F: Future<Output = Result<T, ControllerError>>,
        J: FnOnce() -> T,
    {
        self.run(
            db,
            sandbox_id,
            kind,
            operation,
            Some((join_key.into(), joined, within)),
        )
        .await
    }

    /// Acquires `kind`'s lease, or gives up at `until` (`None`). An
    /// acquisition is one autocommit statement, which dropping its future
    /// doesn't cancel: a statement blocked on the lease row can still open
    /// the operation after its caller gave up or went away. So the statement
    /// runs in a task of its own, and an opened operation travels back in an
    /// [`Abandonable`], which closes it as failed unless the caller takes it
    /// in time: past `until`, or once the caller's future is dropped, it
    /// lands nowhere and is closed.
    async fn acquire_within(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        kind: OperationKind,
        key: Option<String>,
        join_key: Option<String>,
        until: Option<tokio::time::Instant>,
    ) -> Option<Result<Acquired, lease::LeaseError>> {
        let db = db.clone();
        let owner = self.owner.clone();
        let deadline = self.config.deadline_for(kind);
        let (sender, receiver) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let acquired = lease::acquire_joinable(
                &db,
                sandbox_id,
                kind,
                &owner,
                key.as_deref(),
                deadline,
                join_key.as_deref().filter(|_| is_wake(kind)),
            )
            .await;
            // A refused send drops the acquisition, which closes it.
            let _ = sender.send(Abandonable {
                db,
                sandbox_id,
                kind,
                acquired: Some(acquired),
            });
        });
        let received = match until {
            Some(until) => tokio::time::timeout_at(until, receiver).await.ok()?,
            None => receiver.await,
        };
        let Ok(acquisition) = received else {
            // The task panicked before it sent anything: answer as
            // unavailable, as a lost acquisition would.
            tracing::warn!(%sandbox_id, op = kind.as_str(), "golden lifecycle: acquisition task failed");
            return None;
        };
        // Done, but past the deadline (both were ready): answer as if the
        // deadline won, and the drop closes what opened.
        if until.is_some_and(|until| tokio::time::Instant::now() >= until) {
            return None;
        }
        Some(acquisition.take())
    }

    async fn run<T, O, F, J>(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        kind: Option<OperationKind>,
        operation: O,
        joining: Option<(String, J, Duration)>,
    ) -> Result<T, ControllerError>
    where
        O: FnOnce(Duration) -> F,
        F: Future<Output = Result<T, ControllerError>>,
        J: FnOnce() -> T,
    {
        // What's left of the caller's budget when the operation starts.
        let started = tokio::time::Instant::now();
        let budget = joining.as_ref().map(|(_, _, within)| *within);
        let left = move || match budget {
            Some(within) => within.saturating_sub(started.elapsed()),
            None => Duration::MAX,
        };
        let Some(kind) = kind else {
            return operation(left()).await;
        };
        if !opens_lease(kind) {
            return match admit_unfenced(db, sandbox_id).await {
                Ok(None) => operation(left()).await,
                Ok(Some(refusal)) => {
                    tracing::info!(
                        %sandbox_id, op = kind.as_str(), refusal = %refusal,
                        "golden lifecycle: lease refused"
                    );
                    Err(ControllerError::conflict(refusal))
                }
                Err(error) => {
                    tracing::warn!(%sandbox_id, op = kind.as_str(), %error, "golden lifecycle: lease unavailable");
                    Err(ControllerError::service_unavailable(
                        "lifecycle lease unavailable",
                    ))
                }
            };
        }
        let key = pplx_space_fencing_token::claimant();
        let (join_key, mut joined, within) = match joining {
            Some((key, joined, within)) => (Some(key), Some(joined), within),
            None => (None, None, self.config.op_deadline),
        };
        let budget_bound = within < self.config.op_deadline;
        let now = tokio::time::Instant::now();
        let join_until = now + within.min(self.config.op_deadline);
        // The caller's own deadline, whatever the lease's deadline is. A
        // caller that brings one (a wake with a ready timeout) is bounded by
        // it in the gate's own waits: every acquisition, a failed join's
        // reacquisition included. The operation itself keeps its
        // substrate's timeouts and cancellation handling (a Direct restore
        // converges or rolls back under its own budget), so the gate never
        // cuts it off.
        let caller_until = now + within;
        let caller_bounded = join_key.is_some();
        let mut contended = 0;
        let elapsed =
            || ControllerError::service_unavailable("the caller's lifecycle deadline elapsed");
        let refusal = loop {
            let acquired = match self
                .acquire_within(
                    db,
                    sandbox_id,
                    kind,
                    key.clone(),
                    join_key.clone(),
                    caller_bounded.then_some(caller_until),
                )
                .await
            {
                Some(acquired) => acquired,
                None => return Err(elapsed()),
            };
            break match acquired {
                Ok(Acquired::Opened {
                    epoch,
                    origin,
                    reused,
                }) => {
                    tracing::debug!(
                        %sandbox_id, op = kind.as_str(), epoch = epoch.get(), %origin, reused,
                        "golden lifecycle: lease opened"
                    );
                    let (result, closed) =
                        lease::fenced_closing(sandbox_id, epoch, operation(left())).await;
                    if closed && result.is_ok() {
                        return result;
                    }
                    let outcome = if result.is_ok() {
                        Outcome::Completed
                    } else {
                        Outcome::Failed
                    };
                    match lease::close(db, sandbox_id, epoch, outcome).await {
                        Ok(true) => tracing::debug!(
                            %sandbox_id, op = kind.as_str(), epoch = epoch.get(),
                            outcome = outcome.as_str(), "golden lifecycle: lease closed"
                        ),
                        // The final write closed it, or a delete removed the
                        // row and its lease with it.
                        Ok(false)
                            if closed || (kind == OperationKind::Delete && result.is_ok()) => {}
                        // The reconciler took the operation over: its writes,
                        // the stamps' included, matched nothing (a refused
                        // stamp doesn't fail its call), and the repair
                        // decides where the row ends up. The call doesn't
                        // report a success it can't vouch for.
                        Ok(false) if result.is_ok() => {
                            tracing::warn!(
                                %sandbox_id, op = kind.as_str(), epoch = epoch.get(),
                                "golden lifecycle: taken over before it completed"
                            );
                            return Err(ControllerError::conflict(format!(
                                "sandbox {sandbox_id}: the {kind} operation at epoch {epoch} \
                                 was taken over before it completed"
                            )));
                        }
                        Ok(false) => tracing::warn!(
                            %sandbox_id, op = kind.as_str(), epoch = epoch.get(),
                            outcome = outcome.as_str(),
                            "golden lifecycle: stale epoch, completion rejected"
                        ),
                        Err(error) => {
                            tracing::warn!(
                                %sandbox_id, op = kind.as_str(), epoch = epoch.get(), %error,
                                "golden lifecycle: lease close failed"
                            );
                            // Nothing established that the epoch still owned
                            // the row or that the operation closed, so a
                            // success isn't vouched for: the caller retries,
                            // and the reconciler closes what's left open.
                            if result.is_ok() {
                                return Err(ControllerError::service_unavailable(format!(
                                    "sandbox {sandbox_id}: the {kind} operation at epoch {epoch} \
                                     ran but its lease didn't close; retry"
                                )));
                            }
                        }
                    }
                    return result;
                }
                // The operation reports its own not-found.
                Ok(Acquired::NotFound) => return operation(left()).await,
                Ok(Acquired::Busy {
                    kind: open,
                    epoch,
                    join: open_key,
                }) if joined.is_some()
                    && joins(kind, open, join_key.as_deref(), open_key.as_deref()) =>
                {
                    match join(db, sandbox_id, epoch, join_until).await {
                        Ok(Joined::Started) => {
                            tracing::info!(
                                %sandbox_id, op = kind.as_str(), epoch = epoch.get(),
                                "golden lifecycle: joined the open wake"
                            );
                            if let Some(answer) = joined.take() {
                                return Ok(answer());
                            }
                            continue;
                        }
                        // The caller's deadline bounds the reacquisition.
                        Ok(Joined::Retry) if tokio::time::Instant::now() < join_until => continue,
                        Ok(Joined::Gone) => return operation(left()).await,
                        Ok(Joined::Retry | Joined::TimedOut) if budget_bound => {
                            tracing::info!(
                                %sandbox_id, op = kind.as_str(), epoch = epoch.get(),
                                "golden lifecycle: the caller's deadline elapsed while joining"
                            );
                            return Err(ControllerError::service_unavailable(
                                "wake deadline elapsed while joining an open wake",
                            ));
                        }
                        Ok(Joined::Retry | Joined::TimedOut) => format!(
                            "sandbox {sandbox_id} has a {open} operation open at epoch {epoch}"
                        ),
                        Err(error) => {
                            tracing::warn!(%sandbox_id, op = kind.as_str(), %error, "golden lifecycle: lease unavailable");
                            return Err(ControllerError::service_unavailable(
                                "lifecycle lease unavailable",
                            ));
                        }
                    }
                }
                // A wake refused by a suspend answers as a wake that found
                // the suspend finalizing always has: retry shortly.
                Ok(Acquired::Busy {
                    kind: OperationKind::Suspend,
                    ..
                }) if is_wake(kind) => {
                    return Err(
                        crate::controllers::substrate::SubstrateError::suspend_in_flight(
                            sandbox_id,
                        )
                        .into(),
                    );
                }
                Ok(Acquired::Busy {
                    kind: open, epoch, ..
                }) => {
                    format!("sandbox {sandbox_id} has a {open} operation open at epoch {epoch}")
                }
                Ok(Acquired::Held { reason }) => {
                    format!("sandbox {sandbox_id} is held for an operator: {reason}")
                }
                // A wake racing others retries a few times: the winner may
                // already have closed.
                Ok(Acquired::Contended)
                    if is_wake(kind)
                        && contended < CONTENDED_RETRIES
                        && tokio::time::Instant::now() < join_until =>
                {
                    contended += 1;
                    continue;
                }
                Ok(Acquired::Contended) => format!("sandbox {sandbox_id}: lease contended, retry"),
                Err(error) => {
                    tracing::warn!(%sandbox_id, op = kind.as_str(), %error, "golden lifecycle: lease unavailable");
                    return Err(ControllerError::service_unavailable(
                        "lifecycle lease unavailable",
                    ));
                }
            };
        };
        tracing::info!(
            %sandbox_id, op = kind.as_str(), refusal = %refusal,
            "golden lifecycle: lease refused"
        );
        Err(ControllerError::conflict(refusal))
    }
}

/// An acquisition on its way to the caller that asked for it. Dropped
/// before [`Abandonable::take`], with an operation opened, it closes that
/// operation as failed: nothing ran under it.
struct Abandonable {
    db: Db,
    sandbox_id: SandboxId,
    kind: OperationKind,
    acquired: Option<Result<Acquired, lease::LeaseError>>,
}

impl Abandonable {
    fn take(mut self) -> Result<Acquired, lease::LeaseError> {
        self.acquired
            .take()
            .expect("an acquisition is taken at most once")
    }
}

impl Drop for Abandonable {
    fn drop(&mut self) {
        let Some(Ok(Acquired::Opened { epoch, .. })) = self.acquired.take() else {
            return;
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let (db, sandbox_id, kind) = (self.db.clone(), self.sandbox_id, self.kind);
        runtime.spawn(async move {
            tracing::info!(
                %sandbox_id, op = kind.as_str(), epoch = epoch.get(),
                "golden lifecycle: closing an operation its caller gave up on"
            );
            if let Err(error) = lease::close(&db, sandbox_id, epoch, Outcome::Failed).await {
                tracing::warn!(
                    %sandbox_id, op = kind.as_str(), epoch = epoch.get(), %error,
                    "golden lifecycle: lease close failed"
                );
            }
        });
    }
}

/// Whether a pause or a resume may make its node call: no operation is open
/// and no hold is set. One lock-free primary-key read; its final write
/// rechecks the same thing under the lease row's lock. `Some`: the refusal.
/// A missing lease row (the sandbox is gone) admits, and the operation
/// reports its own not-found.
async fn admit_unfenced(
    db: &Db,
    sandbox_id: SandboxId,
) -> Result<Option<String>, lease::LeaseError> {
    Ok(match lease::read(db, sandbox_id).await? {
        Some(view) => match (view.open, view.hold) {
            (Some(open), _) => Some(format!(
                "sandbox {sandbox_id} has a {} operation open at epoch {}",
                open.kind, open.epoch
            )),
            (None, Some(reason)) => Some(format!(
                "sandbox {sandbox_id} is held for an operator: {reason}"
            )),
            (None, None) => None,
        },
        None => None,
    })
}

/// Whether `kind` opens the lease. A pause and a resume don't: each is one
/// node call and one write. The gate admits the call only while no operation
/// is open and no hold is set ([`admit_unfenced`]), and the write itself only
/// lands while that still holds.
pub fn opens_lease(kind: OperationKind) -> bool {
    !matches!(kind, OperationKind::Pause | OperationKind::Resume)
}

pub(crate) fn is_wake(kind: OperationKind) -> bool {
    matches!(
        kind,
        OperationKind::Start | OperationKind::Resume | OperationKind::Restore
    )
}

/// Whether a `kind` that finds `open` in flight joins it instead of being
/// refused: a wake that finds the same wake open, opened with the same join
/// key. Concurrent connects to one sandbox converge on one restore (or
/// start) with every caller answered; refusing all but one would turn the
/// race into errors.
fn joins(
    kind: OperationKind,
    open: OperationKind,
    key: Option<&str>,
    open_key: Option<&str>,
) -> bool {
    kind == open && is_wake(kind) && key.is_some() && key == open_key
}

/// What a wake that joined an open one found when that one closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Joined {
    /// The row reached `started` with no operation open and no hold: the
    /// wake has nothing left to do, and answers without running.
    Started,
    /// The joined operation closed short of `started` (it failed or was
    /// rolled back), another one opened, or a hold landed: the wake tries
    /// for the lease again, and the lease decides.
    Retry,
    /// The row is gone; the wake reports its own not-found.
    Gone,
    /// The joined operation stayed open past the wait.
    TimedOut,
}

const CONTENDED_RETRIES: u32 = 3;
const JOIN_POLL_FIRST: Duration = Duration::from_millis(50);
const JOIN_POLL_MAX: Duration = Duration::from_millis(250);
/// What a join keeps back from its last sleep for the read that follows it,
/// so a wake that lands just before the deadline still answers the joiner.
const JOIN_READ_RESERVE: Duration = Duration::from_millis(20);

#[cfg(test)]
pub(crate) static JOINING: std::sync::Mutex<Vec<SandboxId>> = std::sync::Mutex::new(Vec::new());

/// Waits until the operation open at `epoch` closes, or `until`. Polls with
/// a backoff from 50ms to 250ms: a restore takes about a second, so twenty
/// joiners cost about eighty one-row reads a second while it runs. The last
/// sleep is cut to the time left, less a reserve for one more read, and every
/// read is bounded by `until`.
async fn join(
    db: &Db,
    sandbox_id: SandboxId,
    epoch: Epoch,
    until: tokio::time::Instant,
) -> Result<Joined, lease::LeaseError> {
    use pplx_space_golden_lifecycle::classify::StoredFact;
    #[cfg(test)]
    JOINING.lock().expect("joining").push(sandbox_id);
    let mut poll = JOIN_POLL_FIRST;
    loop {
        let Ok(read) = tokio::time::timeout_at(until, lease::facts_of(db, sandbox_id)).await else {
            return Ok(Joined::TimedOut);
        };
        let Some(facts) = read? else {
            return Ok(Joined::Gone);
        };
        let Some(view) = facts.lease else {
            return Ok(Joined::Retry);
        };
        if view.epoch == epoch && view.open.is_some() {
            let left = until
                .saturating_duration_since(tokio::time::Instant::now())
                .saturating_sub(JOIN_READ_RESERVE);
            if left.is_zero() {
                return Ok(Joined::TimedOut);
            }
            tokio::time::sleep(poll.min(left)).await;
            poll = (poll * 2).min(JOIN_POLL_MAX);
            continue;
        }
        return Ok(match facts.stored {
            // A row that's `started` only answers the joiner if the
            // operation that closed last succeeded: a failed recovery of a
            // sandbox that was already `started` leaves it `started` with
            // the runtime still down, so the joiner runs its own.
            StoredFact::Live(SandboxLifecycle::Started)
                if view.open.is_none() && view.hold.is_none() =>
            {
                // Only the joined operation's own success answers: if
                // another one ran since, the joiner goes back to the lease.
                let Ok(outcome) =
                    tokio::time::timeout_at(until, lease::last_outcome(db, sandbox_id)).await
                else {
                    return Ok(Joined::TimedOut);
                };
                match outcome? {
                    Some((at, Some(Outcome::Completed | Outcome::Converged)))
                        if at == epoch && view.epoch == epoch =>
                    {
                        Joined::Started
                    }
                    _ => Joined::Retry,
                }
            }
            StoredFact::Tombstone => Joined::Gone,
            StoredFact::Live(_) | StoredFact::Unknown(_) => Joined::Retry,
        });
    }
}

#[cfg(test)]
mod tests;
