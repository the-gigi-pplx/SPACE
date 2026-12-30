//! The golden lifecycle's API half (`docs/transmuter/c1-golden-lifecycle`):
//! the lease gate around every lifecycle operation, and the reconciler that
//! classifies sandboxes and repairs expired operations.
//!
//! The lease is the only lifecycle serialization. Every lifecycle operation
//! (start, stop, pause, resume, suspend, restore and wake, delete) runs
//! under it, but the gate commits nothing of its own: it reads the lease,
//! and an operation open or a hold set fails the request with `409
//! Conflict` before the operation starts, except that a wake that finds a
//! wake open under its own join key joins it instead (see [`joins`]), and answers once it
//! lands without running again ([`Gate::guard_joining`]). Otherwise the
//! operation runs with its open deferred to its first write
//! (`lifecycle_lease::deferred`): the transaction of a claim, an execution
//! claim, a route reservation or a delete intent opens it in its own
//! commit, and refuses (raising, so nothing in it lands) if another
//! operation or a hold got there first. From that write on the operation is
//! fenced at its epoch: once a takeover or a newer operation bumps the
//! epoch, its lifecycle writes match nothing, and the node RPCs it makes
//! carry the epoch for the worker to refuse. Its final write closes the
//! lease in the same statement (`lifecycle_lease::settle`), so a successful
//! operation commits no more than its writes, and the gate only closes an
//! operation that failed or that ended without such a write.
//!
//! Stop, kill, pause and resume open on their own before their node call
//! (`lifecycle_lease::open_pending_now_from`), so an operation racing one is
//! refused as busy while its node call is in flight, and their result is
//! the closing write at that epoch. Each opens only from the lifecycles
//! the admission gate lets it run from ([`admission`]), and a pause or a
//! resume skips the gate's read, since that open refuses it the same way.
//! A refused open answers from admission on the row as it reads it then.
//! Every other lifecycle action is admitted from the row the caller read,
//! before the gate reads anything ([`admission::admit_entry`]). An operation whose only
//! write is its result (a Direct suspend that writes nothing before its node
//! call) opens and closes in that one write, which lands only while no
//! operation is open and no hold is set.
//!
//! An engine retry of a public operation whose attempt failed opens the
//! lease at a new epoch, as every attempt does; the operation ID is the
//! lease's key, which ties the retry to the operation.

use std::future::Future;
use std::time::Duration;

use pplx_space_golden_lifecycle::admission::{Admission, Blocker};
use pplx_space_golden_lifecycle::classify::Bounds;
use pplx_space_golden_lifecycle::graph::OperationKind;
use pplx_space_golden_lifecycle::lease::{Epoch, Outcome};
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_lifecycle::action::SandboxAction;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::lifecycle_lease::{self as lease, Acquired};

use crate::controllers::ControllerError;

pub(crate) mod admission;
pub mod reconciler;

mod join;
use join::*;

pub const OP_DEADLINE_ENV: &str = "SPACE_GOLDEN_LIFECYCLE_OP_DEADLINE_SECS";
pub const RECONCILE_INTERVAL_ENV: &str = "SPACE_GOLDEN_LIFECYCLE_RECONCILE_INTERVAL_SECS";
pub const LAG_ENV: &str = "SPACE_GOLDEN_LIFECYCLE_LAG_SECS";
pub const DELETE_RETRY_WINDOW_ENV: &str = "SPACE_GOLDEN_LIFECYCLE_DELETE_RETRY_WINDOW_SECS";
/// Turns on the retry bound ([`Config::retry_hold`]); off by default.
pub const RETRY_HOLD_ENV: &str = "SPACE_GOLDEN_LIFECYCLE_RETRY_HOLD";
/// Turns on the legacy `created` discard ([`Config::discard_legacy_created`]);
/// off by default.
pub const DISCARD_LEGACY_CREATED_ENV: &str = "SPACE_GOLDEN_LIFECYCLE_DISCARD_LEGACY_CREATED";
/// Turns on the expired warm-claim discard ([`Config::discard_expired_claims`]);
/// off by default.
pub const DISCARD_EXPIRED_CLAIMS_ENV: &str = "SPACE_GOLDEN_LIFECYCLE_DISCARD_EXPIRED_CLAIMS";
/// Lets a wake supersede a suspend that recorded its capture
/// ([`Config::supersede_captured_suspends`]); off by default.
pub const SUPERSEDE_CAPTURED_SUSPENDS_ENV: &str = "SPACE_DURABLE_SUSPEND_SUPERSEDE_ENABLED";

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    #[error("{0} must be a positive whole number of seconds, not {1:?}")]
    Seconds(&'static str, String),
    #[error("{0} must be true or false, not {1:?}")]
    Switch(&'static str, String),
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
    /// How long after a delete opened the reconciler keeps retrying its
    /// teardown; past it, a delete that still fails is quarantined, and
    /// stays not-found to users.
    pub delete_retry_window: Duration,
    /// Whether a client's retries of a failing start or restore are bounded:
    /// when on, the gate holds a sandbox whose starts and restores have kept
    /// failing for longer than [`Self::op_deadline`] before the next one
    /// opens ([`lease::retries::hold_exhausted_retries`]). Off by default,
    /// per the mixed-version rule: it's turned on once every API and
    /// reconciler writer keeps `failing_run`.
    pub retry_hold: bool,
    /// Whether the reconciler discards legacy `created` rows: each pass
    /// adopts as many of its own substrate's `created` rows that have no
    /// operation open and no hold as it leaves teardown slots free, as
    /// expired creates ([`lease::adopt_legacy_created`]), which the next
    /// pass's create discard deletes, tearing down any pod. Off by default: rows a
    /// release before this one wrote may still back a pod someone relies on,
    /// so a rollout turns it on deliberately, after a census.
    pub discard_legacy_created: bool,
    /// Whether the reconciler discards an expired warm claim (a `create`
    /// from the claimed `paused`) as an unfinished create, deleting the row
    /// and tearing down its runtime. Off by default: releases before Warm
    /// opened the claim as a `resume` and roll an expired one back to
    /// `paused`, and do the same to a `create` from `paused`, so until none
    /// of them is left a replica that discards would disagree with one that
    /// rolls back. Off, the claim rolls back to `paused` when the row and
    /// node rest there and is quarantined otherwise
    /// ([`pplx_space_golden_lifecycle::classify::decide_expired_retaining_claims`]).
    pub discard_expired_claims: bool,
    /// Whether a wake supersedes a suspend that recorded its capture,
    /// resuming the capture instead of waiting on its upload
    /// ([`lease::supersede`]). Off by default, per the mixed-version rule:
    /// a release before the supersede neither refuses a superseded
    /// suspend's redelivery nor keeps its key across a takeover, so off, a
    /// wake meets an open suspend as it did before (it opens a start, is
    /// refused while the suspend is open, and a connect waits on the
    /// upload). It's turned on once every API and cluster-controller
    /// replica runs a release that honors a supersede. Off creates no new
    /// supersede, and nothing else: whatever an earlier supersede wrote
    /// (its superseding restore, its superseded keys) is honored either way.
    /// Read once, when the process builds its gate; read it through
    /// [`Gate::supersedes_captured_suspends`].
    pub supersede_captured_suspends: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            op_deadline: Duration::from_secs(300),
            reconcile_interval: Duration::from_secs(10),
            bounds: Bounds::default(),
            scan_limit: 1000,
            delete_retry_window: Duration::from_secs(1200),
            retry_hold: false,
            discard_legacy_created: false,
            discard_expired_claims: false,
            supersede_captured_suspends: false,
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

fn switch(
    lookup: &impl Fn(&str) -> Option<String>,
    name: &'static str,
) -> Result<bool, ConfigError> {
    match lookup(name) {
        None => Ok(false),
        Some(raw) => match raw.trim().to_ascii_lowercase().as_str() {
            "true" | "1" => Ok(true),
            "false" | "0" | "" => Ok(false),
            _ => Err(ConfigError::Switch(name, raw)),
        },
    }
}

/// A switch that's on only when it's explicitly set to true. Anything but
/// `true` or `1` leaves it off, and a value that's neither on nor off logs
/// instead of failing the configuration, so a typo leaves the switch off
/// without resetting the other settings to their defaults.
fn opt_in(lookup: &impl Fn(&str) -> Option<String>, name: &'static str) -> bool {
    switch(lookup, name).unwrap_or_else(|error| {
        tracing::warn!(%error, "golden lifecycle: bad switch; leaving it off");
        false
    })
}

impl Config {
    /// How long an operation of `kind` may stay open. A suspend gets twice
    /// [`Self::op_deadline`]: its durability wait alone may take the whole
    /// default, and the handoff and final write come after it.
    pub fn deadline_for(&self, kind: OperationKind) -> Duration {
        match kind {
            OperationKind::Suspend | OperationKind::Create => self.op_deadline.saturating_mul(2),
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
            delete_retry_window: seconds(
                &lookup,
                DELETE_RETRY_WINDOW_ENV,
                default.delete_retry_window,
            )?,
            retry_hold: switch(&lookup, RETRY_HOLD_ENV)?,
            discard_legacy_created: switch(&lookup, DISCARD_LEGACY_CREATED_ENV)?,
            discard_expired_claims: switch(&lookup, DISCARD_EXPIRED_CLAIMS_ENV)?,
            supersede_captured_suspends: opt_in(&lookup, SUPERSEDE_CAPTURED_SUSPENDS_ENV),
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
///
/// This is the mapping with the supersede on; callers go through
/// [`Gate::operation_for`], which applies the switch.
fn operation_for(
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
                // A wake of a suspending row supersedes the suspend once its
                // capture landed: it resumes the capture as a restore
                // (`lease::supersede`), which later wakes join. With the
                // supersede off, `Gate::operation_for` opens a start instead.
                Some(SandboxLifecycle::Suspending) => Some(OperationKind::Restore),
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

    /// Whether a wake may supersede a suspend that recorded its capture
    /// ([`Config::supersede_captured_suspends`]). Every call site reads the
    /// switch here, so another store can back it without touching them.
    pub fn supersedes_captured_suspends(&self) -> bool {
        self.config.supersede_captured_suspends
    }

    /// Whether `action`'s wake supersedes a suspend that recorded its
    /// capture ([`Self::guard_waking_seen`]): only with the switch on, and
    /// only a wake or an implicit wake, whose substrate wake resumes the
    /// capture under the suspend it supersedes. A start or an explicit
    /// restore takes a path that doesn't, so it stays refused as busy
    /// behind the suspend.
    pub fn supersedes(&self, action: SandboxAction) -> bool {
        self.supersedes_captured_suspends()
            && matches!(action, SandboxAction::Wake | SandboxAction::ImplicitWake(_))
    }

    /// [`operation_for`] under this gate's switch: with the supersede off, a
    /// wake of a `suspending` row opens a start, as before the supersede, so
    /// the open suspend refuses it and nothing resumes the capture under it.
    pub fn operation_for(
        &self,
        action: SandboxAction,
        lifecycle: Option<SandboxLifecycle>,
    ) -> Option<OperationKind> {
        let wake = matches!(
            action,
            SandboxAction::Start | SandboxAction::Wake | SandboxAction::ImplicitWake(_)
        );
        if wake
            && lifecycle == Some(SandboxLifecycle::Suspending)
            && !self.supersedes_captured_suspends()
        {
            return Some(OperationKind::Start);
        }
        operation_for(action, lifecycle)
    }

    /// Runs a create under the operation its insert opens
    /// ([`pplx_space_sandbox_store::create::insert_unplaced_at`]): `create`
    /// for a plain create, `restore` for a fork restored as a new sandbox.
    /// The row is born owned at a fresh incarnation epoch, so no acquire
    /// runs; the insert fences the rest of the create at that epoch
    /// ([`lease::inserting`]). A plain create's finalize is its closing
    /// write. One the create's own writes didn't close is closed here once
    /// it succeeded. A failed plain create has already discarded its row
    /// (deletes the row and tears down the pod: Absent) or, when that
    /// teardown failed, left its operation open for the reconciler, which
    /// discards it after the deadline or quarantines it, so its failure
    /// closes nothing. A failed restoring create is closed as failed, as
    /// before. A close that matches nothing is a create the reconciler took
    /// over after its deadline, whose repair stands.
    ///
    /// One attempt at a time: the public operation's claim serializes its
    /// attempts, and an attempt that finds an earlier attempt's create still
    /// open waits for it rather than create the row again.
    pub async fn guard_create<T, F>(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        restoring: bool,
        operation: F,
    ) -> Result<T, ControllerError>
    where
        F: Future<Output = Result<T, ControllerError>>,
    {
        self.guard_create_until(
            db,
            sandbox_id,
            restoring,
            None::<(std::time::Duration, fn() -> ControllerError)>,
            operation,
        )
        .await
    }

    /// [`Self::guard_create`] for a create that gives up at `deadline`
    /// (`Some((after, error))`): while its operation is still open when
    /// `after` passes, the create is dropped and answers `error()`, so no
    /// substrate call of it outlives the deadline the reconciler's takeover
    /// starts at. A create whose closing write already landed (or that left
    /// its operation for the reconciler) isn't dropped: what's left of it is
    /// past the operation, and its caller gets its result.
    pub async fn guard_create_until<T, F, E>(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        restoring: bool,
        deadline: Option<(std::time::Duration, E)>,
        operation: F,
    ) -> Result<T, ControllerError>
    where
        F: Future<Output = Result<T, ControllerError>>,
        E: FnOnce() -> ControllerError,
    {
        let bounded = async move {
            let Some((after, timed_out)) = deadline else {
                return operation.await;
            };
            let mut operation = std::pin::pin!(operation);
            match tokio::time::timeout(after, operation.as_mut()).await {
                Ok(result) => result,
                Err(_) if lease::scope_released() => operation.await,
                Err(_) => Err(timed_out()),
            }
        };
        let (result, epoch, closed) = lease::inserting(sandbox_id, bounded).await;
        let Some(epoch) = epoch.filter(|_| !closed) else {
            return result;
        };
        let outcome = match (&result, restoring) {
            (Ok(_), _) => Outcome::Completed,
            (Err(_), true) => Outcome::Failed,
            (Err(_), false) => return result,
        };
        if let Err(error) = close(db, sandbox_id, epoch, outcome, &result).await {
            // The reconciler closes it once its deadline passes.
            tracing::warn!(
                %sandbox_id, epoch = epoch.get(), %error,
                "golden lifecycle: create's lease close failed"
            );
        }
        result
    }

    /// Runs `operation` under the lease for `kind`. With `kind` `None` (not a
    /// lifecycle operation) it runs unfenced.
    ///
    /// The gate reads the lease first (a pause or a resume doesn't) and
    /// refuses an operation open or a hold set. The operation's first write
    /// then opens the lease inside its own transaction, bumping the epoch
    /// (or, for a retry of the public operation whose attempt failed,
    /// keeping it), and refuses if that changed since the read. The
    /// operation's final write closes it under that epoch; if the operation
    /// failed, or ended without one, the gate closes it. If the reconciler
    /// took the operation over meanwhile, every write the operation makes,
    /// its close included, matches nothing, and the reconciler's repair
    /// stands.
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
        self.guard_seen(db, sandbox_id, None, kind, operation).await
    }

    /// [`Self::guard`] with `seen`, the lease columns and lifecycle of
    /// `sandbox_id`'s row as the caller already read it: the gate's first
    /// check of the lease answers from that row ([`lease::peeked_from`])
    /// instead of reading it again.
    pub async fn guard_seen<T, F>(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        seen: Option<lease::Seen<'_>>,
        kind: Option<OperationKind>,
        operation: F,
    ) -> Result<T, ControllerError>
    where
        F: Future<Output = Result<T, ControllerError>>,
    {
        self.run(
            db,
            sandbox_id,
            seen,
            kind,
            |_| operation,
            None::<(String, fn() -> T, Duration, bool)>,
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
        self.guard_joining_seen(
            db, sandbox_id, None, kind, join_key, operation, within, joined,
        )
        .await
    }

    /// [`Self::guard_joining`] with `seen`, as in [`Self::guard_seen`].
    #[allow(
        clippy::too_many_arguments,
        reason = "the join's key, budget and answer are separate inputs of one call"
    )]
    pub async fn guard_joining_seen<T, O, F, J>(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        seen: Option<lease::Seen<'_>>,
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
            seen,
            kind,
            operation,
            Some((join_key.into(), joined, within, false)),
        )
        .await
    }

    /// [`Self::guard_joining_seen`] for a wake whose substrate restores a
    /// capture under a suspend it supersedes (a `Wake` or an implicit wake,
    /// whose substrate wake hands the suspend's row over): a restore that
    /// finds a suspend open after its capture landed opens over it
    /// ([`lease::supersede`]) as its deferred first write, instead of being
    /// refused as busy.
    /// With the supersede off ([`Self::supersedes_captured_suspends`]), it's
    /// [`Self::guard_joining_seen`]: the open suspend refuses it as busy.
    #[allow(
        clippy::too_many_arguments,
        reason = "the join's key, budget and answer are separate inputs of one call"
    )]
    pub async fn guard_waking_seen<T, O, F, J>(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        seen: Option<lease::Seen<'_>>,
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
            seen,
            kind,
            operation,
            Some((
                join_key.into(),
                joined,
                within,
                self.supersedes_captured_suspends(),
            )),
        )
        .await
    }

    async fn run<T, O, F, J>(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        seen: Option<lease::Seen<'_>>,
        kind: Option<OperationKind>,
        operation: O,
        joining: Option<(String, J, Duration, bool)>,
    ) -> Result<T, ControllerError>
    where
        O: FnOnce(Duration) -> F,
        F: Future<Output = Result<T, ControllerError>>,
        J: FnOnce() -> T,
    {
        // What's left of the caller's budget when the operation starts.
        let started = tokio::time::Instant::now();
        let budget = joining.as_ref().map(|(_, _, within, _)| *within);
        let left = move || match budget {
            Some(within) => within.saturating_sub(started.elapsed()),
            None => Duration::MAX,
        };
        let Some(kind) = kind else {
            return operation(left()).await;
        };
        let key = pplx_space_fencing_token::claimant();
        let (join_key, mut joined, within, supersedes) = match joining {
            Some((key, joined, within, supersedes)) => {
                (Some(key), Some(joined), within, supersedes)
            }
            None => (None, None, self.config.op_deadline, false),
        };
        let budget_bound = within < self.config.op_deadline;
        let now = tokio::time::Instant::now();
        let join_until = now + within.min(self.config.op_deadline);
        // The caller's own deadline, whatever the lease's deadline is. A
        // caller that brings one (a wake with a ready timeout) is bounded by
        // it in the gate's own reads. The operation itself keeps its
        // substrate's timeouts and cancellation handling (a Direct restore
        // converges or rolls back under its own budget), so the gate never
        // cuts it off.
        let caller_until = join_key.is_some().then_some(now + within);
        let mut operation = Some(operation);
        let mut contended = 0;
        let elapsed =
            || ControllerError::service_unavailable("the caller's lifecycle deadline elapsed");
        // The operation can run once: a refusal its first write met comes
        // back here after it ran, and anything that would run it again
        // answers with that refusal instead. The write landed nothing, so
        // it's the typed busy result, which a caller retries.
        let again = |refusal: &str| {
            let busy = Admission::Busy(Blocker::Operation(kind));
            admission::answer(sandbox_id, busy, || refusal.to_owned(), BUSY_RETRY_AFTER)
                .unwrap_or_else(ControllerError::lock_contention)
        };
        // The first check answers from the row the caller read, when it
        // read one; a check after a refusal reads the row again.
        let mut seen =
            seen.map(|(columns, lifecycle)| lease::peeked_from(sandbox_id, columns, lifecycle));
        // Whether the refusal is a hold's, which no wait clears.
        let mut held = false;
        let mut by_suspend = false;
        let refusal = loop {
            // A pause or a resume opens on its own before its node call, and
            // that open refuses it when another operation is open or a hold
            // is set, so it reads nothing first. The row the caller read
            // still refuses it without the open when it shows either.
            let peeked = if let Some(peeked) = seen.take() {
                peeked
            } else if matches!(kind, OperationKind::Pause | OperationKind::Resume) {
                Ok(lease::Peeked::Free)
            } else {
                match caller_until {
                    Some(until) => {
                        match tokio::time::timeout_at(until, lease::peek(db, sandbox_id)).await {
                            Ok(peeked) => peeked,
                            Err(_) => return Err(elapsed()),
                        }
                    }
                    None => lease::peek(db, sandbox_id).await,
                }
            };
            let acquired = match peeked {
                Ok(lease::Peeked::Free) => {
                    let Some(operation) = operation.take() else {
                        // A wake that already ran and was refused by an
                        // operation that has closed since: that operation
                        // answers it if it was the same wake, by the key it
                        // opened with, and it started the sandbox.
                        if is_wake(kind)
                            && joined.is_some()
                            && answered_by_closed_winner(
                                db,
                                sandbox_id,
                                join_key.as_deref(),
                                join_until,
                            )
                            .await
                            && let Some(answer) = joined.take()
                        {
                            return Ok(answer());
                        }
                        return Err(again(&format!(
                            "sandbox {sandbox_id}: lease contended, retry"
                        )));
                    };
                    let open = lease::PendingOpen {
                        kind,
                        owner: self.owner.clone(),
                        key: key.clone(),
                        deadline: self.config.deadline_for(kind),
                        join: join_key.clone().filter(|_| is_wake(kind)),
                        open_by: caller_until.map(tokio::time::Instant::into_std),
                        retry_bound: self.retry_bound(kind),
                        supersede: false,
                    };
                    let (result, end) = lease::deferred(sandbox_id, open, operation(left())).await;
                    match end {
                        // Nothing opened (the sandbox is gone, or the
                        // operation wrote nothing that opens), or its one
                        // result write opened and closed it.
                        lease::DeferredEnd::Unopened | lease::DeferredEnd::Settled => {
                            return result;
                        }
                        lease::DeferredEnd::SettleRefused => {
                            return self.settle_refused(db, sandbox_id, kind, result).await;
                        }
                        // The open waited past the caller's own deadline.
                        lease::DeferredEnd::Late => return Err(elapsed()),
                        lease::DeferredEnd::Opened {
                            epoch,
                            closed,
                            opened_in,
                        } => {
                            return self
                                .finish(db, sandbox_id, kind, epoch, closed, opened_in, result)
                                .await;
                        }
                        // The first write met another operation, a hold or
                        // a racing opener and landed nothing.
                        lease::DeferredEnd::Refused(acquired) => acquired,
                    }
                }
                Ok(lease::Peeked::Refused(acquired)) => Ok(acquired),
                Err(error) => Err(error),
            };
            // Once a delete is accepted, every operation on the sandbox, a
            // second delete included, finds it gone.
            if let Ok(Acquired::Busy {
                kind: OperationKind::Delete,
                ..
            }) = &acquired
            {
                tracing::info!(
                    %sandbox_id, op = kind.as_str(),
                    "golden lifecycle: refused by an accepted delete; not found"
                );
                return Err(deleted(sandbox_id));
            }
            break match acquired {
                // An open that ran is answered in the arm above.
                Ok(Acquired::Opened { .. }) | Ok(Acquired::NotFound) => {
                    let Some(operation) = operation.take() else {
                        return Err(again(&format!(
                            "sandbox {sandbox_id}: lease contended, retry"
                        )));
                    };
                    // The operation reports its own not-found.
                    return operation(left()).await;
                }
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
                        // The caller's deadline bounds the next read.
                        Ok(Joined::Retry) if tokio::time::Instant::now() < join_until => continue,
                        Ok(Joined::Gone) => {
                            let Some(operation) = operation.take() else {
                                return Err(again(&format!(
                                    "sandbox {sandbox_id} has a {open} operation open at epoch {epoch}"
                                )));
                            };
                            return operation(left()).await;
                        }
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
                // A wake's restore that finds a suspend open supersedes it
                // once the suspend recorded its capture: its first write
                // opens a restore at a new epoch over the suspend
                // (`lease::supersede`), and the wake resumes the capture on
                // its node without waiting for the upload. The open is
                // deferred like any other, so a wake refused before it
                // dispatches (a drain, an admission limit, its deadline)
                // leaves the suspend as it was. Before the capture the open
                // is refused, and the wake gets the typed busy answer.
                Ok(Acquired::Busy {
                    kind: OperationKind::Suspend,
                    epoch,
                    ..
                }) if supersedes && kind == OperationKind::Restore && operation.is_some() => {
                    let Some(wake) = operation.take() else {
                        continue;
                    };
                    let open = lease::PendingOpen {
                        kind,
                        owner: self.owner.clone(),
                        key: key.clone(),
                        deadline: self.config.deadline_for(kind),
                        join: join_key.clone(),
                        open_by: caller_until.map(tokio::time::Instant::into_std),
                        retry_bound: None,
                        supersede: true,
                    };
                    let (result, end) = lease::deferred(sandbox_id, open, wake(left())).await;
                    match end {
                        lease::DeferredEnd::Opened {
                            epoch: opened,
                            closed,
                            opened_in,
                        } => {
                            tracing::info!(
                                %sandbox_id, op = kind.as_str(), suspend_epoch = epoch.get(),
                                epoch = opened.get(),
                                "golden lifecycle: wake superseded a captured suspend"
                            );
                            return self
                                .finish(db, sandbox_id, kind, opened, closed, opened_in, result)
                                .await;
                        }
                        // Refused before it opened: the suspend is as it
                        // was, and the wake answers for it.
                        lease::DeferredEnd::Unopened
                        | lease::DeferredEnd::Settled
                        | lease::DeferredEnd::SettleRefused => return result,
                        lease::DeferredEnd::Late => return Err(elapsed()),
                        // The suspend hasn't recorded its capture (or it
                        // closed, or a hold landed): the lease answers again,
                        // and the wake, which ran, is refused by it.
                        lease::DeferredEnd::Refused(acquired) => {
                            seen = Some(acquired.map(lease::Peeked::Refused));
                            continue;
                        }
                    }
                }
                // With the supersede off, a wake refused by a suspend answers
                // as it did before the supersede, as a wake that found the
                // suspend finalizing always has: retry shortly.
                Ok(Acquired::Busy {
                    kind: OperationKind::Suspend,
                    ..
                }) if is_wake(kind) && !self.supersedes_captured_suspends() => {
                    return Err(suspend_in_flight(sandbox_id, true));
                }
                Ok(Acquired::Busy {
                    kind: open, epoch, ..
                }) => {
                    by_suspend = is_wake(kind) && open == OperationKind::Suspend;
                    format!("sandbox {sandbox_id} has a {open} operation open at epoch {epoch}")
                }
                Ok(Acquired::Held { reason }) => {
                    held = true;
                    format!("sandbox {sandbox_id} is held for an operator: {reason}")
                }
                // A redelivery of a suspend a wake superseded after its
                // capture: the wake took the sandbox over, so the suspend
                // fails for good (a `409` without a `Retry-After`) instead
                // of suspending the woken sandbox again.
                Ok(Acquired::Superseded) => {
                    tracing::info!(
                        %sandbox_id, op = kind.as_str(),
                        "golden lifecycle: refused a superseded suspend's redelivery"
                    );
                    return Err(ControllerError::conflict(format!(
                        "sandbox {sandbox_id}: a wake superseded this suspend after its capture; \
                         it doesn't run again"
                    )));
                }
                // The retry bound refused this attempt. It answers as held
                // only once the hold is recorded; otherwise nothing holds
                // the row yet, so it answers retryable and the next attempt
                // records it. The recorded hold is the answer: its write
                // found the row live with nothing open, so it reads nothing
                // more past the caller's deadline.
                Ok(Acquired::Exhausted) => {
                    if !self
                        .hold_exhausted(db, sandbox_id, kind, caller_until)
                        .await
                    {
                        return Err(ControllerError::service_unavailable(
                            "retries exhausted; the hold isn't recorded yet",
                        ));
                    }
                    return Err(ControllerError::conflict(format!(
                        "sandbox {sandbox_id} is held for an operator: {}",
                        lease::retries::RETRIES_EXHAUSTED
                    )));
                }
                // A wake racing others retries a few times: the winner may
                // already have closed. Only one that hasn't run yet can.
                Ok(Acquired::Contended)
                    if is_wake(kind)
                        && operation.is_some()
                        && contended < CONTENDED_RETRIES
                        && tokio::time::Instant::now() < join_until =>
                {
                    contended += 1;
                    continue;
                }
                // A joinable wake that already ran lost its first write's
                // open to a racing opener: that opener answers it, as a
                // join would have, once it has started the sandbox.
                Ok(Acquired::Contended)
                    if is_wake(kind)
                        && operation.is_none()
                        && joined.is_some()
                        && tokio::time::Instant::now() < join_until =>
                {
                    if answered_by_winner(db, sandbox_id, kind, join_key.as_deref(), join_until)
                        .await
                        && let Some(answer) = joined.take()
                    {
                        return Ok(answer());
                    }
                    format!("sandbox {sandbox_id}: lease contended, retry")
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
        Err(by_open_suspend(
            refused(db, sandbox_id, kind, held, refusal, caller_until).await,
            by_suspend,
            true,
        ))
    }

    /// The retry bound an open of `kind` runs under
    /// ([`lease::PendingOpen::retry_bound`]): one operation deadline for a
    /// start or a restore while the switch is on, `None` otherwise.
    fn retry_bound(&self, kind: OperationKind) -> Option<Duration> {
        (self.config.retry_hold && matches!(kind, OperationKind::Start | OperationKind::Restore))
            .then_some(self.config.op_deadline)
    }

    /// Records the hold for a start or restore whose open the retry bound
    /// refused ([`lease::retries::hold_exhausted_retries`]), so every later
    /// attempt is refused by the hold itself and an operator sees it.
    /// Returns whether it recorded the hold. The open refused this attempt
    /// either way, so a failure here, or the caller's deadline passing,
    /// leaves the hold to the next attempt.
    async fn hold_exhausted(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        kind: OperationKind,
        until: Option<tokio::time::Instant>,
    ) -> bool {
        let Some(bound) = self.retry_bound(kind) else {
            return false;
        };
        let hold = lease::retries::hold_exhausted_retries(db, sandbox_id, kind, bound);
        let held = match until {
            Some(until) => match tokio::time::timeout_at(until, hold).await {
                Ok(held) => held,
                Err(_) => {
                    tracing::warn!(
                        %sandbox_id, op = kind.as_str(),
                        "golden lifecycle: retry hold unrecorded by the caller's deadline"
                    );
                    return false;
                }
            },
            None => hold.await,
        };
        match held {
            Ok(Some(reason)) => {
                tracing::warn!(
                    %sandbox_id, op = kind.as_str(), %reason,
                    "golden lifecycle: retries exhausted; held"
                );
                true
            }
            Ok(None) => false,
            Err(error) => {
                tracing::warn!(
                    %sandbox_id, op = kind.as_str(), %error,
                    "golden lifecycle: retry hold unrecorded"
                );
                false
            }
        }
    }

    /// Answers an operation whose one result write ([`lease::settle`]) was
    /// refused. When the lease shows an open operation or a hold, the result
    /// didn't land because of it, and the call answers `409`, as a refused
    /// open does, naming it. Otherwise (the row's lifecycle refused it, or
    /// the sandbox is gone) it answers as the operation did, like main's
    /// refused stamp.
    async fn settle_refused<T>(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        kind: OperationKind,
        result: Result<T, ControllerError>,
    ) -> Result<T, ControllerError> {
        let result = result?;
        match lease::peek(db, sandbox_id).await {
            // As a wake the gate refuses for an open suspend answers: with
            // the supersede off, the `503` it answered before the supersede;
            // with it on, the typed busy answer, which a caller retries.
            Ok(lease::Peeked::Refused(Acquired::Busy {
                kind: OperationKind::Suspend,
                ..
            })) if is_wake(kind) && !self.supersedes_captured_suspends() => {
                Err(suspend_in_flight(sandbox_id, false))
            }
            Ok(lease::Peeked::Refused(Acquired::Busy {
                kind: OperationKind::Suspend,
                epoch,
                ..
            })) if is_wake(kind) => Err(by_open_suspend(
                admission::answer(
                    sandbox_id,
                    Admission::Busy(Blocker::Operation(OperationKind::Suspend)),
                    || {
                        format!(
                            "sandbox {sandbox_id} has a suspend operation open at epoch {epoch}"
                        )
                    },
                    BUSY_RETRY_AFTER,
                )
                .unwrap_or_else(ControllerError::lock_contention),
                true,
                false,
            )),
            // As every operation an accepted delete refuses answers.
            Ok(lease::Peeked::Refused(Acquired::Busy {
                kind: OperationKind::Delete,
                ..
            })) => Err(deleted(sandbox_id)),
            Ok(lease::Peeked::Refused(Acquired::Busy {
                kind: open, epoch, ..
            })) => {
                tracing::info!(
                    %sandbox_id, op = kind.as_str(), %open, epoch = epoch.get(),
                    "golden lifecycle: result write refused by an open operation"
                );
                Err(ControllerError::conflict(format!(
                    "sandbox {sandbox_id} has a {open} operation open at epoch {epoch}"
                )))
            }
            Ok(lease::Peeked::Refused(Acquired::Held { reason })) => Err(refused(
                db,
                sandbox_id,
                kind,
                true,
                format!("sandbox {sandbox_id} is held for an operator: {reason}"),
                None,
            )
            .await),
            Ok(lease::Peeked::Refused(Acquired::NotFound)) => Ok(result),
            // Nothing open and no hold: the row's lifecycle refused the
            // result (a terminal row, or one another operation finished
            // with during the node call). Main's stamp answers that as the
            // node call's success, and so does this.
            Ok(_) => {
                tracing::info!(
                    %sandbox_id, op = kind.as_str(),
                    "golden lifecycle: result write refused, the sandbox moved on"
                );
                Ok(result)
            }
            Err(error) => {
                tracing::warn!(%sandbox_id, op = kind.as_str(), %error, "golden lifecycle: lease unavailable");
                Err(ControllerError::service_unavailable(
                    "lifecycle lease unavailable",
                ))
            }
        }
    }

    /// Closes an operation that opened at `epoch`, unless its final write
    /// closed it (`closed`), and answers for it.
    #[allow(
        clippy::too_many_arguments,
        reason = "what the deferred open reported, passed through as it came"
    )]
    async fn finish<T>(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        kind: OperationKind,
        epoch: Epoch,
        closed: bool,
        opened_in: Option<String>,
        result: Result<T, ControllerError>,
    ) -> Result<T, ControllerError> {
        // A closing write closed the lease, or the operation left it open
        // for the reconciler (its node work landed but its result write
        // didn't): either way the gate closes nothing.
        if closed {
            return result;
        }
        // The transaction that opened may have rolled back (the operation
        // failed in it): then nothing opened, and `epoch` may be a later
        // opener's, which the gate mustn't close.
        if let Some(xact) = &opened_in {
            match lease::open_landed(db, xact).await {
                Ok(true) => {}
                Ok(false) => return result,
                Err(error) => {
                    tracing::warn!(
                        %sandbox_id, op = kind.as_str(), epoch = epoch.get(), %error,
                        "golden lifecycle: open's commit unreadable"
                    );
                    return match result {
                        Ok(_) => Err(ControllerError::service_unavailable(format!(
                            "sandbox {sandbox_id}: the {kind} operation at epoch {epoch} \
                             ran but its lease didn't close; retry"
                        ))),
                        Err(error) => Err(error),
                    };
                }
            }
        }
        // A delete that failed after its mark committed (the mark opens it)
        // leaves the row `deleting`: nothing reverts it, and its operation
        // stays open, so the reconciler retries the teardown at its
        // deadline. A reread that fails can't tell whether the mark landed,
        // so it leaves the operation open too: closing it could strand a
        // `deleting` row no operation covers, while an open one the mark
        // missed rolls back at its deadline.
        if kind == OperationKind::Delete
            && result.is_err()
            && match lease::refusal_facts(db, sandbox_id).await {
                Ok(facts) => facts.is_some_and(|facts| is_deleting(&facts.lifecycle)),
                Err(error) => {
                    tracing::warn!(
                        %sandbox_id, epoch = epoch.get(), %error,
                        "golden lifecycle: failed delete's row unreadable; left open"
                    );
                    true
                }
            }
        {
            tracing::warn!(
                %sandbox_id, epoch = epoch.get(),
                "golden lifecycle: delete failed after its mark; left open for the reconciler"
            );
            return result;
        }
        // A suspend is suspended only once durable and registered. One that
        // failed after its capture landed leaves the local copy as the only
        // one: it's quarantined with that copy pinned, not closed for a
        // retry over it. One that failed before its capture, or after its
        // capture became durable (a Kubernetes pod deletion that failed
        // after the commit, say), closes as any failure does.
        if kind == OperationKind::Suspend && result.is_err() {
            // A capture the node reported whose record never landed can't be
            // quarantined by it, so the operation is held outright.
            let unrecorded = result
                .as_ref()
                .is_err_and(ControllerError::is_suspend_capture_unrecorded);
            let quarantined = if unrecorded {
                lease::quarantine(db, sandbox_id, epoch, lease::SUSPEND_NOT_DURABLE_HOLD).await
            } else {
                lease::quarantine_captured(db, sandbox_id, epoch).await
            };
            match quarantined {
                Ok(true) => {
                    tracing::warn!(
                        %sandbox_id, epoch = epoch.get(),
                        "golden lifecycle: suspend failed after its capture; quarantined"
                    );
                    return Err(held_suspend(sandbox_id, epoch));
                }
                // The reconciler may have held it first, at the deadline.
                Ok(false) => match lease::held_at(db, sandbox_id, epoch).await {
                    Ok(true) => {
                        tracing::warn!(
                            %sandbox_id, epoch = epoch.get(),
                            "golden lifecycle: failed suspend already held"
                        );
                        return Err(held_suspend(sandbox_id, epoch));
                    }
                    // The reconciler took the operation over before the hold
                    // landed. Nothing records this capture, so the stale
                    // close below can't tell the failure is final; it's
                    // answered final here, and the reconciler's deadline
                    // quarantines the `suspending` row.
                    Ok(false) if unrecorded => {
                        tracing::warn!(
                            %sandbox_id, epoch = epoch.get(),
                            "golden lifecycle: unrecorded capture's suspend taken over; left to the reconciler"
                        );
                        return Err(ControllerError::conflict(format!(
                            "sandbox {sandbox_id}: the suspend at epoch {epoch} failed after a \
                             capture it couldn't record, and the reconciler took it over"
                        )));
                    }
                    Ok(false) => {}
                    Err(error) => {
                        tracing::warn!(
                            %sandbox_id, epoch = epoch.get(), %error,
                            "golden lifecycle: failed suspend's hold unreadable; left open"
                        );
                        // A hold it can't rule out mustn't be closed over or
                        // retried over. Left open, the operation expires to
                        // the reconciler.
                        return Err(ControllerError::conflict(format!(
                            "sandbox {sandbox_id}: the suspend at epoch {epoch} failed and \
                             whether it's held couldn't be read; it's left to its deadline"
                        )));
                    }
                },
                Err(error) => {
                    tracing::warn!(
                        %sandbox_id, epoch = epoch.get(), %error,
                        "golden lifecycle: failed suspend's quarantine unwritten; left open"
                    );
                    // Closing it could release a capture with no durable
                    // copy for a retry over it. Left open, it expires, and
                    // the reconciler quarantines a `suspending` row. It's
                    // answered final: a retry could land after a wake
                    // superseded it, over the woken sandbox.
                    return Err(ControllerError::conflict(format!(
                        "sandbox {sandbox_id}: the suspend at epoch {epoch} failed and its \
                         quarantine couldn't be written; it's left to its deadline"
                    )));
                }
            }
        }
        // A restore that superseded a captured suspend and failed doesn't
        // roll back: the suspend never became durable under the row, so its
        // capture may be the only copy. It's quarantined with the capture
        // still pinned, as a suspend that failed after its capture is.
        if kind == OperationKind::Restore && result.is_err() {
            match lease::supersede::quarantine_superseding_restore(db, sandbox_id, epoch).await {
                Ok(true) => {
                    tracing::warn!(
                        %sandbox_id, epoch = epoch.get(),
                        "golden lifecycle: superseding restore failed; quarantined"
                    );
                    return result;
                }
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(
                        %sandbox_id, epoch = epoch.get(), %error,
                        "golden lifecycle: failed superseding restore's quarantine unwritten; left open"
                    );
                    // Left open, it expires, and the reconciler quarantines
                    // a row that didn't reach `started`.
                    return result;
                }
            }
        }
        let outcome = if result.is_ok() {
            Outcome::Completed
        } else {
            Outcome::Failed
        };
        match close(db, sandbox_id, epoch, outcome, &result).await {
            Ok(true) => tracing::debug!(
                %sandbox_id, op = kind.as_str(), epoch = epoch.get(),
                outcome = outcome.as_str(), "golden lifecycle: lease closed"
            ),
            // A delete removed the row and its lease with it.
            Ok(false) if kind == OperationKind::Delete && result.is_ok() => {}
            // The reconciler took the operation over: its writes, the
            // stamps' included, matched nothing (a refused stamp doesn't
            // fail its call), and the repair decides where the row ends up.
            // The call doesn't report a success it can't vouch for.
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
            Ok(false) => {
                tracing::warn!(
                    %sandbox_id, op = kind.as_str(), epoch = epoch.get(),
                    outcome = outcome.as_str(),
                    "golden lifecycle: stale epoch, completion rejected"
                );
                // A wake superseded this suspend after its capture: the
                // failure is final, so a public suspend that would retry it
                // doesn't suspend the woken sandbox again. A read that
                // fails can't rule that out, so it answers the same.
                if kind == OperationKind::Suspend
                    && lease::supersede::superseded_after(db, sandbox_id, epoch)
                        .await
                        .unwrap_or(true)
                {
                    return Err(ControllerError::conflict(format!(
                        "sandbox {sandbox_id}: a wake superseded the suspend at epoch {epoch} \
                         after its capture"
                    )));
                }
            }
            Err(error) => {
                tracing::warn!(
                    %sandbox_id, op = kind.as_str(), epoch = epoch.get(), %error,
                    "golden lifecycle: lease close failed"
                );
                // Nothing established that the epoch still owned the row or
                // that the operation closed, so a success isn't vouched for:
                // the caller retries, and the reconciler closes what's left
                // open.
                if result.is_ok() {
                    return Err(ControllerError::service_unavailable(format!(
                        "sandbox {sandbox_id}: the {kind} operation at epoch {epoch} \
                         ran but its lease didn't close; retry"
                    )));
                }
            }
        }
        result
    }
}

/// A suspend that ended held, with its local copy pinned: final, a `409`
/// without a `Retry-After`, so a public suspend doesn't retry it once an
/// operator clears the hold.
fn held_suspend(sandbox_id: SandboxId, epoch: Epoch) -> ControllerError {
    ControllerError::conflict(format!(
        "sandbox {sandbox_id}: the suspend at epoch {epoch} failed after its capture \
         and is held with its local copy pinned"
    ))
}

pub(crate) fn is_wake(kind: OperationKind) -> bool {
    matches!(
        kind,
        OperationKind::Start | OperationKind::Resume | OperationKind::Restore
    )
}

/// Whether a `kind` that finds `open` in flight joins it instead of being
/// refused: a wake that finds a wake open, opened with the same join key.
/// Concurrent connects to one sandbox converge on one restore (or start)
/// with every caller answered; refusing all but one would turn the race
/// into errors. The key names what the caller asked for (its action, and
/// whether it waits for readiness), which is what its answer depends on.
/// A wake's kind is only what the row it last read resolves to, so two
/// callers that read the row on either side of a landed restore (one sees
/// it `restoring`, the other `started`) ask for the same wake under
/// different kinds; [`join`] still answers only once the joined operation
/// leaves the sandbox started.
fn joins(
    kind: OperationKind,
    open: OperationKind,
    key: Option<&str>,
    open_key: Option<&str>,
) -> bool {
    is_wake(kind) && is_wake(open) && key.is_some() && key == open_key
}

const CONTENDED_RETRIES: u32 = 3;

/// Closes the operation at `epoch` with `outcome`, the outcome of `result`.
/// A refusal to admit it (a rate limit or a capacity cap) closes it as
/// failed without counting toward a run of failures
/// ([`lease::close_refused`]): nothing ran, so a healthy sandbox that's
/// only rate limited is never held for retrying.
async fn close<T>(
    db: &Db,
    sandbox_id: SandboxId,
    epoch: Epoch,
    outcome: Outcome,
    result: &Result<T, ControllerError>,
) -> Result<bool, lease::LeaseError> {
    match result {
        Err(error) if is_admission_refusal(error) => {
            lease::close_refused(db, sandbox_id, epoch).await
        }
        _ => lease::close(db, sandbox_id, epoch, outcome).await,
    }
}

/// Whether `error` is a refusal to admit the operation at all: an
/// activation admission rejection or a live-cap refusal.
fn is_admission_refusal(error: &ControllerError) -> bool {
    error.activation_rejection().is_some() || error.is_live_cap_refusal()
}

use admission::deleted;

/// Whether a stored lifecycle is a delete's mark.
fn is_deleting(lifecycle: &str) -> bool {
    lifecycle
        .trim()
        .eq_ignore_ascii_case(SandboxLifecycle::Deleting.as_str())
}

/// The shortest `Retry-After` a refused delete answers with.
const MIN_DELETE_RETRY_AFTER: Duration = Duration::from_secs(1);

/// The `Retry-After` a request refused as busy answers with, other than a
/// delete's ([`delete_retry_after`]): operations on one sandbox close in
/// milliseconds to seconds, so the caller comes back soon rather than wait
/// out the open operation's deadline.
pub(crate) const BUSY_RETRY_AFTER: Duration = Duration::from_secs(1);

/// Answers a request the lease refused with `refusal`. On a row whose delete
/// was accepted (`deleting`, a tombstone, or gone), every operation answers
/// not-found. Otherwise it's the typed busy result: a `409` with a
/// `Retry-After` and
/// [`crate::controllers::ControllerRetryAfterCause::LifecycleOperationOpen`],
/// which the public API answers with the `sandbox_busy` reason and the
/// dispatcher polls as workflow progress. A delete's `Retry-After` runs to
/// the open operation's deadline (at least a second), any other's is
/// [`BUSY_RETRY_AFTER`]. A hold's (`held`) is a plain `409`, since only an
/// operator clears it. Reads the row only on this path, by `until` when the
/// caller brings its own deadline, as the gate's other reads are.
async fn refused(
    db: &Db,
    sandbox_id: SandboxId,
    kind: OperationKind,
    held: bool,
    refusal: String,
    until: Option<tokio::time::Instant>,
) -> ControllerError {
    let facts = match until {
        Some(until) => tokio::time::timeout_at(until, lease::refusal_facts(db, sandbox_id)).await,
        None => Ok(lease::refusal_facts(db, sandbox_id).await),
    };
    let Ok(facts) = facts else {
        return ControllerError::service_unavailable("the caller's lifecycle deadline elapsed");
    };
    let facts = match facts {
        Ok(Some(facts)) => facts,
        Ok(None) => return deleted(sandbox_id),
        Err(error) => {
            tracing::warn!(%sandbox_id, op = kind.as_str(), %error, "golden lifecycle: refused row unreadable");
            return ControllerError::conflict(refusal);
        }
    };
    // The refusal stands as the lease answered it; the read decides only
    // whether a delete was accepted since, and a delete's `Retry-After`.
    let gone = facts
        .admission()
        .is_some_and(|row| matches!(row.lifecycle, None | Some(SandboxLifecycle::Deleting)));
    let answered = if gone {
        Admission::Gone
    } else if held {
        Admission::Busy(Blocker::Hold)
    } else {
        let open = facts.op_kind.as_deref().and_then(|open| open.parse().ok());
        Admission::Busy(Blocker::Operation(open.unwrap_or(kind)))
    };
    let retry_after = if kind == OperationKind::Delete {
        delete_retry_after(facts.op_deadline, facts.now)
    } else {
        BUSY_RETRY_AFTER
    };
    let conflict = || ControllerError::conflict(refusal.clone());
    admission::answer(sandbox_id, answered, || refusal.clone(), retry_after)
        .unwrap_or_else(conflict)
}

/// A refused delete's `Retry-After`: the time left until the open
/// operation's deadline, in whole seconds rounded up, and at least
/// [`MIN_DELETE_RETRY_AFTER`].
pub(crate) fn delete_retry_after(
    deadline: Option<time::OffsetDateTime>,
    now: time::OffsetDateTime,
) -> Duration {
    let left = deadline
        .and_then(|deadline| Duration::try_from(deadline - now).ok())
        .unwrap_or_default();
    Duration::from_secs(left.as_secs() + u64::from(left.subsec_nanos() > 0))
        .max(MIN_DELETE_RETRY_AFTER)
}

/// What a wake the lease refuses for an open suspend answers with the
/// supersede off: the `503` a wake that found the suspend finalizing always
/// has, so it retries shortly. It's marked as the lease's refusal, so a
/// queued wake waits for the suspend without spending its retry budget.
/// A wake's busy answer for an open suspend (`by_suspend`), marked
/// refused by it: the durable executor waits the suspend out from the queue
/// rather than read the answer as a refusal before dispatch, which its
/// waiter would cancel. The wire answer is unchanged.
/// `before_dispatch`: the gate refused it before any runtime call.
fn by_open_suspend(
    error: ControllerError,
    by_suspend: bool,
    before_dispatch: bool,
) -> ControllerError {
    if by_suspend
        && error.retry_after_cause()
            == Some(crate::controllers::ControllerRetryAfterCause::LifecycleOperationOpen)
    {
        error.refused_behind_lifecycle_operation(before_dispatch)
    } else {
        error
    }
}

/// A suspend's `503` for a wake requested ahead of it still in flight,
/// refused before any runtime call: the durable executor waits the wake
/// out from the queue.
pub(crate) fn wake_in_flight(sandbox_id: SandboxId) -> ControllerError {
    ControllerError::service_unavailable(format!(
        "sandbox {sandbox_id} has a wake in flight ahead of this suspend"
    ))
    .with_retry_after_header(BUSY_RETRY_AFTER)
    .refused_behind_lifecycle_operation(true)
}

/// A wake's `503` for a suspend in flight; `before_dispatch` as
/// [`ControllerError::refused_behind_lifecycle_operation`] takes it.
pub(crate) fn suspend_in_flight(sandbox_id: SandboxId, before_dispatch: bool) -> ControllerError {
    ControllerError::from(
        crate::controllers::substrate::SubstrateError::suspend_in_flight(sandbox_id),
    )
    .refused_behind_lifecycle_operation(before_dispatch)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod first_write_tests;

#[cfg(test)]
mod busy_tests;

#[cfg(test)]
mod supersede_switch_tests;

#[cfg(test)]
mod supersede_tests;

#[cfg(test)]
mod delete_tests;

#[cfg(test)]
mod retries_tests;

#[cfg(test)]
mod create_deadline_tests;
