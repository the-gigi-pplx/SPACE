//! The golden-lifecycle prototype's API half (`docs/transmuter/c1-golden-lifecycle`):
//! the lease gate around every lifecycle operation, and the reconciler that
//! classifies sandboxes and repairs expired operations.
//!
//! Behind `SPACE_GOLDEN_LIFECYCLE`, off by default:
//!
//! - `off`: nothing here runs; no lease is read or written.
//! - `shadow`: every lifecycle operation opens and closes a lease, and the
//!   reconciler logs its census and repairs expired operations, but a refused
//!   lease only logs: the operation runs as it does today.
//! - `enforce`: a refused lease (another operation open, an operator hold)
//!   fails the request with `409 Conflict` before the operation starts, but
//!   a wake that finds the same wake open joins it instead (see [`joins`]);
//!   and
//!   the operation runs fenced at its epoch: once a takeover or a newer
//!   operation bumps the epoch, its in-operation lifecycle writes match
//!   nothing (`lifecycle_lease::fenced`), and the node RPCs it makes carry the
//!   epoch for the worker to refuse.
//!
//! In both modes an engine retry of a public operation whose attempt failed
//! reopens the lease at the same epoch: the operation ID is the lease's key.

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

pub const MODE_ENV: &str = "SPACE_GOLDEN_LIFECYCLE";
pub const OP_DEADLINE_ENV: &str = "SPACE_GOLDEN_LIFECYCLE_OP_DEADLINE_SECS";
pub const RECONCILE_INTERVAL_ENV: &str = "SPACE_GOLDEN_LIFECYCLE_RECONCILE_INTERVAL_SECS";
pub const LAG_ENV: &str = "SPACE_GOLDEN_LIFECYCLE_LAG_SECS";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Mode {
    #[default]
    Off,
    Shadow,
    Enforce,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    #[error("{MODE_ENV} must be off, shadow or enforce, not {0:?}")]
    Mode(String),
    #[error("{0} must be a positive whole number of seconds, not {1:?}")]
    Seconds(&'static str, String),
}

/// The prototype's settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    pub mode: Mode,
    /// How long an operation may stay open before the reconciler may take it
    /// over. Also the deadline a takeover gives the reconciler.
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
            mode: Mode::Off,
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
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        let default = Self::default();
        let mode = match lookup(MODE_ENV).as_deref().map(str::trim) {
            None | Some("" | "off") => Mode::Off,
            Some("shadow") => Mode::Shadow,
            Some("enforce") => Mode::Enforce,
            Some(other) => return Err(ConfigError::Mode(other.to_owned())),
        };
        Ok(Self {
            mode,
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

    /// The environment's settings; a malformed value logs and turns the
    /// prototype off rather than failing the process.
    pub fn from_env_or_off() -> Self {
        Self::from_env().unwrap_or_else(|error| {
            tracing::error!(%error, "golden lifecycle: bad configuration; staying off");
            Self::default()
        })
    }
}

/// The operation `action` opens on a sandbox stored as `lifecycle`, if it's a
/// lifecycle operation. A wake (explicit, implicit, or a start) resolves to
/// the start, resume or restore its lifecycle allows (a restoring row's to
/// the restore), and to none on a sandbox that's already started.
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
                other => other.and_then(OperationKind::for_wake),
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
        Self::new(Config::from_env_or_off())
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    /// Who this process's leases name as their owner.
    pub fn owner(&self) -> &str {
        &self.owner
    }

    /// Runs `operation` under the lease for `kind`, or runs it unguarded when
    /// the prototype is off or `kind` is `None`.
    ///
    /// The lease opens with one conditional write that bumps the epoch (or,
    /// for a retry of the public operation whose attempt failed, keeps it);
    /// the operation's result closes it under that epoch. If the reconciler
    /// took the operation over meanwhile, the close is stale and matches
    /// nothing: the late result is logged and dropped from the lease, and the
    /// reconciler's repair stands. In enforce the operation also runs fenced
    /// at the epoch, so its own lifecycle writes after a takeover are refused
    /// too, not just its close.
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
        let Some(kind) = kind else {
            return operation.await;
        };
        let enforce = match self.config.mode {
            Mode::Off => return operation.await,
            Mode::Shadow => false,
            Mode::Enforce => true,
        };
        let key = pplx_space_fencing_token::claimant();
        let join_until = tokio::time::Instant::now() + self.config.op_deadline;
        let mut contended = 0;
        let refusal = loop {
            let acquired = lease::acquire(
                db,
                sandbox_id,
                kind,
                &self.owner,
                key.as_deref(),
                self.config.op_deadline,
            )
            .await;
            break match acquired {
                Ok(Acquired::Opened {
                    epoch,
                    origin,
                    reused,
                }) => {
                    tracing::info!(
                        %sandbox_id, op = kind.as_str(), epoch = epoch.get(), %origin, reused,
                        "golden lifecycle: lease opened"
                    );
                    let result = if enforce {
                        lease::fenced(sandbox_id, epoch, operation).await
                    } else {
                        operation.await
                    };
                    let outcome = if result.is_ok() {
                        Outcome::Completed
                    } else {
                        Outcome::Failed
                    };
                    match lease::close(db, sandbox_id, epoch, outcome).await {
                        Ok(true) => tracing::info!(
                            %sandbox_id, op = kind.as_str(), epoch = epoch.get(),
                            outcome = outcome.as_str(), "golden lifecycle: lease closed"
                        ),
                        // A delete removes the row, and its lease with it.
                        Ok(false) if kind == OperationKind::Delete && result.is_ok() => {}
                        Ok(false) => tracing::warn!(
                            %sandbox_id, op = kind.as_str(), epoch = epoch.get(),
                            outcome = outcome.as_str(),
                            "golden lifecycle: stale epoch, completion rejected"
                        ),
                        Err(error) => tracing::warn!(
                            %sandbox_id, op = kind.as_str(), epoch = epoch.get(), %error,
                            "golden lifecycle: lease close failed"
                        ),
                    }
                    return result;
                }
                // The operation reports its own not-found.
                Ok(Acquired::NotFound) => return operation.await,
                Ok(Acquired::Busy { kind: open, epoch }) if enforce && joins(kind, open) => {
                    match join(db, sandbox_id, epoch, join_until).await {
                        // Fenced at the epoch the joined wake closed under: if
                        // another operation opens before this one's writes,
                        // they match nothing.
                        Ok(Joined::Started(at)) => {
                            tracing::info!(
                                %sandbox_id, op = kind.as_str(), epoch = epoch.get(),
                                "golden lifecycle: joined the open wake"
                            );
                            return lease::fenced(sandbox_id, at, operation).await;
                        }
                        Ok(Joined::Retry) if tokio::time::Instant::now() < join_until => continue,
                        Ok(Joined::Gone) => return operation.await,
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
                Ok(Acquired::Busy { kind: open, epoch }) => {
                    format!("sandbox {sandbox_id} has a {open} operation open at epoch {epoch}")
                }
                Ok(Acquired::Held { reason }) => {
                    format!("sandbox {sandbox_id} is held for an operator: {reason}")
                }
                // A wake racing others retries a few times: the winner already
                // closed. (A lifecycle this release can't read also reports
                // contended, so the retries are capped, not timed.)
                Ok(Acquired::Contended)
                    if enforce
                        && is_wake(kind)
                        && contended < CONTENDED_RETRIES
                        && tokio::time::Instant::now() < join_until =>
                {
                    contended += 1;
                    continue;
                }
                Ok(Acquired::Contended) => format!("sandbox {sandbox_id}: lease contended, retry"),
                Err(error) => {
                    tracing::warn!(%sandbox_id, op = kind.as_str(), %error, "golden lifecycle: lease unavailable");
                    if enforce {
                        return Err(ControllerError::service_unavailable(
                            "lifecycle lease unavailable",
                        ));
                    }
                    return operation.await;
                }
            };
        };
        tracing::warn!(
            %sandbox_id, op = kind.as_str(), enforce, refusal = %refusal,
            "golden lifecycle: lease refused"
        );
        if enforce {
            return Err(ControllerError::conflict(refusal));
        }
        operation.await
    }
}

fn is_wake(kind: OperationKind) -> bool {
    matches!(
        kind,
        OperationKind::Start | OperationKind::Resume | OperationKind::Restore
    )
}

/// Whether a `kind` that finds `open` in flight joins it instead of being
/// refused: a wake that finds the same wake open. Concurrent connects to one
/// sandbox converge on one restore (or resume, or start) with every caller
/// answered, as they do with the prototype off; refusing all but one would
/// turn the race into errors.
fn joins(kind: OperationKind, open: OperationKind) -> bool {
    kind == open && is_wake(kind)
}

/// What a wake that joined an open one found when that one closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Joined {
    /// The row reached `started` with no operation open and no hold: the
    /// wake has nothing left to do. It runs fenced at this epoch.
    Started(Epoch),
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

#[cfg(test)]
pub(crate) static JOINING: std::sync::Mutex<Vec<SandboxId>> = std::sync::Mutex::new(Vec::new());

/// Waits until the operation open at `epoch` closes, or `until`. Polls with
/// a backoff from 50ms to 250ms: a restore takes about a second, so twenty
/// joiners cost about eighty one-row reads a second while it runs.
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
            if tokio::time::Instant::now() + poll > until {
                return Ok(Joined::TimedOut);
            }
            tokio::time::sleep(poll).await;
            poll = (poll * 2).min(JOIN_POLL_MAX);
            continue;
        }
        return Ok(match facts.stored {
            StoredFact::Live(SandboxLifecycle::Started)
                if view.open.is_none() && view.hold.is_none() =>
            {
                Joined::Started(view.epoch)
            }
            StoredFact::Tombstone => Joined::Gone,
            StoredFact::Live(_) | StoredFact::Unknown(_) => Joined::Retry,
        });
    }
}

#[cfg(test)]
mod tests;
