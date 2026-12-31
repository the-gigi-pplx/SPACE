//! The release-pair deploy order, held at startup.
//!
//! A replica reads which releases run beside it and, before it goes ready,
//! waits while one of them is a release it can't run beside. The check runs
//! once at startup and latches: a replica that started keeps running
//! whatever starts after it, so a straggler can't take live replicas out of
//! service.
//!
//! Which releases run is positive evidence. In a pod it is the pair's pods
//! ([`pods`]): every API and cluster-controller pod, running, pending or
//! terminating, by the release label its Deployment's pod template carries,
//! whether or not it is connected to the database; an unlabelled pod reads
//! as the oldest release, so nothing reads as compatible by being missing.
//! The database sessions (every pool stamps `<service>@<level>`, see
//! [`pplx_space_postgres_pool::release`]) are read too and a hold from
//! either source holds. A pod list that can't be read, or doesn't contain
//! this replica at its own level, holds the replica. With pods as evidence
//! a replica latches on its first two clean reads, a [`POLL`] apart; a
//! database restart can't hide a running pod.
//!
//! Outside a pod (a developer's processes) only the sessions are seen, and
//! a session missing from `pg_stat_activity` reads as no session, so there
//! N+1 doesn't latch on a database that started recently (see
//! [`RESTART_WINDOW`]) and latches only on two clean reads [`CONFIRM_GAP`]
//! apart on the same database start.
//!
//! This release, N+1, starts only once no replica of a release before N
//! remains: those can't parse an `ecw` operation. Its API also waits while
//! an older cluster controller runs: an `ecw` operation an N+1 API queues
//! must be dispatched by an N+1 executor, which records the typed refusal
//! its waiter answers a `429` from. It starts only on positive evidence
//! that a controller at its level runs, a connected session (a pod that is
//! pending or crash-loops isn't one): with none (a fresh install rolls the
//! controller first, see `bazel/systemtest/release_order.json`) it holds,
//! so absence never reads as compatible. Release N's cluster
//! controller waits, whenever it starts, until no N+1 API replica remains
//! and no operation an N+1 API recorded that N can't run (a wake, a
//! resume or an `ecw` operation, each marked `requires_level`) is queued
//! or running. That read comes from the rows, so a rollback whose N+1
//! controller died before that work drained still holds, and N's
//! dispatchers leave the marked work unclaimed meanwhile. N's own work
//! is never marked, so an N controller restarting beside only N doesn't
//! wait. N+1 itself, started under a newer release, doesn't wait.

use std::fmt;
use std::time::Duration;

use pplx_space_postgres_pool::Db;
use pplx_space_postgres_pool::release::{self, Session};
use pplx_space_public_operation_store::operations::{self, PendingRollbackWork};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

pub(crate) mod pods;

/// How often a held replica reads the sessions again.
const POLL: Duration = Duration::from_secs(2);

/// How long after the database starts a replica holds, so every running
/// service's pool has reconnected (and is listed) before the sessions are
/// trusted.
const RESTART_WINDOW: Duration = Duration::from_secs(60);

/// How far apart the two clean reads a replica latches on are.
const CONFIRM_GAP: Duration = Duration::from_secs(30);

/// The gate's clock: [`POLL`], [`RESTART_WINDOW`] and [`CONFIRM_GAP`] in
/// production; tests shorten them.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Timing {
    poll: Duration,
    restart_window: Duration,
    confirm_gap: Duration,
}

const TIMING: Timing = Timing {
    poll: POLL,
    restart_window: RESTART_WINDOW,
    confirm_gap: CONFIRM_GAP,
};

impl Timing {
    /// The clock with pods as evidence: a running pod is listed whether or
    /// not its pool has reconnected, so there is no restart to wait out and
    /// no gap to confirm across.
    const fn with_pods(self) -> Self {
        Self {
            poll: self.poll,
            restart_window: Duration::ZERO,
            confirm_gap: Duration::ZERO,
        }
    }
}

/// How often a held replica logs what it still waits on, when that hasn't
/// changed.
const LOG_EVERY: Duration = Duration::from_secs(30);

/// What this release requires of the releases beside it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Rules {
    /// The lowest level any SPACE session may run at.
    oldest_peer: u32,
    /// The level every connected cluster controller must run at before an
    /// API replica starts.
    api_needs_controller_at: Option<u32>,
    /// Whether a cluster controller waits for any newer API to go and for
    /// [`PendingRollbackWork`] above its level to drain.
    controller_rollback_drains: bool,
}

/// Release N+1's rules: the deploy gate.
///
/// `oldest_peer: 2` requires release N (`b12a56477b`, reader level 2) to be
/// deployed everywhere before any N+1 replica starts; N is N+1's rollback
/// floor. N ships and is confirmed deployed as a separate release before
/// N+1, as the release-pair process requires (AGENTS.md, "Do not remove
/// compatibility until prerequisite releases are deployed"). A rolling
/// update straight from the base to N+1 therefore stalls, with the base
/// replicas serving, until N is deployed. That is the designed outcome,
/// not a bug: see the fork README's "Release pair" section and its
/// wrong-order case A (base straight to N+1).
const RULES: Rules = Rules {
    oldest_peer: 2,
    api_needs_controller_at: Some(release::READER_LEVEL),
    controller_rollback_drains: false,
};

/// Which service a replica starting is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Api,
    ClusterController,
}

/// One thing a starting replica still waits on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Hold {
    /// A session of a release this one can't run beside.
    OlderPeer(Session),
    /// No cluster controller of the required level runs.
    NoCurrentController { level: u32 },
    /// A cluster controller below the required level is still connected.
    OlderController(Session),
    /// A newer API replica, under which this controller can't run.
    NewerApi(Session),
    /// Work a rolled-back controller waits to see drained.
    RollbackWork(PendingRollbackWork),
    /// The database started less than [`RESTART_WINDOW`] ago, so a running
    /// replica may not have reconnected yet.
    DatabaseRestarted { up_secs: u64 },
}

impl Hold {
    /// The metric tag for this hold.
    const fn reason(&self) -> &'static str {
        match self {
            Self::OlderPeer(_) => "older_peer",
            Self::NoCurrentController { .. } => "no_current_controller",
            Self::OlderController(_) => "older_controller",
            Self::NewerApi(_) => "newer_api",
            Self::RollbackWork(_) => "rollback_work",
            Self::DatabaseRestarted { .. } => "database_restarted",
        }
    }
}

impl fmt::Display for Hold {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OlderPeer(session) => write!(
                f,
                "{}@{} runs a release this one can't run beside",
                session.service, session.level
            ),
            Self::NoCurrentController { level } => {
                write!(f, "no {}@{level} runs", release::CLUSTER_CONTROLLER)
            }
            Self::OlderController(session) => write!(
                f,
                "{}@{} still runs; the API starts once every controller is upgraded",
                session.service, session.level
            ),
            Self::NewerApi(session) => write!(
                f,
                "{}@{} is newer; roll the API back before the controller",
                session.service, session.level
            ),
            Self::RollbackWork(work) => write!(
                f,
                "{} operations that need a newer executor are queued or running",
                work.newer
            ),
            Self::DatabaseRestarted { up_secs } => write!(
                f,
                "the database restarted recently ({up_secs}s ago); waiting for every service to reconnect"
            ),
        }
    }
}

/// Whether a starting `role` replica waits for a newer release's work to
/// drain: a controller whose rules say so, whoever is connected. Which
/// work that is comes from the rows ([`PendingRollbackWork`]), so a newer
/// replica that went away doesn't let it start early.
fn controller_drains(rules: Rules, role: Role) -> bool {
    rules.controller_rollback_drains && role == Role::ClusterController
}

/// Whether a `role` replica's rules depend on which releases run beside it,
/// so it needs the pods as evidence. One that holds on nothing but rows (or
/// on nothing) doesn't read them.
fn needs_pods(rules: Rules, role: Role) -> bool {
    rules.oldest_peer > release::UNSTAMPED_LEVEL
        || (role == Role::Api && rules.api_needs_controller_at.is_some())
        || controller_drains(rules, role)
}

/// Where a replica reads which releases run beside it, besides the
/// sessions.
pub(crate) enum Evidence {
    /// Only the sessions: outside a pod, or rules that need nothing else.
    Sessions,
    /// The pair's pods as well, the client built on the first read that
    /// can.
    Pods(Option<Box<pods::PairPods>>),
}

impl Evidence {
    fn for_role(rules: Rules, role: Role) -> Self {
        if pods::in_pod() && needs_pods(rules, role) {
            Self::Pods(None)
        } else {
            Self::Sessions
        }
    }

    /// The releases the pair's pods run, or none with only the sessions.
    async fn pod_sessions(&mut self, role: Role) -> Result<Vec<Session>, pods::PodsError> {
        let Self::Pods(pairs) = self else {
            return Ok(Vec::new());
        };
        let pairs = match pairs {
            Some(pairs) => pairs,
            None => pairs.insert(Box::new(pods::PairPods::from_env().await?)),
        };
        pairs.sessions(role, release::READER_LEVEL).await
    }
}

/// Why a read proved nothing, so the replica holds.
#[derive(Debug, thiserror::Error)]
enum ReadError {
    #[error(transparent)]
    Db(#[from] pplx_space_postgres_pool::DbError),
    #[error("{0}")]
    Pods(pods::PodsError),
    #[error(transparent)]
    Level(release::UnreadableLevel),
}

impl From<release::SessionsError> for ReadError {
    fn from(error: release::SessionsError) -> Self {
        match error {
            release::SessionsError::Db(error) => Self::Db(error),
            release::SessionsError::UnreadableLevel(error) => Self::Level(error),
        }
    }
}

/// What a `role` replica at `level` waits on beside `sessions`, given the
/// rollback `work` read when [`controller_drains`].
fn holds(
    rules: Rules,
    role: Role,
    level: u32,
    sessions: &[Session],
    work: Option<PendingRollbackWork>,
) -> Vec<Hold> {
    let mut holds: Vec<Hold> = sessions
        .iter()
        .filter(|session| session.level < rules.oldest_peer)
        .cloned()
        .map(Hold::OlderPeer)
        .collect();
    if role == Role::Api
        && let Some(controller_level) = rules.api_needs_controller_at
    {
        holds.extend(
            sessions
                .iter()
                .filter(|session| {
                    session.is_cluster_controller()
                        && session.level < controller_level
                        && session.level >= rules.oldest_peer
                })
                .cloned()
                .map(Hold::OlderController),
        );
    }
    if controller_drains(rules, role) {
        holds.extend(
            sessions
                .iter()
                .filter(|session| session.level > level && !session.is_cluster_controller())
                .cloned()
                .map(Hold::NewerApi),
        );
        if let Some(work) = work.filter(|work| !work.is_empty()) {
            holds.push(Hold::RollbackWork(work));
        }
    }
    holds
}

/// The [`Hold::NoCurrentController`] a `role` replica waits on given the
/// `connected` sessions alone: only a controller connected to the database
/// is a running one, so a controller pod that is pending, can't pull its
/// image or crash-loops, or no controller at all, can't start the API.
/// Pods stay evidence for every other hold, as releases that may run.
fn current_controller_hold(rules: Rules, role: Role, connected: &[Session]) -> Option<Hold> {
    let level = rules
        .api_needs_controller_at
        .filter(|_| role == Role::Api)?;
    (!connected
        .iter()
        .any(|session| session.is_cluster_controller() && session.level >= level))
    .then_some(Hold::NoCurrentController { level })
}

/// The [`Hold::DatabaseRestarted`] a database up for `up` adds.
fn restart_hold(up: Duration, window: Duration) -> Option<Hold> {
    (up < window).then_some(Hold::DatabaseRestarted {
        up_secs: up.as_secs(),
    })
}

/// Whether two reads hold on the same things, ignoring how long the
/// database has been up, so a restart hold logs at the [`LOG_EVERY`] cadence
/// rather than on every poll.
fn same_reasons(a: &[Hold], b: &[Hold]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|pair| match pair {
            (Hold::DatabaseRestarted { .. }, Hold::DatabaseRestarted { .. }) => true,
            (a, b) => a == b,
        })
}

/// One read of what this replica waits on, and the database start it was
/// read under.
struct Snapshot {
    holds: Vec<Hold>,
    database_started: i64,
}

/// What this replica waits on now. The evidence of which releases run is
/// read before the rows those releases write (here none: N+1's rules hold
/// on no rows), as release N's controller must, so a writer missing from
/// the evidence has exited before the rows are read. The database facts are
/// read on one connection, so all of them come from the server whose start
/// the snapshot carries: a connection doesn't survive a database restart,
/// and a restart between the reads fails the read rather than pairing one
/// server's start with another's sessions.
async fn read(
    db: &Db,
    role: Role,
    timing: Timing,
    evidence: &mut Evidence,
) -> Result<Snapshot, ReadError> {
    let mut sessions = evidence.pod_sessions(role).await.map_err(ReadError::Pods)?;
    let mut conn = db.acquire().await?;
    let start = release::database_start(&mut conn).await?;
    let connected = release::space_sessions(&mut conn).await?;
    sessions.extend(connected.iter().cloned());
    sessions.sort_by(|a, b| (a.level, &a.service).cmp(&(b.level, &b.service)));
    sessions.dedup();
    let work = if controller_drains(RULES, role) {
        Some(operations::pending_rollback_work(&mut conn, release::READER_LEVEL).await?)
    } else {
        None
    };
    drop(conn);
    let mut found: Vec<Hold> = restart_hold(start.up, timing.restart_window)
        .into_iter()
        .collect();
    found.extend(current_controller_hold(RULES, role, &connected));
    found.extend(holds(RULES, role, release::READER_LEVEL, &sessions, work));
    Ok(Snapshot {
        holds: found,
        database_started: start.started_micros,
    })
}

/// What a clean read lets a replica do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    /// The read held, or the first clean read was too recent.
    Wait,
    /// The first clean read: the replica waits for a second.
    Confirming,
    /// A second clean read, `confirm_gap` after the first on the same
    /// database start: the replica starts.
    Start,
}

/// Latches on two clean reads at least `confirm_gap` apart, with the same
/// database start and no held read between them.
#[derive(Debug, Default)]
struct Confirm {
    first_clean: Option<(Instant, i64)>,
}

impl Confirm {
    fn observe(&mut self, now: Instant, clean: bool, database_started: i64, gap: Duration) -> Step {
        if !clean {
            self.first_clean = None;
            return Step::Wait;
        }
        match self.first_clean {
            Some((at, started)) if started == database_started => {
                if now.saturating_duration_since(at) >= gap {
                    Step::Start
                } else {
                    Step::Wait
                }
            }
            _ => {
                self.first_clean = Some((now, database_started));
                Step::Confirming
            }
        }
    }
}

/// Wait, before `service` goes ready, until the releases beside it are ones
/// it can run beside. Returns `false` when `shutdown` fires first.
///
/// Logs what it waits on when that changes and every [`LOG_EVERY`] while it
/// doesn't, and counts each wait under `release_order.held` by reason
/// (`confirming` between the two clean reads).
pub async fn await_release_order(
    db: &Db,
    role: Role,
    service: &str,
    shutdown: &CancellationToken,
) -> bool {
    let mut evidence = Evidence::for_role(RULES, role);
    let timing = match evidence {
        Evidence::Pods(_) => TIMING.with_pods(),
        Evidence::Sessions => TIMING,
    };
    await_with(db, role, service, shutdown, timing, &mut evidence).await
}

pub(crate) async fn await_with(
    db: &Db,
    role: Role,
    service: &str,
    shutdown: &CancellationToken,
    timing: Timing,
    evidence: &mut Evidence,
) -> bool {
    let started = Instant::now();
    let mut logged: Option<(Instant, Vec<Hold>)> = None;
    let mut confirm = Confirm::default();
    loop {
        let outcome = tokio::select! {
            () = shutdown.cancelled() => return false,
            outcome = read(db, role, timing, evidence) => outcome,
        };
        match outcome {
            Ok(snapshot) => {
                let clean = snapshot.holds.is_empty();
                match confirm.observe(
                    Instant::now(),
                    clean,
                    snapshot.database_started,
                    timing.confirm_gap,
                ) {
                    Step::Start => {
                        tracing::info!(
                            service,
                            level = release::READER_LEVEL,
                            waited_secs = started.elapsed().as_secs(),
                            "release order met; starting"
                        );
                        return true;
                    }
                    Step::Confirming => {
                        crate::metrics::release_order::held(service, "confirming");
                        tracing::info!(
                            service,
                            level = release::READER_LEVEL,
                            waited_secs = started.elapsed().as_secs(),
                            confirm_secs = timing.confirm_gap.as_secs(),
                            "release order clean; confirming before starting"
                        );
                        logged = None;
                    }
                    Step::Wait if clean => {
                        crate::metrics::release_order::held(service, "confirming");
                    }
                    Step::Wait => {
                        let holds = snapshot.holds;
                        for hold in &holds {
                            crate::metrics::release_order::held(service, hold.reason());
                        }
                        let due = logged.as_ref().is_none_or(|(at, last)| {
                            !same_reasons(last, &holds) || at.elapsed() >= LOG_EVERY
                        });
                        if due {
                            let reasons: Vec<String> =
                                holds.iter().map(ToString::to_string).collect();
                            tracing::warn!(
                                service,
                                level = release::READER_LEVEL,
                                waited_secs = started.elapsed().as_secs(),
                                holds = ?reasons,
                                "release order not met; holding this replica unready"
                            );
                            logged = Some((Instant::now(), holds));
                        }
                    }
                }
            }
            Err(error) => {
                confirm = Confirm::default();
                crate::metrics::release_order::held(service, "read_failed");
                let due = logged
                    .as_ref()
                    .is_none_or(|(at, _)| at.elapsed() >= LOG_EVERY);
                if due {
                    tracing::warn!(
                        service,
                        %error,
                        waited_secs = started.elapsed().as_secs(),
                        "could not read the releases beside this replica; holding it unready"
                    );
                    logged = Some((Instant::now(), Vec::new()));
                }
            }
        }
        tokio::select! {
            () = shutdown.cancelled() => return false,
            () = tokio::time::sleep(timing.poll) => {}
        }
    }
}

#[cfg(test)]
mod tests;
