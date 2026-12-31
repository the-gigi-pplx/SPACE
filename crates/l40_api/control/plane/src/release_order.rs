//! The release-pair deploy order, held at startup.
//!
//! A replica reads which releases run beside it from `pg_stat_activity`
//! (every pool stamps `<service>@<level>`, see
//! [`pplx_space_postgres_pool::release`]) and, before it goes ready, waits
//! while one of them is a release it can't run beside. The check runs once
//! at startup and latches: a replica that started keeps running whatever
//! starts after it, so a straggler can't take live replicas out of service.
//!
//! This release, N+1, starts only once no session of a release before N
//! remains: those can't parse an `ecw` operation. Its API also waits while
//! an older cluster controller is connected: an `ecw` operation an N+1 API
//! queues must be dispatched by an N+1 executor, which records the typed
//! refusal its waiter answers a `429` from. Every controller polls, so a
//! running one is always connected; with none connected (a fresh install,
//! whose bring-up starts the controller after the API is ready) the API
//! starts. Release N's
//! cluster controller, started under N+1 (a rollback), waits until no N+1
//! API replica remains and the wakes, resumes and `ecw` operations N+1 left
//! drain; N+1 itself, started under a newer release, doesn't wait.
//!
//! A session missing from `pg_stat_activity` reads as no session, so N+1
//! doesn't latch on a database that started recently (sessions reconnect
//! after a restart over the following seconds; see [`RESTART_WINDOW`]),
//! and latches only on two clean reads [`CONFIRM_GAP`] apart on the same
//! database start. A replica of an older release that stays disconnected
//! for longer than that, while it runs, is still not seen.

use std::fmt;
use std::time::Duration;

use pplx_space_postgres_pool::Db;
use pplx_space_postgres_pool::release::{self, Session};
use pplx_space_public_operation_store::operations::{self, PendingRollbackWork};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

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
    /// Whether a cluster controller started under a newer release waits for
    /// the newer API to go and for [`PendingRollbackWork`] to drain.
    controller_rollback_drains: bool,
}

/// Release N+1's rules: the deploy gate.
///
/// `oldest_peer: 2` requires release N (`ee27a27fb4`, reader level 2) to be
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
                "{} wakes or resumes and {} ecw operations are queued or running",
                work.wakes_and_resumes, work.ecw
            ),
            Self::DatabaseRestarted { up_secs } => write!(
                f,
                "the database restarted recently ({up_secs}s ago); waiting for every service to reconnect"
            ),
        }
    }
}

/// Whether a controller starts under a newer release: a session above its
/// own level is connected.
fn controller_rolls_back(rules: Rules, role: Role, level: u32, sessions: &[Session]) -> bool {
    rules.controller_rollback_drains
        && role == Role::ClusterController
        && sessions.iter().any(|session| session.level > level)
}

/// What a `role` replica at `level` waits on beside `sessions`, given the
/// rollback `work` read when [`controller_rolls_back`].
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
    if controller_rolls_back(rules, role, level, sessions) {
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

/// What this replica waits on now. Every fact is read on one connection,
/// so all of them come from the server whose start the snapshot carries:
/// a connection doesn't survive a database restart, and a restart between
/// the reads fails the read rather than pairing one server's start with
/// another's sessions.
async fn read(
    db: &Db,
    role: Role,
    timing: Timing,
) -> Result<Snapshot, pplx_space_postgres_pool::DbError> {
    let mut conn = db.acquire().await?;
    let start = release::database_start(&mut conn).await?;
    let sessions = release::space_sessions(&mut conn).await?;
    let work = if controller_rolls_back(RULES, role, release::READER_LEVEL, &sessions) {
        Some(operations::pending_rollback_work(&mut conn).await?)
    } else {
        None
    };
    let mut found: Vec<Hold> = restart_hold(start.up, timing.restart_window)
        .into_iter()
        .collect();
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
    await_with(db, role, service, shutdown, TIMING).await
}

pub(crate) async fn await_with(
    db: &Db,
    role: Role,
    service: &str,
    shutdown: &CancellationToken,
    timing: Timing,
) -> bool {
    let started = Instant::now();
    let mut logged: Option<(Instant, Vec<Hold>)> = None;
    let mut confirm = Confirm::default();
    loop {
        match read(db, role, timing).await {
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
