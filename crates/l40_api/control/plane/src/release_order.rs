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
//! remains: those can't parse an `ecw` operation. Its API also waits until
//! every cluster controller connected is N+1, with at least one: an `ecw`
//! operation an N+1 API queues must be dispatched by an N+1 executor, which
//! records the typed refusal its waiter answers a `429` from. Release N's
//! cluster controller, started under N+1 (a rollback), waits until no N+1
//! API replica remains and the wakes, resumes and `ecw` operations N+1 left
//! drain; N+1 itself, started under a newer release, doesn't wait.

use std::fmt;
use std::time::Duration;

use pplx_space_postgres_pool::Db;
use pplx_space_postgres_pool::release::{self, Session};
use pplx_space_public_operation_store::operations::{self, PendingRollbackWork};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// How often a held replica reads the sessions again.
const POLL: Duration = Duration::from_secs(2);

/// How often a held replica logs what it still waits on, when that hasn't
/// changed.
const LOG_EVERY: Duration = Duration::from_secs(30);

/// What this release requires of the releases beside it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Rules {
    /// The lowest level any SPACE session may run at.
    oldest_peer: u32,
    /// The level every cluster controller must run at, with at least one
    /// present, before an API replica starts.
    api_needs_controller_at: Option<u32>,
    /// Whether a cluster controller started under a newer release waits for
    /// the newer API to go and for [`PendingRollbackWork`] to drain.
    controller_rollback_drains: bool,
}

/// Release N+1's rules.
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
    /// No cluster controller of the required level is connected.
    NoCurrentController { level: u32 },
    /// A cluster controller below the required level is still connected.
    OlderController(Session),
    /// A newer API replica, under which this controller can't run.
    NewerApi(Session),
    /// Work a rolled-back controller waits to see drained.
    RollbackWork(PendingRollbackWork),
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
                write!(f, "no {}@{level} is connected", release::CLUSTER_CONTROLLER)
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
                "{} wakes or resumes and {} ecw operations are queued or running",
                work.wakes_and_resumes, work.ecw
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
        let controllers = sessions
            .iter()
            .filter(|session| session.is_cluster_controller());
        if !controllers
            .clone()
            .any(|session| session.level >= controller_level)
        {
            holds.push(Hold::NoCurrentController {
                level: controller_level,
            });
        }
        holds.extend(
            controllers
                .filter(|session| {
                    session.level < controller_level && session.level >= rules.oldest_peer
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

/// What this replica waits on now.
async fn read_holds(db: &Db, role: Role) -> Result<Vec<Hold>, pplx_space_postgres_pool::DbError> {
    let sessions = release::space_sessions(db).await?;
    let work = if controller_rolls_back(RULES, role, release::READER_LEVEL, &sessions) {
        Some(operations::pending_rollback_work(db).await?)
    } else {
        None
    };
    Ok(holds(RULES, role, release::READER_LEVEL, &sessions, work))
}

/// Wait, before `service` goes ready, until the releases beside it are ones
/// it can run beside. Returns `false` when `shutdown` fires first.
///
/// Logs what it waits on when that changes and every [`LOG_EVERY`] while it
/// doesn't, and counts each wait under `release_order.held` by reason.
pub async fn await_release_order(
    db: &Db,
    role: Role,
    service: &str,
    shutdown: &CancellationToken,
) -> bool {
    let started = Instant::now();
    let mut logged: Option<(Instant, Vec<Hold>)> = None;
    loop {
        match read_holds(db, role).await {
            Ok(holds) if holds.is_empty() => {
                if logged.is_some() {
                    tracing::info!(
                        service,
                        level = release::READER_LEVEL,
                        waited_secs = started.elapsed().as_secs(),
                        "release order met; starting"
                    );
                }
                return true;
            }
            Ok(holds) => {
                for hold in &holds {
                    crate::metrics::release_order::held(service, hold.reason());
                }
                let due = logged
                    .as_ref()
                    .is_none_or(|(at, last)| *last != holds || at.elapsed() >= LOG_EVERY);
                if due {
                    let reasons: Vec<String> = holds.iter().map(ToString::to_string).collect();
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
            Err(error) => {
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
            () = tokio::time::sleep(POLL) => {}
        }
    }
}

#[cfg(test)]
mod tests;
