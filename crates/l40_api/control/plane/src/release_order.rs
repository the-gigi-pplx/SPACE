//! The release-pair deploy order, held at startup.
//!
//! A replica reads which releases run beside it and, before it goes ready,
//! waits while one of them is a release it can't run beside. The check runs
//! once at startup and latches: a replica that started keeps running
//! whatever starts after it, so a straggler can't take live replicas out of
//! service.
//!
//! Which releases run is positive evidence. In a pod, a replica whose rules
//! read releases (here only the cluster controller) lists the pair's pods
//! ([`pods`]): every API and cluster-controller pod, running, pending or
//! terminating, by the release label its Deployment's pod template carries,
//! whether or not it is connected to the database. The database sessions
//! (every pool stamps `<service>@<level>`, see
//! [`pplx_space_postgres_pool::release`]) are read too and a hold from
//! either source holds. A pod list that can't be read, or doesn't contain
//! this replica at its own level, holds the replica.
//!
//! The sessions are never the only evidence: a session missing from
//! `pg_stat_activity` reads as no session, so they can't prove a release
//! absent. Outside a pod a replica whose rules read the releases beside it
//! refuses to start ([`StartRefused::NoPodEvidence`]), unless the run is
//! declared single-version ([`SINGLE_VERSION_ENV`]), which no chart sets:
//! a developer's processes or a test run one release, so there is nothing
//! to order.
//!
//! This release, N, starts beside any earlier release. Its cluster
//! controller waits, whenever it starts, until no newer API replica remains
//! and no operation a newer release marked as needing a newer executor
//! (`requires_level`: the wakes and resumes N+1 records, since N's executor
//! doesn't settle a pending suspend before a wake as the shared core does,
//! and every `ecw` operation N+1 records, since N's executor doesn't record
//! the typed refusal N+1's waiter answers from) is queued or running; with
//! that drained no `ecw` operation is left, so rolling back past N is safe
//! too. This one mark is the only rule for which work N can't run: the
//! claim filter and this wait read the same column. That work is read from the
//! rows, not inferred from which newer processes are connected, so a
//! rollback whose newer controller died before it drained still holds, and
//! N's dispatchers leave the marked work unclaimed meanwhile. N records no
//! level on its own work, so an N controller restarting beside only N
//! doesn't wait. While it waits, the newer controller it replaces keeps
//! leading and drains them.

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
    /// Whether a cluster controller waits for any newer API to go and for
    /// [`PendingRollbackWork`] above its level to drain.
    controller_rollback_drains: bool,
}

/// Release N's rules.
const RULES: Rules = Rules {
    oldest_peer: release::UNSTAMPED_LEVEL,
    api_needs_controller_at: None,
    controller_rollback_drains: true,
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
                "{} operations that need a newer executor are queued or running",
                work.newer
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

/// What this replica waits on now.
/// Whether a `role` replica's rules depend on which releases run beside it,
/// so it needs the pods as evidence. One that holds on nothing but rows (or
/// on nothing) doesn't read them.
fn needs_pods(rules: Rules, role: Role) -> bool {
    rules.oldest_peer > release::UNSTAMPED_LEVEL
        || (role == Role::Api && rules.api_needs_controller_at.is_some())
        || controller_drains(rules, role)
}

/// Declares a single-version run outside a pod (`true` or `1`), so a
/// replica whose rules read the releases beside it starts without them.
/// Never set in a chart (a chart test refuses one that does), and refused
/// in a pod, where a rollout runs two releases.
pub const SINGLE_VERSION_ENV: &str = "SPACE_RELEASE_ORDER_SINGLE_VERSION";

/// Why a replica refuses to start rather than wait.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum StartRefused {
    /// Outside a pod, with rules that read the releases beside it.
    #[error(
        "this replica runs outside a pod, so it can't list the releases beside it: \
         a mixed-version rollout needs the pair's pods as evidence. Run it under its \
         chart, or set {SINGLE_VERSION_ENV}=true to declare a single-version run"
    )]
    NoPodEvidence,
    /// [`SINGLE_VERSION_ENV`] set in a pod, where a rollout runs.
    #[error(
        "{SINGLE_VERSION_ENV} is set in a pod: a single-version run is declared only \
         outside a pod, since a rollout runs two releases; remove it from the pod's env"
    )]
    DeclaredInPod,
    /// [`SINGLE_VERSION_ENV`] set to something other than `true` or `false`.
    #[error("{SINGLE_VERSION_ENV} is {0:?}; set it to true or false, or leave it unset")]
    Unreadable(String),
}

/// How a replica proves the release order, before it starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Gate {
    /// From the pair's pods, with the sessions as an extra hold.
    Pods,
    /// Its rules hold on nothing beside it, so it starts.
    Nothing,
    /// A declared single-version run outside a pod, so it starts.
    SingleVersion,
}

/// How a `role` replica proves the order, given whether it runs in a pod and
/// what [`SINGLE_VERSION_ENV`] says. Only a pod's list proves which
/// releases run; with rules that need that and no pod, the replica refuses
/// rather than read the sessions alone.
pub(crate) fn gate(
    rules: Rules,
    role: Role,
    in_pod: bool,
    single_version: Option<&str>,
) -> Result<Gate, StartRefused> {
    let declared = match single_version.map(str::trim) {
        None | Some("" | "false" | "0") => false,
        Some("true" | "1") => true,
        Some(other) => return Err(StartRefused::Unreadable(other.to_owned())),
    };
    if in_pod && declared {
        return Err(StartRefused::DeclaredInPod);
    }
    if !needs_pods(rules, role) {
        Ok(Gate::Nothing)
    } else if in_pod {
        Ok(Gate::Pods)
    } else if declared {
        Ok(Gate::SingleVersion)
    } else {
        Err(StartRefused::NoPodEvidence)
    }
}

/// Where a replica reads which releases run beside it, besides the
/// sessions.
enum Evidence {
    /// The pair's pods as well, the client built on the first read that
    /// can.
    Pods(Option<Box<pods::PairPods>>),
    /// A test's pod read: what it returns, and anything it does meanwhile.
    #[cfg(test)]
    Scripted(Box<dyn FnMut() -> ScriptedRead + Send>),
}

#[cfg(test)]
type ScriptedRead = std::pin::Pin<Box<dyn std::future::Future<Output = Vec<Session>> + Send>>;

impl Evidence {
    /// The releases the pair's pods run.
    async fn pod_sessions(&mut self, role: Role) -> Result<Vec<Session>, pods::PodsError> {
        let pairs = match self {
            #[cfg(test)]
            Self::Scripted(read) => return Ok(read().await),
            Self::Pods(pairs) => pairs,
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

/// What this replica waits on now. The evidence of which releases run is
/// read before the rows those releases write: a newer API missing from the
/// pods (and the sessions) has exited, so any operation it committed is in
/// the rows the work read then sees. Read the other way round, a newer API
/// could commit marked work after the work read and exit before the pod
/// list, and the controller would latch past work only a newer executor
/// may run.
async fn read_holds(db: &Db, role: Role, evidence: &mut Evidence) -> Result<Vec<Hold>, ReadError> {
    let mut sessions = evidence.pod_sessions(role).await.map_err(ReadError::Pods)?;
    sessions.extend(release::space_sessions(db).await?);
    sessions.sort_by(|a, b| (a.level, &a.service).cmp(&(b.level, &b.service)));
    sessions.dedup();
    let work = if controller_drains(RULES, role) {
        Some(operations::pending_rollback_work(db, release::READER_LEVEL).await?)
    } else {
        None
    };
    Ok(holds(RULES, role, release::READER_LEVEL, &sessions, work))
}

/// Wait, before `service` goes ready, until the releases beside it are ones
/// it can run beside. Returns `false` when `shutdown` fires first, and
/// refuses ([`StartRefused`]) when it can't prove the order: outside a pod
/// with rules that read the releases, unless the run is declared
/// single-version.
///
/// Logs what it waits on when that changes and every [`LOG_EVERY`] while it
/// doesn't, and counts each wait under `release_order.held` by reason.
pub async fn await_release_order(
    db: &Db,
    role: Role,
    service: &str,
    shutdown: &CancellationToken,
) -> Result<bool, StartRefused> {
    let single_version = std::env::var(SINGLE_VERSION_ENV).ok();
    match gate(RULES, role, pods::in_pod(), single_version.as_deref())? {
        Gate::Pods => Ok(await_with(db, role, service, shutdown, Evidence::Pods(None)).await),
        Gate::Nothing => Ok(true),
        Gate::SingleVersion => {
            tracing::warn!(
                service,
                level = release::READER_LEVEL,
                "{SINGLE_VERSION_ENV} declares a single-version run; starting without the release order"
            );
            Ok(true)
        }
    }
}

/// [`await_release_order`] on the evidence `evidence` reads: the process's
/// own, or a test's, so a test of one kind of evidence doesn't depend on
/// the host it runs on.
async fn await_with(
    db: &Db,
    role: Role,
    service: &str,
    shutdown: &CancellationToken,
    mut evidence: Evidence,
) -> bool {
    let started = Instant::now();
    let mut logged: Option<(Instant, Vec<Hold>)> = None;
    loop {
        let read = tokio::select! {
            () = shutdown.cancelled() => return false,
            read = read_holds(db, role, &mut evidence) => read,
        };
        match read {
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
