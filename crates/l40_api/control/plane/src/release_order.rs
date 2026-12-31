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
//! this replica at its own level, holds the replica. A replica latches on
//! two consecutive clean reads, a [`POLL`] apart; a database restart can't
//! hide a running pod.
//!
//! The sessions are never the only evidence: a session missing from
//! `pg_stat_activity` reads as no session, so they can't prove a release
//! absent. Outside a pod a replica whose rules read the releases beside it
//! refuses to start ([`StartRefused::NoPodEvidence`]), unless the run is
//! declared single-version ([`SINGLE_VERSION_ENV`]), which no chart sets:
//! a developer's processes or a test run one release, so there is nothing
//! to order.
//!
//! This release, N+1, starts only once no replica of a release before N
//! remains: those can't parse an `ecw` operation. Its API also waits while
//! an older cluster controller runs: an `ecw` operation an N+1 API queues
//! must be dispatched by an N+1 executor, which records the typed refusal
//! its waiter answers a `429` from. It starts only on positive evidence
//! that an executor at its level runs: a Ready controller pod at that
//! level, Ready once it has passed its own order and reached the `Lease`
//! (a connected session isn't one: a controller connects before it
//! campaigns, so one that can't reach the `Lease` dispatches nothing).
//! With none (a fresh install rolls the controller first, see
//! `bazel/systemtest/release_order.json`) it holds, so absence never reads
//! as compatible. Release N's cluster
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

/// How often a held replica reads the releases beside it again.
const POLL: Duration = Duration::from_secs(2);

/// The most one read of the releases beside a replica may take, its pod
/// lists and its database queries together. A read past it proves nothing,
/// like a failed one, so the replica holds and reads again: nothing else
/// ends a stalled read, since a held replica answers liveness
/// (`answer_while_starting`) and no probe restarts it.
const READ_BUDGET: Duration = Duration::from_secs(30);

/// The gate's clock: [`POLL`] and [`READ_BUDGET`] in production; tests
/// shorten them.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Timing {
    poll: Duration,
    read: Duration,
}

const TIMING: Timing = Timing {
    poll: POLL,
    read: READ_BUDGET,
};

/// The setting a run outside a pod sets (to `true`) to declare that one
/// release runs, so the order has nothing to hold on: a developer's
/// processes or a test. No chart sets it (a chart test fails if one does),
/// and a pod that has it refuses to start, so a rollout can't run on it.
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

/// How a starting replica proves the order.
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

/// How often a held replica logs what it still waits on, when that hasn't
/// changed.
const LOG_EVERY: Duration = Duration::from_secs(30);

/// What this release requires of the releases beside it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Rules {
    /// The lowest level any SPACE session may run at.
    oldest_peer: u32,
    /// The level every cluster controller, listed or connected, must run at before an
    /// API replica starts.
    api_needs_controller_at: Option<u32>,
    /// Whether a cluster controller waits for any newer API to go and for
    /// [`PendingRollbackWork`] above its level to drain.
    controller_rollback_drains: bool,
}

/// Release N+1's rules: the deploy gate.
///
/// `oldest_peer: 2` requires release N (`b831a755f8`, reader level 2) to be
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
    /// A cluster controller below the required level still runs.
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
                write!(f, "no {}@{level} is ready", release::CLUSTER_CONTROLLER)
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

/// Whether a `role` replica's rules depend on which releases run beside it,
/// so it needs the pods as evidence. One that holds on nothing but rows (or
/// on nothing) doesn't read them.
fn needs_pods(rules: Rules, role: Role) -> bool {
    rules.oldest_peer > release::UNSTAMPED_LEVEL
        || (role == Role::Api && rules.api_needs_controller_at.is_some())
        || controller_drains(rules, role)
}

/// Where a replica reads which releases run beside it: the pair's pods,
/// the sessions read beside them only adding holds.
pub(crate) enum Evidence {
    /// The pair's pods, the client built on the first read that can.
    Pods(Option<Box<pods::PairPods>>),
    /// A fixed pod list, for tests.
    #[cfg(test)]
    Listed(pods::Seen),
    /// A pod list whose first `0` reads never answer, for tests.
    #[cfg(test)]
    Stalls(u32, pods::Seen),
}

impl Evidence {
    /// What the pair's pods show.
    async fn seen(&mut self, role: Role) -> Result<pods::Seen, pods::PodsError> {
        match self {
            Self::Pods(pairs) => {
                let pairs = match pairs {
                    Some(pairs) => pairs,
                    None => pairs.insert(Box::new(pods::PairPods::from_env().await?)),
                };
                pairs.seen(role, release::READER_LEVEL).await
            }
            #[cfg(test)]
            Self::Listed(seen) => Ok(seen.clone()),
            #[cfg(test)]
            Self::Stalls(stalls, seen) => {
                if *stalls > 0 {
                    *stalls -= 1;
                    std::future::pending::<()>().await;
                }
                Ok(seen.clone())
            }
        }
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
    #[error("the read took over {0:?}")]
    Overran(Duration),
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
/// levels of the `ready` controller pods alone: only a Ready controller
/// has passed its order and reached the `Lease`, so one that is pending,
/// crash-loops, or is connected to the database but can't reach the
/// `Lease`, or no controller at all, can't start the API. Every pod and
/// session stays evidence for the other holds, as releases that may run.
fn current_controller_hold(rules: Rules, role: Role, ready: &[u32]) -> Option<Hold> {
    let level = rules
        .api_needs_controller_at
        .filter(|_| role == Role::Api)?;
    (!ready.iter().any(|ready| *ready >= level)).then_some(Hold::NoCurrentController { level })
}

/// What this replica waits on now. The evidence of which releases run is
/// read before the rows those releases write (here none: N+1's rules hold
/// on no rows), as release N's controller must, so a writer missing from
/// the evidence has exited before the rows are read. The database facts are
/// read on one connection.
async fn read(db: &Db, role: Role, evidence: &mut Evidence) -> Result<Vec<Hold>, ReadError> {
    let seen = evidence.seen(role).await.map_err(ReadError::Pods)?;
    let mut sessions = seen.running;
    let mut conn = db.acquire().await?;
    sessions.extend(release::space_sessions(&mut conn).await?);
    sessions.sort_by(|a, b| (a.level, &a.service).cmp(&(b.level, &b.service)));
    sessions.dedup();
    let work = if controller_drains(RULES, role) {
        Some(operations::pending_rollback_work(&mut conn, release::READER_LEVEL).await?)
    } else {
        None
    };
    drop(conn);
    let mut found: Vec<Hold> = current_controller_hold(RULES, role, &seen.ready_controllers)
        .into_iter()
        .collect();
    found.extend(holds(RULES, role, release::READER_LEVEL, &sessions, work));
    Ok(found)
}

/// What a clean read lets a replica do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    /// The read held.
    Wait,
    /// The first clean read: the replica waits for a second.
    Confirming,
    /// The second clean read in a row: the replica starts.
    Start,
}

/// Latches on two consecutive clean reads.
#[derive(Debug, Default)]
struct Confirm {
    clean_before: bool,
}

impl Confirm {
    fn observe(&mut self, clean: bool) -> Step {
        let before = std::mem::replace(&mut self.clean_before, clean);
        match (clean, before) {
            (false, _) => Step::Wait,
            (true, true) => Step::Start,
            (true, false) => Step::Confirming,
        }
    }
}

/// Wait, before `service` goes ready, until the releases beside it are ones
/// it can run beside. Returns `Ok(false)` when `shutdown` fires first, and
/// [`StartRefused`] when nothing here can prove the order ([`gate`]).
///
/// Logs what it waits on when that changes and every [`LOG_EVERY`] while it
/// doesn't, and counts each wait under `release_order.held` by reason
/// (`confirming` between the two clean reads).
pub async fn await_release_order(
    db: &Db,
    role: Role,
    service: &str,
    shutdown: &CancellationToken,
) -> Result<bool, StartRefused> {
    let single_version = std::env::var(SINGLE_VERSION_ENV).ok();
    match gate(RULES, role, pods::in_pod(), single_version.as_deref())? {
        Gate::Pods => Ok(await_with(
            db,
            role,
            service,
            shutdown,
            TIMING,
            &mut Evidence::Pods(None),
        )
        .await),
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
            outcome = tokio::time::timeout(timing.read, read(db, role, evidence)) => {
                outcome.unwrap_or(Err(ReadError::Overran(timing.read)))
            }
        };
        match outcome {
            Ok(holds) => {
                let clean = holds.is_empty();
                match confirm.observe(clean) {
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
                            "release order clean; confirming before starting"
                        );
                        logged = None;
                    }
                    Step::Wait => {
                        for hold in &holds {
                            crate::metrics::release_order::held(service, hold.reason());
                        }
                        let due = logged
                            .as_ref()
                            .is_none_or(|(at, last)| *last != holds || at.elapsed() >= LOG_EVERY);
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
mod compat_tests;
#[cfg(test)]
mod rollback_invariants;
#[cfg(test)]
mod tests;
