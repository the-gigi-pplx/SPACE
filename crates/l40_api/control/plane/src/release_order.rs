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
//! a developer's processes or a test run one release. The declaration
//! stands in for the pod list only; the sessions and the rows still hold
//! the replica, since a database a newer release used still carries its
//! work.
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
//!
//! N+1 records a rollback floor ([`floor`]) that refuses any release below
//! N. A gated replica below the recorded floor holds, and N's cluster
//! controller takes the floor down once no newer pod runs and no newer
//! work remains ([`clear_floor_once_unneeded`]), so a rollback past N is
//! then allowed again.

use std::fmt;
use std::time::Duration;

use pplx_space_postgres_pool::Db;
use pplx_space_postgres_pool::release::{self, Session};
use pplx_space_public_operation_engine::public_operations::ApiProduct;
use pplx_space_public_operation_store::operations::{self, PendingRollbackWork};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

pub(crate) mod floor;
pub(crate) mod pods;

/// A release level as the floor's admission policy reads one (`^[0-9]+$`):
/// one or more ASCII digits and nothing else, within `u32`. Every level the
/// gate reads, the floor's record and a pod's label, is read through this,
/// so a value the policy refuses is one the gate can't read either: no
/// sign, no whitespace.
pub(crate) fn parse_level(text: &str) -> Option<u32> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

/// How often a held replica reads the sessions again.
const POLL: Duration = Duration::from_secs(2);

/// How often a held replica logs what it still waits on, when that hasn't
/// changed.
const LOG_EVERY: Duration = Duration::from_secs(30);

/// How long one check of the floor may take before it counts as failed:
/// every apiserver call is bounded, and this bounds the database reads.
const READ_BUDGET: Duration = Duration::from_secs(30);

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
    /// The recorded rollback floor ([`floor`]) is above this release: a
    /// newer release recorded that nothing older than it may run again.
    BelowFloor { floor: u32 },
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
            Self::BelowFloor { .. } => "below_floor",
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
            Self::BelowFloor { floor } => write!(
                f,
                "the release floor ({}) is {floor}, above this release; roll forward to a \
                 release at or above it",
                floor::CONFIG_MAP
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
/// replica whose rules read the releases beside it reads them without the
/// pods: the sessions and the rows still hold it.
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
    /// A declared single-version run outside a pod: the declaration stands
    /// in for the pods, and the sessions and rows still hold it.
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
/// sessions, and the release floor.
enum Evidence {
    /// The pair's pods as well, the client built on the first read that
    /// can.
    Pods(Option<Box<pods::PairPods>>),
    /// A declared single-version run outside a pod ([`Gate::SingleVersion`]):
    /// the declaration stands in for the pod list, so no pod runs beside
    /// it, and there is no floor. The sessions and the rows still hold it.
    Declared,
    /// A test's pod read: what it returns, and anything it does meanwhile;
    /// no floor.
    #[cfg(test)]
    Scripted(Box<dyn FnMut() -> ScriptedRead + Send>),
    /// A fixed pod read and a floor, for tests.
    #[cfg(test)]
    Floored {
        sessions: Vec<Session>,
        floor: Option<u32>,
    },
}

#[cfg(test)]
type ScriptedRead = std::pin::Pin<Box<dyn std::future::Future<Output = Vec<Session>> + Send>>;

impl Evidence {
    /// The releases the pair's pods run.
    async fn pod_sessions(&mut self, role: Role) -> Result<Vec<Session>, pods::PodsError> {
        match self {
            Self::Pods(pairs) => {
                Self::pairs(pairs)
                    .await?
                    .sessions(role, release::READER_LEVEL)
                    .await
            }
            Self::Declared => Ok(Vec::new()),
            #[cfg(test)]
            Self::Scripted(read) => Ok(read().await),
            #[cfg(test)]
            Self::Floored { sessions, .. } => Ok(sessions.clone()),
        }
    }

    async fn pairs(
        pairs: &mut Option<Box<pods::PairPods>>,
    ) -> Result<&pods::PairPods, pods::PodsError> {
        Ok(match pairs {
            Some(pairs) => pairs,
            None => pairs.insert(Box::new(pods::PairPods::from_env().await?)),
        })
    }

    /// The floor recorded now.
    async fn floor(&mut self) -> Result<Option<floor::Recorded>, ReadError> {
        match self {
            Self::Pods(pairs) => {
                let pairs = Self::pairs(pairs).await.map_err(ReadError::Pods)?;
                Ok(pairs.floor.read().await?)
            }
            Self::Declared => Ok(None),
            #[cfg(test)]
            Self::Scripted(_) => Ok(None),
            #[cfg(test)]
            Self::Floored { floor, .. } => Ok(floor.map(|level| floor::Recorded {
                level,
                version: "1".to_owned(),
            })),
        }
    }

    /// Take the floor down if it is still at `version`; whether it is gone.
    async fn clear(&mut self, version: &str) -> Result<bool, ReadError> {
        match self {
            Self::Pods(pairs) => {
                let pairs = Self::pairs(pairs).await.map_err(ReadError::Pods)?;
                Ok(pairs.floor.clear(version).await?)
            }
            Self::Declared => Ok(false),
            #[cfg(test)]
            Self::Scripted(_) => Ok(true),
            #[cfg(test)]
            Self::Floored { floor, .. } => {
                *floor = None;
                Ok(true)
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
    #[error(transparent)]
    Floor(#[from] floor::FloorError),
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
    let recorded = evidence.floor().await?;
    let mut found = holds(RULES, role, release::READER_LEVEL, &sessions, work);
    found.extend(
        floor::below(recorded.as_ref(), release::READER_LEVEL)
            .map(|floor| Hold::BelowFloor { floor }),
    );
    Ok(found)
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
    let gate = gate(RULES, role, pods::in_pod(), single_version.as_deref())?;
    if gate == Gate::SingleVersion {
        tracing::warn!(
            service,
            level = release::READER_LEVEL,
            "{SINGLE_VERSION_ENV} declares a single-version run; checking the release order without the pods"
        );
    }
    Ok(match evidence(gate) {
        Some(evidence) => await_with(db, role, service, shutdown, evidence).await,
        None => true,
    })
}

/// What a replica reads its order from, by its [`Gate`]: only a replica
/// whose rules hold on nothing skips the read. A declaration replaces the
/// pods, never the sessions or the rows.
fn evidence(gate: Gate) -> Option<Evidence> {
    match gate {
        Gate::Pods => Some(Evidence::Pods(None)),
        Gate::SingleVersion => Some(Evidence::Declared),
        Gate::Nothing => None,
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

/// The level of the first release that parses `product`'s operation rows.
/// Every product answers, so a new one can't be left out of the floor's
/// retention check ([`unreadable_products`]).
const fn first_reader(product: ApiProduct) -> u32 {
    match product {
        ApiProduct::Native | ApiProduct::Admin => release::UNSTAMPED_LEVEL,
        // Release N (level 2) is the first to parse `ecw`.
        ApiProduct::Ecw => 2,
    }
}

/// The products whose rows the oldest release, which may run once the floor
/// is down, can't parse.
fn unreadable_products() -> Vec<&'static str> {
    ApiProduct::ALL
        .into_iter()
        .filter(|product| first_reader(*product) > release::UNSTAMPED_LEVEL)
        .map(ApiProduct::as_str)
        .collect()
}

/// How often a release that drains a rollback checks whether the floor may
/// come down.
const CLEAR_EVERY: Duration = Duration::from_secs(30);

/// Take the release floor down once nothing needs it: run by a cluster
/// controller whose rules drain a rollback (this release), after its own
/// order is met, among the reconcilers the lease holder runs, until
/// `shutdown` (its leadership's) fires. A release that doesn't drain
/// returns at once, so it never lowers a floor a newer release recorded.
/// Outside a pod there is no floor.
pub async fn clear_floor_once_unneeded(db: &Db, shutdown: &CancellationToken) {
    if !controller_drains(RULES, Role::ClusterController) || !pods::in_pod() {
        return;
    }
    let mut evidence = Evidence::Pods(None);
    loop {
        let outcome = tokio::select! {
            () = shutdown.cancelled() => return,
            outcome = tokio::time::timeout(READ_BUDGET, clear_once(RULES, db, &mut evidence)) => {
                outcome.unwrap_or(Err(ReadError::Overran(READ_BUDGET)))
            }
        };
        if let Err(error) = outcome {
            tracing::warn!(%error, "could not check whether the release floor may come down");
        }
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = tokio::time::sleep(CLEAR_EVERY) => {}
        }
    }
}

/// One check: whether the floor came down (`None`: there is none).
///
/// The floor is read first, then the pods and the rows: the work marked
/// for a newer executor and the retained rows the base can't parse. A replica that
/// raises it after the read writes a new version, so the delete, conditional
/// on the version read, fails; one that raised it before runs by then
/// (it raises from its own running pod), so the pod list shows it.
async fn clear_once(
    rules: Rules,
    db: &Db,
    evidence: &mut Evidence,
) -> Result<Option<bool>, ReadError> {
    let Some(recorded) = evidence.floor().await? else {
        return Ok(None);
    };
    let mut running = evidence
        .pod_sessions(Role::ClusterController)
        .await
        .map_err(ReadError::Pods)?;
    running.extend(release::space_sessions(db).await?);
    // Judged against the oldest release, which the delete lets run again,
    // not this one: work marked for this release's level is still work the
    // base can't run.
    let work = operations::pending_rollback_work(db, release::UNSTAMPED_LEVEL).await?;
    let unreadable_rows = operations::retains_products(db, &unreadable_products()).await?;
    if !controller_drains(rules, Role::ClusterController)
        || !floor::clears(
            Some(&recorded),
            release::READER_LEVEL,
            running.iter().map(|session| session.level),
            floor::Left {
                newer_work: !work.is_empty(),
                unreadable_rows,
            },
        )
    {
        return Ok(Some(false));
    }
    evidence.clear(&recorded.version).await.map(Some)
}

#[cfg(test)]
mod tests;
