//! The release pair's pods, as positive evidence of which releases run.
//!
//! In a pod, a replica reads every API and cluster-controller pod in its
//! namespace, running, pending or terminating, and takes each one's
//! release from the `space.pplx.net/reader-level` label its Deployment's
//! pod template carries (so its ReplicaSet's). A pod is listed for as
//! long as it runs, whether or not it is connected to the database, so an
//! older release that is up but disconnected is still seen. A pod without
//! the label, which a release before the label is, reads as
//! [`UNSTAMPED_LEVEL`](pplx_space_postgres_pool::release::UNSTAMPED_LEVEL), so the oldest release fails closed rather than
//! reading as compatible. A label that is present but isn't a level says
//! nothing about the release, so the list proves nothing and the replica
//! holds: no level it could stand for is safe under every rule (the oldest
//! fails open for a rollback's check for newer releases).
//!
//! The chart names the pods ([`API_PODS_ENV`], [`CONTROLLER_PODS_ENV`],
//! label selectors) and this pod ([`POD_NAME_ENV`]). A replica that can't
//! find itself under its own selector at its own level holds: either the
//! selectors don't reach the pair or the label isn't this release's, and in
//! both cases the list proves nothing.

use std::fmt;

use pplx_space_postgres_pool::release::Session;
use pplx_space_postgres_pool::release::{CLUSTER_CONTROLLER, UNSTAMPED_LEVEL};

use pplx_space_kube_leader_election::{acting_past_renewal, holder_confirmed};

use super::Role;

/// The pod label every release-pair pod carries: its release's reader level.
pub(crate) const LEVEL_LABEL: &str = "space.pplx.net/reader-level";

/// The label selector for the API pods (public, admin and internal API).
pub(crate) const API_PODS_ENV: &str = "SPACE_RELEASE_ORDER_API_PODS";

/// The label selector for the cluster-controller pods.
pub(crate) const CONTROLLER_PODS_ENV: &str = "SPACE_RELEASE_ORDER_CONTROLLER_PODS";

/// This replica's pod name (the downward API's `metadata.name`).
pub(crate) const POD_NAME_ENV: &str = "SPACE_K8S_POD_NAME";

/// How long one apiserver call of the read may take before the read fails
/// (and the replica holds and reads again): the kube client sets no read
/// timeout, so an apiserver that accepts and never answers would otherwise
/// stall the gate.
const CALL_BUDGET: std::time::Duration = std::time::Duration::from_secs(10);

/// One apiserver call, bounded by [`CALL_BUDGET`].
async fn bounded<T>(
    call: impl std::future::Future<Output = Result<T, kube::Error>>,
) -> Result<T, PodsError> {
    match tokio::time::timeout(CALL_BUDGET, call).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => Err(PodsError::List(error.to_string())),
        Err(_) => Err(PodsError::List(format!(
            "no answer within {}s",
            CALL_BUDGET.as_secs()
        ))),
    }
}

/// The pod label naming which service a pod runs.
const NAME_LABEL: &str = "app.kubernetes.io/name";

/// Whether this process runs in a pod: the two variables the kubelet sets in
/// every container, the rule the kube client applies before it builds an
/// in-cluster config.
pub(crate) fn in_pod() -> bool {
    std::env::var_os("KUBERNETES_SERVICE_HOST").is_some()
        && std::env::var_os("KUBERNETES_SERVICE_PORT").is_some()
}

/// One listed pod, as much of it as the order reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PairPod {
    pub(crate) name: String,
    /// Its `app.kubernetes.io/name`.
    pub(crate) service: Option<String>,
    /// Its [`LEVEL_LABEL`], unparsed.
    pub(crate) level: Option<String>,
    /// Whether it has exited for good (phase `Succeeded` or `Failed`).
    pub(crate) finished: bool,
    /// Whether it is Ready and not terminating. A cluster controller is
    /// Ready once it has passed its own release order and reached the
    /// `Lease` (won it, or been validly denied by a peer): Ready alone
    /// includes a warm standby, which runs nothing.
    pub(crate) ready: bool,
    /// Whether it runs the operation dispatcher now ([`executes`]): its
    /// spec turns the dispatcher on and it runs the reconcilers, as the
    /// `Lease` holder or without an election. Only a controller pod can; an
    /// API pod never does.
    pub(crate) executes: bool,
    /// Whether it runs them as the `Lease` holder ([`Acts::Holding`]), so
    /// only while the holding stands ([`Seen::executors`]).
    pub(crate) by_lease: bool,
}

/// The switch that turns the cluster controller's public-operation
/// dispatcher off (the operator's stop for every queued operation).
pub const DISPATCHER_ENABLED_ENV: &str = "SPACE_PUBLIC_OPERATION_DISPATCHER_ENABLED";

/// The switch that turns the cluster controller's leader election off, so
/// a replica runs the reconcilers without the `Lease`.
pub const LEADER_ELECTION_ENABLED_ENV: &str = "SPACE_CLUSTER_CONTROLLER_LEADER_ELECTION_ENABLED";

/// The `Lease` the cluster controllers contend for; its holder is the one
/// that runs the reconcilers, the dispatcher among them.
pub const CONTROLLER_LEASE: &str = "cluster-controller";

/// The dry-run ConfigMap whose creation the apiserver stamps with its own
/// clock: neither admission policy judges it, and nothing persists it.
pub(crate) const CLOCK_PROBE: &str = "space-release-clock";

/// The Lease's holder and the apiserver time it surely acts until: the
/// second the apiserver stamped on the holder's last renewal (the
/// managed-fields entry that owns `spec.renewTime`) plus what the election
/// guarantees a holder acts past the stamp of the call that last confirmed
/// it, for the Lease's duration ([`acting_past_renewal`]: the renew
/// deadline less the renew interval every confirming call is cut off at).
/// A holder that can't renew stops its reconcilers at its deadline,
/// measured from before the call the stamp records, so past this bound the
/// Lease may name a holder that has stopped dispatching. A Lease with no
/// holder, a duration no election writes, or no renewal stamp names none,
/// and so does one whose holder hasn't confirmed its term
/// ([`holder_confirmed`]: renewed after it acquired): a campaign whose
/// winning write went unanswered keeps contending with no reconciler
/// running, and only the renewal loop, which runs once an acquisition was
/// answered, renews. The stamp is the apiserver's, and so is the clock it
/// is judged against ([`Seen::executors`]), so no clock skew makes a
/// stopped holder look active.
pub(crate) fn holding(
    lease: &k8s_openapi::api::coordination::v1::Lease,
) -> Option<(String, jiff::Timestamp)> {
    let spec = lease.spec.as_ref().filter(|spec| holder_confirmed(spec))?;
    let holder = spec
        .holder_identity
        .as_deref()
        .map(str::trim)
        .filter(|holder| !holder.is_empty())?;
    let acting = acting_past_renewal(std::time::Duration::from_secs(
        u64::try_from(spec.lease_duration_seconds?).ok()?,
    ))?;
    let renewed = lease
        .metadata
        .managed_fields
        .iter()
        .flatten()
        .filter(|entry| {
            entry.fields_v1.as_ref().is_some_and(|fields| {
                fields
                    .0
                    .get("f:spec")
                    .and_then(|spec| spec.get("f:renewTime"))
                    .is_some()
            })
        })
        .filter_map(|entry| entry.time.as_ref().map(|time| time.0))
        .max()?;
    let stops = renewed
        .checked_add(jiff::SignedDuration::try_from(acting).ok()?)
        .ok()?;
    Some((holder.to_owned(), stops))
}

/// The Lease's [`holding`] holder while the apiserver's clock reads at most
/// `now`, short of its stop; none with no clock.
#[cfg(test)]
pub(crate) fn live_holder(
    lease: &k8s_openapi::api::coordination::v1::Lease,
    now: Option<jiff::Timestamp>,
) -> Option<String> {
    let (holder, stops) = holding(lease)?;
    (stops > now?).then_some(holder)
}

/// How both controller switches read `raw` (`None`: unset): `1` or `true`
/// (any case of `true`) turns one on, `0` or `false` turns it off, and
/// anything else keeps the default, on.
fn on_by_default(raw: Option<&str>) -> bool {
    !matches!(raw, Some("0" | "false" | "False" | "FALSE"))
}

/// Whether [`DISPATCHER_ENABLED_ENV`] set to `raw` (`None`: unset) runs
/// the dispatcher. The controller's own config reads its environment
/// through this, and the gate reads a controller pod's spec through it,
/// so the two can't disagree; a malformed value keeps the default, on, so
/// it doesn't leave every create queued.
#[must_use]
pub fn dispatcher_enabled(raw: Option<&str>) -> bool {
    on_by_default(raw)
}

/// Whether [`LEADER_ELECTION_ENABLED_ENV`] set to `raw` runs the election,
/// read as [`dispatcher_enabled`] reads its switch. The controller's config
/// and the gate both read it through this.
#[must_use]
pub fn leader_election_enabled(raw: Option<&str>) -> bool {
    on_by_default(raw)
}

/// The cluster controller's container in its pod (the controller chart's
/// `containers[].name`), whose env the dispatcher reads.
pub(crate) const CONTROLLER_CONTAINER: &str = "cluster-controller";

/// The literal value a pod spec gives `name` in its
/// [`CONTROLLER_CONTAINER`]'s env, as the process will read it: `Some(None)`
/// for unset, `None` for what the spec can't show (no such container, a
/// `valueFrom` or a `$(...)` reference, or no explicit entry beside an
/// `envFrom` source that could set it). The kubelet gives the last of two
/// entries with one name.
fn spec_var<'a>(
    spec: Option<&'a k8s_openapi::api::core::v1::PodSpec>,
    name: &str,
) -> Option<Option<&'a str>> {
    let container = spec?
        .containers
        .iter()
        .find(|container| container.name == CONTROLLER_CONTAINER)?;
    let entry = container
        .env
        .iter()
        .flatten()
        .rev()
        .find(|var| var.name == name);
    match entry {
        Some(var) if var.value_from.is_some() => None,
        Some(var) => {
            let value = var.value.as_deref().unwrap_or("");
            (!value.contains("$(")).then_some(Some(value))
        }
        None => container
            .env_from
            .as_ref()
            .is_none_or(Vec::is_empty)
            .then_some(None),
    }
}

/// Whether a pod spec runs the operation dispatcher, read from its
/// [`CONTROLLER_CONTAINER`]'s env as the process reads its own. What the
/// spec can't show reads as off: the gate counts an executor only on
/// positive evidence.
pub(crate) fn spec_dispatches(spec: Option<&k8s_openapi::api::core::v1::PodSpec>) -> bool {
    spec_var(spec, DISPATCHER_ENABLED_ENV).is_some_and(dispatcher_enabled)
}

/// The longest hostname the kubelet gives a pod.
const HOSTNAME_MAX_LEN: usize = 63;

/// The hostname the kubelet gives a pod named `name` whose spec sets
/// `hostname` (or none): that, or else the pod's name, cut to
/// [`HOSTNAME_MAX_LEN`] with any `-` or `.` the cut leaves at its end
/// trimmed, as the kubelet truncates it. `None` for one that cut leaves
/// empty, which the kubelet refuses to run.
pub(crate) fn kubelet_hostname<'a>(name: &'a str, hostname: Option<&'a str>) -> Option<&'a str> {
    let full = hostname.unwrap_or(name);
    if full.len() <= HOSTNAME_MAX_LEN {
        return Some(full);
    }
    let cut = full.get(..HOSTNAME_MAX_LEN)?.trim_end_matches(['-', '.']);
    (!cut.is_empty()).then_some(cut)
}

/// How a controller pod runs the reconcilers, the dispatcher among them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Acts {
    /// It doesn't dispatch now, or its spec can't show that it does.
    No,
    /// Its spec turns the election off, so it runs them as long as it runs.
    Unelected,
    /// It holds the [`CONTROLLER_LEASE`], so it runs them while that stands.
    Holding,
}

/// How a controller pod (`name`, `spec`) runs the dispatcher now, with
/// `holder` holding the [`CONTROLLER_LEASE`]: its spec turns the dispatcher
/// on, and it runs the reconcilers, either as the holder (the election's
/// identity is its hostname, which the kubelet derives from the spec's
/// `hostname` or else the pod's name ([`kubelet_hostname`]), unless the
/// container's env sets `HOSTNAME`) or because its spec turns the election
/// off. A warm standby runs nothing, and what the spec can't show reads as
/// not running.
pub(crate) fn acts(
    name: &str,
    spec: Option<&k8s_openapi::api::core::v1::PodSpec>,
    holder: Option<&str>,
) -> Acts {
    if !spec_dispatches(spec) {
        return Acts::No;
    }
    match spec_var(spec, LEADER_ELECTION_ENABLED_ENV).map(leader_election_enabled) {
        Some(false) => Acts::Unelected,
        Some(true) => {
            let identity = match spec_var(spec, "HOSTNAME") {
                Some(Some(hostname)) => Some(hostname.trim()),
                Some(None) => {
                    kubelet_hostname(name, spec.and_then(|spec| spec.hostname.as_deref()))
                }
                None => None,
            };
            if identity.is_some_and(|identity| holder == Some(identity)) {
                Acts::Holding
            } else {
                Acts::No
            }
        }
        None => Acts::No,
    }
}

/// Whether a controller pod runs the dispatcher now ([`acts`]).
#[cfg(test)]
pub(crate) fn executes(
    name: &str,
    spec: Option<&k8s_openapi::api::core::v1::PodSpec>,
    holder: Option<&str>,
) -> bool {
    acts(name, spec, holder) != Acts::No
}

impl PairPod {
    /// The release level this pod runs: its label, or [`UNSTAMPED_LEVEL`]
    /// when it has none. A label that isn't a level is an error.
    fn level(&self) -> Result<u32, PodsError> {
        match self.level.as_deref() {
            None => Ok(UNSTAMPED_LEVEL),
            Some(label) => super::parse_level(label).ok_or_else(|| PodsError::UnreadableLevel {
                pod: self.name.clone(),
                label: label.to_owned(),
            }),
        }
    }
}

/// Why the pods proved nothing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PodsError {
    /// The chart didn't set `env`.
    Unconfigured(&'static str),
    /// This replica's pod isn't under its own role's selector.
    OwnPodMissing { pod: String },
    /// This replica's pod is labelled with another release's level.
    OwnLevel { label: Option<String>, level: u32 },
    /// A pod of the pair carries a level label that isn't a level.
    UnreadableLevel { pod: String, label: String },
    /// The apiserver read failed.
    List(String),
}

impl fmt::Display for PodsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unconfigured(env) => {
                write!(f, "{env} is unset, so the pair's pods can't be listed")
            }
            Self::OwnPodMissing { pod } => write!(
                f,
                "this pod ({pod}) isn't under its own selector, so the selectors don't reach the pair"
            ),
            Self::OwnLevel { label, level } => write!(
                f,
                "this pod's {LEVEL_LABEL} is {label:?}, not {level}: its chart isn't this release's"
            ),
            Self::UnreadableLevel { pod, label } => write!(
                f,
                "pod {pod}'s {LEVEL_LABEL} is {label:?}, not a level, so which release it runs is unknown"
            ),
            Self::List(error) => write!(f, "listing the pair's pods failed: {error}"),
        }
    }
}

/// What the pair's pods show a replica.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Seen {
    /// The releases they run, as [`pair_sessions`] reads them.
    pub(crate) running: Vec<Session>,
    /// The level of each Ready cluster-controller pod that runs the
    /// dispatcher with its election off ([`Acts::Unelected`]), the positive
    /// evidence that an executor of that release runs.
    pub(crate) ready_controllers: Vec<u32>,
    /// The level of each Ready cluster-controller pod that runs it as the
    /// `Lease` holder ([`Acts::Holding`]): evidence only while
    /// [`Self::holding`] stands.
    pub(crate) holder_levels: Vec<u32>,
    /// Until when the `Lease` holder surely acts, and the apiserver's clock
    /// read after the `Lease` was.
    pub(crate) holding: Option<Holding>,
}

/// The apiserver time the `Lease` holder surely acts until ([`holding`]),
/// and the apiserver's clock a probe read after the `Lease` was.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Holding {
    pub(crate) stops: jiff::Timestamp,
    pub(crate) clock: Option<super::floor::ServerClock>,
}

impl Seen {
    /// The levels of the Ready controllers that execute, judged when this
    /// is called: a holder's only while the apiserver's clock can't yet read
    /// its stop. Judged after every other read, so the holder acted
    /// throughout them, not only when the `Lease` was read.
    pub(crate) fn executors(&self) -> Vec<u32> {
        let stands = self.holding.is_some_and(|holding| {
            holding
                .clock
                .and_then(|clock| clock.latest())
                .is_some_and(|now| holding.stops > now)
        });
        let mut levels = self.ready_controllers.clone();
        if stands {
            levels.extend(&self.holder_levels);
        }
        levels.sort_unstable();
        levels.dedup();
        levels
    }
}

/// [`pair_sessions`], and the levels of the Ready controller pods that
/// execute: a standby, or a controller with its dispatcher off, runs no
/// operation, so it isn't an executor, Ready or not.
pub(crate) fn pair_seen(
    role: Role,
    own: &str,
    level: u32,
    api: &[PairPod],
    controllers: &[PairPod],
) -> Result<Seen, PodsError> {
    let running = pair_sessions(role, own, level, api, controllers)?;
    let executing = |by_lease: bool| -> Result<Vec<u32>, PodsError> {
        let mut levels = controllers
            .iter()
            .filter(|pod| pod.ready && pod.executes && !pod.finished && pod.by_lease == by_lease)
            .map(PairPod::level)
            .collect::<Result<Vec<_>, _>>()?;
        levels.sort_unstable();
        levels.dedup();
        Ok(levels)
    };
    Ok(Seen {
        running,
        ready_controllers: executing(false)?,
        holder_levels: executing(true)?,
        holding: None,
    })
}

/// The releases the pair's pods run, as [`Session`]s (a controller pod as
/// [`CLUSTER_CONTROLLER`], an API pod as its service name), once this
/// replica (`own`, a `role` at `level`) has found itself among them.
pub(crate) fn pair_sessions(
    role: Role,
    own: &str,
    level: u32,
    api: &[PairPod],
    controllers: &[PairPod],
) -> Result<Vec<Session>, PodsError> {
    let mine = match role {
        Role::Api => api,
        Role::ClusterController => controllers,
    };
    let me = mine
        .iter()
        .find(|pod| pod.name == own)
        .ok_or_else(|| PodsError::OwnPodMissing {
            pod: own.to_owned(),
        })?;
    if me.level().ok() != Some(level) {
        return Err(PodsError::OwnLevel {
            label: me.level.clone(),
            level,
        });
    }
    let api = api.iter().filter(|pod| !pod.finished).map(|pod| {
        Ok(Session {
            service: pod.service.clone().unwrap_or_else(|| pod.name.clone()),
            level: pod.level()?,
        })
    });
    let controllers = controllers.iter().filter(|pod| !pod.finished).map(|pod| {
        Ok(Session {
            service: CLUSTER_CONTROLLER.to_owned(),
            level: pod.level()?,
        })
    });
    let mut sessions = api.chain(controllers).collect::<Result<Vec<_>, _>>()?;
    sessions.sort_by(|a, b| (a.level, &a.service).cmp(&(b.level, &b.service)));
    sessions.dedup();
    Ok(sessions)
}

/// The pair's pods, read from the apiserver.
pub(crate) struct PairPods {
    pods: kube::Api<k8s_openapi::api::core::v1::Pod>,
    leases: kube::Api<k8s_openapi::api::coordination::v1::Lease>,
    /// Where the [`CLOCK_PROBE`] is asked.
    clocks: kube::Api<k8s_openapi::api::core::v1::ConfigMap>,
    /// The release floor, on the same client.
    pub(crate) floor: super::floor::FloorStore,
    api_selector: String,
    controller_selector: String,
    own: String,
}

fn required(env: &'static str) -> Result<String, PodsError> {
    std::env::var(env)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .ok_or(PodsError::Unconfigured(env))
}

impl PairPods {
    /// The chart's selectors and this pod's name, and a client for this
    /// pod's namespace.
    pub(crate) async fn from_env() -> Result<Self, PodsError> {
        let api_selector = required(API_PODS_ENV)?;
        let controller_selector = required(CONTROLLER_PODS_ENV)?;
        let own = required(POD_NAME_ENV)?;
        let config = match tokio::time::timeout(CALL_BUDGET, kube::Config::infer()).await {
            Ok(Ok(config)) => config,
            Ok(Err(error)) => return Err(PodsError::List(error.to_string())),
            Err(_) => {
                return Err(PodsError::List(format!(
                    "no configuration within {}s",
                    CALL_BUDGET.as_secs()
                )));
            }
        };
        let client = kube::Client::try_from(config.clone())
            .map_err(|error| PodsError::List(error.to_string()))?;
        let pods = kube::Api::default_namespaced(client.clone());
        Ok(Self {
            pods,
            leases: kube::Api::default_namespaced(client.clone()),
            clocks: kube::Api::default_namespaced(client.clone()),
            floor: super::floor::FloorStore::new(client, config, own.clone()),
            api_selector,
            controller_selector,
            own,
        })
    }

    /// What the pair's pods show now, seen from a `role` replica at
    /// `level`; which controller executes only when it judges `executors`
    /// (otherwise no pod counts as executing, and the `Lease` isn't read).
    pub(crate) async fn seen(
        &self,
        role: Role,
        level: u32,
        executors: bool,
    ) -> Result<Seen, PodsError> {
        let lease = if executors {
            self.holding().await?
        } else {
            None
        };
        let api = self.list(&self.api_selector, None).await?;
        let controllers = self
            .list(
                &self.controller_selector,
                Some(lease.as_ref().map(|(holder, _)| holder.as_str())),
            )
            .await?;
        let mut seen = pair_seen(role, &self.own, level, &api, &controllers)?;
        seen.holding = lease.map(|(_, holding)| holding);
        Ok(seen)
    }

    /// The controller Lease's [`holding`], with the apiserver's clock a
    /// dry-run [`CLOCK_PROBE`] made after the Lease was read stamps, which
    /// [`Seen::executors`] judges it against.
    async fn holding(&self) -> Result<Option<(String, Holding)>, PodsError> {
        let Some(lease) = bounded(self.leases.get_opt(CONTROLLER_LEASE)).await? else {
            return Ok(None);
        };
        let params = kube::api::PostParams {
            dry_run: true,
            ..kube::api::PostParams::default()
        };
        let probe = k8s_openapi::api::core::v1::ConfigMap {
            metadata: kube::api::ObjectMeta {
                name: Some(CLOCK_PROBE.to_owned()),
                ..kube::api::ObjectMeta::default()
            },
            ..k8s_openapi::api::core::v1::ConfigMap::default()
        };
        let (_, clock) = super::floor::stamped(
            bounded(self.clocks.create(&params, &probe)),
            |answer: &k8s_openapi::api::core::v1::ConfigMap| {
                answer.metadata.creation_timestamp.as_ref().map(|at| at.0)
            },
        )
        .await?;
        Ok(holding(&lease).map(|(holder, stops)| (holder, Holding { stops, clock })))
    }

    /// The pods `selector` names; `holder` is the controller `Lease`'s
    /// holder when they are controllers (`None` for API pods).
    async fn list(
        &self,
        selector: &str,
        holder: Option<Option<&str>>,
    ) -> Result<Vec<PairPod>, PodsError> {
        let listed = bounded(
            self.pods
                .list(&kube::api::ListParams::default().labels(selector)),
        )
        .await?;
        Ok(listed
            .items
            .into_iter()
            .map(|pod| {
                let terminating = pod.metadata.deletion_timestamp.is_some();
                let labels = pod.metadata.labels.unwrap_or_default();
                let name = pod.metadata.name.unwrap_or_default();
                let acts = holder.map_or(Acts::No, |holder| acts(&name, pod.spec.as_ref(), holder));
                let status = pod.status.unwrap_or_default();
                let ready = status
                    .conditions
                    .iter()
                    .flatten()
                    .any(|condition| condition.type_ == "Ready" && condition.status == "True");
                PairPod {
                    name,
                    service: labels.get(NAME_LABEL).cloned(),
                    level: labels.get(LEVEL_LABEL).cloned(),
                    finished: status
                        .phase
                        .is_some_and(|phase| phase == "Succeeded" || phase == "Failed"),
                    ready: ready && !terminating,
                    executes: acts != Acts::No,
                    by_lease: acts == Acts::Holding,
                }
            })
            .collect())
    }
}

#[cfg(test)]
mod tests;
