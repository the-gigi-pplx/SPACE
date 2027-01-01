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
use pplx_space_postgres_pool::release::{CLUSTER_CONTROLLER, UNSTAMPED_LEVEL, parse_level};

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
    /// `Lease` (won it, or been validly denied by a peer), so a Ready one
    /// is one that dispatches or stands by for a leader that does, if its
    /// dispatcher is on.
    pub(crate) ready: bool,
    /// Whether its pod spec runs the operation dispatcher
    /// ([`spec_dispatches`]). Only a controller pod can; an API pod never
    /// does.
    pub(crate) dispatches: bool,
}

/// The switch that turns the cluster controller's public-operation
/// dispatcher off (the operator's stop for every queued operation).
pub const DISPATCHER_ENABLED_ENV: &str = "SPACE_PUBLIC_OPERATION_DISPATCHER_ENABLED";

/// Whether [`DISPATCHER_ENABLED_ENV`] set to `raw` (`None`: unset) runs
/// the dispatcher. The controller's own config reads its environment
/// through this, and the gate reads a controller pod's spec through it,
/// so the two can't disagree: `1`, `true`, `True` or `TRUE` turns it on,
/// `0`, `false`, `False` or `FALSE` turns it off, and anything else keeps the default,
/// on, so a malformed value doesn't leave every create queued.
#[must_use]
pub fn dispatcher_enabled(raw: Option<&str>) -> bool {
    match raw {
        Some("1" | "true" | "True" | "TRUE") => true,
        Some("0" | "false" | "False" | "FALSE") => false,
        _ => true,
    }
}

/// The cluster controller's container in its pod (the controller chart's
/// `containers[].name`), whose env the dispatcher reads.
pub(crate) const CONTROLLER_CONTAINER: &str = "cluster-controller";

/// Whether a pod spec runs the operation dispatcher, read from its
/// [`CONTROLLER_CONTAINER`]'s env as the process reads its own. What the
/// spec can't show (a `valueFrom` or a `$(...)` reference, or no explicit
/// entry beside an `envFrom` source that could set it) reads as off: the
/// gate counts an executor only on positive evidence. The kubelet gives the
/// last of two entries with one name.
pub(crate) fn spec_dispatches(spec: Option<&k8s_openapi::api::core::v1::PodSpec>) -> bool {
    let Some(container) = spec.and_then(|spec| {
        spec.containers
            .iter()
            .find(|container| container.name == CONTROLLER_CONTAINER)
    }) else {
        return false;
    };
    let entry = container
        .env
        .iter()
        .flatten()
        .rev()
        .find(|var| var.name == DISPATCHER_ENABLED_ENV);
    match entry {
        Some(var) if var.value_from.is_some() => false,
        Some(var) => {
            let value = var.value.as_deref().unwrap_or("");
            !value.contains("$(") && dispatcher_enabled(Some(value))
        }
        None => container.env_from.as_ref().is_none_or(Vec::is_empty) && dispatcher_enabled(None),
    }
}

impl PairPod {
    /// The release level this pod runs: its label, or [`UNSTAMPED_LEVEL`]
    /// when it has none. A label that isn't a level is an error.
    fn level(&self) -> Result<u32, PodsError> {
        match self.level.as_deref() {
            None => Ok(UNSTAMPED_LEVEL),
            Some(label) => parse_level(label).ok_or_else(|| PodsError::UnreadableLevel {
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
    /// The level of each Ready cluster-controller pod, the positive evidence
    /// that an executor of that release runs, while every controller pod
    /// runs its dispatcher; none while any doesn't.
    pub(crate) ready_controllers: Vec<u32>,
}

/// [`pair_sessions`], and the levels of the Ready controller pods, provided
/// every controller pod dispatches. A controller with its dispatcher off
/// runs no operation, and the pods don't show which controller leads: a
/// Ready one may be a standby while one with its dispatcher off holds the
/// `Lease`. So while any controller pod doesn't dispatch, none is evidence
/// of an executor.
pub(crate) fn pair_seen(
    role: Role,
    own: &str,
    level: u32,
    api: &[PairPod],
    controllers: &[PairPod],
) -> Result<Seen, PodsError> {
    let running = pair_sessions(role, own, level, api, controllers)?;
    let live = || controllers.iter().filter(|pod| !pod.finished);
    let mut ready_controllers = if live().all(|pod| pod.dispatches) {
        live()
            .filter(|pod| pod.ready)
            .map(PairPod::level)
            .collect::<Result<Vec<_>, _>>()?
    } else {
        Vec::new()
    };
    ready_controllers.sort_unstable();
    ready_controllers.dedup();
    Ok(Seen {
        running,
        ready_controllers,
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
        let client = bounded(kube::Client::try_default()).await?;
        let pods = kube::Api::default_namespaced(client);
        Ok(Self {
            pods,
            api_selector,
            controller_selector,
            own,
        })
    }

    /// What the pair's pods show now, seen from a `role` replica at
    /// `level`.
    pub(crate) async fn seen(&self, role: Role, level: u32) -> Result<Seen, PodsError> {
        let api = self.list(&self.api_selector).await?;
        let controllers = self.list(&self.controller_selector).await?;
        pair_seen(role, &self.own, level, &api, &controllers)
    }

    async fn list(&self, selector: &str) -> Result<Vec<PairPod>, PodsError> {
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
                let dispatches = spec_dispatches(pod.spec.as_ref());
                let status = pod.status.unwrap_or_default();
                let ready = status
                    .conditions
                    .iter()
                    .flatten()
                    .any(|condition| condition.type_ == "Ready" && condition.status == "True");
                PairPod {
                    name: pod.metadata.name.unwrap_or_default(),
                    service: labels.get(NAME_LABEL).cloned(),
                    level: labels.get(LEVEL_LABEL).cloned(),
                    finished: status
                        .phase
                        .is_some_and(|phase| phase == "Succeeded" || phase == "Failed"),
                    ready: ready && !terminating,
                    dispatches,
                }
            })
            .collect())
    }
}

#[cfg(test)]
mod tests;
