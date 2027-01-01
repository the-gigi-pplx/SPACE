//! The release pair's rollback floor: the oldest release the pair may run
//! again, recorded in the namespace so that it outlives the release that
//! set it.
//!
//! A release that writes rows an older release misreads records, before
//! any of its replicas goes ready, the oldest release that reads them:
//! N+1 records N (reader level 2), since a release before N claims work
//! marked for a newer executor (it has no `requires_level` claim filter)
//! and fails on the `ecw` rows it can't parse. (A superseded suspend's
//! redelivery isn't one of them: every release, the base included, refuses
//! an open under a superseded suspend's key.) The record is a ConfigMap
//! ([`CONFIG_MAP`], key [`LEVEL_KEY`]) that no chart renders, so no Helm
//! rollback removes it. Two readers enforce it:
//!
//! - The apiserver. The api chart's `release-floor` admission policy
//!   refuses any pair pod, and any pair Deployment whose pod template,
//!   below the floor. That covers a rollback to a release that predates the
//!   gate and so can't check the floor itself, however it comes about (a
//!   Deployment rolled back, or an old ReplicaSet scaled up): every replica
//!   runs in a pod its creation admitted.
//! - Every gated replica. A replica whose own level is below the floor
//!   holds ([`super::Hold::BelowFloor`]).
//!
//! Each apiserver reads the floor through its own cache, so a recorded
//! floor isn't yet an enforced one. A raise returns only once every
//! apiserver refuses a dry-run [`PROBE`] ConfigMap one level below it, with
//! the floor policy's own [`denial`] at that floor: the raise reads the
//! apiservers from their `default/kubernetes` EndpointSlice and asks each
//! at its address, so no admission path is left unasked. From then on
//! every apiserver refuses every below-floor pod, and until then the
//! replica holds. A cluster without the policy never refuses the probe, so
//! a release that needs the floor never goes ready there.
//!
//! What needs no floor is held apart from it: the api chart's
//! `release-membership` policy, which reads no floor, refuses any update
//! that moves a pod or a Deployment into or out of the pair, and any pair
//! pod or template whose level label its service container's flag doesn't
//! match, from the moment it is installed. A floor recorded later so covers
//! every pod that was a pair pod when it was created, at the level its
//! binary runs. The same raise asks every apiserver
//! to refuse a dry-run [`MEMBERSHIP_PROBE`] with [`MEMBERSHIP_DENIAL`], and
//! holds until each does.
//!
//! A pod creation an apiserver admitted just before it enforced the floor
//! may still be on its way to storage, so the pod list a replica confirms
//! its order with must come after every such creation is stored. An
//! apiserver ends every non-watch request within its request deadline, so
//! a replica waits a fence past the moment the floor was first enforced
//! ([`fence_left`]). The first replica to see the floor enforced at its
//! level records that moment on the apiserver's clock ([`ENFORCED_SINCE`]),
//! and a later replica waits only what is left of the fence; a raise to a
//! higher level drops the record, so the next enforcement starts it again.
//!
//! The floor comes down only once nothing needs it. Release N's cluster
//! controller deletes it when no pair pod above N runs, no work marked for
//! any executor newer than the oldest release (the one the delete lets run
//! again) is queued or running, and no row that release can't parse
//! remains: the state in which rolling back past N is safe. The delete is conditional on the version it read, and every raise
//! writes a new version, so a replica that raises the floor in between
//! makes the delete fail, and the controller reads again.

use std::collections::BTreeMap;
use std::time::Duration;

use k8s_openapi::api::core::v1::ConfigMap;
use k8s_openapi::api::discovery::v1::EndpointSlice;
use kube::api::{DeleteParams, ObjectMeta, Patch, PatchParams, PostParams, Preconditions};

/// The ConfigMap that records the floor, in the pair's namespace.
pub(crate) const CONFIG_MAP: &str = "space-release-floor";

/// The key that holds the floor: a reader level.
pub(crate) const LEVEL_KEY: &str = "level";

/// The ConfigMap whose creation, at a `level` below the floor, the floor's
/// admission policy refuses: created only as a dry run, to learn that the
/// policy enforces the floor.
pub(crate) const PROBE: &str = "space-release-floor-probe";

/// The ConfigMap whose creation the pair's membership policy always
/// refuses, with [`MEMBERSHIP_DENIAL`]: created only as a dry run, to learn
/// that the policy is in force.
pub(crate) const MEMBERSHIP_PROBE: &str = "space-release-membership-probe";

/// The membership policy's refusal of its [`MEMBERSHIP_PROBE`].
pub(crate) const MEMBERSHIP_DENIAL: &str = "the release pair's membership policy refuses its probe";

/// The EndpointSlice each apiserver keeps its own address in:
/// `default/kubernetes`, the slice of the `kubernetes` Service.
pub(crate) const APISERVER_SLICE_NAMESPACE: &str = "default";
pub(crate) const APISERVER_SLICE: &str = "kubernetes";

/// The name every apiserver's serving certificate carries, for a call made
/// to its address.
const APISERVER_TLS_NAME: &str = "kubernetes.default.svc";

/// Which replica last raised the floor, and when.
const RAISED_BY: &str = "space.pplx.net/release-floor-raised-by";
const RAISED_AT: &str = "space.pplx.net/release-floor-raised-at";

/// When every apiserver enforced the recorded level, no earlier than the
/// replica that saw it first could prove, on the apiserver's clock.
pub(crate) const ENFORCED_SINCE: &str = "space.pplx.net/release-floor-enforced-since";

/// How long one apiserver call may take before it fails: the kube client
/// sets no read timeout.
const CALL_BUDGET: Duration = Duration::from_secs(10);

/// The floor as read, with the version a conditional write names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Recorded {
    pub(crate) level: u32,
    pub(crate) version: String,
    /// When every apiserver has enforced `level` since ([`ENFORCED_SINCE`]),
    /// if a replica recorded it.
    pub(crate) enforced_since: Option<jiff::Timestamp>,
}

/// Why the floor couldn't be read or written.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum FloorError {
    #[error("reading the release floor ({CONFIG_MAP}) failed: {0}")]
    Read(String),
    /// A recorded floor that isn't a level could be any floor.
    #[error("the release floor's {LEVEL_KEY} is {0:?}, not a level")]
    Unreadable(Option<String>),
    #[error("recording the release floor ({CONFIG_MAP}) failed: {0}")]
    Write(String),
    /// An apiserver accepted a below-floor probe, or refused it other than
    /// with the floor's [`denial`]: the floor policy isn't enforcing the
    /// floor there (not yet observed, or not installed).
    #[error(
        "the release floor ({CONFIG_MAP}) is recorded at {0} but the apiserver at {1} doesn't \
         refuse a {PROBE} below it as the release-floor admission policy does: the policy isn't \
         enforcing it there yet, or isn't installed ({2})"
    )]
    Unenforced(u32, String, String),
    /// An apiserver accepted the membership probe, or refused it other
    /// than with [`MEMBERSHIP_DENIAL`]: a pod there could leave the pair
    /// unrefused.
    #[error(
        "the apiserver at {0} doesn't refuse a {MEMBERSHIP_PROBE} as the release-membership \
         admission policy does: the policy isn't in force there yet, or isn't installed ({1})"
    )]
    MembershipUnenforced(String, String),
    #[error("probing the release floor's admission ({PROBE}) failed: {0}")]
    Probe(String),
}

/// The floor a replica at `level` is below, if any.
pub(crate) fn below(recorded: Option<&Recorded>, level: u32) -> Option<u32> {
    recorded
        .map(|recorded| recorded.level)
        .filter(|floor| level < *floor)
}

/// What the floor becomes when a replica raises it to `level`: it never
/// comes down by a raise.
pub(crate) fn raised(recorded: Option<&Recorded>, level: u32) -> u32 {
    recorded.map_or(level, |recorded| recorded.level.max(level))
}

/// How much of `fence` is left at `now` for a floor every apiserver has
/// enforced `since` (all on the apiserver's clock): the whole fence when
/// that moment isn't known, nothing once it has passed.
pub(crate) fn fence_left(
    since: Option<jiff::Timestamp>,
    now: Option<jiff::Timestamp>,
    fence: Duration,
) -> Duration {
    let (Some(since), Some(now)) = (since, now) else {
        return fence;
    };
    let passed = Duration::try_from(now.duration_since(since)).unwrap_or(Duration::ZERO);
    fence.saturating_sub(passed)
}

/// The second the apiserver last wrote `configmap` in: the latest time
/// among its managed fields, which the apiserver stamps, truncated to the
/// second, on each write.
fn written_at(configmap: &ConfigMap) -> Option<jiff::Timestamp> {
    configmap
        .metadata
        .managed_fields
        .iter()
        .flatten()
        .filter_map(|entry| entry.time.as_ref().map(|time| time.0))
        .max()
}

/// The apiserver's clock as one call read it: the second the apiserver
/// stamped on its answer, and the local instants just before the call was
/// sent and just after its answer arrived. The apiserver stamped it between
/// the two, so [`Self::earliest`] and [`Self::latest`] bound its clock now
/// however long the call or its answer took. Only [`stamped`] builds one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ServerClock {
    second: jiff::Timestamp,
    sent: tokio::time::Instant,
    answered: tokio::time::Instant,
}

impl ServerClock {
    /// No later than the apiserver's clock now: the stamped second plus
    /// what passed since the answer arrived.
    pub(crate) fn earliest(&self) -> Option<jiff::Timestamp> {
        let passed = jiff::SignedDuration::try_from(self.answered.elapsed()).ok()?;
        self.second.checked_add(passed).ok()
    }

    /// No earlier than the apiserver's clock now: the end of the stamped
    /// second plus what passed since the call was sent.
    pub(crate) fn latest(&self) -> Option<jiff::Timestamp> {
        let passed = jiff::SignedDuration::try_from(self.sent.elapsed()).ok()?;
        self.second
            .checked_add(jiff::SignedDuration::from_secs(1))
            .ok()?
            .checked_add(passed)
            .ok()
    }
}

/// Make `call` (a future, which sends nothing until it is awaited) and read
/// the apiserver's clock from its answer with `stamp`. It is the only way
/// to build a [`ServerClock`], so no clock can start after its call went
/// out or stop before its answer came back.
pub(crate) async fn stamped<T, E>(
    call: impl std::future::Future<Output = Result<T, E>>,
    stamp: impl FnOnce(&T) -> Option<jiff::Timestamp>,
) -> Result<(T, Option<ServerClock>), E> {
    let sent = tokio::time::Instant::now();
    let answer = call.await?;
    let answered = tokio::time::Instant::now();
    let clock = stamp(&answer).map(|second| ServerClock {
        second,
        sent,
        answered,
    });
    Ok((answer, clock))
}

/// What a newer release left behind that keeps the floor up.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Left {
    /// Work marked for a newer executor, queued or running.
    pub newer_work: bool,
    /// Rows, in any state, the oldest release misreads: once the floor is
    /// down any release may run, and one that can't parse a retained row
    /// fails whenever an admin read reaches it.
    pub unreadable_rows: bool,
}

/// Whether a replica at `own` may take the floor down, given the levels of
/// every pair pod running and what a newer release left: only a floor at or
/// below its own level, with nothing newer running, nothing left that only
/// a newer release may run and no row a release below the floor misreads.
pub(crate) fn clears(
    recorded: Option<&Recorded>,
    own: u32,
    running: impl IntoIterator<Item = u32>,
    left: Left,
) -> bool {
    recorded.is_some_and(|recorded| recorded.level <= own)
        && left == Left::default()
        && running.into_iter().all(|level| level <= own)
}

async fn bounded<T>(
    call: impl std::future::Future<Output = Result<T, kube::Error>>,
) -> Result<T, String> {
    match tokio::time::timeout(CALL_BUDGET, call).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => Err(error.to_string()),
        Err(_) => Err(format!("no answer within {}s", CALL_BUDGET.as_secs())),
    }
}

/// The denial the floor's admission policy gives a `kind` at reader
/// `level` below a recorded floor of `floor`: the chart's
/// `messageExpression` renders the same text (contract `floor_denial`).
pub(crate) fn denial(floor: &str, kind: &str, level: u32) -> String {
    format!(
        "the release floor (ConfigMap {CONFIG_MAP}) is {floor}: this {kind} runs reader level {level}"
    )
}

/// Whether an apiserver's refusal of the [`probe`] for `floor` is the floor
/// policy's, judging it against a recorded floor of at least `floor`: a
/// `403` carrying that policy's [`denial`] of the probe. Any other refusal
/// (RBAC, another admission policy, a floor policy that read a lower
/// floor) says nothing about this floor.
pub(crate) fn refused_by_floor(code: u16, message: &str, floor: u32) -> bool {
    let (prefix, rest) = denial("\0", "ConfigMap", floor.saturating_sub(1))
        .split_once('\0')
        .map(|(prefix, rest)| (prefix.to_owned(), rest.to_owned()))
        .unwrap_or_default();
    code == 403
        && message.split(prefix.as_str()).skip(1).any(|after| {
            let tail = after.trim_start_matches(|c: char| c.is_ascii_digit());
            after
                .strip_suffix(tail)
                .and_then(|digits| digits.parse::<u32>().ok())
                .is_some_and(|seen| seen >= floor)
                && tail.starts_with(rest.as_str())
        })
}

/// Every apiserver's URL in `slice`: each endpoint's addresses on the
/// slice's `https` port (its only port, if it names none). An endpoint is
/// asked whatever its conditions say: an apiserver shutting down may still
/// admit, and the apiservers drop one whose lease expired.
pub(crate) fn apiservers(slice: &EndpointSlice) -> Result<Vec<String>, String> {
    let ports = slice.ports.as_deref().unwrap_or_default();
    let port = ports
        .iter()
        .find(|port| port.name.as_deref() == Some("https"))
        .or(if ports.len() == 1 {
            ports.first()
        } else {
            None
        })
        .and_then(|port| port.port)
        .ok_or_else(|| format!("the apiserver slice names no https port: {ports:?}"))?;
    let urls: Vec<String> = slice
        .endpoints
        .iter()
        .flat_map(|endpoint| &endpoint.addresses)
        .map(|address| {
            if address.contains(':') {
                format!("https://[{address}]:{port}")
            } else {
                format!("https://{address}:{port}")
            }
        })
        .collect();
    if urls.is_empty() {
        return Err("the apiserver slice lists no apiserver".to_owned());
    }
    Ok(urls)
}

/// The probe that tests `floor`: a ConfigMap one level below it, which
/// admission refuses only while it enforces a floor at least `floor`.
pub(crate) fn probe(floor: u32) -> ConfigMap {
    ConfigMap {
        metadata: ObjectMeta {
            name: Some(PROBE.to_owned()),
            ..ObjectMeta::default()
        },
        data: Some(BTreeMap::from([(
            LEVEL_KEY.to_owned(),
            floor.saturating_sub(1).to_string(),
        )])),
        ..ConfigMap::default()
    }
}

/// The probe that tests the membership policy: a ConfigMap it always
/// refuses.
pub(crate) fn membership_probe() -> ConfigMap {
    ConfigMap {
        metadata: ObjectMeta {
            name: Some(MEMBERSHIP_PROBE.to_owned()),
            ..ObjectMeta::default()
        },
        ..ConfigMap::default()
    }
}

/// Whether an apiserver's refusal of the [`membership_probe`] is the
/// membership policy's: a `403` carrying [`MEMBERSHIP_DENIAL`].
pub(crate) fn refused_by_membership(code: u16, message: &str) -> bool {
    code == 403 && message.contains(MEMBERSHIP_DENIAL)
}

/// What an apiserver refused a probe with, as a reason the policy isn't
/// enforcing.
fn answered(refusal: Option<(u16, String)>) -> String {
    refusal.map_or_else(
        || "admitted".to_owned(),
        |(code, message)| format!("{code}: {message}"),
    )
}

fn is_status(error: &kube::Error, code: u16) -> bool {
    matches!(error, kube::Error::Api(status) if status.code == code)
}

fn recorded(configmap: ConfigMap) -> Result<Recorded, FloorError> {
    let level = configmap
        .data
        .as_ref()
        .and_then(|data| data.get(LEVEL_KEY))
        .cloned();
    let parsed = level
        .as_deref()
        .and_then(|level| level.trim().parse().ok())
        .ok_or(FloorError::Unreadable(level))?;
    let enforced_since = configmap
        .metadata
        .annotations
        .as_ref()
        .and_then(|annotations| annotations.get(ENFORCED_SINCE))
        .and_then(|since| since.parse().ok());
    Ok(Recorded {
        level: parsed,
        version: configmap.metadata.resource_version.unwrap_or_default(),
        enforced_since,
    })
}

/// The floor's ConfigMap in this pod's namespace.
pub(crate) struct FloorStore {
    maps: kube::Api<ConfigMap>,
    /// The apiservers' own slice ([`APISERVER_SLICE`]).
    slices: kube::Api<EndpointSlice>,
    /// The client's configuration, pointed at each apiserver in turn for
    /// the probe.
    config: kube::Config,
    /// This replica's pod, named on every raise.
    own: String,
}

impl FloorStore {
    pub(crate) fn new(client: kube::Client, config: kube::Config, own: String) -> Self {
        Self {
            maps: kube::Api::default_namespaced(client.clone()),
            slices: kube::Api::namespaced(client, APISERVER_SLICE_NAMESPACE),
            config,
            own,
        }
    }

    /// The floor recorded now, if any.
    pub(crate) async fn read(&self) -> Result<Option<Recorded>, FloorError> {
        bounded(self.maps.get_opt(CONFIG_MAP))
            .await
            .map_err(FloorError::Read)?
            .map(recorded)
            .transpose()
    }

    /// Raise the floor to `level`, or keep a higher one, once every
    /// apiserver enforces it ([`Self::enforced`]), and return how much of
    /// `fence` is left to wait before the confirming read ([`fence_left`]).
    /// Every raise writes, so it changes the version a pending conditional
    /// delete names. A write that races another fails, and the replica
    /// reads again.
    pub(crate) async fn raise(&self, level: u32, fence: Duration) -> Result<Duration, FloorError> {
        let current = self.read().await?;
        let floor = raised(current.as_ref(), level);
        // The moment the floor was enforced carries over only while its
        // level stands; a merge patch drops it with a null.
        let since = current
            .as_ref()
            .filter(|current| current.level == floor)
            .and_then(|current| current.enforced_since);
        let at = time::OffsetDateTime::now_utc()
            .format(&time::format_description::well_known::Rfc3339)
            .map_err(|error| FloorError::Write(error.to_string()))?;
        let mut annotations = BTreeMap::from([
            (RAISED_BY.to_owned(), self.own.clone()),
            (RAISED_AT.to_owned(), at),
        ]);
        if let Some(since) = since {
            annotations.insert(ENFORCED_SINCE.to_owned(), since.to_string());
        }
        let metadata = ObjectMeta {
            name: Some(CONFIG_MAP.to_owned()),
            resource_version: current.as_ref().map(|current| current.version.clone()),
            annotations: Some(annotations),
            ..ObjectMeta::default()
        };
        let data = BTreeMap::from([(LEVEL_KEY.to_owned(), floor.to_string())]);
        let written = match current {
            // A merge patch carrying a resourceVersion is refused (409)
            // unless it is current.
            Some(_) => {
                let patch = serde_json::json!({
                    "metadata": {
                        "resourceVersion": metadata.resource_version,
                        "annotations": {
                            RAISED_BY: self.own,
                            RAISED_AT: metadata.annotations.as_ref().and_then(|annotations| annotations.get(RAISED_AT)),
                            ENFORCED_SINCE: since.map(|since| since.to_string()),
                        },
                    },
                    "data": data,
                });
                stamped(
                    bounded(self.maps.patch(
                        CONFIG_MAP,
                        &PatchParams::default(),
                        &Patch::Merge(&patch),
                    )),
                    written_at,
                )
                .await
            }
            None => {
                let configmap = ConfigMap {
                    metadata,
                    data: Some(data),
                    ..ConfigMap::default()
                };
                stamped(
                    bounded(self.maps.create(&PostParams::default(), &configmap)),
                    written_at,
                )
                .await
            }
        };
        let (written, clock) = written.map_err(FloorError::Write)?;
        tracing::info!(floor, pod = self.own, "release floor recorded");
        self.enforced(floor).await?;
        tracing::info!(floor, pod = self.own, "release floor enforced");
        if since.is_some() {
            return Ok(fence_left(
                since,
                clock.and_then(|clock| clock.earliest()),
                fence,
            ));
        }
        // The first to see this level enforced: record when, as the latest
        // the apiserver's clock can read now (from before its write was
        // sent), conditional on the version just written. If another write
        // won the race, nothing is recorded and this replica waits the
        // fence.
        if let Some(enforced) = clock.and_then(|clock| clock.latest()) {
            let patch = serde_json::json!({ "metadata": {
                "resourceVersion": written.metadata.resource_version,
                "annotations": { ENFORCED_SINCE: enforced.to_string() },
            }});
            let noted = bounded(self.maps.patch(
                CONFIG_MAP,
                &PatchParams::default(),
                &Patch::Merge(&patch),
            ))
            .await;
            if let Err(error) = noted {
                tracing::info!(floor, %error, "release floor's enforcement not recorded; waiting the whole fence");
            }
        }
        Ok(fence)
    }

    /// Whether every apiserver refuses a pod below `floor`, and a pod
    /// leaving the pair, now: each, asked at its own address, must refuse a
    /// dry-run [`probe`] one level below it, which nothing persists, with
    /// the floor policy's [`denial`], and a dry-run [`membership_probe`]
    /// with [`MEMBERSHIP_DENIAL`].
    async fn enforced(&self, floor: u32) -> Result<(), FloorError> {
        let slice = bounded(self.slices.get(APISERVER_SLICE))
            .await
            .map_err(|error| FloorError::Probe(format!("reading the apiservers: {error}")))?;
        for url in apiservers(&slice).map_err(FloorError::Probe)? {
            let mut config = self.config.clone();
            config.cluster_url = url
                .parse()
                .map_err(|error| FloorError::Probe(format!("{url}: {error}")))?;
            config.tls_server_name = Some(APISERVER_TLS_NAME.to_owned());
            let client = kube::Client::try_from(config)
                .map_err(|error| FloorError::Probe(format!("{url}: {error}")))?;
            let maps = kube::Api::<ConfigMap>::default_namespaced(client);
            match ask(&maps, &url, &probe(floor)).await? {
                Some((code, message)) if refused_by_floor(code, &message, floor) => {}
                refusal => return Err(FloorError::Unenforced(floor, url, answered(refusal))),
            }
            match ask(&maps, &url, &membership_probe()).await? {
                Some((code, message)) if refused_by_membership(code, &message) => {}
                refusal => return Err(FloorError::MembershipUnenforced(url, answered(refusal))),
            }
        }
        Ok(())
    }

    /// Take the floor down if it is still at `version`. Returns whether it
    /// is gone; `false` means a replica raised it since it was read.
    pub(crate) async fn clear(&self, version: &str) -> Result<bool, FloorError> {
        let params = DeleteParams {
            preconditions: Some(Preconditions {
                resource_version: Some(version.to_owned()),
                uid: None,
            }),
            ..DeleteParams::default()
        };
        match tokio::time::timeout(CALL_BUDGET, self.maps.delete(CONFIG_MAP, &params)).await {
            Ok(Ok(_)) => {
                tracing::info!(pod = self.own, "release floor taken down");
                Ok(true)
            }
            Ok(Err(error)) if is_status(&error, 404) => Ok(true),
            Ok(Err(error)) if is_status(&error, 409) => Ok(false),
            Ok(Err(error)) => Err(FloorError::Write(error.to_string())),
            Err(_) => Err(FloorError::Write(format!(
                "no answer within {}s",
                CALL_BUDGET.as_secs()
            ))),
        }
    }
}

/// Ask an apiserver to create `probe` as a dry run, which nothing
/// persists: `None` if it admitted it, else the status it refused it with.
async fn ask(
    maps: &kube::Api<ConfigMap>,
    url: &str,
    probe: &ConfigMap,
) -> Result<Option<(u16, String)>, FloorError> {
    let params = PostParams {
        dry_run: true,
        ..PostParams::default()
    };
    match tokio::time::timeout(CALL_BUDGET, maps.create(&params, probe)).await {
        Ok(Ok(_)) => Ok(None),
        Ok(Err(kube::Error::Api(status))) => Ok(Some((status.code, status.message))),
        Ok(Err(error)) => Err(FloorError::Probe(format!("{url}: {error}"))),
        Err(_) => Err(FloorError::Probe(format!(
            "{url}: no answer within {}s",
            CALL_BUDGET.as_secs()
        ))),
    }
}

#[cfg(test)]
mod tests;
