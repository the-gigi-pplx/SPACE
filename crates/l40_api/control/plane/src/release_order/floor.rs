//! The release pair's rollback floor: the oldest release the pair may run
//! again, recorded in the namespace so that it outlives the release that
//! set it.
//!
//! A release that writes rows an older release misreads records, before
//! any of its replicas goes ready, the oldest release that reads them:
//! N+1 records N (reader level 2), since a release before N redelivers a
//! suspend that an N+1 wake superseded. The record is a ConfigMap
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
//! The apiserver reads the floor through a cache, so a recorded floor isn't
//! yet an enforced one. A raise returns only once admission refuses a
//! dry-run [`PROBE`] ConfigMap one level below it, which the same policy
//! judges against the same cached floor: from then on the apiserver that
//! answered refuses every below-floor pod, and until then the replica
//! holds. A cluster without the policy never refuses the probe, so a
//! release that needs the floor never goes ready there.
//!
//! The floor comes down only once nothing needs it. Release N's cluster
//! controller deletes it when no pair pod above N runs and no work marked
//! for a newer executor remains, the state in which rolling back past N is
//! safe. The delete is conditional on the version it read, and every raise
//! writes a new version, so a replica that raises the floor in between
//! makes the delete fail, and the controller reads again.

use std::collections::BTreeMap;
use std::time::Duration;

use k8s_openapi::api::core::v1::ConfigMap;
use kube::api::{DeleteParams, ObjectMeta, Patch, PatchParams, PostParams, Preconditions};

/// The ConfigMap that records the floor, in the pair's namespace.
pub(crate) const CONFIG_MAP: &str = "space-release-floor";

/// The key that holds the floor: a reader level.
pub(crate) const LEVEL_KEY: &str = "level";

/// The ConfigMap whose creation, at a `level` below the floor, the floor's
/// admission policy refuses: created only as a dry run, to learn that the
/// policy enforces the floor.
pub(crate) const PROBE: &str = "space-release-floor-probe";

/// Which replica last raised the floor, and when.
const RAISED_BY: &str = "space.pplx.net/release-floor-raised-by";
const RAISED_AT: &str = "space.pplx.net/release-floor-raised-at";

/// How long one apiserver call may take before it fails: the kube client
/// sets no read timeout.
const CALL_BUDGET: Duration = Duration::from_secs(10);

/// The floor as read, with the version a conditional write names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Recorded {
    pub(crate) level: u32,
    pub(crate) version: String,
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
    /// Admission accepted a below-floor probe: the policy isn't enforcing
    /// the floor (not yet observed, or not installed).
    #[error(
        "the release floor ({CONFIG_MAP}) is recorded at {0} but admission accepted a {PROBE} \
         below it: the release-floor admission policy isn't enforcing it yet, or isn't installed"
    )]
    Unenforced(u32),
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

/// Whether an apiserver refusal of the probe is the floor's admission
/// policy's: a `403` an admission policy gave, not an RBAC one.
pub(crate) fn refused_by_policy(code: u16, message: &str) -> bool {
    code == 403 && message.contains("ValidatingAdmissionPolicy")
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
    Ok(Recorded {
        level: parsed,
        version: configmap.metadata.resource_version.unwrap_or_default(),
    })
}

/// The floor's ConfigMap in this pod's namespace.
pub(crate) struct FloorStore {
    maps: kube::Api<ConfigMap>,
    /// This replica's pod, named on every raise.
    own: String,
}

impl FloorStore {
    pub(crate) fn new(client: kube::Client, own: String) -> Self {
        Self {
            maps: kube::Api::default_namespaced(client),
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

    /// Raise the floor to `level`, or keep a higher one, and return once
    /// admission enforces it ([`Self::enforced`]). Every raise writes, so it
    /// changes the version a pending conditional delete names. A write that
    /// races another fails, and the replica reads again.
    pub(crate) async fn raise(&self, level: u32) -> Result<(), FloorError> {
        let current = self.read().await?;
        let floor = raised(current.as_ref(), level);
        let at = time::OffsetDateTime::now_utc()
            .format(&time::format_description::well_known::Rfc3339)
            .map_err(|error| FloorError::Write(error.to_string()))?;
        let metadata = ObjectMeta {
            name: Some(CONFIG_MAP.to_owned()),
            resource_version: current.as_ref().map(|current| current.version.clone()),
            annotations: Some(BTreeMap::from([
                (RAISED_BY.to_owned(), self.own.clone()),
                (RAISED_AT.to_owned(), at),
            ])),
            ..ObjectMeta::default()
        };
        let data = BTreeMap::from([(LEVEL_KEY.to_owned(), floor.to_string())]);
        let written = match current {
            // A merge patch carrying a resourceVersion is refused (409)
            // unless it is current.
            Some(_) => {
                let patch = serde_json::json!({ "metadata": metadata, "data": data });
                bounded(
                    self.maps
                        .patch(CONFIG_MAP, &PatchParams::default(), &Patch::Merge(&patch)),
                )
                .await
            }
            None => {
                let configmap = ConfigMap {
                    metadata,
                    data: Some(data),
                    ..ConfigMap::default()
                };
                bounded(self.maps.create(&PostParams::default(), &configmap)).await
            }
        };
        written.map(drop).map_err(FloorError::Write)?;
        tracing::info!(floor, pod = self.own, "release floor recorded");
        self.enforced(floor).await?;
        tracing::info!(floor, pod = self.own, "release floor enforced");
        Ok(())
    }

    /// Whether admission refuses a pod below `floor` now: a dry-run
    /// [`probe`] one level below it, which nothing persists, must be refused
    /// by the floor's policy.
    async fn enforced(&self, floor: u32) -> Result<(), FloorError> {
        let params = PostParams {
            dry_run: true,
            ..PostParams::default()
        };
        match tokio::time::timeout(CALL_BUDGET, self.maps.create(&params, &probe(floor))).await {
            Ok(Ok(_)) => Err(FloorError::Unenforced(floor)),
            Ok(Err(kube::Error::Api(status)))
                if refused_by_policy(status.code, &status.message) =>
            {
                Ok(())
            }
            Ok(Err(error)) => Err(FloorError::Probe(error.to_string())),
            Err(_) => Err(FloorError::Probe(format!(
                "no answer within {}s",
                CALL_BUDGET.as_secs()
            ))),
        }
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

#[cfg(test)]
mod tests;
