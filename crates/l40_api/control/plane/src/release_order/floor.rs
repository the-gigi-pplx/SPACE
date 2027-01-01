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
//! an open under a superseded suspend's key.) This release, N, records none; it
//! reads the floor and takes it down. The record is a ConfigMap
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
//!   holds ([`super::Hold::BelowFloor`]). Here only the cluster controller
//!   gates; N's API relies on the policy.
//!
//! The floor comes down only once nothing needs it. Release N's cluster
//! controller deletes it when no pair pod above N runs, no work marked for
//! any executor newer than the oldest release (the one the delete lets run
//! again) is queued or running, and no row that release can't parse
//! remains: the state in which rolling back past N is safe. The delete is conditional on the version it read, and every raise
//! (by N+1) writes a new version, so a replica that raises the floor in between
//! makes the delete fail, and the controller reads again.

use std::time::Duration;

use k8s_openapi::api::core::v1::ConfigMap;
use kube::api::{DeleteParams, Preconditions};

/// The ConfigMap that records the floor, in the pair's namespace.
pub(crate) const CONFIG_MAP: &str = "space-release-floor";

/// The key that holds the floor: a reader level.
pub(crate) const LEVEL_KEY: &str = "level";

/// The ConfigMap a newer release creates as a dry run, one level below the
/// floor it records, to learn that admission enforces the floor. This
/// release records no floor, but its chart's admission policy judges the
/// probe, since a newer controller can roll out beside this release's api
/// chart.
/// Only the contract test reads it here.
#[cfg(test)]
pub(crate) const PROBE: &str = "space-release-floor-probe";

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
    #[error("taking the release floor ({CONFIG_MAP}) down failed: {0}")]
    Write(String),
}

/// The floor a replica at `level` is below, if any.
pub(crate) fn below(recorded: Option<&Recorded>, level: u32) -> Option<u32> {
    recorded
        .map(|recorded| recorded.level)
        .filter(|floor| level < *floor)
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
    /// This replica's pod, named in the logs.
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
