use std::time::Duration;

use futures_util::{StreamExt, stream};
use pplx_space_node_api_client::{WorkerApiClient, connected::retrying_worker_node_api};
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sbx_mgr_client::proto::{
    EnqueueArtifactBackupRequest, PromoteSuspendUpload, enqueue_artifact_backup_request::Source,
};
use pplx_space_snapshot_model::LocalArtifactId;
use pplx_space_snapshot_store::upload::{SuspendUpload, pending_suspends};

use super::SandboxController;
use super::lifecycle_controller::LifecycleController;
use crate::controllers::substrate::NodeApiTarget;
use crate::models::Sandbox;
use pplx_space_sbx_mgr_client::proto::{
    ArtifactKind, ArtifactOrigin, SandboxInfo, SandboxLifecycleState, StateRequest,
};

const HINT_BUDGET: Duration = Duration::from_secs(2);

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Resident {
    Confirmed,
    CheckPin(LocalArtifactId, i64),
}

/// A paused VM can have rolled back a different suspend on the same pod.
/// Never use a mismatched pin to authorize a restore or a recovery claim.
pub(super) fn resident(
    info: &SandboxInfo,
    sandbox: &Sandbox,
    upload: SuspendUpload,
) -> Option<Resident> {
    if info.sandbox_id != sandbox.id.to_string()
        || !info.runtime_alive
        || info.cleanup.is_some()
        || info.state_degraded
        || sandbox.active_node_id != upload.source_node_id
        || sandbox.active_execution_generation != info.execution_generation
        || sandbox
            .active_pod_uid
            .as_ref()
            .is_some_and(|uid| info.pod_uid.as_ref() != Some(&uid.to_string()))
        || sandbox
            .active_activation_attempt_id
            .as_ref()
            .is_some_and(|id| info.activation_attempt_id.as_ref() != Some(&id.to_string()))
    {
        return None;
    }
    match info.lifecycle() {
        SandboxLifecycleState::Started => info
            .execution_generation
            .filter(|g| *g > 0)
            .map(|_| Resident::Confirmed),
        SandboxLifecycleState::Paused
            if info.current_local_artifact_kind == Some(ArtifactKind::Full as i32)
                && info.current_local_artifact_origin == Some(ArtifactOrigin::Suspend as i32) =>
        {
            let pin = info
                .current_local_artifact_id
                .as_deref()?
                .parse::<LocalArtifactId>()
                .ok()?;
            if pin == upload.local_artifact_id? {
                return Some(Resident::Confirmed);
            }
            let generation = info.execution_generation.filter(|g| *g > 0)?;
            (sandbox.lifecycle == "started"
                && sandbox.active_pod_uid.is_some()
                && upload.source_node_id.is_some()
                && !pin.as_uuid().is_nil())
            .then_some(Resident::CheckPin(pin, generation))
        }
        _ => None,
    }
}

fn promotion_request(
    id: SandboxId,
    artifact: pplx_space_snapshot_model::LocalArtifactId,
    attempt: pplx_space_snapshot_model::SnapshotId,
) -> EnqueueArtifactBackupRequest {
    EnqueueArtifactBackupRequest {
        sandbox_id: id.to_string(),
        // Unknown oneof arms decode as no source on old nodes. Invalid
        // kind prevents their current-instance fallback.
        expected_artifact_kind: 0,
        source: Some(Source::PromoteSuspendUpload(PromoteSuspendUpload {
            local_artifact_id: artifact.to_string(),
            backup_attempt_id: attempt.to_string(),
        })),
    }
}

#[cfg(test)]
mod tests;

impl SandboxController {
    /// A connect that wakes a `suspended` or `restoring` row raises its
    /// committed suspend's upload priority without waiting on it, as the
    /// connect fence did, so the restore isn't left behind background
    /// uploads. A stalled lookup only costs the hint budget.
    pub(crate) async fn promote_committed_suspend(&self, db: &Db, id: SandboxId) {
        let promote = async {
            use pplx_space_snapshot_store::upload::reconnect_upload;
            stream::iter(reconnect_upload(db, id, None).await?)
                .for_each_concurrent(4, |upload| async move {
                    self.lifecycle
                        .promote_suspend_upload(db, id, upload, None)
                        .await;
                })
                .await;
            Ok::<_, pplx_space_postgres_pool::DbError>(())
        };
        match tokio::time::timeout(HINT_BUDGET, promote).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::warn!(%id, %error, "failed to look up suspend uploads"),
            Err(_) => tracing::debug!(%id, "suspend promotion budget exhausted"),
        }
    }

    /// A connect waiting on a `suspending` row's upload helps it along, as
    /// a wake that met the finalizing suspend would: a gone pod is retired
    /// and the upload's priority raised.
    pub(crate) async fn help_finalizing_suspend(&self, db: &Db, id: SandboxId) {
        self.lifecycle.settle_finalizing_suspend(db, id).await;
    }

    /// Waits out a `started` row's suspend upload, as the connect fence
    /// once did, for up to [`IN_PLACE_PROOF_WAIT`]: the row either moves on
    /// (to `suspended`, say) or its suspend rolls back to a live VM paused in
    /// place on its pod, which only a resume on that node brings back.
    /// Answers `None` when there was nothing to wait for, and otherwise the
    /// fresh row with the resident state the node proved (`Paused` or
    /// `Started`), or no proof when the row moved on. A wake of any product
    /// asks this before treating a `started` row as already running.
    ///
    /// For a connect (`paused_too`), also a `paused` row's pending suspend
    /// upload, as the connect fence waited one out: a v2 drain can tear down a paused VM before its snapshot is durable,
    /// so the row moves on once the upload commits, and the connect wakes
    /// what it left. A paused row is never proven a resident.
    pub(crate) async fn settle_pending_suspend(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        paused_too: bool,
    ) -> Result<Option<(Sandbox, Option<SandboxLifecycleState>)>, crate::controllers::ControllerError>
    {
        self.settle_pending_suspend_pinned(db, sandbox, paused_too, None)
            .await
    }

    /// [`Self::settle_pending_suspend`], settling `pinned` when the lookup
    /// no longer finds it: a suspend that rolled back moved the row's
    /// lifecycle stamp past its capture's registration. It is used only
    /// while the row is still on the execution it was read for.
    pub(crate) async fn settle_pending_suspend_pinned(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        paused_too: bool,
        pinned: Option<PinnedUpload>,
    ) -> Result<Option<(Sandbox, Option<SandboxLifecycleState>)>, crate::controllers::ControllerError>
    {
        let proof = self.in_place_proof(db, sandbox, paused_too, pinned);
        match tokio::time::timeout(IN_PLACE_PROOF_WAIT, proof).await {
            Ok(settled) => settled,
            Err(_) => Err(super::lifecycle::suspend_finalizing()),
        }
    }

    async fn in_place_proof(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        paused_too: bool,
        pinned: Option<PinnedUpload>,
    ) -> Result<Option<(Sandbox, Option<SandboxLifecycleState>)>, crate::controllers::ControllerError>
    {
        use super::lifecycle::suspend_finalizing as unavailable;
        // A row deleted meanwhile is not found, as the fence answered it.
        let gone = || crate::controllers::ControllerError::not_found("Sandbox");
        use pplx_space_sandbox_model::SandboxLifecycle;
        let paused = paused_too && sandbox.lifecycle == "paused";
        // A podless started row (a direct execution keeps its live
        // lifecycle until the upload is durable) waits on its upload too;
        // only a pod-backed one can be proven a resident.
        if !paused && sandbox.lifecycle != "started" {
            return Ok(None);
        }
        let generation = sandbox.active_execution_generation;
        let upload =
            pplx_space_snapshot_store::upload::reconnect_upload(db, sandbox.id, generation)
                .await
                .map_err(|error| {
                    tracing::warn!(%error, "failed to read pending suspend");
                    unavailable()
                })?;
        let carried = || async {
            let Some((upload, _)) = pinned.filter(|(_, read_for)| *read_for == generation) else {
                return Ok::<_, crate::controllers::ControllerError>(None);
            };
            // Only an upload still in flight or committed is waited on. The
            // pin may be the only evidence left of a VM paused in place, so
            // an unreadable status isn't taken as none.
            let status = pplx_space_snapshot_store::attempt::state(db, upload.id)
                .await
                .map_err(|error| {
                    tracing::warn!(%error, "failed to read carried suspend");
                    unavailable()
                })?;
            Ok(status
                .filter(|status| matches!(status.as_str(), "creating" | "ready"))
                .map(|_| upload))
        };
        let upload = match upload {
            Some(upload) => Some(upload),
            None => carried().await?,
        };
        let Some(upload) = upload else {
            return Ok(None);
        };
        #[cfg(all(test, feature = "kubernetes"))]
        super::test_signals::suspend_settle_entered(sandbox.id);
        let mut delay = Duration::from_millis(100);
        let mut next_hint = tokio::time::Instant::now();
        let mut current = sandbox.clone();
        loop {
            // A ready backup doesn't retire a started carrier. Only a
            // successor or live proof releases it.
            match current
                .lifecycle
                .parse::<SandboxLifecycle>()
                .map_err(|_| unavailable())?
            {
                // A successor execution, started or paused, is its own
                // evidence: its own pending suspend is settled the same way, within the same
                // budget, and only a successor with none goes on as it is.
                SandboxLifecycle::Started | SandboxLifecycle::Paused
                    if current.active_execution_generation > generation =>
                {
                    let successor =
                        Box::pin(self.in_place_proof(db, &current, paused_too, None)).await?;
                    return Ok(successor.or(Some((current, None))));
                }
                // A paused carrier that turned started on the same
                // execution is a rolled-back suspend, still to be proven.
                SandboxLifecycle::Started => {}
                SandboxLifecycle::Paused if paused => {}
                // A carrier a drain paused meanwhile has its own upload to
                // settle before a connect may wake it.
                SandboxLifecycle::Paused if paused_too => {
                    let settled = Box::pin(self.in_place_proof(db, &current, true, None)).await?;
                    return Ok(settled.or(Some((current, None))));
                }
                _ => return Ok(Some((current, None))),
            }
            if tokio::time::Instant::now() >= next_hint {
                use crate::controllers::substrate::SubstrateAdapter;
                let status = pplx_space_snapshot_store::attempt::state(db, upload.id)
                    .await
                    .map_err(|_| unavailable())?;
                if status.as_deref() == Some("ready")
                    && current.active_pod_uid.is_none()
                    && (upload.source_node_id.is_none() || upload.local_artifact_id.is_none())
                {
                    // A committed backup no node can speak for (a podless
                    // execution's retained one) proves nothing and holds
                    // nothing: the row goes on as it reads after the
                    // commit, and one a finalize moved on meanwhile is
                    // settled from there. A pod-backed carrier stays fenced
                    // until its pod is resolved.
                    let fresh = super::fetch_sandbox(db, sandbox.id)
                        .await
                        .map_err(|_| unavailable())?
                        .ok_or_else(gone)?;
                    if fresh.lifecycle == current.lifecycle
                        && fresh.active_execution_generation == current.active_execution_generation
                        && fresh.active_pod_uid.is_none()
                    {
                        return Ok(Some((fresh, None)));
                    }
                    current = fresh;
                    continue;
                }
                if status.as_deref() == Some("ready") {
                    // Only the substrate can confirm absence and retire the
                    // exact pod under lock. A failed dial never releases it.
                    // A paused row waits for its lifecycle to move on.
                    if current.lifecycle == "started" && current.active_pod_uid.is_some() {
                        let probe = self
                            .lifecycle
                            .substrate
                            .reachable_runtime_client(current.id);
                        let _ = tokio::time::timeout(Duration::from_secs(1), probe).await;
                    }
                } else if status.as_deref() != Some("creating") {
                    return Err(unavailable());
                }
                if let Some(proof) = self
                    .lifecycle
                    .promote_suspend_upload(db, current.id, upload, Some(&current))
                    .await
                {
                    let fresh = super::fetch_sandbox(db, sandbox.id)
                        .await
                        .map_err(|_| unavailable())?
                        .ok_or_else(gone)?;
                    // A delete accepted while the proof was taken answers
                    // as the delete, not as a suspend still finalizing.
                    if matches!(fresh.lifecycle.as_str(), "deleting" | "deleted") {
                        return Err(gone());
                    }
                    if (current.lifecycle == "started" && fresh.lifecycle != "started")
                        || !matches!(fresh.lifecycle.as_str(), "started" | "paused")
                        || fresh.active_node_id != current.active_node_id
                        || fresh.active_execution_generation != current.active_execution_generation
                        || fresh.active_pod_uid != current.active_pod_uid
                        || fresh.active_activation_attempt_id
                            != current.active_activation_attempt_id
                        // A suspend opened and rolled back across the probe
                        // leaves the same execution with a VM it may have
                        // paused in place; its epoch moved, so the proof is
                        // stale.
                        || fresh.lease.as_ref().map(|lease| lease.epoch)
                            != current.lease.as_ref().map(|lease| lease.epoch)
                    {
                        return Err(unavailable());
                    }
                    // Only a started row with its pod is a proven resident;
                    // the connect wakes a paused one.
                    let resident = fresh.lifecycle == "started" && fresh.active_pod_uid.is_some();
                    // A podless started row whose VM is proven paused isn't
                    // running: once its upload is durable (a retained backup
                    // needn't move the row on) its proof goes to the
                    // generation-fenced resident resume; until then it waits
                    // on the upload. A paused row the node proves live goes
                    // on without waiting for replication, as under the fence.
                    let podless_paused = fresh.lifecycle == "started"
                        && !resident
                        && proof == SandboxLifecycleState::Paused;
                    let durable = status.as_deref() == Some("ready");
                    if durable || !podless_paused {
                        let proven = resident || podless_paused;
                        return Ok(Some((fresh, proven.then_some(proof))));
                    }
                }
                next_hint = tokio::time::Instant::now() + Duration::from_secs(3);
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_secs(1));
            current = super::fetch_sandbox(db, sandbox.id)
                .await
                .map_err(|_| unavailable())?
                .ok_or_else(gone)?;
        }
    }
}

/// A suspend upload a connect read for a row's execution generation, kept
/// across that suspend's rollback.
pub(crate) type PinnedUpload = (
    pplx_space_snapshot_store::upload::SuspendUpload,
    Option<i64>,
);

/// How long a wake waits for a `started` row's suspend upload to prove, or
/// release, a VM paused in place, as the connect fence once did.
const IN_PLACE_PROOF_WAIT: Duration = Duration::from_secs(30);

/// How long a wake that met a suspend still finalizing spends confirming a
/// gone pod, as the suspend's own completion would, before it answers.
const FINALIZING_PROBE_BUDGET: Duration = Duration::from_secs(1);

impl LifecycleController {
    /// A wake met a suspend still finalizing: its capture landed, no
    /// suspend holds the sandbox, and the row stays `suspending` until the
    /// upload commits. Whoever wakes it, on whichever surface, helps it
    /// along before retrying: resolving the pod retires one that is gone,
    /// which finalizes the suspend when its snapshot is ready, and the
    /// upload's priority is raised so the retry finds it committed sooner.
    pub(super) async fn settle_finalizing_suspend(&self, db: &Db, id: SandboxId) {
        use crate::controllers::substrate::SubstrateAdapter;
        let probe = self.substrate.reachable_runtime_client(id);
        let _ = tokio::time::timeout(FINALIZING_PROBE_BUDGET, probe).await;
        self.promote_pending_suspends(db, id).await;
    }

    /// Whether a wake that met a suspend still finalizing is worth retrying:
    /// settling it moved the row on, or its reconnect upload is still in
    /// flight for the sandbox's execution and will commit. Otherwise a
    /// retried wake would only meet the same answer.
    pub(super) async fn suspend_still_settling(db: &Db, sandbox: &Sandbox) -> bool {
        if sandbox.lifecycle != "suspending" {
            return true;
        }
        matches!(
            pplx_space_snapshot_store::upload::reconnect_upload(
                db,
                sandbox.id,
                sandbox.active_execution_generation,
            )
            .await,
            Ok(Some(_))
        )
    }

    /// A delete raises the priority of the sandbox's pending suspend
    /// uploads before it tears them down. The locked delete gate remains
    /// authoritative, even if the node disappeared or doesn't implement
    /// promotion yet, so a stalled lookup only costs the hint budget.
    pub(super) async fn promote_pending_suspends(&self, db: &Db, id: SandboxId) {
        let promote = async {
            stream::iter(pending_suspends(db, id).await?)
                .for_each_concurrent(4, |upload| async move {
                    self.promote_suspend_upload(db, id, upload, None).await;
                })
                .await;
            Ok::<_, pplx_space_postgres_pool::DbError>(())
        };
        match tokio::time::timeout(HINT_BUDGET, promote).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::warn!(%id, %error, "failed to look up suspend uploads"),
            Err(_) => tracing::debug!(%id, "suspend promotion budget exhausted"),
        }
    }

    /// Only a waiting connect needs resident evidence. Delete and a
    /// committed restore send the hint without probing runtime state.
    async fn promote_suspend_upload(
        &self,
        db: &Db,
        id: SandboxId,
        upload: SuspendUpload,
        waiting: Option<&Sandbox>,
    ) -> Option<SandboxLifecycleState> {
        let (Some(node_id), Some(artifact)) = (upload.source_node_id, upload.local_artifact_id)
        else {
            return None;
        };
        let send = async {
            let Some(node) =
                pplx_space_node_registration_store::direct::registry::registry_node(db, node_id)
                    .await
                    .map_err(|e| e.to_string())?
            else {
                return Ok(None);
            };
            if node.deleted_at.is_some() || node.state.as_deref() == Some("deleted") {
                return Ok(None);
            }
            let endpoint = self
                .substrate
                .try_resolve_node_api_endpoint(&NodeApiTarget {
                    role: node.role,
                    managed_by: node.managed_by,
                    direct_endpoint: node.node_api_endpoint.as_deref(),
                    substrate_node_id: node.node_name.as_deref(),
                })
                .await
                .map_err(|e| e.to_string())?;
            let mut node_api =
                retrying_worker_node_api(&endpoint, HINT_BUDGET).map_err(|e| e.to_string())?;
            let mut client = WorkerApiClient::new(&mut node_api);
            // Reserve time for State even if promotion stalls or retries.
            // Only State proves a live resident on both old and new workers.
            let hint = client.enqueue_sandbox_artifact_backup(
                promotion_request(id, artifact, upload.id),
                HINT_BUDGET,
            );
            let Some(sandbox) = waiting else {
                let _ = hint.await;
                return Ok(None);
            };
            let _ = tokio::time::timeout(HINT_BUDGET / 4, hint).await;
            let state = client
                .sandbox_state(
                    StateRequest {
                        sandbox_ids: vec![id.to_string()],
                    },
                    HINT_BUDGET,
                )
                .await
                .map_err(|error| error.to_string())?
                .into_inner();
            let [info] = state.sandboxes.as_slice() else {
                return Ok(None);
            };
            if !state.missing_ids.is_empty() {
                return Ok(None);
            }
            match resident(info, sandbox, upload) {
                None => return Ok(None),
                Some(Resident::Confirmed) => {}
                Some(Resident::CheckPin(pin, generation)) => {
                    if !pplx_space_snapshot_store::upload::ready_backup_with_unregistered_pin(
                        db, id, upload.id, generation, pin,
                    )
                    .await
                    .map_err(|error| error.to_string())?
                    {
                        return Ok(None);
                    }
                }
            }
            Ok::<_, String>(Some(info.lifecycle()))
        };
        match tokio::time::timeout(HINT_BUDGET, send).await {
            Ok(Ok(proof)) => return proof,
            Ok(Err(error)) => tracing::debug!(%id, %error, "suspend promotion unavailable"),
            Err(_) => tracing::debug!(%id, "suspend promotion timed out"),
        }
        None
    }
}
