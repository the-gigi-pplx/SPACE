use std::time::Duration;

use futures_util::{StreamExt, stream};
use pplx_space_node_api_client::{WorkerApiClient, connected::retrying_worker_node_api};
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sbx_mgr_client::proto::{
    EnqueueArtifactBackupRequest, PromoteSuspendUpload, enqueue_artifact_backup_request::Source,
};
use pplx_space_snapshot_store::upload::{SuspendUpload, pending_suspends};

use super::lifecycle_controller::LifecycleController;
use crate::controllers::substrate::NodeApiTarget;

const HINT_BUDGET: Duration = Duration::from_secs(2);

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

impl LifecycleController {
    /// A delete raises the priority of the sandbox's pending suspend
    /// uploads before it tears them down. The locked delete gate remains
    /// authoritative, even if the node disappeared or doesn't implement
    /// promotion yet, so a stalled lookup only costs the hint budget.
    pub(super) async fn promote_pending_suspends(&self, db: &Db, id: SandboxId) {
        let promote = async {
            stream::iter(pending_suspends(db, id).await?)
                .for_each_concurrent(4, |upload| self.promote_suspend_upload(db, id, upload))
                .await;
            Ok::<_, pplx_space_postgres_pool::DbError>(())
        };
        match tokio::time::timeout(HINT_BUDGET, promote).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::warn!(%id, %error, "failed to look up suspend uploads"),
            Err(_) => tracing::debug!(%id, "suspend promotion budget exhausted"),
        }
    }

    async fn promote_suspend_upload(&self, db: &Db, id: SandboxId, upload: SuspendUpload) {
        let (Some(node_id), Some(artifact)) = (upload.source_node_id, upload.local_artifact_id)
        else {
            return;
        };
        let send = async {
            let Some(node) =
                pplx_space_node_registration_store::direct::registry::registry_node(db, node_id)
                    .await
                    .map_err(|e| e.to_string())?
            else {
                return Ok(());
            };
            if node.deleted_at.is_some() || node.state.as_deref() == Some("deleted") {
                return Ok(());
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
            let _ = WorkerApiClient::new(&mut node_api)
                .enqueue_sandbox_artifact_backup(
                    promotion_request(id, artifact, upload.id),
                    HINT_BUDGET,
                )
                .await;
            Ok::<_, String>(())
        };
        match tokio::time::timeout(HINT_BUDGET, send).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::debug!(%id, %error, "suspend promotion unavailable"),
            Err(_) => tracing::debug!(%id, "suspend promotion timed out"),
        }
    }
}
