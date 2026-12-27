//! Rows a node's snapshot-upload worker writes, which a test that suspends
//! on a simulated node has no worker to write.

use std::time::Duration;

use pplx_space_postgres_pool::Executor;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};
use pplx_space_sql_locator::sql;
use sqlx::PgPool;
use sqlx::types::Uuid;

use crate::DbError;

/// How often a [`SuspendRegistrar`] looks for captures to register.
const REGISTRAR_POLL: Duration = Duration::from_millis(10);

/// Register suspend capture `local_artifact_id` of `sandbox_id` as durable:
/// a `ready` suspend snapshot of exactly those bytes, captured on the
/// sandbox's node with the runtime its observed state there reports, with a
/// live storage location. Returns the snapshot's id.
///
/// Stands in for the node's upload worker, which uploads the capture and
/// has the cluster finalize its backup attempt. No verb reaches it from a
/// test on a simulated node: nothing there uploads, and a suspend is
/// `suspended` only once its capture is durable and registered.
pub async fn register_durable_suspend(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    local_artifact_id: LocalArtifactId,
    artifact_kind: &str,
) -> Result<SnapshotId, DbError> {
    let snapshot_id = SnapshotId::new();
    sqlx::query(sql!(
        "WITH registered AS (
             INSERT INTO snapshots
                 (id, sandbox_id, type, state, timestamp, org_id,
                  local_artifact_id, artifact_kind, artifact_origin, source_node_id,
                  runtime, guest_os, guest_arch, state_format_name, state_format_version,
                  execution_metadata)
             SELECT $1, s.id, 'full', 'ready', NOW(), s.org_id, $3, $4, 'suspend',
                    COALESCE(s.target_node_id, s.active_node_id),
                    sos.runtime, sos.guest_os, sos.guest_arch, sos.state_format_name,
                    sos.state_format_version, sos.execution_metadata
               FROM sandboxes s
               LEFT JOIN sandbox_observed_states sos
                 ON sos.sandbox_id = s.id
                AND sos.node_id = COALESCE(s.target_node_id, s.active_node_id)
              WHERE s.id = $2
             RETURNING id, org_id
         )
         INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id)
         SELECT id, 's3://sim-uploads/' || id::text, org_id
           FROM registered"
    ))
    .bind(snapshot_id)
    .bind(sandbox_id)
    .bind(local_artifact_id)
    .bind(artifact_kind)
    .execute(executor.into_sqlx())
    .await?;
    Ok(snapshot_id)
}

/// Every suspend capture a row pins that no `ready` snapshot registers yet,
/// as `(sandbox, capture, kind)`: what a node's upload worker still has to
/// upload.
async fn unregistered_suspend_captures(
    executor: impl Executor<'_>,
) -> Result<Vec<(Uuid, Uuid, String)>, DbError> {
    Ok(sqlx::query_as(sql!(
        "SELECT s.id, s.current_local_artifact_id, s.current_local_artifact_kind
           FROM sandboxes s
          WHERE s.current_local_artifact_origin = 'suspend'
            AND s.current_local_artifact_id IS NOT NULL
            AND s.current_local_artifact_kind IS NOT NULL
            AND NOT EXISTS (
                SELECT 1
                  FROM snapshots sn
                 WHERE sn.sandbox_id = s.id
                   AND sn.local_artifact_id = s.current_local_artifact_id
                   AND sn.state = 'ready'
            )"
    ))
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// Registers every suspend capture a row pins as durable once it lands
/// ([`register_durable_suspend`]), until dropped: the upload worker of a
/// simulated node that uploads every capture at once, whether or not an
/// operation is open over it.
#[must_use = "the registrar stops when dropped"]
pub struct SuspendRegistrar(tokio::task::JoinHandle<()>);

impl Drop for SuspendRegistrar {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Starts a [`SuspendRegistrar`] on `pool`.
pub fn spawn_suspend_registrar(pool: PgPool) -> SuspendRegistrar {
    SuspendRegistrar(tokio::spawn(async move {
        loop {
            // A closed pool ends the test; a transient error waits a poll.
            let captured = unregistered_suspend_captures(&pool)
                .await
                .unwrap_or_default();
            for (sandbox_id, local_artifact_id, kind) in captured {
                let _ = register_durable_suspend(
                    &pool,
                    SandboxId::from_uuid(sandbox_id),
                    LocalArtifactId::from_uuid(local_artifact_id),
                    &kind,
                )
                .await;
            }
            tokio::time::sleep(REGISTRAR_POLL).await;
        }
    }))
}
