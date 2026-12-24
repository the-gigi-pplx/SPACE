//! The `sandboxes` rows the sandbox aggregate's shadow follower mirrors into
//! `sandbox_documents` (`pplx-space-sandbox-aggregate-store`): each row's
//! stored lifecycle, node and lifecycle timestamp, a page at a time in id
//! order. Read-only; the follower writes only its own table.

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycleParseError};
use pplx_space_sql_locator::sql;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::StoredSandboxLifecycle;

/// One `sandboxes` row as the follower reads it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShadowSourceRow {
    pub id: SandboxId,
    /// The stored lifecycle, or why the column's text isn't one.
    pub lifecycle: Result<StoredSandboxLifecycle, SandboxLifecycleParseError>,
    pub active_node_id: Option<NodeId>,
    pub lifecycle_changed_at: OffsetDateTime,
}

/// Up to `limit` rows with ids after `after` (from the first row when
/// `None`), in id order. A full page means there may be more.
///
/// # Errors
///
/// The database's error.
pub async fn shadow_source_page(
    executor: impl Executor<'_>,
    after: Option<SandboxId>,
    limit: u32,
) -> Result<Vec<ShadowSourceRow>, DbError> {
    let rows: Vec<(Uuid, String, Option<Uuid>, OffsetDateTime)> = sqlx::query_as(sql!(
        "SELECT id, lifecycle, active_node_id, lifecycle_changed_at
           FROM sandboxes
          WHERE $1::UUID IS NULL OR id > $1
          ORDER BY id
          LIMIT $2"
    ))
    .bind(after.map(SandboxId::as_uuid))
    .bind(i64::from(limit))
    .fetch_all(executor.into_sqlx())
    .await?;
    Ok(rows
        .into_iter()
        .map(|(id, lifecycle, node, changed_at)| ShadowSourceRow {
            id: SandboxId::from_uuid(id),
            lifecycle: lifecycle.parse(),
            active_node_id: node.map(NodeId::from_uuid),
            lifecycle_changed_at: changed_at,
        })
        .collect())
}

#[cfg(test)]
mod tests;
