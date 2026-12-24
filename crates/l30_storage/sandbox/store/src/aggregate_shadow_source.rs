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

type SourceTuple = (Uuid, String, Option<Uuid>, OffsetDateTime);

fn source_row((id, lifecycle, node, changed_at): SourceTuple) -> ShadowSourceRow {
    ShadowSourceRow {
        id: SandboxId::from_uuid(id),
        lifecycle: lifecycle.parse(),
        active_node_id: node.map(NodeId::from_uuid),
        lifecycle_changed_at: changed_at,
    }
}

/// Up to `limit` rows with ids after `after` (from the first row when
/// `None`), in id order. A full page means there may be more.
///
/// The first page and later ones are separate statements, so a later page's
/// `id > $1` stays an index range under a generic prepared plan.
///
/// # Errors
///
/// The database's error.
pub async fn shadow_source_page(
    executor: impl Executor<'_>,
    after: Option<SandboxId>,
    limit: u32,
) -> Result<Vec<ShadowSourceRow>, DbError> {
    let rows: Vec<SourceTuple> = match after {
        None => {
            sqlx::query_as(sql!(
                "SELECT id, lifecycle, active_node_id, lifecycle_changed_at
                   FROM sandboxes
                  ORDER BY id
                  LIMIT $1"
            ))
            .bind(i64::from(limit))
            .fetch_all(executor.into_sqlx())
            .await?
        }
        Some(after) => {
            sqlx::query_as(sql!(
                "SELECT id, lifecycle, active_node_id, lifecycle_changed_at
                   FROM sandboxes
                  WHERE id > $1
                  ORDER BY id
                  LIMIT $2"
            ))
            .bind(after.as_uuid())
            .bind(i64::from(limit))
            .fetch_all(executor.into_sqlx())
            .await?
        }
    };
    Ok(rows.into_iter().map(source_row).collect())
}

/// One row, re-read: what a follower that lost a compare-and-set observes
/// again. `None` once the row is gone.
///
/// # Errors
///
/// The database's error.
pub async fn shadow_source_row(
    executor: impl Executor<'_>,
    id: SandboxId,
) -> Result<Option<ShadowSourceRow>, DbError> {
    let row: Option<SourceTuple> = sqlx::query_as(sql!(
        "SELECT id, lifecycle, active_node_id, lifecycle_changed_at
           FROM sandboxes
          WHERE id = $1"
    ))
    .bind(id.as_uuid())
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(row.map(source_row))
}

/// The highest sandbox id at the time of the read, or `None` when there are
/// no rows. A follower bounds its scan by it, so rows created during the
/// scan (ids are time-ordered) wait for the next one.
///
/// # Errors
///
/// The database's error.
pub async fn shadow_source_high_water(
    executor: impl Executor<'_>,
) -> Result<Option<SandboxId>, DbError> {
    let id: Option<Uuid> =
        sqlx::query_scalar(sql!("SELECT id FROM sandboxes ORDER BY id DESC LIMIT 1"))
            .fetch_optional(executor.into_sqlx())
            .await?;
    Ok(id.map(SandboxId::from_uuid))
}

/// Which of `ids` still have a `sandboxes` row, in id order. A row, once
/// removed, never comes back: ids aren't reused.
///
/// # Errors
///
/// The database's error.
pub async fn existing_sandbox_ids(
    executor: impl Executor<'_>,
    ids: &[SandboxId],
) -> Result<Vec<SandboxId>, DbError> {
    let ids: Vec<Uuid> = ids.iter().map(|id| id.as_uuid()).collect();
    let found: Vec<Uuid> = sqlx::query_scalar(sql!(
        "SELECT id FROM sandboxes WHERE id = ANY($1) ORDER BY id"
    ))
    .bind(ids)
    .fetch_all(executor.into_sqlx())
    .await?;
    Ok(found.into_iter().map(SandboxId::from_uuid).collect())
}

#[cfg(test)]
mod tests;
