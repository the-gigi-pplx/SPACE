//! The lifecycle change feed: `sandbox_lifecycle_changes`, which the
//! `sandboxes_aggregate_change` trigger appends to on every lifecycle change
//! while its one consumer, the shadow follower, heartbeats in
//! `sandbox_lifecycle_feed_consumer`.
//!
//! The feed closes the follower's blind spot: a scan sees a sandbox's
//! lifecycle at the scan, so a transition that starts and finishes between
//! two scans never reaches it. The feed records every edge, in commit order
//! per sandbox, for the follower to classify.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use time::OffsetDateTime;
use uuid::Uuid;

/// One lifecycle change of a sandbox row, as the trigger recorded it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LifecycleChange {
    /// The feed's order: a later change of the same sandbox has a larger id.
    pub id: i64,
    pub sandbox_id: SandboxId,
    /// The lifecycles as stored, before and after.
    pub from: String,
    pub to: String,
    /// The row's node after the change.
    pub node_id: Option<Uuid>,
    /// Whether an enforced step made the change, rather than a legacy writer.
    pub enforced: bool,
    /// The row's `lifecycle_changed_at` after the change.
    pub changed_at: OffsetDateTime,
}

/// Mark the feed's consumer live, so the trigger appends for the next five
/// minutes.
///
/// # Errors
///
/// The database's error.
pub async fn heartbeat_feed_consumer(executor: impl Executor<'_>) -> Result<(), DbError> {
    sqlx::query(sql!(
        "INSERT INTO sandbox_lifecycle_feed_consumer (singleton, heartbeat_at)
         VALUES (TRUE, now())
         ON CONFLICT (singleton) DO UPDATE SET heartbeat_at = EXCLUDED.heartbeat_at"
    ))
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

type ChangeRow = (
    i64,
    Uuid,
    String,
    String,
    Option<Uuid>,
    bool,
    OffsetDateTime,
);

/// Remove and return up to `limit` of the oldest changes, oldest first. Rows
/// another drain holds are skipped, so two drains never return the same
/// change.
///
/// # Errors
///
/// The database's error.
pub async fn drain_lifecycle_changes(
    executor: impl Executor<'_>,
    limit: i64,
) -> Result<Vec<LifecycleChange>, DbError> {
    let mut rows: Vec<ChangeRow> = sqlx::query_as(sql!(
        "DELETE FROM sandbox_lifecycle_changes
          WHERE id IN (
              SELECT id
                FROM sandbox_lifecycle_changes
               ORDER BY id
               LIMIT $1
                 FOR UPDATE SKIP LOCKED
          )
          RETURNING id, sandbox_id, from_lifecycle, to_lifecycle, node_id, enforced, changed_at"
    ))
    .bind(limit)
    .fetch_all(executor.into_sqlx())
    .await?;
    rows.sort_unstable_by_key(|row| row.0);
    Ok(rows
        .into_iter()
        .map(
            |(id, sandbox_id, from, to, node_id, enforced, changed_at)| LifecycleChange {
                id,
                sandbox_id: SandboxId::from_uuid(sandbox_id),
                from,
                to,
                node_id,
                enforced,
                changed_at,
            },
        )
        .collect())
}
