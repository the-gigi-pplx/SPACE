//! External caller-requested stop and activation timestamps on `sandboxes`.
//!
//! These verbs record external caller intent at the public, E2B, and admin
//! lifecycle handler boundaries so runtime-upgrade fences can tell whether an
//! external caller stopped or activated a sandbox after a baseline instant
//! without relying on `sandboxes.lifecycle_changed_at` (which internal
//! controller, drain, orphan, and campaign transitions also advance) or
//! retaining expired `public_operations` rows.
//!
//! Both columns stay permanently nullable and unindexed: newly created
//! sandboxes leave them `NULL`, internal controller transitions never touch
//! them, and each write advances the column monotonically on the database
//! clock (`GREATEST(NOW(), clock_timestamp(), COALESCE(col, '-infinity'))`).

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;

/// **Intent.** Record the latest external stop, kill, or non-auto-restarting
/// rollback on `sandbox_id` (including repeated stop requests on an
/// already-stopped sandbox).
///
/// Advances `sandboxes.last_external_stopped_at` monotonically on the database
/// clock without modifying `lifecycle` or `lifecycle_changed_at`. Returns
/// `true` when the row existed and was updated, `false` when the row is gone.
pub async fn record_external_stopped(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<bool, DbError> {
    let result = sqlx::query(sql!(
        "UPDATE sandboxes
            SET last_external_stopped_at = GREATEST(
                    NOW(),
                    clock_timestamp(),
                    COALESCE(last_external_stopped_at, '-infinity'::timestamptz)
                )
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(executor.into_sqlx())
    .await?;
    Ok(result.rows_affected() > 0)
}

/// **Intent.** Record the latest external start, wake, restore, or
/// auto-restarting rollback after creation on `sandbox_id`.
///
/// Advances `sandboxes.last_external_activated_at` monotonically on the
/// database clock without modifying `lifecycle` or `lifecycle_changed_at`.
/// Returns `true` when the row existed and was updated, `false` when the row
/// is gone.
pub async fn record_external_activated(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<bool, DbError> {
    let result = sqlx::query(sql!(
        "UPDATE sandboxes
            SET last_external_activated_at = GREATEST(
                    NOW(),
                    clock_timestamp(),
                    COALESCE(last_external_activated_at, '-infinity'::timestamptz)
                )
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(executor.into_sqlx())
    .await?;
    Ok(result.rows_affected() > 0)
}

/// How [`record_external_activated_joining`] left the stamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoiningStamp {
    /// The joined wake was active and the activation is recorded.
    Stamped,
    /// The wake already ended (its owner's stamp covers the intent), or the
    /// sandbox row is gone or being torn down, so the wake can't run.
    WakeEnded,
    /// Another writer holds the sandbox row; nothing was written.
    RowBusy,
}

/// **Intent.** Record the activation of a caller that joined the active
/// wake `operation_id` on `sandbox_id` (whose public operation target is
/// `target_id`), only while that wake is still queued or running.
///
/// The wake's row is share-locked through the stamp, so the wake can't end
/// (and a stop queued behind it can't run) until the stamp commits: it never
/// lands after that stop. The sandbox row is taken with `SKIP LOCKED`, so the
/// statement never waits on it while holding the wake's lock. A row a stop
/// ahead of the wake already took down is left as it is: the executor
/// refuses that wake, and the stop's stamp stays the latest word.
pub async fn record_external_activated_joining(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    operation_id: uuid::Uuid,
    target_id: &str,
) -> Result<JoiningStamp, DbError> {
    let (active, stamped) = sqlx::query_as::<_, (bool, bool)>(sql!(
        "WITH wake AS (
             SELECT 1 FROM public_operations
              WHERE operation_id = $2
                AND kind = 'wake_sandbox'
                AND target_type = 'sandbox'
                AND target_id = $3
                AND state IN ('queued', 'running')
                FOR SHARE
         ),
         eligible AS (
             SELECT 1 FROM sandboxes
              WHERE id = $1
                AND lifecycle NOT IN (
                    'stopping', 'stopped', 'deleting', 'deleted', 'failed', 'quarantined'
                )
         ),
         locked AS (
             SELECT id FROM sandboxes
              WHERE id = $1
                AND EXISTS (SELECT 1 FROM wake)
                AND lifecycle NOT IN (
                    'stopping', 'stopped', 'deleting', 'deleted', 'failed', 'quarantined'
                )
                FOR UPDATE SKIP LOCKED
         ),
         stamped AS (
             UPDATE sandboxes s
                SET last_external_activated_at = GREATEST(
                        NOW(),
                        clock_timestamp(),
                        COALESCE(s.last_external_activated_at, '-infinity'::timestamptz)
                    )
               FROM locked
              WHERE s.id = locked.id
             RETURNING 1
         )
         SELECT EXISTS (SELECT 1 FROM wake) AND EXISTS (SELECT 1 FROM eligible),
                EXISTS (SELECT 1 FROM stamped)"
    ))
    .bind(sandbox_id)
    .bind(operation_id)
    .bind(target_id)
    .fetch_one(executor.into_sqlx())
    .await?;
    Ok(match (active, stamped) {
        (_, true) => JoiningStamp::Stamped,
        (true, false) => JoiningStamp::RowBusy,
        (false, false) => JoiningStamp::WakeEnded,
    })
}

#[cfg(test)]
mod tests;
