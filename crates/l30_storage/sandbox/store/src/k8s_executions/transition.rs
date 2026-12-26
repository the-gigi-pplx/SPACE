//! State transitions of a sandbox's active execution: a `FOR UPDATE` read
//! of its state, and the state compare-and-set.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;

/// Lock `sandbox_id`'s active execution at `generation` `FOR UPDATE` and
/// return its stored state, unparsed; `None` when there is no such
/// execution. The lock lasts until the caller's transaction ends. The
/// caller must pass its open transaction.
///
/// `FOR UPDATE` follows the update chain to the latest committed row version
/// and re-evaluates the predicate, so a retirement that commits while this
/// waits on the lock reads as `None`, unlike a plain read, whose
/// statement-start snapshot could still show the active version.
pub async fn lock_active_state<C>(
    conn: &mut C,
    sandbox_id: SandboxId,
    generation: i64,
) -> Result<Option<String>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_scalar(sql!(
        "SELECT execution_state AS state
             FROM (SELECT sp.*, sx.* FROM sandboxes sp JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) sandboxes
             WHERE id = $1 AND execution_generation = $2 AND execution_active
             FOR UPDATE"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .fetch_optional(conn.into_sqlx())
    .await?)
}

/// Move `sandbox_id`'s active execution at `generation` to `state` while it
/// is still in `expected_state`, touching `updated_at` monotonically. Returns
/// the new `updated_at`, or `None` when the execution isn't active at
/// `generation` or has left `expected_state`, which it leaves as it is.
pub async fn compare_and_set_active_state(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    state: &str,
    expected_state: &str,
) -> Result<Option<time::OffsetDateTime>, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "UPDATE sandbox_execution sx_w SET execution_state = $3,
                     execution_updated_at = GREATEST(NOW(), clock_timestamp(), sx_w.execution_updated_at + INTERVAL '1 microsecond')
                 FROM (SELECT p.*, x.* FROM sandboxes p JOIN sandbox_execution x ON x.execution_sandbox_id = p.id WHERE p.id = $1 FOR NO KEY UPDATE OF p FOR SHARE OF x) sandboxes WHERE sx_w.execution_sandbox_id = sandboxes.id AND id = $1 AND sx_w.execution_generation = $2 AND sx_w.execution_active AND sx_w.execution_state = $4
                  RETURNING sx_w.execution_updated_at AS updated_at"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .bind(state)
    .bind(expected_state)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

#[cfg(test)]
mod tests;
