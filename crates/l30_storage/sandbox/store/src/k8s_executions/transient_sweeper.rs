//! The cluster controller's transient lifecycle sweeper: the retire of a
//! reverted restore's execution.
//!
//! The sweeper keeps its transactions, the sandbox row lock it takes, its
//! handling of a contended `NOWAIT`, and what it does with each outcome.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};
use pplx_space_sql_locator::sql;

/// Retire the reverted restore's active execution as `replaced`, fenced on
/// the identity the sweeper's candidate select recorded: its `pod_name`, and
/// NULL-safe its `generation`, `activation_attempt_id`, trimmed `pod_uid` and
/// `route_activation_id`. **Operation step** of the revert, run in the
/// revert's transaction. `false` when the active execution is no longer that
/// one, and nothing changes. The caller must pass its open transaction.
pub async fn retire_reverted_restore_execution<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    pod_name: &str,
    generation: Option<i64>,
    activation_attempt_id: Option<SandboxActivationAttemptId>,
    pod_uid: Option<&str>,
    route_activation_id: Option<SandboxActivationAttemptId>,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query(sql!(
        "UPDATE sandbox_execution sx_w SET execution_active = FALSE,
                execution_state = 'replaced',
                execution_pod_ip = NULL,
                execution_terminated_at = COALESCE(sx_w.execution_terminated_at, NOW()),
                execution_updated_at = NOW()
          FROM (SELECT p.*, x.* FROM sandboxes p JOIN sandbox_execution x ON x.execution_sandbox_id = p.id WHERE p.id = $1 FOR NO KEY UPDATE OF p FOR SHARE OF x) sandboxes WHERE sx_w.execution_sandbox_id = sandboxes.id AND id = $1
            AND sx_w.execution_active
            AND sx_w.execution_pod_name = $2
            AND sx_w.execution_generation IS NOT DISTINCT FROM $3
            AND sx_w.execution_activation_attempt_id IS NOT DISTINCT FROM $4
            AND NULLIF(BTRIM(sx_w.execution_pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NOT DISTINCT FROM $5::TEXT
            AND sx_w.execution_route_activation_id IS NOT DISTINCT FROM $6"
    ))
    .bind(sandbox_id)
    .bind(pod_name)
    .bind(generation)
    .bind(activation_attempt_id)
    .bind(pod_uid)
    .bind(route_activation_id)
    .execute(tx.into_sqlx())
    .await?
    .rows_affected()
        == 1)
}

#[cfg(test)]
mod tests;
