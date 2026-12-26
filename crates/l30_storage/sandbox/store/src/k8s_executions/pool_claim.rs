//! The execution a warm-pool claim binds to the sandbox it creates: the
//! claimed slot's pod becomes that sandbox's first generation.
//!
//! The caller keeps its transaction, the slot's bind stamp and row lock it
//! takes first, and the read of the slot's pod this claim records.
//!
//! [`k8s_executions::claim::retire_pool_reserved_generation`](super::claim::retire_pool_reserved_generation)
//! is the other generation-1 write.

use pplx_space_cluster_pool::ClaimedSlotBindSource;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use uuid::Uuid;

/// Record generation `1` of `sandbox_id`, active and `running`, tracking the
/// claimed slot's pod as `source` reads it, with the slot's id as its route
/// activation. A pod UID stamps `pod_materialized_at`.
///
/// Runs in the caller's transaction, after it bound the slot to the sandbox.
/// It refuses a pool because the write is correct only inside that
/// transaction, and the caller must pass its open transaction. The sandbox
/// is new, so it has no execution yet: one that has fails the write with
/// `RowNotFound` instead.
pub async fn insert_first_generation<C>(
    conn: &mut C,
    sandbox_id: SandboxId,
    source: &ClaimedSlotBindSource,
    route_activation_id: Uuid,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    sqlx::query(sql!(
        "UPDATE sandbox_execution sx_w SET execution_generation = 1,
                execution_active = TRUE,
                execution_pod_name = $2,
                execution_pod_namespace = $3,
                execution_pod_uid = $4,
                execution_pod_ip = $5::inet,
                execution_k8s_node_name = $6,
                execution_state = 'running',
                execution_created_at = NOW(),
                execution_updated_at = NOW(),
                execution_route_activation_id = $7,
                execution_pod_materialized_at = CASE WHEN NULLIF(BTRIM($4::TEXT, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NOT NULL THEN NOW() END
          FROM (SELECT p.*, x.* FROM sandboxes p JOIN sandbox_execution x ON x.execution_sandbox_id = p.id WHERE p.id = $1 FOR NO KEY UPDATE OF p FOR SHARE OF x) sandboxes WHERE sx_w.execution_sandbox_id = sandboxes.id AND id = $1
            AND sx_w.execution_generation IS NULL
           RETURNING 1"
    ))
    .bind(sandbox_id)
    .bind(&source.pod_name)
    .bind(&source.pod_namespace)
    .bind(source.pod_uid.as_deref())
    .bind(source.pod_ip.as_deref())
    .bind(source.k8s_node_name.as_deref())
    .bind(route_activation_id)
    .fetch_one(conn.into_sqlx())
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests;
