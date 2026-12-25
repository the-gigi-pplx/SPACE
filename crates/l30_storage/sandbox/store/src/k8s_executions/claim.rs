//! Claims of a sandbox's execution generations: the retired generation 1 a
//! warm-pool reservation leaves behind, the generation minter, the `creating`
//! claim insert that follows it, and the reset of a claim back to `creating`.
//!
//! The minter and the claim are one claim: the minter is correct only under
//! the caller's lock on the `sandboxes` row, with the claim run next in the
//! same transaction. The execution is the sandbox row's execution_* columns,
//! so a claim is an update of that row; its own filter (no active execution,
//! and no generation at or past the claimed one) is the backstop it reports
//! as `None`.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};
use pplx_space_sql_locator::sql;

use super::ActiveExecutionRecord;
use crate::lifecycle_lease::first_write::Resolved;

/// Record generation 1 of `sandbox_id`, named `pod_name` in `pod_namespace`,
/// as already retired (`replaced`, inactive), so its first execution takes
/// generation 2. `false` when the sandbox already has an execution, which it
/// leaves as it is.
pub async fn retire_pool_reserved_generation(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    pod_name: &str,
    pod_namespace: &str,
) -> Result<bool, DbError> {
    Ok(sqlx::query(sql!(
        "UPDATE sandboxes
             SET execution_generation = 1,
                 execution_active = FALSE,
                 execution_pod_name = $2,
                 execution_pod_namespace = $3,
                 execution_state = 'replaced',
                 execution_created_at = NOW(),
                 execution_updated_at = NOW(),
                 execution_terminated_at = NOW()
             WHERE id = $1
               AND execution_generation IS NULL"
    ))
    .bind(sandbox_id)
    .bind(pod_name)
    .bind(pod_namespace)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected()
        > 0)
}

/// Mint the generation of `sandbox_id`'s next execution: one past its
/// current one, `1` for none.
///
/// Inside a lifecycle operation on the sandbox (its lease epoch, see
/// `docs/transmuter/c1-golden-lifecycle`), the generation is the epoch that
/// creates it, `GREATEST(epoch, MAX + 1)`, so it never goes below a
/// generation a minter outside an operation, or an older release, took. The exception is a
/// sandbox's first execution, which stays `1` whatever the epoch: generation 1
/// means "first" to the pod create context (a fresh on-demand pod), the shim's
/// teardown (release, not a generation-fenced capture) and the orphaned
/// restore pod GC. A token the lease has moved past is refused first, with
/// [`crate::lifecycle_lease::FENCE_REFUSED_SQLSTATE`], and nothing is minted.
///
/// Correct only under the caller's `FOR UPDATE` lock on the sandbox's
/// `sandboxes` row, with [`insert_creating_claim`] run next in the same
/// transaction: the lock keeps a second claim from minting until this one
/// commits or rolls back, and the claim records the generation before the
/// lock ends. The caller must pass its open transaction for that reason.
/// [`super::unclaimed_generation`] reads the same allocation as a lock-free
/// hint; change them together.
pub async fn mint_generation<C>(conn: &mut C, sandbox_id: SandboxId) -> Result<i64, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    // A deferred start or restore opens here, under the caller's row lock,
    // in the claim's own commit: one update that opens and returns the
    // generation, with no fence check after it (the open just set the epoch
    // under the lock this transaction holds).
    if let Some(mut first) = crate::lifecycle_lease::first_write::take(sandbox_id) {
        loop {
            let row: Result<Option<OpenedMint>, DbError> = first
                .bind(sqlx::query_as(sqlx::AssertSqlSafe(
                    OPEN_AND_MINT_SQL.as_str(),
                )))
                .bind(sandbox_id)
                .fetch_optional((&mut *conn).into_sqlx())
                .await
                .map_err(DbError::from);
            let minted = row
                .as_ref()
                .ok()
                .and_then(|row| row.as_ref().map(|row| row.generation));
            let opened = row.map(|row| row.map(|row| (row.opened_epoch, row.opened_in)));
            match first
                .resolve_in(&mut *conn, sandbox_id, opened, None)
                .await?
            {
                Resolved::Opened => {
                    return Ok(minted.expect("an open that landed returns its generation"));
                }
                // Gone: the mint below reports it, as before.
                Resolved::Missed => break,
                Resolved::Retry(again) => first = again,
            }
        }
    }
    let opened = crate::lifecycle_lease::open_pending_here(&mut *conn, sandbox_id).await?;
    let epoch = crate::lifecycle_lease::fence_epoch(sandbox_id);
    // An open that landed here set the epoch under this transaction's row
    // lock, so only an operation opened earlier (or a scope fenced without
    // opening) needs the fence: in this read's own predicate, rechecked on
    // the row it locks, instead of a statement of its own.
    if !opened && epoch.is_some() {
        let minted = sqlx::query_scalar::<_, i64>(crate::lease_sql!(
            "SELECT CASE
                        WHEN execution_generation IS NULL THEN 1
                        ELSE GREATEST(execution_generation + 1, COALESCE($2::BIGINT, 0))
                    END
                 FROM sandboxes
                 WHERE id = $1
                   AND ",
            crate::fence_row!("sandboxes", "$2"),
            "
                 FOR NO KEY UPDATE"
        ))
        .bind(sandbox_id)
        .bind(epoch)
        .fetch_optional((&mut *conn).into_sqlx())
        .await?;
        if let Some(minted) = minted {
            return Ok(minted);
        }
        // Refused, or gone: the fence answers both as it did before this
        // read (`LF001`), unless the row moved back under it since.
        crate::lifecycle_lease::assert_fence(&mut *conn, sandbox_id).await?;
    }
    Ok(sqlx::query_scalar::<_, i64>(sql!(
        "SELECT CASE
                    WHEN execution_generation IS NULL THEN 1
                    ELSE GREATEST(execution_generation + 1, COALESCE($2::BIGINT, 0))
                END
             FROM sandboxes
             WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(epoch)
    .fetch_one(conn.into_sqlx())
    .await?)
}

/// [`mint_generation`]'s update when it opens the operation: `$1` to `$7`
/// the open ([`crate::lifecycle_lease::first_write::FirstOpen::bind`]), `$8`
/// the sandbox. `RETURNING` reads the written row: the epoch it opened at
/// and the generation that epoch mints.
static OPEN_AND_MINT_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    sql!(concat!(
        "UPDATE sandboxes s SET ",
        crate::open_set!("s"),
        "
          WHERE s.id = $8
            AND ",
        crate::open_guard!("s"),
        "
         RETURNING ",
        crate::open_returning!("s"),
        ", CASE
               WHEN s.execution_generation IS NULL THEN 1
               ELSE GREATEST(s.execution_generation + 1, s.lifecycle_epoch)
           END AS generation"
    ))
});

#[derive(sqlx::FromRow)]
struct OpenedMint {
    opened_epoch: i64,
    opened_in: Option<String>,
    generation: i64,
}

/// Make the active `creating` execution at the `generation`
/// [`mint_generation`] minted, named `pod_name` in `pod_namespace`, the
/// current execution of `sandbox_id`, and return it in
/// [`super::active_execution`]'s shape, with `pod_materialized` and
/// `create_age_expired` `false`. The execution it replaces, if it recorded a
/// node, moves that node to the end of `stopped_residue_k8s_node_names`, and
/// leaves what the supersession fence needs of it in
/// `superseded_below_generation` (when it materialized a pod) and
/// `replaced_generations` (when it was retired as `replaced`). `None` when the
/// sandbox already has an active execution, or one at that generation or a
/// later one; it leaves it as it is.
pub async fn insert_creating_claim(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    pod_name: &str,
    pod_namespace: &str,
) -> Result<Option<ActiveExecutionRecord>, DbError> {
    Ok(sqlx::query_as::<_, ActiveExecutionRecord>(sql!(
        "UPDATE sandboxes
             SET execution_generation = $2,
                 execution_active = TRUE,
                 execution_pod_name = $3,
                 execution_pod_namespace = $4,
                 execution_pod_uid = NULL,
                 execution_pod_ip = NULL,
                 execution_k8s_node_name = NULL,
                 execution_state = 'creating',
                 execution_created_at = NOW(),
                 execution_updated_at = NOW(),
                 execution_terminated_at = NULL,
                 execution_activation_attempt_id = NULL,
                 execution_activation_attempt_expires_at = NULL,
                 execution_activation_attempt_target_state = NULL,
                 execution_route_activation_id = NULL,
                 execution_pod_materialized_at = NULL,
                 execution_runtime_upgrade_operation_id = NULL,
                 execution_runtime_upgrade_target_environment_ref = NULL,
                 execution_runtime_upgrade_authorization_id = NULL,
                 stopped_residue_k8s_node_names = CASE
                     WHEN NULLIF(BTRIM(execution_k8s_node_name), '') IS NULL
                         THEN stopped_residue_k8s_node_names
                     ELSE array_remove(
                              stopped_residue_k8s_node_names,
                              BTRIM(execution_k8s_node_name)
                          ) || BTRIM(execution_k8s_node_name)
                 END,
                 superseded_below_generation = CASE
                     WHEN execution_pod_materialized_at IS NOT NULL
                       OR NULLIF(BTRIM(execution_pod_uid), '') IS NOT NULL
                         THEN GREATEST(superseded_below_generation, execution_generation)
                     ELSE superseded_below_generation
                 END,
                 replaced_generations = ARRAY(
                     SELECT g
                       FROM UNNEST(
                                replaced_generations
                                || CASE WHEN execution_state = 'replaced'
                                        THEN ARRAY[execution_generation]
                                        ELSE '{}'::BIGINT[] END
                            ) AS g
                      WHERE g >= COALESCE(
                                CASE WHEN execution_pod_materialized_at IS NOT NULL
                                       OR NULLIF(BTRIM(execution_pod_uid), '') IS NOT NULL
                                         THEN GREATEST(superseded_below_generation, execution_generation)
                                     ELSE superseded_below_generation END,
                                0)
                      ORDER BY g
                 )
             WHERE id = $1
               AND NOT execution_active
               AND (execution_generation IS NULL OR execution_generation < $2)
             RETURNING execution_generation AS generation, execution_pod_name AS pod_name,
                       NULL::TEXT AS pod_uid, FALSE AS pod_materialized,
                       execution_state AS state, FALSE AS create_age_expired,
                       execution_updated_at AS updated_at,
                       execution_activation_attempt_id AS activation_attempt_id,
                       execution_route_activation_id AS route_activation_id"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .bind(pod_name)
    .bind(pod_namespace)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// Reset `sandbox_id`'s active execution at `generation`, still held by
/// `activation_attempt_id` (`None` matches an execution holding none), to an
/// unmaterialized `creating` claim with no pod UID or IP. Only a `creating`
/// or `created` execution with no pod IP qualifies. Clearing a pod UID stamps
/// `pod_materialized_at` first if the row held one, and `updated_at` advances
/// monotonically so pre-reset readers that observed `pod_uid IS NULL` at an
/// earlier `updated_at` can't mistake the reset row for their observation.
/// `false` when no execution matches, which it leaves as it is.
pub async fn reset_to_creating(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    activation_attempt_id: Option<SandboxActivationAttemptId>,
) -> Result<bool, DbError> {
    Ok(sqlx::query(sql!(
        "UPDATE sandboxes
             SET execution_pod_uid = NULL,
                 execution_pod_ip = NULL,
                 execution_pod_materialized_at = COALESCE(
                     execution_pod_materialized_at,
                     CASE WHEN NULLIF(BTRIM(execution_pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NOT NULL THEN NOW() END
                 ),
                 execution_state = 'creating',
                 execution_updated_at = GREATEST(NOW(), clock_timestamp(), execution_updated_at + INTERVAL '1 microsecond')
             WHERE id = $1
               AND execution_active
               AND execution_generation = $2
               AND execution_activation_attempt_id IS NOT DISTINCT FROM $3
               AND execution_pod_ip IS NULL
               AND execution_state IN ('creating', 'created')"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .bind(activation_attempt_id)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected()
        > 0)
}

#[cfg(test)]
mod tests;
