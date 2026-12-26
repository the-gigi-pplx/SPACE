//! Claims of a sandbox's execution generations: the retired generation 1 a
//! warm-pool reservation leaves behind, the generation minter, the `creating`
//! claim insert that follows it, the two as one update ([`claim_creating`],
//! what the Kubernetes substrate runs), and the reset of a claim back to
//! `creating`.
//!
//! The minter and the claim are one claim: the minter is correct only under
//! the caller's lock on the `sandboxes` row, with the claim run next in the
//! same transaction, or in the same statement. The execution is the sandbox row's execution_* columns,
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
        "UPDATE sandbox_execution sx_w SET execution_generation = 1,
                 execution_active = FALSE,
                 execution_pod_name = $2,
                 execution_pod_namespace = $3,
                 execution_state = 'replaced',
                 execution_created_at = NOW(),
                 execution_updated_at = NOW(),
                 execution_terminated_at = NOW()
             FROM (SELECT p.id FROM sandboxes p WHERE p.id = $1 FOR NO KEY UPDATE) sandboxes WHERE sx_w.execution_sandbox_id = sandboxes.id AND id = $1
               AND sx_w.execution_generation IS NULL"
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
    let opened = crate::lifecycle_lease::open_pending(&mut *conn, sandbox_id).await?;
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
                 FROM (SELECT sp.*, sx.* FROM sandboxes sp JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) sandboxes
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
             FROM (SELECT sp.*, sx.* FROM sandboxes sp JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) sandboxes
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
        "UPDATE sandboxes s_w SET ",
        crate::open_set!("s"),
        "
          FROM (SELECT p.id, p.hold_reason, p.last_outcome, p.last_outcome_at, p.failing_run,
                       p.lifecycle, p.lifecycle_epoch,
                       p.op_key, p.op_key_epoch, p.op_kind, x.execution_generation
                  FROM sandboxes p
                  JOIN sandbox_execution x ON x.execution_sandbox_id = p.id
                 WHERE p.id = $8
                   FOR NO KEY UPDATE OF p FOR SHARE OF x) s
          WHERE s_w.id = s.id
            AND ",
        crate::open_guard!("s"),
        "
         RETURNING ",
        crate::open_returning!("s_w"),
        ", CASE
               WHEN s.execution_generation IS NULL THEN 1
               ELSE GREATEST(s.execution_generation + 1, s_w.lifecycle_epoch)
           END AS generation"
    ))
});

#[derive(sqlx::FromRow)]
struct OpenedMint {
    opened_epoch: i64,
    opened_in: Option<String>,
    generation: i64,
}

/// [`mint_generation`] and [`insert_creating_claim`] in one update of the
/// row: mint `sandbox_id`'s next generation and make the active `creating`
/// execution at it, named `pod_name_prefix` followed by the generation in
/// `pod_namespace`, the current one. A deferred start or restore opens in the
/// same statement. `None` when the sandbox already has an active execution,
/// which it leaves as it is (an open still lands).
///
/// The generation is [`mint_generation`]'s, and the same contract holds:
/// correct only under the caller's `FOR UPDATE` lock on the sandbox's
/// `sandboxes` row, in its open transaction. A token the lease has moved past
/// is refused with [`crate::lifecycle_lease::FENCE_REFUSED_SQLSTATE`] and
/// nothing is claimed.
pub async fn claim_creating<C>(
    conn: &mut C,
    sandbox_id: SandboxId,
    pod_name_prefix: &str,
    pod_namespace: &str,
) -> Result<Option<ActiveExecutionRecord>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    if let Some(mut first) = crate::lifecycle_lease::first_write::take(sandbox_id) {
        loop {
            let row: Result<Option<OpenedClaim>, DbError> = first
                .bind(sqlx::query_as(OPEN_MINT_AND_CLAIM_SQL))
                .bind(sandbox_id)
                .bind(pod_name_prefix)
                .bind(pod_namespace)
                .fetch_optional((&mut *conn).into_sqlx())
                .await
                .map_err(DbError::from);
            let (opened, claimed) = match row {
                Ok(Some(row)) => (
                    Ok(Some((row.opened_epoch, row.opened_in))),
                    row.claimed.then_some(row.record),
                ),
                Ok(None) => (Ok(None), None),
                Err(error) => (Err(error), None),
            };
            match first
                .resolve_in(&mut *conn, sandbox_id, opened, None)
                .await?
            {
                Resolved::Opened => return Ok(claimed),
                // Gone: the claim below reports it, as before.
                Resolved::Missed => break,
                Resolved::Retry(again) => first = again,
            }
        }
    }
    let opened = crate::lifecycle_lease::open_pending(&mut *conn, sandbox_id).await?;
    let epoch = crate::lifecycle_lease::fence_epoch(sandbox_id);
    // An open that landed here set the epoch under this transaction's row
    // lock, so only an operation opened earlier (or a scope fenced without
    // opening) needs the fence, in the claim's own predicate.
    let fenced = !opened && epoch.is_some();
    let claimed = sqlx::query_as::<_, ActiveExecutionRecord>(MINT_AND_CLAIM_SQL)
        .bind(sandbox_id)
        .bind(epoch)
        .bind(fenced)
        .bind(pod_name_prefix)
        .bind(pod_namespace)
        .fetch_optional((&mut *conn).into_sqlx())
        .await?;
    if claimed.is_none() && fenced {
        // Refused, active, or gone: the fence answers a refusal (`LF001`)
        // as the mint did; an active execution passes it.
        crate::lifecycle_lease::assert_fence(&mut *conn, sandbox_id).await?;
    }
    Ok(claimed)
}

/// [`claim_creating`]'s update when it opens the operation: `$1` to `$7`
/// the open ([`crate::lifecycle_lease::first_write::FirstOpen::bind`]), `$8`
/// the sandbox, `$9` the pod name prefix, `$10` the namespace. `minted`
/// reads the row before the update: the generation the open's epoch mints,
/// as [`mint_generation`]'s fused open does, and whether an execution was
/// already active, in which case only the open lands.
///
/// The open writes the `sandboxes` row and the claim the `sandbox_execution`
/// row, in one statement: `s` locks the sandbox row first, `cur` then the
/// execution row (`minted` reads it), and the claim lands only with the open (it joins
/// `opened`). A sandbox whose execution was already active returns that
/// execution as it is, without writing it.
const OPEN_MINT_AND_CLAIM_SQL: &str = crate::lease_sql!(
    "WITH s AS MATERIALIZED (
         SELECT p.id, p.hold_reason, p.last_outcome, p.last_outcome_at, p.failing_run,
                       p.lifecycle, p.lifecycle_epoch,
                p.op_key, p.op_key_epoch, p.op_kind
           FROM sandboxes p WHERE p.id = $8 FOR NO KEY UPDATE
     ),
     cur AS MATERIALIZED (
         SELECT o.* FROM s JOIN sandbox_execution o ON o.execution_sandbox_id = s.id
            FOR SHARE OF o
     ),
     minted AS MATERIALIZED (
         SELECT o.execution_sandbox_id AS minted_id,
                o.execution_active AS was_active,
                CASE
                    WHEN o.execution_generation IS NULL THEN 1
                    ELSE GREATEST(o.execution_generation + 1, ",
    crate::open_epoch!("s"),
    ")
                END AS generation
           FROM s JOIN cur o ON o.execution_sandbox_id = s.id
     ),
     opened AS (
         UPDATE sandboxes s_w SET ",
    crate::open_set!("s"),
    "
           FROM s
          WHERE s_w.id = s.id
            AND ",
    crate::open_guard!("s"),
    "
         RETURNING ",
    crate::open_returning!("s_w"),
    "
     ),
     claimed AS (
         UPDATE sandbox_execution SET ",
    crate::claim_set!(
        "TRUE",
        "minted.generation",
        "$9 || minted.generation::TEXT",
        "$10"
    ),
    "
           FROM minted, opened
          WHERE execution_sandbox_id = minted.minted_id
            AND NOT minted.was_active
         RETURNING ",
    crate::claim_returning!(),
    "
     )
     SELECT opened.opened_epoch, opened.opened_in, NOT minted.was_active AS claimed, r.*
       FROM opened CROSS JOIN minted
       CROSS JOIN LATERAL (
           SELECT * FROM claimed
           UNION ALL
           SELECT ",
    crate::claim_returning!(),
    "
             FROM cur
            WHERE minted.was_active
       ) r"
);

#[derive(sqlx::FromRow)]
struct OpenedClaim {
    opened_epoch: i64,
    opened_in: Option<String>,
    claimed: bool,
    #[sqlx(flatten)]
    record: ActiveExecutionRecord,
}

/// [`claim_creating`]'s update outside an open: `$1` the sandbox, `$2` its
/// [`crate::lifecycle_lease::fence_epoch`], `$3` whether the claim checks
/// the fence ([`crate::fence_row!`]) at it, `$4` the pod name prefix, `$5`
/// the namespace. The generation is [`mint_generation`]'s outside an open.
const MINT_AND_CLAIM_SQL: &str = crate::lease_sql!(
    "UPDATE sandbox_execution SET ",
    crate::claim_set!(
        "TRUE",
        "minted.generation",
        "$4 || minted.generation::TEXT",
        "$5"
    ),
    "
       FROM (SELECT p.id, p.hold_reason, p.lifecycle_epoch, p.op_kind
               FROM sandboxes p WHERE p.id = $1 FOR NO KEY UPDATE) s,
            (SELECT CASE
                        WHEN o.execution_generation IS NULL THEN 1
                        ELSE GREATEST(o.execution_generation + 1, COALESCE($2::BIGINT, 0))
                    END AS generation
               FROM sandbox_execution o
              WHERE o.execution_sandbox_id = $1) minted
      WHERE execution_sandbox_id = s.id
        AND NOT execution_active
        AND (NOT $3::BOOLEAN OR ",
    crate::fence_row!("s", "$2"),
    ")
      RETURNING ",
    crate::claim_returning!()
);

/// The `SET` items of a `creating` claim of sandbox row `sandboxes`
/// (unaliased or aliased, its columns unqualified), each landing only while
/// `$claim` holds and otherwise keeping the column as it is: the execution at
/// generation `$generation`, named `$pod_name` in `$pod_namespace` (SQL
/// expressions), becomes the active `creating` one. The execution it
/// replaces, if it recorded a node, moves that node to the end of
/// `stopped_residue_k8s_node_names`, and leaves what the supersession fence
/// needs of it in `superseded_below_generation` (when it materialized a pod)
/// and `replaced_generations` (when it was retired as `replaced`). Every
/// expression reads the row as it was before the update.
#[macro_export]
macro_rules! claim_set {
    ($claim:literal, $generation:literal, $pod_name:literal, $pod_namespace:literal) => {
        concat!(
            "execution_generation = CASE WHEN ",
            $claim,
            " THEN ",
            $generation,
            " ELSE execution_generation END,
             execution_active = CASE WHEN ",
            $claim,
            " THEN TRUE ELSE execution_active END,
             execution_pod_name = CASE WHEN ",
            $claim,
            " THEN ",
            $pod_name,
            " ELSE execution_pod_name END,
             execution_pod_namespace = CASE WHEN ",
            $claim,
            " THEN ",
            $pod_namespace,
            " ELSE execution_pod_namespace END,
             execution_pod_uid = CASE WHEN ",
            $claim,
            " THEN NULL ELSE execution_pod_uid END,
             execution_pod_ip = CASE WHEN ",
            $claim,
            " THEN NULL ELSE execution_pod_ip END,
             execution_k8s_node_name = CASE WHEN ",
            $claim,
            " THEN NULL ELSE execution_k8s_node_name END,
             execution_state = CASE WHEN ",
            $claim,
            " THEN 'creating' ELSE execution_state END,
             execution_created_at = CASE WHEN ",
            $claim,
            " THEN NOW() ELSE execution_created_at END,
             execution_updated_at = CASE WHEN ",
            $claim,
            " THEN NOW() ELSE execution_updated_at END,
             execution_terminated_at = CASE WHEN ",
            $claim,
            " THEN NULL ELSE execution_terminated_at END,
             execution_activation_attempt_id = CASE WHEN ",
            $claim,
            " THEN NULL ELSE execution_activation_attempt_id END,
             execution_activation_attempt_expires_at = CASE WHEN ",
            $claim,
            " THEN NULL ELSE execution_activation_attempt_expires_at END,
             execution_activation_attempt_target_state = CASE WHEN ",
            $claim,
            " THEN NULL ELSE execution_activation_attempt_target_state END,
             execution_route_activation_id = CASE WHEN ",
            $claim,
            " THEN NULL ELSE execution_route_activation_id END,
             execution_pod_materialized_at = CASE WHEN ",
            $claim,
            " THEN NULL ELSE execution_pod_materialized_at END,
             execution_runtime_upgrade_operation_id = CASE WHEN ",
            $claim,
            " THEN NULL ELSE execution_runtime_upgrade_operation_id END,
             execution_runtime_upgrade_target_environment_ref = CASE WHEN ",
            $claim,
            " THEN NULL ELSE execution_runtime_upgrade_target_environment_ref END,
             execution_runtime_upgrade_authorization_id = CASE WHEN ",
            $claim,
            " THEN NULL ELSE execution_runtime_upgrade_authorization_id END,
             ",
            $crate::execution_replacement_set!($claim)
        )
    };
}

/// The `SET` items that retire the current execution of sandbox row
/// `sandboxes` (its columns unqualified) while `$claim` holds, as a claim of
/// a newer generation does: the node it recorded moves to the end of
/// `stopped_residue_k8s_node_names`, and what the supersession fence needs of
/// it stays in `superseded_below_generation` (when it materialized a pod) and
/// `replaced_generations` (when it was retired as `replaced`). Every
/// expression reads the row as it was before the update. [`claim_set`] uses
/// it, and so does every fixture that replaces an execution without a claim,
/// with `$claim` `"TRUE"`.
#[macro_export]
macro_rules! execution_replacement_set {
    ($claim:literal) => {
        concat!(
            "stopped_residue_k8s_node_names = CASE
                 WHEN NOT (", $claim, ")
                   OR NULLIF(BTRIM(execution_k8s_node_name), '') IS NULL
                     THEN stopped_residue_k8s_node_names
                 ELSE array_remove(
                          stopped_residue_k8s_node_names,
                          BTRIM(execution_k8s_node_name)
                      ) || BTRIM(execution_k8s_node_name)
             END,
             superseded_below_generation = CASE
                 WHEN (", $claim, ")
                  AND (execution_pod_materialized_at IS NOT NULL
                       OR NULLIF(BTRIM(execution_pod_uid), '') IS NOT NULL)
                     THEN GREATEST(superseded_below_generation, execution_generation)
                 ELSE superseded_below_generation
             END,
             replaced_generations = CASE WHEN NOT (", $claim, ") THEN replaced_generations
                 ELSE ARRAY(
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
             END"
        )
    };
}

/// The `RETURNING` items of a `creating` claim, in
/// [`super::active_execution`]'s shape, over the claimed row.
#[macro_export]
macro_rules! claim_returning {
    () => {
        "execution_generation AS generation, execution_pod_name AS pod_name,
         NULL::TEXT AS pod_uid, FALSE AS pod_materialized,
         execution_state AS state, FALSE AS create_age_expired,
         execution_updated_at AS updated_at,
         execution_activation_attempt_id AS activation_attempt_id,
         execution_route_activation_id AS route_activation_id"
    };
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
    Ok(
        sqlx::query_as::<_, ActiveExecutionRecord>(crate::lease_sql!(
            "UPDATE sandbox_execution SET ",
            crate::claim_set!("TRUE", "$2", "$3", "$4"),
            "
           FROM (SELECT p.id FROM sandboxes p WHERE p.id = $1 FOR NO KEY UPDATE) s
          WHERE execution_sandbox_id = s.id
            AND NOT execution_active
            AND (execution_generation IS NULL OR execution_generation < $2)
          RETURNING ",
            crate::claim_returning!()
        ))
        .bind(sandbox_id)
        .bind(generation)
        .bind(pod_name)
        .bind(pod_namespace)
        .fetch_optional(executor.into_sqlx())
        .await?,
    )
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
        "UPDATE sandbox_execution sx_w SET execution_pod_uid = NULL,
                 execution_pod_ip = NULL,
                 execution_pod_materialized_at = COALESCE(
                     sx_w.execution_pod_materialized_at,
                     CASE WHEN NULLIF(BTRIM(sx_w.execution_pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NOT NULL THEN NOW() END
                 ),
                 execution_state = 'creating',
                 execution_updated_at = GREATEST(NOW(), clock_timestamp(), sx_w.execution_updated_at + INTERVAL '1 microsecond')
             FROM (SELECT p.id FROM sandboxes p WHERE p.id = $1 FOR NO KEY UPDATE) sandboxes WHERE sx_w.execution_sandbox_id = sandboxes.id AND id = $1
               AND sx_w.execution_active
               AND sx_w.execution_generation = $2
               AND sx_w.execution_activation_attempt_id IS NOT DISTINCT FROM $3
               AND sx_w.execution_pod_ip IS NULL
               AND sx_w.execution_state IN ('creating', 'created')"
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
