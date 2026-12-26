//! Which sandbox rows and execution generations own a set of restore pods.

use pplx_space_postgres_pool::Executor;
use pplx_space_sql_locator::sql_concat;
use uuid::Uuid;

use crate::SandboxStoreError;

/// One sandbox row and one of its execution rows, or the row alone (with
/// `NULL` execution columns) when it has none in range. Decoded by column
/// name so a reordered `SELECT` can't swap two of the flags. `managed_by` and
/// `lifecycle` are read as text, for the caller to parse per row so one
/// unrecognized value can't fail the batch. When the LEFT JOIN found no
/// execution, `generation`, `active` and `replaced` are `NULL` and
/// `materialized` reads `FALSE`.
#[derive(Clone, Debug, PartialEq, Eq, sqlx::FromRow)]
pub struct RestorePodOwnerRow {
    pub id: Uuid,
    pub managed_by: String,
    pub lifecycle: String,
    pub generation: Option<i64>,
    pub active: Option<bool>,
    /// The execution's state is `replaced`.
    pub replaced: Option<bool>,
    /// The execution's pod was materialized or bound a pod UID.
    pub materialized: Option<bool>,
}

/// For each of `sandbox_ids`, paired by position with the lowest pod
/// generation scanned for it in `floor_generations`: one row per execution
/// that is active or at or above its floor, or one with `NULL` execution
/// columns when there is none. The row holds the current execution; the
/// replaced ones come from what their claims folded into
/// `superseded_below_generation` and `replaced_generations`, one row per
/// generation. A single statement, so the active execution
/// and the rows above the floor come from one snapshot. Read-only and
/// unlocked.
///
/// `lifecycle <> 'deleted'` excludes soft-delete **tombstone** rows, which the
/// control plane retains until tombstone retention hard-deletes them, so a
/// deleted sandbox's pod reads as having no owning row.
pub async fn list(
    executor: impl Executor<'_>,
    sandbox_ids: &[Uuid],
    floor_generations: &[i64],
) -> Result<Vec<RestorePodOwnerRow>, SandboxStoreError> {
    Ok(sqlx::query_as::<_, RestorePodOwnerRow>(sql_concat!("SELECT s.id, s.managed_by, s.lifecycle,
                    e.generation, e.active, e.replaced, e.materialized
               FROM UNNEST($1::uuid[], $2::bigint[]) AS p(sandbox_id, floor_generation)
               JOIN (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) s ON s.id = p.sandbox_id
               LEFT JOIN LATERAL (
                   SELECT s.execution_generation AS generation,
                          s.execution_active AS active,
                          s.execution_state = 'replaced' AS replaced,
                          s.execution_pod_materialized_at IS NOT NULL
                              OR NULLIF(BTRIM(s.execution_pod_uid), '') IS NOT NULL AS materialized
                    WHERE ", pplx_space_sandbox_execution::k8s_execution!("s"), "
                      AND (s.execution_active OR s.execution_generation >= p.floor_generation)
                   UNION ALL
                   SELECT s.superseded_below_generation, FALSE,
                          s.superseded_below_generation = ANY (s.replaced_generations), TRUE
                    WHERE s.superseded_below_generation >= p.floor_generation
                   UNION ALL
                   SELECT g, FALSE, TRUE, FALSE
                     FROM UNNEST(s.replaced_generations) AS g
                    WHERE g >= p.floor_generation
                      AND g IS DISTINCT FROM s.superseded_below_generation
               ) e ON TRUE
              WHERE s.lifecycle <> 'deleted'"))
    .bind(sandbox_ids)
    .bind(floor_generations)
    .fetch_all(executor.into_sqlx())
    .await?)
}
