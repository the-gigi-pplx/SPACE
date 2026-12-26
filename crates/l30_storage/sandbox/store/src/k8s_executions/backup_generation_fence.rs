//! The internal API's `BeginArtifactBackup` execution-generation fence: the
//! share lock of the sandbox row, which holds the executions at and above a
//! capture's generation as the fence's supersession predicate reads them.
//!
//! The caller keeps its transaction, the snapshot insert that already holds
//! the sandbox row's key-share lock, and the supersession decision
//! (`pplx_space_sandbox_portability::execution_supersession`).

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId};
use pplx_space_sql_locator::sql;

/// One execution row as [`share_lock_from_generation`] reads it, decoded by
/// column name so a reordered `SELECT` can't swap two of the flags.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct FenceRow {
    pub generation: i64,
    pub active: bool,
    /// The execution was retired as `replaced`.
    pub replaced: bool,
    /// The execution recorded a pod: a materialization time or a non-blank
    /// pod UID.
    pub materialized: bool,
}

/// The supersession columns of a sandbox row, as [`share_lock_from_generation`]
/// reads them.
#[derive(Debug, sqlx::FromRow)]
struct SupersessionColumns {
    generation: Option<i64>,
    active: bool,
    replaced: bool,
    materialized: bool,
    superseded_below_generation: Option<i64>,
    replaced_generations: Vec<i64>,
}

impl SupersessionColumns {
    /// The execution rows the supersession predicate reads at and above
    /// `floor`: the current execution, and the replaced ones a claim folded
    /// into `superseded_below_generation` (a materialized one; the newest
    /// such) and `replaced_generations` (retired as `replaced`). One row per
    /// generation, as the table had.
    fn rows_from(self, floor: i64) -> Vec<FenceRow> {
        let mut rows = Vec::new();
        if let Some(generation) = self.generation.filter(|generation| *generation >= floor) {
            rows.push(FenceRow {
                generation,
                active: self.active,
                replaced: self.replaced,
                materialized: self.materialized,
            });
        }
        let below = self.superseded_below_generation;
        if let Some(generation) = below.filter(|generation| *generation >= floor) {
            rows.push(FenceRow {
                generation,
                active: false,
                replaced: self.replaced_generations.contains(&generation),
                materialized: true,
            });
        }
        rows.extend(
            self.replaced_generations
                .iter()
                .copied()
                .filter(|generation| *generation >= floor && Some(*generation) != below)
                .map(|generation| FenceRow {
                    generation,
                    active: false,
                    replaced: true,
                    materialized: false,
                }),
        );
        rows
    }
}

/// Lock the sandbox row, which holds its current execution and what the
/// supersession fence needs of the ones it replaced, `FOR SHARE`, and read
/// the executions at and above `generation`. The lock lasts until the
/// caller's transaction ends: it holds the row against a concurrent retire
/// or claim, and one that commits while this waits is re-read. The caller
/// must pass its open transaction.
pub async fn share_lock_from_generation<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    generation: ExecutionGeneration,
) -> Result<Vec<FenceRow>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let columns = sqlx::query_as::<_, SupersessionColumns>(sql!(
        "SELECT execution_generation AS generation,
                execution_active AS active,
                COALESCE(execution_state = 'replaced', FALSE) AS replaced,
                execution_pod_materialized_at IS NOT NULL OR NULLIF(BTRIM(execution_pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NOT NULL
                    AS materialized,
                superseded_below_generation,
                replaced_generations
           FROM (SELECT sp.*, sx.* FROM sandboxes sp JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) sandboxes
          WHERE id = $1
            FOR SHARE"
    ))
    .bind(sandbox_id)
    .fetch_optional(tx.into_sqlx())
    .await?;
    Ok(columns.map_or_else(Vec::new, |columns| columns.rows_from(generation.get())))
}

#[cfg(test)]
mod tests;
