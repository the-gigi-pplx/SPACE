//! Rows that hold `created`, which isn't a golden state: a create that never
//! finished. An earlier release left them, and a node's activation rollback
//! whose receipt targets `created` still does
//! ([`crate::quarantine::converge_activation_rollback`]). The API refuses to
//! wake one, and [`adopt_legacy_created`], only when an operator turns it on,
//! turns it into an expired `create` the reconciler discards (the row
//! deleted, any pod torn down). Nothing treats such a row as a live sandbox.

use std::sync::LazyLock;

use pplx_space_postgres_pool::{Db, Executor as _};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;

use super::{LeaseError, idle_write};

/// The owner [`adopt_legacy_created`] records on the creates it opens. A
/// takeover replaces it, so it only names the opener; the origin `created`
/// is what marks an adopted create for good.
pub const LEGACY_CREATED_OWNER: &str = "legacy-created";

/// Serializes [`adopt_legacy_created`] across reconciler replicas, so each
/// one's count of outstanding adoptions sees every other's that committed.
const ADOPT_LOCK_SQL: &str = sql!(
    "SELECT pg_advisory_xact_lock(hashtextextended('golden-lifecycle-adopt-legacy-created', 0))"
);

/// Each adopted row keeps `created`, so what refuses an unfinished create
/// (a wake, a runtime verb, spaced access, a port exposure) still refuses
/// it until the discard marks it `deleting`, and gets a `create` open at
/// origin `created` whose deadline passed when it opened, owned by
/// [`LEGACY_CREATED_OWNER`]. [`idle_write`]'s epoch bump opens it, so the
/// reconciler's takeover of the expired create discards it
/// ([`pplx_space_golden_lifecycle::classify::Repair::DiscardCreate`]). A
/// takeover keeps the origin, and no other create opens from `created` (a
/// create opens on a row born `creating`, or a claim's `paused`), so
/// `op_kind = 'create' AND op_origin = 'created'` counts the adoptions not
/// yet discarded, whoever holds them now. With `$3` false, a row naming no
/// node is left alone.
static ADOPT_LEGACY_CREATED_SQL: LazyLock<String> = LazyLock::new(|| {
    idle_write(
        sql!(
            "WITH page AS (
                 SELECT id
                   FROM sandboxes
                  WHERE LOWER(TRIM(lifecycle)) = 'created'
                    AND op_kind IS NULL
                    AND hold_reason IS NULL
                    AND ($2::TEXT IS NULL OR managed_by = $2)
                    AND ($3::BOOL OR COALESCE(active_node_id, target_node_id) IS NOT NULL)
                  ORDER BY id
                  LIMIT GREATEST(0, $1 - (
                      SELECT count(*)
                        FROM sandboxes
                       WHERE op_kind = 'create'
                         AND op_origin = 'created'
                         AND ($2::TEXT IS NULL OR managed_by = $2)
                  ))
                    FOR NO KEY UPDATE SKIP LOCKED
             )
             UPDATE sandboxes
                SET op_kind = 'create',
                    op_owner = 'legacy-created',
                    op_origin = 'created',
                    op_opened_at = clock_timestamp(),
                    op_deadline = clock_timestamp() - make_interval(secs => 1),
                    op_key = NULL,
                    op_join = NULL
               FROM page
              WHERE sandboxes.id = page.id
                AND LOWER(TRIM(sandboxes.lifecycle)) = 'created'
          RETURNING sandboxes.id"
        ),
        "sandboxes",
    )
});

/// Adopts rows still `created` with no operation open and no hold (of
/// `managed_by`'s substrate, or any with `None`) as expired creates for the
/// reconciler's create discard, until `limit` adoptions are outstanding:
/// adopted creates not yet discarded count against it, those awaiting a
/// report or already taken over included. The count and the adoption run
/// under one advisory lock, so replicas together never hold more than
/// `limit`. Only with `unplaced` does it adopt a row naming no node (no
/// `active_node_id` or `target_node_id`): a substrate whose teardown goes
/// through the node holding the sandbox (Direct) couldn't tear one down, so
/// its discard would fail and quarantine it. Returns how many it adopted. A
/// background write: a row an operation or a hold reached first is skipped.
pub async fn adopt_legacy_created(
    db: &Db,
    limit: i64,
    managed_by: Option<&str>,
    unplaced: bool,
) -> Result<usize, LeaseError> {
    let mut tx = db.begin().await?;
    sqlx::query(ADOPT_LOCK_SQL)
        .execute((&mut tx).into_sqlx())
        .await?;
    let adopted: Vec<SandboxId> =
        sqlx::query_scalar(sqlx::AssertSqlSafe(ADOPT_LEGACY_CREATED_SQL.as_str()))
            .bind(limit)
            .bind(managed_by)
            .bind(unplaced)
            .fetch_all((&mut tx).into_sqlx())
            .await?;
    tx.commit().await?;
    Ok(adopted.len())
}
