//! A sandbox delete's writes: the `deleting` intent, the compensation that
//! puts the previous lifecycle back when the delete fails, and the hard
//! delete of the row with the dependents it clears in the same transaction
//! (observed state, reconcile state and claimed warm-pool slots are deleted,
//! and snapshot storage locations are detached). The observed state and the
//! reconcile state's observed-status and condition rows are
//! `pplx-space-sandbox-teardown`'s, and its queued refs
//! `pplx-space-cluster-trigger-queue`'s; teardown's verbs delete all of them in
//! the same transaction.
//!
//! The intent, its compensation and the final row delete pass the lifecycle
//! lease ([`lifecycle_lease::fence_epoch`]), each in its own statement: under
//! a stale epoch, or outside an operation while one is open, the intent and
//! the row delete fail with [`lifecycle_lease::FENCE_REFUSED_SQLSTATE`] and
//! the compensation matches nothing. The row delete takes the lease with it
//! (`ON DELETE CASCADE`), which closes the delete's operation.

use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_teardown::{
    delete_reconcile_state_for_elements, observed_states, sandbox_reconcile_cleanup_refs,
};
use pplx_space_sql_locator::{sql, sql_concat};
use time::OffsetDateTime;

use crate::lifecycle_lease;
use crate::lifecycle_lease::first_write::Resolved;

use crate::StoredSandboxLifecycle;

/// Record a caller's delete intent: set `sandboxes.lifecycle` to `deleting`.
/// An **intent** write. A missing row writes nothing and is not an error.
///
/// It has no lifecycle predicate and overwrites whatever lifecycle the row
/// holds. The caller supplies every guard, in the same transaction: the
/// fork-source lifecycle lock, the check that no fork of the sandbox is
/// queued or running, the row's `FOR UPDATE` read, which returns the
/// lifecycle to restore if the delete fails, and the check under that lock
/// that no memory drop holds the row sealed ([`crate::memory_drop::sealed`]).
/// Writing `deleting` would clear the seal under a drop mid-copy, so the
/// API's delete refuses a sealed row as retryable. The API's delete parses that
/// read as a [`SandboxLifecycle`], which has no `deleted` variant, so those
/// rows are refused before this write
/// runs; a caller that skips the parse would overwrite them.
///
/// Once committed, `deleting` fences some writers and not others. Fork
/// admission, the API's wake-completion compare-and-set
/// (`complete_wake_lifecycle`), its post-action stamps
/// ([`crate::lifecycle_lease`]) and its pooled post-wake update refuse the row.
/// Re-asserting `deleting` on a row already in `deleting` advances
/// `lifecycle_changed_at` past any prior create-rollback delete claim
/// ([`crate::create::CreateRollbackDeleteClaim`]) so rollback compensation
/// cannot revert an explicit delete's intent. Other writers can still move it
/// off `deleting` (see [`restore_lifecycle_from_deleting`]).
///
/// The caller must pass its open transaction.
pub async fn mark_deleting<C>(tx: &mut C, sandbox_id: SandboxId) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    // A deferred delete opens here, in its intent's own update.
    if let Some(mut first) = lifecycle_lease::first_write::take(sandbox_id) {
        loop {
            let opened: Result<Option<(i64, Option<String>)>, DbError> = first
                .bind(sqlx::query_as(sqlx::AssertSqlSafe(
                    OPEN_AND_MARK_DELETING_SQL.as_str(),
                )))
                .bind(sandbox_id)
                .fetch_optional((&mut *tx).into_sqlx())
                .await
                .map_err(DbError::from);
            match first.resolve_in(&mut *tx, sandbox_id, opened, None).await? {
                Resolved::Opened | Resolved::Missed => return Ok(()),
                Resolved::Retry(again) => first = again,
            }
        }
    }
    lifecycle_lease::open_pending(&mut *tx, sandbox_id).await?;
    let marked = sqlx::query(crate::lease_sql!(concat!(
        "UPDATE sandboxes
         SET ",
        mark_deleting_set!(),
        "
         WHERE id = $1
           AND ",
        crate::fence_row!("sandboxes", "$2")
    )))
    .bind(sandbox_id)
    .bind(lifecycle_lease::fence_epoch(sandbox_id))
    .execute((&mut *tx).into_sqlx())
    .await?;
    // The fence is the row count: the update's only other test is the id,
    // so a row it left alone is one the lease refused, which raises the
    // refusal as the check in the statement did. A gone row isn't one.
    if marked.rows_affected() == 0 {
        lifecycle_lease::refuse_if_present(&mut *tx, sandbox_id).await?;
    }
    Ok(())
}

/// [`mark_deleting`]'s `SET` items.
macro_rules! mark_deleting_set {
    () => {
        "lifecycle = 'deleting',
             lifecycle_changed_at = CASE
                 WHEN lifecycle = 'deleting'
                 THEN GREATEST(NOW(), lifecycle_changed_at + INTERVAL '1 microsecond')
                 ELSE NOW()
             END"
    };
}
use mark_deleting_set;

/// [`mark_deleting`]'s update when it opens the operation: `$1` to `$7` the
/// open ([`lifecycle_lease::first_write::FirstOpen::bind`]), `$8` the
/// sandbox.
static OPEN_AND_MARK_DELETING_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    sql!(concat!(
        "UPDATE sandboxes s SET ",
        mark_deleting_set!(),
        ", ",
        crate::open_set!("s"),
        "
          WHERE s.id = $8
            AND ",
        crate::open_guard!("s"),
        "
         RETURNING ",
        crate::open_returning!("s")
    ))
});

#[derive(sqlx::FromRow)]
pub struct DeletePreconditionRow {
    #[sqlx(try_from = "String")]
    pub lifecycle: StoredSandboxLifecycle,
    pub lifecycle_changed_at: OffsetDateTime,
    pub managed_by: SubstrateKind,
    /// Seconds since `lifecycle_changed_at` by the database clock.
    pub lifecycle_age_secs: i64,
    #[sqlx(json, rename = "auto_lifecycle_json")]
    pub auto_lifecycle: AutoLifecyclePolicy,
}

/// Read the locked lifecycle, its stamp and age, and the stored policy for a
/// guarded delete. The caller passes its open transaction; the row lock lasts
/// until it ends.
pub async fn lock_delete_precondition<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
) -> Result<Option<DeletePreconditionRow>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_as(sql!(
        "SELECT lifecycle, lifecycle_changed_at, managed_by,
                GREATEST(0, FLOOR(EXTRACT(EPOCH FROM NOW() - lifecycle_changed_at)))::BIGINT
                    AS lifecycle_age_secs,
                auto_lifecycle_json
           FROM sandboxes WHERE id = $1 FOR UPDATE"
    ))
    .bind(sandbox_id)
    .fetch_optional(tx.into_sqlx())
    .await?)
}

/// Whether the sandbox has an active Kubernetes execution.
///
/// Check after locking the sandbox, in a fresh statement: execution claims
/// take the same parent lock but may insert a child without updating the parent.
pub async fn has_active_execution(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar(sql_concat!(
        "SELECT EXISTS (
             SELECT 1 FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) sandboxes WHERE id = $1 AND execution_active AND ",
        pplx_space_sandbox_execution::k8s_execution!("sandboxes"),
        "
         )"
    ))
    .bind(sandbox_id)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Compensate a failed delete: put `lifecycle` back on a row still in
/// `deleting`, unless an unsettled runtime-upgrade dispatch still owns the row.
/// An **operation step**. Returns whether the row was restored.
///
/// Guarded by `lifecycle = 'deleting'` and the absence of an unsettled
/// runtime-upgrade dispatch. Refusing to restore while a dispatch is unsettled
/// prevents a failed unconditional delete (whose `mark_deleting` cleared the
/// restore lease via trigger) from bouncing the row back to `restoring` with a
/// `NULL` lease while an upgrade is still in flight. The API's compensations
/// run it on the pool after the intent's transaction has committed, with no row
/// lock held, so `false` means no row with this id is in `deleting` or an
/// unsettled runtime-upgrade dispatch owns it. Telling those apart is the
/// caller's job.
pub async fn restore_lifecycle_from_deleting(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    lifecycle: SandboxLifecycle,
) -> Result<bool, DbError> {
    let changed = sqlx::query(crate::lease_sql!(
        "UPDATE sandboxes
         SET lifecycle = $2
         WHERE id = $1
           AND lifecycle = 'deleting'
           AND (
               SELECT 1
                 FROM sandbox_runtime_upgrade_dispatches d
                WHERE d.sandbox_id = sandboxes.id
                  AND d.settled_at IS NULL
           ) IS NULL
           AND ",
        crate::fence_row!("sandboxes", "$3")
    ))
    .bind(sandbox_id)
    .bind(lifecycle.as_str())
    .bind(lifecycle_lease::fence_epoch(sandbox_id))
    .execute(executor.into_sqlx())
    .await?
    .rows_affected();
    Ok(changed == 1)
}

/// Delete a central sandbox and every non-FK reconcile row in one transaction.
///
/// Writes an **operation step**: it is the last step of each caller's
/// teardown or rollback. It has no lifecycle predicate of its own; each
/// caller decides the sandbox may go and keeps the locks and transaction that
/// decision rests on. A missing `sandboxes` row is not an error, and no
/// statement checks a row count: the row delete then matches nothing, but the
/// statements keyed by the sandbox id (observed state, reconcile state,
/// claimed warm-pool slots) still remove any rows left for it.
///
/// Reconcile queue, observed-status, and condition rows are not foreign-keyed
/// to `sandboxes`, so callers must remove them explicitly. Snapshot storage
/// locations intentionally survive their snapshot: detach and timestamp them
/// first so the S3 orphan sweeper can reclaim the bytes after snapshot rows
/// cascade. Several API, controller and receipt-consumer delete paths share
/// this helper. Others still write their own statements (the API's
/// create-failure and create-rollback deletes, tombstone retention,
/// internal-api's absent-stopped publish), so a cleanup rule added here does
/// not reach them.
///
/// Every statement here is a plain `UPDATE`/`DELETE` — no `NOWAIT`, no lock
/// bound. That is fine for the callers that open a fresh transaction per
/// sandbox, because there is nothing else of theirs to block. A caller that
/// already holds unrelated row locks in the same transaction, such as one
/// draining a batch of sandboxes, has to bound its own waits first (a
/// transaction-local `lock_timeout`) and classify the resulting `55P03` as
/// retryable; otherwise one contended row stalls everything it holds.
///
/// The caller must pass its open transaction.
pub async fn delete_with_dependents<C>(tx: &mut C, sandbox_id: SandboxId) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let cleanup_refs = sandbox_reconcile_cleanup_refs(sandbox_id);
    observed_states::delete(&mut *tx, sandbox_id).await?;
    delete_reconcile_state_for_elements(&mut *tx, &cleanup_refs).await?;
    sqlx::query(sql!(
        "UPDATE snapshot_storage_locations
         SET snapshot_id = NULL, orphaned_at = NOW()
         WHERE snapshot_id IN (SELECT id FROM snapshots WHERE sandbox_id = $1)"
    ))
    .bind(sandbox_id.as_uuid())
    .execute((&mut *tx).into_sqlx())
    .await?;
    // Warm-pool slot receipts are not foreign-keyed to `sandboxes` either
    // (the reservation predates the sandbox row), and a receipt whose sandbox
    // row is gone is unreachable by the suspended-fossil drain, which joins
    // on the sandbox row. Retire it with the sandbox; the state guard inside
    // the verb leaves open (`warming`/`ready`) and `cleanup_pending` slots
    // alone.
    pplx_space_cluster_pool::WarmPoolStore::delete_claimed_slots_for_retired_executions(
        &mut *tx,
        &[sandbox_id],
    )
    .await?;
    // A delete finalizing under a superseded lease epoch must not erase the
    // row, and with it the newer lease, after a takeover; the fence raises
    // and the caller's transaction rolls back everything above.
    let deleted = sqlx::query(crate::lease_sql!(concat!(
        "DELETE FROM sandboxes
          WHERE id = $1
            AND ",
        crate::fence_row!("sandboxes", "$2")
    )))
    .bind(sandbox_id.as_uuid())
    .bind(lifecycle_lease::fence_epoch(sandbox_id))
    .execute((&mut *tx).into_sqlx())
    .await?;
    // The fence is the row count, as in [`mark_deleting`].
    if deleted.rows_affected() == 0 {
        lifecycle_lease::refuse_if_present(&mut *tx, sandbox_id).await?;
    }
    // The lease is the row's own columns, so the delete closed it.
    lifecycle_lease::note_closed(sandbox_id, true);
    Ok(())
}
