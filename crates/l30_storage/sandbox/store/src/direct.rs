//! The Direct substrate's statements on `sandboxes`. This module holds its
//! guarded writes: the restore's claim, renewal, release and
//! completion, the placement an owned restore receipt records, and the
//! adoption of a live node record by a row with no active node. Beside them
//! are the owner's row lock ([`lock_restore_lease_owner`]) and the two
//! unlocked reads of another operation's remaining time by the database clock that a
//! restore takes before and after its claim ([`unexpired_restore_lease`],
//! [`floored_restore_lease`]). Its child modules hold this crate's other
//! statements that join the Direct-only tables, each named for the question
//! it answers, whatever their caller; `pattern_ratchet.direct_tables` lets
//! this module and its children name those tables.
//!
//! The adoption's guard also reads the Direct-only route-identity and
//! provenance tables. The substrate takes the row lock and reads them with
//! [`adoption::lock_live_adoption_candidate`], one statement, first in the
//! adoption's transaction, decides from what it read and passes that;
//! [`adopt_live_execution`] guards on the row's own columns.
//!
//! The substrate keeps everything around them: the route-identity writes
//! beside the receipt placement, the adoption's decision from the generations
//! it read, the transactions, and the lease's duration. Each function runs on
//! the executor its caller passes, so it composes into the caller's
//! transaction when there is one; the lock verbs take the caller's
//! transaction or connection, so their locks last until the caller's
//! transaction ends. The two reads run on the pool, so `NOW()` is each read's
//! own instant. A guarded write that matches no row returns `false` (or
//! `None`), whether another writer won or the row never met the guard; the
//! caller decides what that means.
//!
//! A restore owns its row by the lifecycle-lease epoch its claim landed at
//! ([`ClaimedRestoreLease::epoch`]); every later owner check compares the
//! lease against it, so a takeover (which bumps the epoch) ends ownership
//! without a token of its own on `sandboxes`.
//!
//! The restore lease's claim, end and completion, and the live adoption,
//! also pass the lifecycle lease ([`crate::lifecycle_lease::fence_epoch`]):
//! under a stale epoch, or outside an operation while one is open, they match
//! nothing.

use std::sync::LazyLock;

use pplx_space_accounts::NodeId;
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_portability::restore_revert_forfeits_source_window;

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;

use crate::lifecycle_lease;

use crate::restore_lease::{RestoreClaimError, RestoreClaimHandle};

pub mod adoption;
pub mod node_endpoints;
pub mod restore_candidates;
pub mod route_reads;
pub mod sandbox_listing;
pub mod service_route_reset;

/// The lifecycle epoch of Direct sandbox `sandbox_id`: the highest
/// execution generation any reservation can have taken, since generations
/// and epochs are one clock. `None` when there's no such row. Run it on a
/// transaction that already locked the row to read the epoch it holds.
pub async fn reserved_generation(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<i64>, DbError> {
    Ok(sqlx::query_scalar::<_, i64>(sql!(
        "SELECT s.lifecycle_epoch FROM sandboxes s WHERE s.id = $1 AND s.managed_by = $2"
    ))
    .bind(sandbox_id)
    .bind(SubstrateKind::Space)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// The restore [`claim_restore_lease`] claimed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimedRestoreLease {
    /// The lifecycle-lease epoch the claim landed at: the restore's
    /// operation's own, which every later owner check compares against.
    pub epoch: i64,
    /// Whether the row was already `restoring` (a restore whose operation
    /// ended, taken over) rather than `suspended`.
    pub restore_retry: bool,
}

/// Operation step: claims the Direct restore, moving the row to `restoring`
/// under the caller's lifecycle operation, whose epoch owns it from here on.
/// Returns `None` when nothing was claimed.
///
/// Guarded in the statement: the row must be `suspended` or `restoring`
/// (compared case- and whitespace-insensitively), with no unsettled runtime
/// upgrade dispatch, under the lifecycle lease.
/// Outside an operation (an implicit wake's restore) the claim bumps the
/// epoch past the row's own and its execution's generation
/// ([`epoch_floor!`](crate::epoch_floor)), as an open would: the restore's
/// activations run at that epoch
/// ([`activation_generation`](lifecycle_lease::activation_generation)), newer
/// than any generation before them, and a restore claimed earlier no longer
/// owns the row.
/// The candidate row is locked by the statement's own `FOR UPDATE`, so the
/// guard and the write see the same row version; on a fresh `suspended ->
/// restoring` claim, [`crate::restore_lease::commit_fresh_restore_claim`]
/// advances `lifecycle_changed_at` past any lock wait before committing, or
/// rolls the claim back and returns
/// [`RestoreClaimError::CaptureAheadOfClock`], which is retryable.
pub async fn claim_restore_lease_checked(
    executor: impl RestoreClaimHandle<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<ClaimedRestoreLease>, RestoreClaimError> {
    let mut tx = executor.begin_claim().await?;
    // A deferred restore opens here, in the claim's own commit, from the
    // lifecycles the claim takes.
    tx.open_pending_from(sandbox_id, &["suspended", "restoring"])
        .await?;
    let claimed = sqlx::query_as::<_, (i64, bool)>(crate::lease_sql!(
        "WITH candidate AS (
                 SELECT id,
                        LOWER(TRIM(lifecycle)) = 'restoring' AS restore_retry
                   FROM sandboxes
                  WHERE id = $1
                    AND LOWER(TRIM(lifecycle)) IN ('suspended', 'restoring')
                    AND (
                        SELECT 1
                          FROM sandbox_runtime_upgrade_dispatches d
                         WHERE d.sandbox_id = sandboxes.id
                           AND d.settled_at IS NULL
                    ) IS NULL
                    AND ",
        crate::fence_row!("sandboxes", "$2"),
        "
                  FOR UPDATE
             )
             UPDATE sandboxes s
                SET lifecycle = 'restoring',
                    lifecycle_epoch = CASE WHEN $2::BIGINT IS NULL THEN ",
        crate::epoch_floor!("s"),
        " ELSE s.lifecycle_epoch END
               FROM candidate c
              WHERE s.id = c.id
          RETURNING s.lifecycle_epoch, c.restore_retry"
    ))
    .bind(sandbox_id)
    .bind(lifecycle_lease::fence_epoch(sandbox_id))
    .fetch_optional(tx.as_sqlx())
    .await
    .map_err(DbError::from)?;
    if let Some((_, false)) = claimed {
        crate::restore_lease::commit_fresh_restore_claim(tx, sandbox_id).await?;
    } else {
        tx.end(true).await?;
    }
    Ok(claimed.map(|(epoch, restore_retry)| ClaimedRestoreLease {
        epoch,
        restore_retry,
    }))
}

/// Delegates to [`claim_restore_lease_checked`].
pub async fn claim_restore_lease(
    exec: impl RestoreClaimHandle<'_>,
    id: SandboxId,
) -> Result<Option<ClaimedRestoreLease>, DbError> {
    Ok(claim_restore_lease_checked(exec, id).await?)
}

/// Operation step: ends a Direct restore that did not complete. Returns
/// whether the restore still owned the row.
///
/// Guarded by `epoch` (the claim's) and `lifecycle = 'restoring'`. A first
/// attempt (`restore_retry` false) returns the row to `suspended`, unless
/// reverting would forfeit the pre-claim restore source window
/// ([`restore_revert_forfeits_source_window`]), in which case it keeps
/// `lifecycle = 'restoring'` so `lifecycle_changed_at` continues to bound the
/// retry source window. A retry leaves the row as it was: it was already
/// `restoring` when it was claimed; the write still matches and still fires
/// the row's update triggers. Ownership ends with the restore's operation.
pub async fn release_restore_lease(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    restore_epoch: i64,
    restore_retry: bool,
) -> Result<bool, DbError> {
    end_restore_lease(executor, sandbox_id, restore_epoch, restore_retry).await
}

/// Operation step: ends an undispatched Direct restore, as
/// [`release_restore_lease`]: no worker was asked, and nothing outlives the
/// restore's operation to expire.
pub async fn release_undispatched_restore_lease(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    restore_epoch: i64,
    restore_retry: bool,
) -> Result<bool, DbError> {
    end_restore_lease(executor, sandbox_id, restore_epoch, restore_retry).await
}

async fn end_restore_lease(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    restore_epoch: i64,
    restore_retry: bool,
) -> Result<bool, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let forfeits = restore_revert_forfeits_source_window("sandboxes");
        sql!(
            format!(
                "UPDATE sandboxes SET lifecycle = CASE WHEN $3 OR {forfeits} THEN lifecycle ELSE 'suspended' END WHERE id = $1 AND {owns} AND lifecycle = 'restoring' AND {allows}",
                owns = crate::epoch_owns!("sandboxes", "$2"),
                allows = crate::fence_row!("sandboxes", "$4"),
            )
            .as_str()
        )
    });
    let q = sqlx::query(sqlx::AssertSqlSafe(QUERY.as_str()));
    let q = q.bind(sandbox_id).bind(restore_epoch).bind(restore_retry);
    Ok(q.bind(lifecycle_lease::fence_epoch(sandbox_id))
        .execute(executor.into_sqlx())
        .await?
        .rows_affected()
        == 1)
}

/// Operation step: extends the Direct restore's lifecycle operation to at
/// least `lease_seconds` from the database clock. Returns whether `epoch`
/// still held it inside its deadline (or, claimed outside any operation,
/// still owns the row: see
/// [`renew_live`](lifecycle_lease::renew_live)): a takeover bumps the epoch, so a
/// superseded restore can't renew, nor treat the renewal as leave to clean
/// up its source.
pub async fn renew_restore_lease(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    restore_epoch: i64,
    lease_seconds: i64,
) -> Result<bool, DbError> {
    lifecycle_lease::renew_live(executor, sandbox_id, restore_epoch, lease_seconds).await
}

/// Operation step: completes a Direct restore, moving the row to `started`
/// and `on_node`. Returns whether the restore still owned the row.
///
/// Guarded by `epoch` (the claim's), `lifecycle = 'restoring'` (a move out of
/// `restoring` ends the restore, as the retired token's clearing did) and the
/// caller's lifecycle fence. It does not set the active node; the receipt placement
/// ([`place_owned_restore_receipt`]) did that earlier under the same epoch.
pub async fn complete_restore_lease(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    restore_epoch: i64,
) -> Result<bool, DbError> {
    let completed = sqlx::query(crate::lease_sql!(
        "UPDATE sandboxes
                SET lifecycle = 'started',
                    placement = 'on_node'
              WHERE id = $1
                AND LOWER(TRIM(lifecycle)) = 'restoring'
                AND ",
        crate::epoch_owns!("sandboxes", "$2"),
        "
                AND ",
        crate::fence_row!("sandboxes", "$3")
    ))
    .bind(sandbox_id)
    .bind(restore_epoch)
    .bind(lifecycle_lease::fence_epoch(sandbox_id))
    .execute(executor.into_sqlx())
    .await?;
    Ok(completed.rows_affected() == 1)
}

/// Returns whether the Direct restore at `epoch` still owns the row, and
/// when it does, holds the row's `FOR UPDATE` lock until the caller's
/// transaction ends. The guard is inside the locking statement, so `false`
/// means the lease moved past `epoch`, the row left `restoring`, or it no
/// longer exists.
///
/// The lease owner takes it before persisting a restore receipt's route
/// identity and placement ([`place_owned_restore_receipt`]) in the same
/// transaction. The caller must pass its open transaction.
pub async fn lock_restore_lease_owner<C>(
    connection: &mut C,
    sandbox_id: SandboxId,
    restore_epoch: i64,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let owns_restore = sqlx::query_scalar::<_, bool>(crate::lease_sql!(
        "SELECT TRUE
               FROM sandboxes s
              WHERE s.id = $1
                AND LOWER(TRIM(s.lifecycle)) = 'restoring'
                AND ",
        crate::epoch_owns!("s", "$2"),
        "
              FOR UPDATE OF s"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(restore_epoch)
    .fetch_optional((&mut *connection).into_sqlx())
    .await?;
    Ok(owns_restore.is_some())
}

/// Observed projection: places the row on the node whose restore receipt the
/// lease owner just persisted, as both its active and target node. Returns
/// whether the restore still owned the row.
///
/// Guarded by `epoch` alone, with no lifecycle predicate: the caller holds
/// the row lock [`lock_restore_lease_owner`] took while re-checking the same
/// epoch, and persists the receipt's route identity in the same transaction.
/// The caller must pass its open transaction.
pub async fn place_owned_restore_receipt<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    node_id: NodeId,
    restore_epoch: i64,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let placed = sqlx::query(crate::lease_sql!(
        "UPDATE sandboxes
                SET active_node_id = $2,
                    target_node_id = $2,
                    placement = 'on_node',
                    placement_changed_at = NOW()
              WHERE id = $1
                AND ",
        crate::epoch_owns!("sandboxes", "$3")
    ))
    .bind(sandbox_id)
    .bind(node_id)
    .bind(restore_epoch)
    .execute(tx.into_sqlx())
    .await?;
    Ok(placed.rows_affected() == 1)
}

/// Observed projection: places a Direct row with no active node back on the
/// node still running its execution, as both its active and target node.
/// Returns whether the row was placed.
///
/// The caller decides from the Direct route identity and provenance rows that
/// `node_id` runs the execution to adopt, and passes two facts derived from
/// them: `one_generation`, that the route identity, the execution and the last
/// reservation are one generation, and `started_now`, that the execution is
/// started and is the route identity's. It holds the row lock while it reads
/// them, in the transaction this runs in.
///
/// Guarded on the row's own columns: Direct's row, no active node, still in
/// `read_lifecycle` (compared case- and whitespace-insensitively), no live
/// operation but the caller's own, and either a row not `restoring` or
/// `one_generation`. The row becomes `started` only when `started_now`;
/// otherwise it keeps its lifecycle. It also
/// lands only under the lifecycle lease: inside the wake's operation while
/// the lease is still at its epoch, outside one while no operation is open
/// and no hold is set, so a wake the reconciler took over can't publish the
/// placement. The caller must pass its open transaction.
pub async fn adopt_live_execution<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    node_id: NodeId,
    read_lifecycle: SandboxLifecycle,
    one_generation: bool,
    started_now: bool,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let adopted = sqlx::query(crate::lease_sql!(
        "UPDATE sandboxes
                SET active_node_id = $2,
                    target_node_id = $2,
                    placement = 'on_node',
                    placement_changed_at = NOW(),
                    lifecycle = CASE WHEN $5 THEN 'started' ELSE lifecycle END
              WHERE id = $1
                AND managed_by = $6
                AND active_node_id IS NULL
                AND LOWER(TRIM(lifecycle)) = $3
                AND ",
        crate::no_foreign_live_op!("sandboxes", "$7"),
        "
                AND (LOWER(TRIM(lifecycle)) <> 'restoring' OR $4)
                AND (
                    SELECT 1
                      FROM sandbox_runtime_upgrade_dispatches d
                     WHERE d.sandbox_id = sandboxes.id
                       AND d.settled_at IS NULL
                ) IS NULL
                AND ",
        crate::fence_row!("sandboxes", "$7")
    ))
    .bind(sandbox_id)
    .bind(node_id)
    .bind(read_lifecycle.as_str())
    .bind(one_generation)
    .bind(started_now)
    .bind(SubstrateKind::Space)
    .bind(lifecycle_lease::fence_epoch(sandbox_id))
    .execute(tx.into_sqlx())
    .await?;
    Ok(adopted.rows_affected() == 1)
}

/// A row's lifecycle and the seconds another live lifecycle operation on it
/// has left, as [`unexpired_restore_lease`] reads them.
#[derive(Debug, Clone, PartialEq)]
pub struct UnexpiredRestoreLease {
    /// Raw `sandboxes.lifecycle`; the caller parses it.
    pub lifecycle: String,
    /// Seconds left on that operation by the database clock; `None` when no
    /// operation but the caller's own is open inside its deadline.
    pub remaining_seconds: Option<f64>,
}

/// A row's lifecycle and the seconds another lifecycle operation on it has
/// left, floored at zero, as [`floored_restore_lease`] reads them.
#[derive(Debug, Clone, PartialEq)]
pub struct FlooredRestoreLease {
    /// Raw `sandboxes.lifecycle`; the caller parses it.
    pub lifecycle: String,
    /// Seconds left on that operation by the database clock, `0.0` past its
    /// deadline or when none is; `None` only when the row is neither
    /// `restoring` nor owned by another live operation.
    pub remaining_seconds: Option<f64>,
}

/// The row's lifecycle, and the seconds another lifecycle operation on it
/// (one at an epoch other than the caller's fence) has left by the database
/// clock while inside its deadline. A plain read that takes no lock; `None`
/// when no such sandbox exists.
pub async fn unexpired_restore_lease(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<UnexpiredRestoreLease>, DbError> {
    let row = sqlx::query_as::<_, (String, Option<f64>)>(crate::lease_sql!(
        "SELECT s.lifecycle, NULLIF(",
        crate::foreign_op_remaining!("s", "s.op_kind", "$2"),
        ", 0.0)
               FROM sandboxes s
              WHERE s.id = $1"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(lifecycle_lease::fence_epoch(sandbox_id))
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(
        row.map(|(lifecycle, remaining_seconds)| UnexpiredRestoreLease {
            lifecycle,
            remaining_seconds,
        }),
    )
}

/// The row's lifecycle, and the seconds another lifecycle operation on it
/// has left by the database clock (`0.0` past its deadline or when none is
/// open), `None` only when the row is neither `restoring` nor owned by
/// another live operation, as a caller reads them after
/// [`claim_restore_lease`] claimed nothing. A plain read that takes no lock;
/// `None` when no such sandbox exists.
pub async fn floored_restore_lease(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<FlooredRestoreLease>, DbError> {
    let row = sqlx::query_as::<_, (String, Option<f64>)>(crate::lease_sql!(
        "SELECT s.lifecycle,
                    CASE
                        WHEN LOWER(TRIM(s.lifecycle)) = 'restoring' OR NOT ",
        crate::no_foreign_live_op!("s", "$2"),
        " THEN ",
        crate::foreign_op_remaining!("s", "s.op_kind", "$2"),
        "
                        ELSE NULL
                    END
               FROM sandboxes s
              WHERE s.id = $1"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(lifecycle_lease::fence_epoch(sandbox_id))
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(
        row.map(|(lifecycle, remaining_seconds)| FlooredRestoreLease {
            lifecycle,
            remaining_seconds,
        }),
    )
}
