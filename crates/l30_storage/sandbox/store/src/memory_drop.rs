//! The memory drop: a suspended or restoring Kubernetes sandbox whose node is
//! gone keeps its disk and loses its memory, done in Postgres and object
//! storage alone.
//!
//! A suspended Kubernetes sandbox is unplaced, and its only copy is the
//! durable full suspend artifact its pin names. Its memory and VM state are
//! in the snapshot format of the runtime that captured it, so retiring that
//! runtime leaves them unloadable. Its rootfs isn't tied to the runtime. When
//! the node that last ran it is gone, no node holds a local copy, so the
//! control plane can write a disk-only artifact itself: seal the row, copy the
//! artifact's rootfs into a new disk prefix, then, in one transaction, re-pin
//! the row to that disk artifact and lift the seal. The row stays `suspended`
//! throughout, and its lifecycle clock (`lifecycle_changed_at`) doesn't move.
//!
//! The seal is a suspend operation on the row's lifecycle lease, from
//! `suspended` and owned by the drop's token
//! ([`crate::lifecycle_lease::seal_owner`]), opened without moving the
//! lifecycle ([`seal`]), and from then on it's guarded by the epoch it
//! opened, like any operation: renewed while the copy runs ([`renew`]) and
//! closed by [`commit`] or [`release`]. While it's open no other operation opens and no
//! background write lands: a user restore or wake gets the retryable
//! suspend-in-flight refusal, and the reconciler takes over a seal whose drop
//! died once it expires. A sealed row is one whose lease has a live seal open
//! ([`sealed`]); fork admission, delete, evacuation, and execution
//! materialization claims refuse it with a retryable error.
//!
//! A restore that arrives after an environment's memory was retired before a
//! campaign reached the row drops the memory inline under the restore lease it
//! already claimed ([`restore`]). Coverage over a cluster's sandbox population
//! lives in [`coverage`].
//!
//! The full artifact's snapshot rows and storage locations aren't touched:
//! they stay `ready` and attached, so retention keeps them and an operator
//! can point the row back at them. The candidate requires the pinned full
//! snapshot to be the sandbox's newest full snapshot, so after the drop the
//! retained artifact is the newest full snapshot of a row pinned to a disk
//! that [`dropped`] reports, and no restore claim takes such a row
//! (`restore_lease`), so no newer full snapshot appears while it's dropped.
//! A backup can still register during the copy, so the commit reads
//! [`retained_full_snapshot`]: a retried backup of the same pin is reported
//! as the retained snapshot, and a full snapshot of another artifact that
//! outranks the pin refuses the commit.
//!
//! This module owns the reads and the guarded writes on `sandboxes`. The api's
//! sandbox controller drives the copy between them and owns the transaction;
//! the snapshot rows belong to `pplx-space-snapshot-store`.

pub mod coverage;
pub mod restore;

use std::sync::LazyLock;
use std::time::Duration;

use pplx_space_accounts::OrgId;
use pplx_space_golden_lifecycle::lease::{Epoch, Outcome};
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_portability::snapshot_is_current_local_artifact;
use pplx_space_snapshot_model::{ArtifactOrigin, LocalArtifactId, SnapshotId};
use pplx_space_sql_locator::sql;
use uuid::Uuid;

/// The durable artifact a memory drop copies from, and the pin the commit
/// re-checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryDropCandidate {
    pub org_id: OrgId,
    /// The row's pin, a `full` `suspend` artifact.
    pub pinned_artifact_id: LocalArtifactId,
    /// The newest ready snapshot row of that artifact, which is also the
    /// sandbox's newest full snapshot.
    pub full_snapshot_id: SnapshotId,
    /// Its storage location's connection string, unvalidated.
    pub storage_connection_string: String,
}

/// Read mode for [`candidate`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CandidateRead {
    /// A plain read on the caller's statement snapshot. Callers that need a
    /// post-lock snapshot acquire `FOR UPDATE` on `sandboxes` in a prior
    /// `READ COMMITTED` statement (as [`seal`] does through
    /// `crate::row_locks::lock_exists`) so subqueries over other tables observe
    /// writes committed while waiting on the row lock.
    Plain,
}

/// Why a row isn't a memory-drop candidate, for the operator who asked for
/// one. The first condition that fails, in this order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryDropRefusal {
    /// No sandbox row has this id.
    NotFound,
    /// The row isn't on the Kubernetes substrate.
    NotKubernetes,
    /// The row's memory is already dropped: it's `suspended` and pinned to a
    /// disk.
    AlreadyDropped,
    /// The row isn't `suspended`.
    NotSuspended,
    /// Another memory drop holds the row's seal, or some other operation is
    /// open on it. Retry once that drop finishes, or once the reconciler
    /// closes its expired seal.
    Sealed,
    /// The row is placed, or a restore is about to take it: an active node,
    /// an evacuation claim or an active execution.
    Placed,
    /// The row is volume-encrypted.
    Encrypted,
    /// The pin isn't a `full` `suspend` artifact.
    NotFullSuspendPin,
    /// No ready, unorphaned snapshot row holds the pinned artifact.
    NoDurableCopy,
    /// A newer full snapshot of the sandbox exists, by timestamp and then id,
    /// other than a failed retry of the pinned artifact, so the pinned one
    /// wouldn't be the newest full snapshot retention keeps.
    NewerFullSnapshot,
    /// The node the row last ran on is still registered, or no execution
    /// names one.
    NodeNotGone,
}

impl MemoryDropRefusal {
    /// A stable snake_case reason for the API and the audit record.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NotFound => "not_found",
            Self::NotKubernetes => "not_kubernetes",
            Self::AlreadyDropped => "already_dropped",
            Self::NotSuspended => "not_suspended",
            Self::Sealed => "memory_drop_in_progress",
            Self::Placed => "placed",
            Self::Encrypted => "encrypted",
            Self::NotFullSuspendPin => "not_full_suspend_pin",
            Self::NoDurableCopy => "no_durable_copy",
            Self::NewerFullSnapshot => "newer_full_snapshot",
            Self::NodeNotGone => "node_not_gone",
        }
    }
}

/// Unplaced and without an active Kubernetes execution on `s`.
pub(super) const UNPLACED: &str = concat!(
    "s.active_node_id IS NULL
            AND s.evacuation_restore_target IS NULL
            AND NOT (",
    pplx_space_sandbox_execution::k8s_execution!("s"),
    "
                   AND s.execution_active
            )"
);

/// Not volume-encrypted on `s`.
pub(super) const UNENCRYPTED: &str = "NOT COALESCE(s.volume_encryption, FALSE)";

/// Pinned to a `full` `suspend` artifact on `s`.
pub(super) const FULL_SUSPEND_PIN: &str = "s.current_local_artifact_kind = 'full'
            AND s.current_local_artifact_origin = 'suspend'";

/// No operation open on `s` and no hold. An expired seal is still open: the
/// reconciler takes it over and closes it before a retry can seal.
pub(super) const LEASE_IDLE: &str = crate::idle_fence!("s");

/// The node checks: neither the placement's node nor the node of the newest
/// execution that names one has a `node_k8s` mapping, and an execution names a
/// node. That node is the current execution's, or else the newest one a claim
/// moved to the end of `stopped_residue_k8s_node_names`.
pub(super) const NODE_GONE: &str = "NOT EXISTS (
                SELECT 1 FROM node_k8s nk WHERE nk.node_id = s.target_node_id
            )
            AND COALESCE(
                    s.execution_k8s_node_name,
                    s.stopped_residue_k8s_node_names[cardinality(s.stopped_residue_k8s_node_names)]
                ) IS NOT NULL
            AND NOT EXISTS (
                SELECT 1
                  FROM node_k8s nk
                 WHERE nk.k8s_node_name = COALESCE(
                     s.execution_k8s_node_name,
                     s.stopped_residue_k8s_node_names[cardinality(s.stopped_residue_k8s_node_names)]
                 )
            )";

/// `sn` is the sandbox's newest full snapshot in retention's order: no full
/// sibling ranks above it by `(timestamp, id)`, other than a failed retry of
/// the same artifact.
///
/// The exemption is `pplx_space_sandbox_portability`'s
/// `no_newer_full_snapshot_ignoring_failed_retry`, but the order is
/// retention's keep-N floor (`pplx_space_snapshot_store::retention`), which
/// breaks a timestamp tie by id. With a timestamp-only check, a pinned row
/// tied with a sibling of another artifact that has a larger id would pass
/// here, and once the drop repins the row to its disk, retention would count
/// the sibling as newer and could delete the full artifact the drop retains.
pub(super) fn newest_full_snapshot() -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    format!(
        "NOT EXISTS (
                SELECT 1
                  FROM snapshots newer
                 WHERE newer.sandbox_id = s.id
                   AND newer.type = 'full'
                   AND (newer.timestamp, newer.id) > (sn.timestamp, sn.id)
                   AND NOT (
                       sn.local_artifact_id IS NOT NULL
                       AND newer.state = 'failed'
                       AND newer.local_artifact_id = sn.local_artifact_id
                       AND newer.artifact_kind IS NOT DISTINCT FROM sn.artifact_kind
                       AND COALESCE(newer.artifact_origin, '{suspend}') =
                           COALESCE(sn.artifact_origin, '{suspend}')
                   )
            )"
    )
}

/// The conditions on `sn` and `ssl`, a snapshot row of the pinned artifact
/// and its location: durable, and the newest full snapshot.
pub(super) fn durable_copy() -> String {
    let pinned = snapshot_is_current_local_artifact("s", "sn");
    format!(
        "{pinned}
            AND sn.type = 'full'
            AND sn.state = 'ready'
            AND ssl.orphaned_at IS NULL"
    )
}

pub(super) fn candidate_from_row(
    (org_id, pinned_artifact_id, full_snapshot_id, storage_connection_string): (
        OrgId,
        LocalArtifactId,
        SnapshotId,
        String,
    ),
) -> MemoryDropCandidate {
    MemoryDropCandidate {
        org_id,
        pinned_artifact_id,
        full_snapshot_id,
        storage_connection_string,
    }
}

pub(super) fn refusal_from_tail(
    (unplaced, unencrypted, full_suspend_pin, durable, newest, node_gone): (
        bool,
        bool,
        bool,
        bool,
        bool,
        bool,
    ),
) -> Option<MemoryDropRefusal> {
    [
        (unplaced, MemoryDropRefusal::Placed),
        (unencrypted, MemoryDropRefusal::Encrypted),
        (full_suspend_pin, MemoryDropRefusal::NotFullSuspendPin),
        (durable, MemoryDropRefusal::NoDurableCopy),
        (newest, MemoryDropRefusal::NewerFullSnapshot),
        (node_gone, MemoryDropRefusal::NodeNotGone),
    ]
    .into_iter()
    .find_map(|(holds, refusal)| (!holds).then_some(refusal))
}

static CANDIDATE_PLAIN_SQL: LazyLock<String> = LazyLock::new(|| {
    let durable = durable_copy();
    let newest = newest_full_snapshot();
    sql!(format!(
        "SELECT s.org_id, s.current_local_artifact_id, sn.id, ssl.storage_connection_string
           FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) s
           JOIN snapshots sn ON sn.sandbox_id = s.id
           JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
          WHERE s.id = $1
            AND s.managed_by = $2
            AND s.lifecycle = 'suspended'
            AND {LEASE_IDLE}
            AND {UNPLACED}
            AND {UNENCRYPTED}
            AND {FULL_SUSPEND_PIN}
            AND {durable}
            AND {newest}
            AND {NODE_GONE}
          ORDER BY sn.timestamp DESC, sn.id DESC, ssl.created_at DESC, ssl.id DESC
          LIMIT 1"
    ))
});

static SEAL_UPDATE_SQL: LazyLock<String> = LazyLock::new(|| {
    sql!(crate::lifecycle_lease::seal_open_statement(&format!(
        "s.lifecycle = 'suspended' AND {UNPLACED} AND {NODE_GONE}"
    )))
});

static COMMIT_SQL: LazyLock<String> = LazyLock::new(|| {
    sql!(format!(
        "WITH written AS (UPDATE sandboxes s_w
            SET current_local_artifact_id = $2,
                current_local_artifact_kind = 'disk',
                current_local_artifact_origin = 'stop',
                op_kind = NULL, op_owner = NULL, op_origin = NULL, op_opened_at = NULL,
                op_deadline = NULL, last_outcome = 'completed', last_outcome_at = now()
           FROM {locked} s
          WHERE s_w.id = s.id
            AND s.lifecycle = 'suspended'
            AND {UNPLACED}
            AND s.current_local_artifact_id = $3
            AND s.current_local_artifact_kind = 'full'
            AND {NODE_GONE}
            AND s.op_kind = 'suspend'
            AND s.lifecycle_epoch = $4
          RETURNING s.id)
         SELECT count(*) FROM written",
        locked = crate::locked_sandbox!("$1"),
    ))
});

static REFUSAL_SQL: LazyLock<String> = LazyLock::new(|| {
    let durable = durable_copy();
    let newest = newest_full_snapshot();
    sql!(format!(
        "SELECT COALESCE((s.managed_by = $2), FALSE) AS kubernetes,
                COALESCE((s.lifecycle = 'suspended' AND s.current_local_artifact_kind = 'disk'), FALSE) AS dropped,
                COALESCE((s.lifecycle = 'suspended'), FALSE) AS suspended,
                COALESCE(({LEASE_IDLE}), FALSE) AS unsealed,
                COALESCE(({UNPLACED}), FALSE) AS unplaced,
                COALESCE(({UNENCRYPTED}), FALSE) AS unencrypted,
                COALESCE(({FULL_SUSPEND_PIN}), FALSE) AS full_suspend_pin,
                EXISTS (
                    SELECT 1
                      FROM snapshots sn
                      JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
                     WHERE sn.sandbox_id = s.id
                       AND {durable}
                ) AS durable,
                EXISTS (
                    SELECT 1
                      FROM snapshots sn
                      JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
                     WHERE sn.sandbox_id = s.id
                       AND {durable}
                       AND {newest}
                ) AS newest,
                COALESCE(({NODE_GONE}), FALSE) AS node_gone
           FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) s
          WHERE s.id = $1"
    ))
});

/// Read the memory-drop candidate of one sandbox. `None` when the row isn't
/// eligible; [`refusal`] says why.
///
/// Eligible means all of:
///
/// * a Kubernetes row, `suspended`, with no live restore lease (no other drop
///   holds its seal), no active node, no evacuation claim and no active
///   execution: nothing is restoring it or about to;
/// * not volume-encrypted. A BYOK artifact is sealed to its role, so its
///   rootfs can't be relabelled as a disk artifact by copying it;
/// * pinned to a `full` `suspend` artifact with a ready, unorphaned snapshot
///   row: the bytes the pin names are durable;
/// * that snapshot row is the sandbox's newest full snapshot by `(timestamp,
///   id)`, retention's order, ignoring a failed retry of the same artifact.
///   Retention's keep-N floor always keeps the newest ready full snapshot in
///   that order, so the artifact this retains survives for as long as the row
///   stays dropped;
/// * the node the row last ran on is gone: neither its placement's node nor
///   the node of the newest execution that names one has a `node_k8s`
///   mapping. The terminate path deletes the `nodes` row, which cascades to
///   `node_k8s`. With the node gone, no node holds a local copy that a later
///   restore could prefer over the disk artifact this writes, and none can
///   publish a newer one. An execution must name a node: without one, the
///   absence checks would pass on no evidence.
///
/// Newest snapshot first, with an `sn.id` tiebreak: a retried backup of one
/// artifact mints a fresh `snapshots` row per attempt, so the pin can match
/// several rows.
pub async fn candidate(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    read: CandidateRead,
) -> Result<Option<MemoryDropCandidate>, DbError> {
    let query = match read {
        CandidateRead::Plain => CANDIDATE_PLAIN_SQL.as_str(),
    };
    type Row = (OrgId, LocalArtifactId, SnapshotId, String);
    let row: Option<Row> = sqlx::query_as(sqlx::AssertSqlSafe(query))
        .bind(sandbox_id)
        // A bind, not a `'k8s'` literal: the label's spelling stays with
        // `SubstrateKind`.
        .bind(SubstrateKind::Kubernetes)
        .fetch_optional(executor.into_sqlx())
        .await?;
    Ok(row.map(candidate_from_row))
}

/// Why the row isn't a [`candidate`], or `None` when it is one. A plain read:
/// the answer can change as soon as it returns, so the caller reports it and
/// decides nothing else from it.
pub async fn refusal(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<MemoryDropRefusal>, DbError> {
    type Row = (bool, bool, bool, bool, bool, bool, bool, bool, bool, bool);
    let row: Option<Row> = sqlx::query_as(sqlx::AssertSqlSafe(REFUSAL_SQL.as_str()))
        .bind(sandbox_id)
        .bind(SubstrateKind::Kubernetes)
        .fetch_optional(executor.into_sqlx())
        .await?;
    let Some((
        kubernetes,
        dropped,
        suspended,
        unsealed,
        unplaced,
        unencrypted,
        full_suspend_pin,
        durable,
        newest,
        node_gone,
    )) = row
    else {
        return Ok(Some(MemoryDropRefusal::NotFound));
    };
    let head = [
        (kubernetes, MemoryDropRefusal::NotKubernetes),
        (!dropped, MemoryDropRefusal::AlreadyDropped),
        (suspended, MemoryDropRefusal::NotSuspended),
        (unsealed, MemoryDropRefusal::Sealed),
    ];
    if let Some(refusal) = head
        .into_iter()
        .find_map(|(holds, refusal)| (!holds).then_some(refusal))
    {
        return Ok(Some(refusal));
    }
    Ok(refusal_from_tail((
        unplaced,
        unencrypted,
        full_suspend_pin,
        durable,
        newest,
        node_gone,
    )))
}

/// **Guarded transition.** Seal the row for a memory drop: lock `sandboxes`
/// `FOR UPDATE`, read its [`candidate`] on a fresh `READ COMMITTED` statement
/// snapshot, and open its seal (a suspend operation on its lifecycle lease
/// owned by `token`), expiring `ttl` from now, without moving its lifecycle.
/// "Now" is the clock at this write,
/// `clock_timestamp()`, not the transaction's start, `NOW()`: the transaction
/// may have waited on the fork-source or sandbox row lock for longer than `ttl`,
/// and a seal written from its start time would already be expired. Returns the
/// candidate and the epoch the seal opened, which [`renew`], [`commit`] and
/// [`release`] are guarded by, or `None` when the row isn't one; the caller
/// rolls back then, so nothing this wrote lands. [`refusal`] says why.
///
/// Taking `FOR UPDATE` on `sandboxes` in its own statement before [`candidate`]
/// runs is load-bearing: in PostgreSQL `READ COMMITTED`, `FOR UPDATE OF s`
/// re-reads only the locked `sandboxes` tuple after a lock wait and still
/// evaluates `EXISTS` / `NOT EXISTS` subqueries over unlocked tables
/// (the execution columns, `node_k8s`, `snapshots`) against the pre-wait
/// statement snapshot. Separating the lock statement gives [`candidate`] and
/// the `UPDATE` a post-lock statement snapshot, and this function rejects
/// `REPEATABLE READ` / `SERIALIZABLE` transactions where later statements reuse
/// the transaction snapshot.
///
/// The caller runs this in an open `READ COMMITTED` transaction that already
/// holds the fork-source lock (`crate::fork_source_lifecycle`) and found no
/// active fork, the order a delete takes them in, and commits it before
/// copying. A drop that died mid-copy leaves its seal to expire, and the
/// reconciler takes it over and closes it, as any expired operation; until
/// then a retry is refused as [`MemoryDropRefusal::Sealed`].
pub async fn seal<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    token: Uuid,
    ttl: Duration,
) -> Result<Option<(MemoryDropCandidate, Epoch)>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let read_committed: bool = sqlx::query_scalar(sql!(
        "SELECT current_setting('transaction_isolation') = 'read committed'"
    ))
    .fetch_one((&mut *tx).into_sqlx())
    .await?;
    if !read_committed {
        return Err(DbError::from(sqlx::Error::InvalidArgument(
            "memory_drop::seal requires a READ COMMITTED transaction".to_owned(),
        )));
    }
    if !crate::row_locks::lock_exists(&mut *tx, sandbox_id).await? {
        return Ok(None);
    }
    let Some(candidate) = candidate(&mut *tx, sandbox_id, CandidateRead::Plain).await? else {
        return Ok(None);
    };
    // A gone node's last report would read as stale evidence and get an
    // expired seal quarantined instead of closed. It goes first, so its row
    // locks can't eat into the seal's deadline, and a refused seal's
    // rollback restores it.
    pplx_space_sandbox_teardown::observed_states::delete_from_unmapped_node(&mut *tx, sandbox_id)
        .await?;
    let sealed: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(SEAL_UPDATE_SQL.as_str()))
        .bind(sandbox_id)
        .bind(crate::lifecycle_lease::seal_owner(token))
        .bind(millis(ttl))
        .fetch_optional(tx.into_sqlx())
        .await?;
    Ok(sealed.map(|epoch| (candidate, Epoch::new(epoch))))
}

/// **Guarded transition.** Push the seal's expiry to at least `ttl` from
/// now, while the seal opened at `epoch` is still open
/// ([`crate::lifecycle_lease::renew`]). Returns whether it is; `false` means
/// the drop lost its seal (the reconciler took it over) and must not commit.
///
/// An expired seal the reconciler hasn't taken over is still the drop's, so
/// this renews it too: the epoch, not the expiry, is the guard.
pub async fn renew(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    epoch: Epoch,
    ttl: Duration,
) -> Result<bool, DbError> {
    crate::lifecycle_lease::renew(executor, sandbox_id, epoch, ttl)
        .await
        .map_err(lease_db_error)
}

/// **Guarded transition.** Lift the seal opened at `epoch` without dropping
/// anything, closing it as `failed` ([`crate::lifecycle_lease::close_at`]):
/// the drop refused after sealing, or its copy failed. Returns whether it
/// did; `false` means the seal was already gone.
pub async fn release(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    epoch: Epoch,
) -> Result<bool, DbError> {
    crate::lifecycle_lease::close_at(
        executor,
        sandbox_id,
        epoch,
        Outcome::Failed,
        SandboxLifecycle::Suspended,
    )
    .await
    .map_err(lease_db_error)
}

fn lease_db_error(error: crate::lifecycle_lease::LeaseError) -> DbError {
    match error {
        crate::lifecycle_lease::LeaseError::Db(error) => error,
        other => DbError::from(sqlx::Error::Protocol(other.to_string())),
    }
}

/// **Guarded transition.** Re-pin the row to the `disk` `stop` artifact
/// `disk_artifact_id` and close the seal as `completed`, if the seal opened
/// at `epoch` is still open and the row still holds `candidate`'s pin. The
/// lifecycle stays `suspended`, and the lifecycle clock doesn't move. Returns whether the row was written; `false` is an outcome
/// (the drop lost its seal, or the pin moved), not an error.
///
/// The seal proves nothing else claimed the row since [`seal`]: no operation
/// opens and no background write lands while it's open, and a takeover
/// moves its epoch. Placement and node checks run again, so an
/// active execution or a node registered under the gone node's name during the
/// copy makes this refuse.
///
/// The caller runs this in the transaction that registers the disk snapshot
/// row.
pub async fn commit(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    epoch: Epoch,
    candidate: &MemoryDropCandidate,
    disk_artifact_id: LocalArtifactId,
) -> Result<bool, DbError> {
    let written: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(COMMIT_SQL.as_str()))
        .bind(sandbox_id)
        .bind(disk_artifact_id)
        .bind(candidate.pinned_artifact_id)
        .bind(epoch.get())
        .fetch_one(executor.into_sqlx())
        .await?;
    Ok(written == 1)
}

/// Whether a memory drop holds the row's seal: it's `suspended` and its
/// lease has a live seal open, on the database wall clock
/// (`clock_timestamp()`, matching [`seal`] and [`renew`]).
///
/// Fork admission, delete, evacuation, and execution materialization claims ask
/// this to refuse such a row with a retryable error rather than a final one;
/// user restores and wakes get the lease's retryable suspend-in-flight refusal
/// instead.
pub async fn sealed(executor: impl Executor<'_>, sandbox_id: SandboxId) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar(crate::lease_sql!(
        "SELECT EXISTS (
             SELECT 1
               FROM sandboxes
              WHERE id = $1
                AND lifecycle = 'suspended'
                AND ",
        crate::sealed_by_drop!("sandboxes"),
        "
         )"
    ))
    .bind(sandbox_id)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Whether the row's memory is dropped: `suspended` and pinned to a disk.
///
/// Only the memory drop writes that shape, and the restore claims refuse it
/// (`restore_lease`), so it holds until an operator points the row back at its
/// retained full artifact or deletes the sandbox.
pub async fn dropped(executor: impl Executor<'_>, sandbox_id: SandboxId) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT EXISTS (
             SELECT 1
               FROM sandboxes
              WHERE id = $1
                AND lifecycle = 'suspended'
                AND current_local_artifact_kind = 'disk'
         )"
    ))
    .bind(sandbox_id)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Whether a `suspended` or VM-`restoring` row is pinned to a disk artifact.
///
/// Used as a defense-in-depth guard before resolving a full suspend snapshot
/// for a VM restore pod: even if a row entered `restoring` before or across a
/// pin change, a disk pin must never boot the retained full checkpoint. A
/// `stopped` sandbox re-placing under `evacuation_restore_target = 'stopped'`
/// legitimately enters `restoring` pinned to its stop disk and is excluded.
pub async fn pinned_to_disk(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT EXISTS (
             SELECT 1
               FROM sandboxes
              WHERE id = $1
                AND (
                    lifecycle = 'suspended'
                    OR (
                        lifecycle = 'restoring'
                        AND evacuation_restore_target IS DISTINCT FROM 'stopped'
                    )
                )
                AND current_local_artifact_kind = 'disk'
         )"
    ))
    .bind(sandbox_id)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Whether the row is still pinned to `candidate`'s artifact.
///
/// A caller that lost [`commit`] asks this before giving the disk prefix it
/// wrote to the storage sweeper. The prefix is named after the pinned
/// artifact alone, so a later drop of the same pin copies into the same
/// prefix again; handing it to the sweeper then would delete bytes that drop
/// registers. Once the pin moves, nothing drops that artifact again, so its
/// prefix is garbage.
pub async fn pin_held(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    candidate: &MemoryDropCandidate,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT EXISTS (
             SELECT 1
               FROM sandboxes
              WHERE id = $1
                AND current_local_artifact_id = $2
         )"
    ))
    .bind(sandbox_id)
    .bind(candidate.pinned_artifact_id)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Take `FOR UPDATE` on the sandbox row, so no snapshot of it registers until
/// the caller's transaction ends: a snapshot insert's foreign-key check takes
/// `FOR KEY SHARE` on the row, which conflicts with `FOR UPDATE` but not with
/// the `FOR NO KEY UPDATE` an ordinary `UPDATE` of the row takes. An insert
/// still in flight finishes first, and this waits for it, so a read after
/// this sees every snapshot registered before the caller commits.
///
/// The drop's commit takes it right after the fork-source lock, before it
/// touches the row, so [`retained_full_snapshot`]'s answer still holds at
/// `COMMIT`. A missing row locks nothing.
///
/// It's [`crate::row_locks::lock_exists`] under the name of what the drop
/// needs from it. The same lock also holds off inserts into every other
/// table that references the row, such as port exposures and sessions, until
/// the commit ends; the commit runs no I/O, so that's brief.
pub async fn hold_snapshot_registration<C>(
    conn: &mut C,
    sandbox_id: SandboxId,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    crate::row_locks::lock_exists(conn, sandbox_id).await?;
    Ok(())
}

/// The full snapshot a dropped row retains: the newest ready snapshot of
/// `pinned_artifact_id` with an attached location, in retention's
/// `(timestamp, id)` order, provided it's still the sandbox's newest full
/// snapshot by the rule eligibility applies ([`newest_full_snapshot`]).
///
/// Once the row is pinned to a disk, the full artifact is no longer a live
/// restore source, and retention's keep-N floor ranks full snapshots across
/// the whole sandbox. A backup registered while the drop copied can outrank
/// the one eligibility read: a retried backup of the same pin is fine, and
/// this returns it, but a full snapshot of another artifact would leave the
/// retained one to be pruned. So the drop reads this in its commit, after
/// [`hold_snapshot_registration`], and
/// refuses with [`MemoryDropRefusal::NewerFullSnapshot`] in that case, or
/// [`MemoryDropRefusal::NoDurableCopy`] when no ready copy of the pin is left.
pub async fn retained_full_snapshot(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    pinned_artifact_id: LocalArtifactId,
) -> Result<Result<SnapshotId, MemoryDropRefusal>, DbError> {
    let newest = newest_full_snapshot();
    let query = sql!(format!(
        "SELECT sn.id,
                {newest} AS newest
           FROM snapshots sn
           JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
           JOIN sandboxes s ON s.id = sn.sandbox_id
          WHERE sn.sandbox_id = $1
            AND sn.local_artifact_id = $2
            AND sn.type = 'full'
            AND sn.state = 'ready'
            AND ssl.orphaned_at IS NULL
          ORDER BY sn.timestamp DESC, sn.id DESC
          LIMIT 1"
    ));
    let row: Option<(SnapshotId, bool)> = sqlx::query_as(sqlx::AssertSqlSafe(query))
        .bind(sandbox_id)
        .bind(pinned_artifact_id)
        .fetch_optional(executor.into_sqlx())
        .await?;
    Ok(match row {
        Some((id, true)) => Ok(id),
        Some((_, false)) => Err(MemoryDropRefusal::NewerFullSnapshot),
        None => Err(MemoryDropRefusal::NoDurableCopy),
    })
}

/// `duration` in whole milliseconds for a SQL bind, saturating.
pub(super) fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests;
