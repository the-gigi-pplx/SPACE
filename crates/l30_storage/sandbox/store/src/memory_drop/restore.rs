//! Restore-time memory drop: a user restore that claimed a `restoring` row
//! whose environment's memory is retired drops the checkpoint's memory inside
//! that same restore operation, under the lease epoch its claim ran under,
//! before any pod is created.

use std::sync::LazyLock;
use std::time::Duration;

use pplx_space_accounts::OrgId;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor, Tx, db::SqlxExecutor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_portability::restore_retry_suspended_revert_snapshot_exists;
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};
use pplx_space_sql_locator::sql;

mod open_tx {
    use super::{Executor, SqlxExecutor, Tx};

    pub trait Sealed {
        fn as_sqlx(&mut self) -> SqlxExecutor<'_>;
    }

    impl Sealed for Tx<'_> {
        fn as_sqlx(&mut self) -> SqlxExecutor<'_> {
            Executor::into_sqlx(self)
        }
    }

    impl Sealed for sqlx::Transaction<'_, sqlx::Postgres> {
        fn as_sqlx(&mut self) -> SqlxExecutor<'_> {
            Executor::into_sqlx(&mut **self)
        }
    }
}

/// Open Postgres transaction (`Tx` or `sqlx::Transaction`) required to hold a
/// `sandboxes` `FOR UPDATE` lock across a post-lock `READ COMMITTED` query.
pub trait OpenRestoreTx: open_tx::Sealed + Send {}
impl<T: open_tx::Sealed + Send> OpenRestoreTx for T {}

async fn lock_sandbox_read_committed(
    tx: &mut impl OpenRestoreTx,
    sandbox_id: SandboxId,
) -> Result<bool, DbError> {
    let rc: bool = sqlx::query_scalar(sql!(
        "SELECT current_setting('transaction_isolation') = 'read committed'"
    ))
    .fetch_one(tx.as_sqlx())
    .await?;
    if !rc {
        return Err(DbError::from(sqlx::Error::InvalidArgument(
            "restore memory-drop requires a READ COMMITTED transaction".to_owned(),
        )));
    }
    let locked: Option<(SandboxId,)> =
        sqlx::query_as(sql!("SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE"))
            .bind(sandbox_id)
            .fetch_optional(tx.as_sqlx())
            .await?;
    Ok(locked.is_some())
}

use super::{
    FULL_SUSPEND_PIN, MemoryDropCandidate, MemoryDropRefusal, NODE_GONE, UNENCRYPTED, UNPLACED,
    candidate_from_row, durable_copy, millis, newest_full_snapshot, refusal_from_tail,
};

const LIVE_RESTORE_LEASE: &str = concat!(
    "s.lifecycle = 'restoring' AND ",
    crate::restore_live!("s", "$3")
);

/// Why a `restoring` row can't have its memory dropped under `restore_epoch`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoreDropRefusal {
    /// The row's memory is already dropped (`current_local_artifact_kind = 'disk'`).
    AlreadyDropped,
    /// The caller's restore operation no longer holds a `restoring` row: its
    /// epoch is stale or its deadline passed.
    LostLease,
    /// Another memory-drop precondition failed on the row.
    Refused(MemoryDropRefusal),
}

static CANDIDATE_FOR_RESTORE_SQL: LazyLock<String> = LazyLock::new(|| {
    let safe_revert = restore_retry_suspended_revert_snapshot_exists("s");
    let durable = durable_copy();
    let newest = newest_full_snapshot();
    sql!(format!(
        "SELECT s.org_id, s.current_local_artifact_id, sn.id, ssl.storage_connection_string
           FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) s
           JOIN snapshots sn ON sn.sandbox_id = s.id
           JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
          WHERE s.id = $1
            AND s.managed_by = $2
            AND {LIVE_RESTORE_LEASE}
            AND ({safe_revert})
            AND (s.lifecycle_changed_at IS NULL OR sn.timestamp < s.lifecycle_changed_at)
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

static REFUSAL_FOR_RESTORE_SQL: LazyLock<String> = LazyLock::new(|| {
    let safe_revert = restore_retry_suspended_revert_snapshot_exists("s");
    let durable = durable_copy();
    let newest = newest_full_snapshot();
    sql!(format!(
        "SELECT COALESCE((s.managed_by = $2), FALSE) AS kubernetes,
                COALESCE((
                    s.lifecycle = 'suspended'
                    AND s.current_local_artifact_kind = 'disk'
                ), FALSE) AS dropped,
                COALESCE(({LIVE_RESTORE_LEASE}), FALSE) AS lease_live,
                COALESCE(({UNPLACED}), FALSE) AS unplaced,
                COALESCE(({UNENCRYPTED}), FALSE) AS unencrypted,
                COALESCE(({FULL_SUSPEND_PIN}), FALSE) AS full_suspend_pin,
                EXISTS (
                    SELECT 1
                      FROM snapshots sn
                      JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
                     WHERE sn.sandbox_id = s.id
                       AND {durable}
                       AND ({safe_revert})
                       AND (s.lifecycle_changed_at IS NULL OR sn.timestamp < s.lifecycle_changed_at)
                ) AS durable,
                EXISTS (
                    SELECT 1
                      FROM snapshots sn
                      JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
                     WHERE sn.sandbox_id = s.id
                       AND {durable}
                       AND ({safe_revert})
                       AND (s.lifecycle_changed_at IS NULL OR sn.timestamp < s.lifecycle_changed_at)
                       AND {newest}
                ) AS newest,
                COALESCE(({NODE_GONE}), FALSE) AS node_gone
           FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) s
          WHERE s.id = $1"
    ))
});

static COMMIT_FOR_RESTORE_SQL: LazyLock<String> = LazyLock::new(|| {
    let safe_revert = restore_retry_suspended_revert_snapshot_exists("s");
    sql!(format!(
        "UPDATE sandboxes s_w
            SET lifecycle = 'suspended',
                placement = 'unplaced',
                placement_changed_at = NULL,
                current_local_artifact_id = $2,
                current_local_artifact_kind = 'disk',
                current_local_artifact_origin = 'stop'
           FROM {locked} s
          WHERE s_w.id = s.id
            AND s.lifecycle = 'restoring'
            AND {UNPLACED}
            AND {live}
            AND s.current_local_artifact_id = $3
            AND s.current_local_artifact_kind = 'full'
            AND EXISTS (
                SELECT 1
                  FROM snapshots sn
                  JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
                 WHERE sn.sandbox_id = s.id
                   AND sn.local_artifact_id = $2
                   AND sn.type = 'disk'
                   AND sn.artifact_kind = 'disk'
                   AND sn.artifact_origin = 'stop'
                   AND sn.state = 'ready'
                   AND ssl.orphaned_at IS NULL
            )
            AND {NODE_GONE}
            AND {safe_revert}",
        live = crate::restore_live!("s", "$4"),
        locked = crate::locked_sandbox!("$1"),
    ))
});

static PARK_UNPLACED_RESTORE_AS_SUSPENDED_SQL: LazyLock<String> = LazyLock::new(|| {
    let safe_revert = restore_retry_suspended_revert_snapshot_exists("s");
    sql!(format!(
        "UPDATE sandboxes s_w
            SET lifecycle = 'suspended',
                placement = 'unplaced',
                placement_changed_at = NULL
           FROM {locked} s
          WHERE s_w.id = s.id
            AND s.lifecycle = 'restoring'
            AND {owns}
            AND {UNPLACED}
            AND (
                {safe_revert}
                OR (
                    s.current_local_artifact_kind = 'disk'
                    AND s.current_local_artifact_origin = 'stop'
                    AND EXISTS (
                        SELECT 1
                          FROM snapshots sn
                          JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id
                         WHERE sn.sandbox_id = s.id
                           AND sn.local_artifact_id = s.current_local_artifact_id
                           AND sn.type = 'disk'
                           AND sn.artifact_kind = 'disk'
                           AND sn.artifact_origin = 'stop'
                           AND sn.state = 'ready'
                           AND ssl.orphaned_at IS NULL
                    )
                )
            )",
        owns = crate::epoch_owns!("s", "$2"),
        locked = crate::locked_sandbox!("$1"),
    ))
});

async fn fetch_candidate_for_restore(
    exec: SqlxExecutor<'_>,
    sandbox_id: SandboxId,
    restore_epoch: i64,
) -> Result<Option<MemoryDropCandidate>, DbError> {
    type Row = (OrgId, LocalArtifactId, SnapshotId, String);
    let row: Option<Row> = sqlx::query_as(sqlx::AssertSqlSafe(CANDIDATE_FOR_RESTORE_SQL.as_str()))
        .bind(sandbox_id)
        .bind(SubstrateKind::Kubernetes)
        .bind(restore_epoch)
        .fetch_optional(exec)
        .await?;
    Ok(row.map(candidate_from_row))
}

/// Plain unlocked read of the memory-drop candidate of a `restoring` row whose
/// live restore operation is still at `restore_epoch`.
///
/// The caller already claimed `suspended` → `restoring` (or re-claimed a
/// markerless `restoring` row) at `restore_epoch` and hasn't created a pod yet.
/// Requires the row's current pin to match a pre-`lifecycle_changed_at`
/// revertable checkpoint ([`restore_retry_suspended_revert_snapshot_exists`]),
/// so a `restoring` row whose `current_local_artifact_id` was overwritten by a
/// post-claim failed restore attempt is never projected over the pre-restore
/// checkpoint. Every other precondition matches [`super::candidate`]:
/// Kubernetes, unplaced, unencrypted, pinned to a ready durable `full`
/// `suspend` artifact that's the newest full snapshot, and off a gone node.
pub async fn candidate_for_restore(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    restore_epoch: i64,
) -> Result<Option<MemoryDropCandidate>, DbError> {
    fetch_candidate_for_restore(executor.into_sqlx(), sandbox_id, restore_epoch).await
}

/// Return `current_local_artifact_id` when `sandbox_id` is currently pinned to
/// a `full` artifact (`current_local_artifact_kind = 'full'`).
pub async fn full_pinned_artifact_id(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<LocalArtifactId>, DbError> {
    let artifact_id: Option<LocalArtifactId> = sqlx::query_scalar(sql!(
        "SELECT current_local_artifact_id
           FROM sandboxes
          WHERE id = $1
            AND current_local_artifact_kind = 'full'
            AND current_local_artifact_id IS NOT NULL"
    ))
    .bind(sandbox_id)
    .fetch_optional(executor.into_sqlx())
    .await?
    .flatten();
    Ok(artifact_id)
}

/// Lock `sandbox_id` `FOR UPDATE` inside the caller's open `READ COMMITTED`
/// transaction and then read [`candidate_for_restore`] at `restore_epoch`
/// against a fresh post-lock command snapshot and current database clock.
///
/// Locking in an earlier statement guarantees that if `FOR UPDATE` waits on a
/// concurrent holder until the operation's deadline passes (or a child row
/// changes), the candidate read sees the post-wait clock and committed state;
/// the lock lasts until the caller's transaction ends.
pub async fn lock_candidate_for_restore(
    tx: &mut impl OpenRestoreTx,
    sandbox_id: SandboxId,
    restore_epoch: i64,
) -> Result<Option<MemoryDropCandidate>, DbError> {
    if !lock_sandbox_read_committed(tx, sandbox_id).await? {
        return Ok(None);
    }
    fetch_candidate_for_restore(tx.as_sqlx(), sandbox_id, restore_epoch).await
}

/// Why the row isn't a [`candidate_for_restore`] at `restore_epoch`, or `None` when
/// it is one. Plain diagnostic read.
pub async fn refusal_for_restore(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    restore_epoch: i64,
) -> Result<Option<RestoreDropRefusal>, DbError> {
    type Row = (bool, bool, bool, bool, bool, bool, bool, bool, bool);
    let row: Option<Row> = sqlx::query_as(sqlx::AssertSqlSafe(REFUSAL_FOR_RESTORE_SQL.as_str()))
        .bind(sandbox_id)
        .bind(SubstrateKind::Kubernetes)
        .bind(restore_epoch)
        .fetch_optional(executor.into_sqlx())
        .await?;
    let Some((k8s, drop, live, unp, unenc, full, dur, new, gone)) = row else {
        return Ok(Some(RestoreDropRefusal::Refused(
            MemoryDropRefusal::NotFound,
        )));
    };
    if !k8s {
        return Ok(Some(RestoreDropRefusal::Refused(
            MemoryDropRefusal::NotKubernetes,
        )));
    }
    if drop {
        return Ok(Some(RestoreDropRefusal::AlreadyDropped));
    }
    if !live {
        return Ok(Some(RestoreDropRefusal::LostLease));
    }
    Ok(refusal_from_tail((unp, unenc, full, dur, new, gone)).map(RestoreDropRefusal::Refused))
}

/// **Guarded transition.** Extend the caller's live restore operation on
/// `restoring` by at least `ttl` from now while the disk copy runs, never
/// shortening its deadline. Returns `false` when the row is no longer
/// `restoring` under a live operation at `restore_epoch`. The row lock comes
/// first (the subquery runs once, ahead of the scan), so a renewal that
/// waited on it checks the deadline against the clock after the wait.
pub async fn renew_for_restore(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    restore_epoch: i64,
    ttl: Duration,
) -> Result<bool, DbError> {
    let renewed: Option<bool> = sqlx::query_scalar(crate::lease_sql!(
        "UPDATE sandboxes
            SET op_deadline = GREATEST(op_deadline, clock_timestamp() + ($3::bigint * INTERVAL '1 millisecond'))
          WHERE id = (
                    SELECT id
                      FROM sandboxes
                     WHERE id = $1
                       AND lifecycle = 'restoring'
                       FOR UPDATE
                )
            AND lifecycle = 'restoring'
            AND lifecycle_epoch = $2
            AND op_kind IS NOT NULL
            AND op_deadline > clock_timestamp()
         RETURNING TRUE"
    ))
    .bind(sandbox_id)
    .bind(restore_epoch)
    .bind(millis(ttl))
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(renewed.is_some())
}

/// **Guarded transition.** Re-pin the `restoring` row whose live restore
/// operation is at `restore_epoch` to the ready, unorphaned `disk` `stop`
/// artifact `disk_artifact_id` and park it back in `suspended`. The operation
/// then closes as its owner's call returns.
///
/// Locks `sandbox_id` `FOR UPDATE` in its own statement before running the
/// guarded `UPDATE` so `{UNPLACED}`, `{NODE_GONE}`, the replacement disk
/// snapshot check, revert eligibility, and `clock_timestamp()` observe a fresh
/// post-lock command snapshot inside the caller's open `READ COMMITTED` transaction.
pub async fn commit_for_restore(
    tx: &mut impl OpenRestoreTx,
    sandbox_id: SandboxId,
    restore_epoch: i64,
    candidate: &MemoryDropCandidate,
    disk_artifact_id: LocalArtifactId,
) -> Result<bool, DbError> {
    if !lock_sandbox_read_committed(tx, sandbox_id).await? {
        return Ok(false);
    }
    let result = sqlx::query(sqlx::AssertSqlSafe(COMMIT_FOR_RESTORE_SQL.as_str()))
        .bind(sandbox_id)
        .bind(disk_artifact_id)
        .bind(candidate.pinned_artifact_id)
        .bind(restore_epoch)
        .execute(tx.as_sqlx())
        .await?;
    Ok(result.rows_affected() == 1)
}

/// **Guarded transition.** Park an unplaced `restoring` row still owned at
/// `restore_epoch`
/// back to `suspended` without changing its artifact pin when a pre-pod
/// restore-time memory drop fails retryably and either its pre-restore snapshot
/// is still revertable or the row is already pinned to a ready, unorphaned
/// `disk` `stop` snapshot. Locks `sandboxes` `FOR UPDATE` in its own statement
/// inside the caller's open `READ COMMITTED` transaction so child-table guards
/// read a post-lock snapshot.
pub async fn park_unplaced_restore_as_suspended(
    tx: &mut impl OpenRestoreTx,
    sandbox_id: SandboxId,
    restore_epoch: i64,
) -> Result<bool, DbError> {
    if !lock_sandbox_read_committed(tx, sandbox_id).await? {
        return Ok(false);
    }
    let result = sqlx::query(sqlx::AssertSqlSafe(
        PARK_UNPLACED_RESTORE_AS_SUSPENDED_SQL.as_str(),
    ))
    .bind(sandbox_id)
    .bind(restore_epoch)
    .execute(tx.as_sqlx())
    .await?;
    Ok(result.rows_affected() == 1)
}
