//! A wake that supersedes an open suspend whose local capture landed.
//!
//! Before the capture lands, a wake finds the suspend open and is refused
//! like any operation that finds another one open (the typed busy answer).
//! After it lands ([`super::record_captured`]), the capture on the node is a
//! consistent copy of the sandbox, and the wake doesn't wait for its upload:
//! it opens a restore at a new epoch over the suspend and resumes from that
//! local copy on the same node. The suspend's upload carries on, but every
//! later write of the suspend is fenced by its epoch and matches nothing,
//! so it can't move the row to `suspended` or replace the restore source.

use std::time::Duration;

use pplx_space_golden_lifecycle::lease::Epoch;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};

use super::{Acquired, LeaseError, secs};

/// The hold a superseding restore that failed closes with: the row stays
/// where the restore left it, the capture stays pinned as its current local
/// artifact (it may still be the only copy), and nothing opens until an
/// operator clears the hold.
pub const SUPERSEDED_RESTORE_FAILED_HOLD: &str = "superseded_restore_failed";

/// How many superseded suspends' keys a row keeps, newest last
/// ([`supersede_captured_suspend`]); the statement spells it as the `14`
/// it slices from (`cardinality - (kept - 2)`).
pub const SUPERSEDED_KEYS_KEPT: usize = 16;

/// Opens a restore over the open suspend of `sandbox_id`, at a new epoch,
/// only while that suspend has recorded its capture at its current epoch
/// (`op_captured_epoch = lifecycle_epoch`), the row is `suspending` and no
/// hold is set. The restore's origin is `suspending`, and it carries the
/// captured step to its own epoch: that's what marks it as superseding
/// ([`is_superseding_restore`]), which a restore that opened on a
/// `suspending` row some other way (a legacy unfenced suspend's) isn't. The
/// row's lifecycle doesn't move; the substrate's wake moves it as it resumes
/// the capture.
///
/// The bump is the fence: the suspend's later writes, its result write and
/// its quarantine included, are at a stale epoch. The new epoch jumps past
/// the execution's generation as every open's does
/// ([`epoch_floor!`](crate::epoch_floor)), so the execution the restore
/// mints is newer than the suspended one.
///
/// The write also stamps `lifecycle_changed_at`, though the lifecycle
/// doesn't move: a suspended projection lands only for a capture that first
/// registered no earlier than the row's last lifecycle change
/// ([`capture_registered_at`](pplx_space_sandbox_portability::capture_registered_at)),
/// and the superseded capture's backup registered before the node answered
/// the suspend, so no backup of it, the in-flight upload's included, can
/// project the row to `suspended` from here.
///
/// The restore takes over `op_key`, so the write appends the suspend's key
/// to `op_superseded_keys`, which keeps the last [`SUPERSEDED_KEYS_KEPT`]:
/// an open with that key, a redelivery of the suspend's durable operation
/// once the restore closes, is refused as [`Acquired::Superseded`] instead
/// of suspending the woken sandbox again. A reconciler takeover of a
/// captured suspend keeps its key ([`super::take_over`]) for this.
///
/// A wake opens it as its deferred first write ([`super::PendingOpen::supersede`],
/// [`open_superseding`]), so a wake refused before it dispatches (a drain,
/// an admission limit, its own deadline) leaves the suspend as it was.
///
/// Returns the epoch it opened, or `None`: the suspend hasn't recorded its capture,
/// it closed, it was superseded already, or the row is held or gone.
pub async fn supersede_captured_suspend(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    owner: &str,
    key: Option<&str>,
    deadline: Duration,
    join: Option<&str>,
) -> Result<Option<Epoch>, LeaseError> {
    Ok(superseded(executor, sandbox_id, owner, key, deadline, join)
        .await?
        .map(|row| Epoch::new(row.epoch)))
}

#[derive(Debug, sqlx::FromRow)]
struct Superseded {
    epoch: i64,
    xact: String,
}

/// [`supersede_captured_suspend`]'s statement, with the transaction it ran
/// in.
async fn superseded(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    owner: &str,
    key: Option<&str>,
    deadline: Duration,
    join: Option<&str>,
) -> Result<Option<Superseded>, LeaseError> {
    Ok(sqlx::query_as(crate::lease_sql!(
        "UPDATE sandboxes s
            SET (lifecycle_epoch, op_key_epoch, op_captured_epoch) = (
                    SELECT bump.epoch, bump.epoch, bump.epoch
                      FROM (SELECT ",
        crate::epoch_floor!("s"),
        " AS epoch) bump
                ),
                op_kind = 'restore',
                op_owner = $2,
                op_origin = s.lifecycle,
                op_opened_at = clock_timestamp(),
                op_deadline = clock_timestamp() + make_interval(secs => $3),
                op_key = $4,
                op_superseded_keys = CASE
                    WHEN s.op_key IS NULL THEN s.op_superseded_keys
                    ELSE (array_append(COALESCE(s.op_superseded_keys, '{}'::TEXT[]), s.op_key))[
                        GREATEST(1, COALESCE(cardinality(s.op_superseded_keys), 0) - 14):]
                END,
                op_join = $5,
                lifecycle_changed_at = clock_timestamp(),
                ",
        crate::failing_run_open!("s", "'restore'", "$3"),
        "
          WHERE s.id = $1
            AND s.op_kind = 'suspend'
            AND s.op_captured_epoch = s.lifecycle_epoch
            AND s.hold_reason IS NULL
            AND LOWER(TRIM(s.lifecycle)) = 'suspending'
          RETURNING s.lifecycle_epoch AS epoch, pg_current_xact_id()::TEXT AS xact"
    ))
    .bind(sandbox_id)
    .bind(owner)
    .bind(secs(deadline))
    .bind(key)
    .bind(join)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

#[derive(Debug, sqlx::FromRow)]
struct Refusal {
    lifecycle_epoch: i64,
    op_kind: Option<String>,
    op_join: Option<String>,
    hold_reason: Option<String>,
}

/// Opens `open`, a wake's deferred supersede ([`super::PendingOpen::supersede`]),
/// in `conn`'s transaction: [`supersede_captured_suspend`] under the open's
/// owner, key, deadline and join. What it found when it didn't open is read
/// after it, for the gate's answer: the suspend still open without its
/// capture is `Busy`, which the gate answers with the typed busy result.
/// Until the substrate `admitted` the restore ([`super::admit_supersede`])
/// nothing opens, and the open suspend is `Busy` the same way.
pub(super) async fn open_superseding<C>(
    conn: &mut C,
    sandbox_id: SandboxId,
    open: &super::PendingOpen,
    admitted: bool,
) -> Result<(Result<Acquired, LeaseError>, Option<String>), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let opened = if admitted {
        superseded(
            &mut *conn,
            sandbox_id,
            &open.owner,
            open.key.as_deref(),
            open.deadline,
            open.join.as_deref(),
        )
        .await
    } else {
        Ok(None)
    };
    match opened {
        Ok(Some(row)) => Ok((
            Ok(Acquired::Opened {
                epoch: Epoch::new(row.epoch),
                origin: SandboxLifecycle::Suspending,
                retry: false,
            }),
            Some(row.xact),
        )),
        Ok(None) => {
            let refusal: Option<Refusal> = sqlx::query_as(crate::lease_sql!(
                "SELECT lifecycle_epoch, op_kind, op_join, hold_reason
                   FROM sandboxes
                  WHERE id = $1"
            ))
            .bind(sandbox_id)
            .fetch_optional((&mut *conn).into_sqlx())
            .await
            .map_err(DbError::from)?;
            Ok((refused(sandbox_id, refusal), None))
        }
        Err(LeaseError::Db(error)) => Err(error),
        Err(error) => Ok((Err(error), None)),
    }
}

/// The refusal [`open_superseding`] read.
fn refused(sandbox_id: SandboxId, refusal: Option<Refusal>) -> Result<Acquired, LeaseError> {
    let Some(refusal) = refusal else {
        return Ok(Acquired::NotFound);
    };
    if let Some(reason) = refusal.hold_reason {
        return Ok(Acquired::Held { reason });
    }
    let Some(kind) = refusal.op_kind else {
        // The suspend closed meanwhile: the gate reads the lease again.
        return Ok(Acquired::Contended);
    };
    let kind = kind.parse().map_err(|_| LeaseError::Unreadable {
        sandbox_id,
        column: "op_kind",
        value: kind,
    })?;
    Ok(Acquired::Busy {
        kind,
        epoch: Epoch::new(refusal.lifecycle_epoch),
        join: refusal.op_join,
    })
}

/// The suspend open on `sandbox_id`'s `suspending`, unheld row, if any:
/// whether it recorded its capture at the current epoch, which is when a
/// wake may supersede it ([`supersede_captured_suspend`]); before that a
/// wake is busy. A read, so a caller deciding whether to wait on the
/// suspend's upload doesn't; the supersede itself decides again.
pub async fn open_suspend(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<bool>, LeaseError> {
    Ok(sqlx::query_scalar(crate::lease_sql!(
        "SELECT s.op_captured_epoch IS NOT DISTINCT FROM s.lifecycle_epoch
           FROM sandboxes s
          WHERE s.id = $1
            AND s.op_kind = 'suspend'
            AND s.hold_reason IS NULL
            AND LOWER(TRIM(s.lifecycle)) = 'suspending'"
    ))
    .bind(sandbox_id)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// The keys of the suspends superseded on `sandbox_id`
/// ([`supersede_captured_suspend`]), oldest first; none for a missing row.
/// Each will be refused at its open, so none is a suspend to join.
pub async fn superseded_keys(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Vec<String>, DbError> {
    Ok(
        sqlx::query_scalar::<_, Option<Vec<String>>>(crate::lease_sql!(
            "SELECT op_superseded_keys FROM sandboxes WHERE id = $1"
        ))
        .bind(sandbox_id)
        .fetch_optional(executor.into_sqlx())
        .await?
        .flatten()
        .unwrap_or_default(),
    )
}

/// Whether a wake of target `target_id` of `org_id`, any product's, that
/// was requested ahead of the operation `before` is queued or running: a
/// suspend lands after every wake requested before it, as a wake lands
/// after every suspend requested before it ([`suspends_ahead`]), whether
/// or not the claim queue orders them.
pub async fn wakes_ahead(
    executor: impl Executor<'_>,
    org_id: pplx_space_accounts::OrgId,
    target_id: &str,
    before: uuid::Uuid,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar::<_, bool>(crate::lease_sql!(
        "SELECT EXISTS (
            SELECT 1
              FROM public_operations op
             WHERE op.org_id = $1
               AND op.kind = 'wake_sandbox'
               AND op.target_type = 'sandbox'
               AND op.target_id = $2
               AND op.state IN ('queued', 'running')
               AND COALESCE((op.requested_at, op.operation_id) < (
                   SELECT me.requested_at, me.operation_id
                     FROM public_operations me
                    WHERE me.org_id = $1 AND me.operation_id = $3), FALSE))"
    ))
    .bind(org_id)
    .bind(target_id)
    .bind(before)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// The suspends of `sandbox_id` (target `target_id` of `org_id`), any
/// product's, that a connect or a resume must land behind: whether one is queued (a superseded one,
/// requeued after its claim was reclaimed, won't suspend again and doesn't
/// count), and whether one runs
/// that hasn't opened its own suspend on the row. An operation opens its
/// lease under its ID (`key_prefix` and the operation's UUID, the key
/// [`acquire`](super::acquire) records), so a running suspend is open when
/// the row's open suspend carries its key, or a restore superseded it
/// ([`supersede_captured_suspend`]). A suspend open under another key is
/// someone else's, and the running one is still to open. The third answer
/// is whether one runs at all that no restore superseded, for a caller
/// that must land after the suspend ends rather than once it opens; the
/// fourth the row's lifecycle epoch as read with them, so two reads that
/// agree show no lease opened or closed between them. With `before`, an
/// operation of the same target, only suspends requested ahead of it in its
/// queue count, so a suspend requested after it never holds it.
pub async fn suspends_ahead(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    org_id: pplx_space_accounts::OrgId,
    target_id: &str,
    key_prefix: &str,
    before: Option<uuid::Uuid>,
) -> Result<(bool, bool, bool, Option<i64>), DbError> {
    Ok(
        sqlx::query_as::<_, (bool, bool, bool, Option<i64>)>(crate::lease_sql!(
            "SELECT COALESCE(BOOL_OR(op.state = 'queued' AND NOT COALESCE(
                    ($4 || op.operation_id::TEXT) = ANY(s.op_superseded_keys), FALSE)), FALSE),
                COALESCE(BOOL_OR(op.state = 'running' AND NOT COALESCE(
                    (s.op_kind = 'suspend'
                     AND LOWER(TRIM(s.lifecycle)) = 'suspending'
                     AND s.op_key = $4 || op.operation_id::TEXT)
                    OR ($4 || op.operation_id::TEXT) = ANY(s.op_superseded_keys), FALSE)), FALSE),
                COALESCE(BOOL_OR(op.state = 'running' AND NOT COALESCE(
                    ($4 || op.operation_id::TEXT) = ANY(s.op_superseded_keys), FALSE)), FALSE),
                (SELECT lifecycle_epoch FROM sandboxes WHERE id = $1)
           FROM public_operations op
           LEFT JOIN sandboxes s ON s.id = $1
          WHERE op.org_id = $2
            AND op.kind = 'suspend_sandbox'
            AND op.target_type = 'sandbox'
            AND op.target_id = $3
            AND op.state IN ('queued', 'running')
            AND ($5::UUID IS NULL OR COALESCE((op.requested_at, op.operation_id) < (
                SELECT me.requested_at, me.operation_id
                  FROM public_operations me
                 WHERE me.org_id = $2 AND me.operation_id = $5), TRUE))"
        ))
        .bind(sandbox_id)
        .bind(org_id)
        .bind(target_id)
        .bind(key_prefix)
        .bind(before)
        .fetch_one(executor.into_sqlx())
        .await?,
    )
}

/// Whether the open operation of `sandbox_id` at `epoch` is a restore that
/// superseded a captured suspend ([`supersede_captured_suspend`]): it
/// carries the captured step at its own epoch.
pub async fn is_superseding_restore(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    epoch: Epoch,
) -> Result<bool, LeaseError> {
    Ok(sqlx::query_scalar(crate::lease_sql!(
        "SELECT EXISTS (
             SELECT 1
               FROM sandboxes
              WHERE id = $1
                AND lifecycle_epoch = $2
                AND op_kind = 'restore'
                AND op_captured_epoch = $2
         )"
    ))
    .bind(sandbox_id)
    .bind(epoch.get())
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// `sandbox_id`'s stored lifecycle, and whether it's a superseding wake's
/// handoff in flight: still `suspending`, under the open restore that
/// superseded its captured suspend ([`supersede_captured_suspend`]). Both
/// from one read, so a handoff that lands between them can't be missed.
/// `None`: the row is gone.
pub async fn handoff_lifecycle(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<(String, bool)>, LeaseError> {
    Ok(sqlx::query_as(crate::lease_sql!(
        "SELECT lifecycle,
                COALESCE(LOWER(TRIM(lifecycle)) = 'suspending'
                         AND op_kind = 'restore'
                         AND op_captured_epoch = lifecycle_epoch, FALSE) AS handing_off
           FROM sandboxes
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// [`is_superseding_restore`] for the caller's own fenced operation: `false`
/// outside one.
pub async fn fenced_by_superseding_restore(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<bool, LeaseError> {
    match super::fence_epoch(sandbox_id) {
        Some(epoch) => is_superseding_restore(executor, sandbox_id, Epoch::new(epoch)).await,
        None => Ok(false),
    }
}

/// Whether an operation newer than `epoch` carries a captured step
/// (`op_captured_epoch` past it): a wake superseded the suspend at `epoch`
/// after its capture, or a takeover carried its capture on. Either way the
/// suspend at `epoch` is over, and nothing retries it.
pub async fn superseded_after(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    epoch: Epoch,
) -> Result<bool, LeaseError> {
    Ok(sqlx::query_scalar(crate::lease_sql!(
        "SELECT EXISTS (
             SELECT 1
               FROM sandboxes
              WHERE id = $1
                AND op_captured_epoch > $2
         )"
    ))
    .bind(sandbox_id)
    .bind(epoch.get())
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Closes a failed superseding restore as quarantined, with
/// [`SUPERSEDED_RESTORE_FAILED_HOLD`], only under `epoch`: the suspend it
/// superseded never became durable under the row, so its capture may be the
/// only copy, and a rollback to `suspended` would claim a durability nothing
/// established. The row keeps its lifecycle and its current local artifact.
/// `false`: the epoch is stale or the open operation isn't a superseding
/// restore, and nothing changed.
pub async fn quarantine_superseding_restore(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    epoch: Epoch,
) -> Result<bool, LeaseError> {
    let held = sqlx::query(crate::lease_sql!(
        "UPDATE sandboxes
            SET op_kind = NULL, op_owner = NULL, op_origin = NULL,
                op_opened_at = NULL, op_deadline = NULL,
                last_outcome = 'quarantined', last_outcome_at = now(),
                hold_reason = $3
          WHERE id = $1
            AND lifecycle_epoch = $2
            AND op_kind = 'restore'
            AND op_captured_epoch = $2"
    ))
    .bind(sandbox_id)
    .bind(epoch.get())
    .bind(SUPERSEDED_RESTORE_FAILED_HOLD)
    .execute(executor.into_sqlx())
    .await?;
    Ok(held.rows_affected() == 1)
}
