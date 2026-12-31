//! Writes the Kubernetes suspend flow makes to `sandboxes`: claiming a
//! suspend, recording its committed artifact, and finalizing the suspended
//! row, including the missing-pod finalization from the current snapshot.
//!
//! Also the sandbox row lock the pod retirement takes on a row that still
//! carries the committed suspend artifact
//! ([`lock_committed_artifact`]); the suspend commit's id-only lock is
//! [`crate::row_locks::lock_id`].
//!
//! The caller keeps everything around them: the execution locks
//! (`SELECT ... FOR UPDATE` on the `sandboxes` row that carries the
//! execution), the transactions the locks last for, the execution writes
//! beside each step, and the
//! claimed warm-pool slot delete. Every write runs on the executor its
//! caller passes, so it composes into the caller's transaction when there
//! is one; the lock runs on the caller's open transaction.
//!
//! Each lifecycle write passes the lifecycle lease
//! ([`lifecycle_lease::fence_epoch`]): under a stale epoch, or outside an
//! operation while one is open, a claim or record matches nothing and a
//! finalize fails with [`lifecycle_lease::FENCE_REFUSED_SQLSTATE`]. The
//! finalize is the suspend's final write and closes its operation.

use pplx_space_k8s_ids::PodUid;
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId, SandboxLifecycle};
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId};

use pplx_space_postgres_pool::{Db, DbError, Executor};
use pplx_space_sql_locator::sql;

use crate::lifecycle_lease;

/// Lock the sandbox row `FOR UPDATE` until the caller's transaction ends,
/// while it is `suspending` or `suspended` with `artifact_id` of
/// `artifact_kind` as its current local `suspend` artifact. Returns the
/// row's lifecycle as stored, or `None` when the row doesn't match. A row
/// that already fails the guard when the statement reads it is not locked;
/// under READ COMMITTED, one that a concurrent writer moves off the guard
/// while the statement waits for its lock can stay locked until the
/// transaction ends. The caller must pass its open transaction.
pub async fn lock_committed_artifact<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
    artifact_kind: ArtifactKind,
) -> Result<Option<String>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_scalar::<_, String>(sql!(
        "SELECT lifecycle
              FROM sandboxes
              WHERE id = $1
                AND lifecycle IN ('suspending', 'suspended')
                AND current_local_artifact_id = $2
                AND current_local_artifact_kind = $3
                AND current_local_artifact_origin = $4
              FOR UPDATE"
    ))
    .bind(sandbox_id)
    .bind(artifact_id.as_uuid())
    .bind(artifact_kind.as_str())
    .bind(ArtifactOrigin::Suspend.as_str())
    .fetch_optional(tx.into_sqlx())
    .await?)
}

/// **Operation step.** Claim the suspend of the execution at `generation`
/// tracking `pod_uid`: flip the row from `previous` to `suspending` while
/// that execution is still the active `running` one. Returns whether the row
/// flipped.
///
/// The caller tries each lifecycle a suspend may start from (`started`,
/// `paused`) in turn; a zero-row match means another writer won or the
/// execution moved on.
pub async fn claim(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: ExecutionGeneration,
    pod_uid: &PodUid,
    previous: SandboxLifecycle,
) -> Result<bool, DbError> {
    let claimed = sqlx::query(crate::lease_sql!(
        "UPDATE sandboxes s_w SET lifecycle = 'suspending'
                  FROM (SELECT p.*, x.* FROM sandboxes p JOIN sandbox_execution x ON x.execution_sandbox_id = p.id WHERE p.id = $1 FOR NO KEY UPDATE OF p FOR SHARE OF x) s WHERE s_w.id = s.id AND s.id = $1
                    AND s.lifecycle = $4
                    AND s.execution_generation = $2
                    AND s.execution_active
                    AND s.execution_pod_uid = $3
                    AND s.execution_state = 'running'
                    AND ",
        crate::fence_row!("s", "$5")
    ))
    .bind(sandbox_id.as_uuid())
    .bind(generation.get())
    .bind(pod_uid.as_str())
    .bind(previous.as_str())
    .bind(lifecycle_lease::fence_epoch(sandbox_id))
    .execute(executor.into_sqlx())
    .await?;
    Ok(claimed.rows_affected() == 1)
}

/// **Operation step.** [`claim`] from whichever of `previous` the row holds,
/// in one statement. A deferred suspend ([`lifecycle_lease::open_must_run`])
/// opens in that same statement ([`lifecycle_lease::first_write`]): it
/// opens on a row in `previous` or already `suspending` (a retried suspend
/// continues that claim, the caller's `Existing`, under a real epoch), and
/// flips it only when the execution is the one it claims. Returns whether
/// the row flipped.
pub async fn claim_from(
    db: &Db,
    sandbox_id: SandboxId,
    generation: ExecutionGeneration,
    pod_uid: &PodUid,
    previous: &[SandboxLifecycle],
) -> Result<bool, DbError> {
    let previous: Vec<String> = previous.iter().map(|l| l.as_str().to_owned()).collect();
    let Some(mut first) = lifecycle_lease::first_write::take(sandbox_id) else {
        if !lifecycle_lease::open_must_run(sandbox_id) {
            return claim_any(db, sandbox_id, generation, pod_uid, &previous).await;
        }
        // A refused or cancelled scope: the open raises the refusal, so the
        // claim mustn't land unfenced.
        let mut tx = db.begin().await?;
        let mut from: Vec<&str> = previous.iter().map(String::as_str).collect();
        from.push(SandboxLifecycle::Suspending.as_str());
        lifecycle_lease::open_pending_from(&mut tx, sandbox_id, &from).await?;
        let claimed = claim_any(&mut tx, sandbox_id, generation, pod_uid, &previous).await?;
        tx.commit().await?;
        return Ok(claimed);
    };
    let mut from: Vec<&str> = previous.iter().map(String::as_str).collect();
    from.push(SandboxLifecycle::Suspending.as_str());
    // In a transaction of its own, as every fused first write is, so an
    // open the resolve refuses (late, or its gate gone) rolls back with it.
    let mut tx = db.begin().await?;
    loop {
        let row: Result<Option<OpenedClaim>, DbError> = first
            .bind(sqlx::query_as(sqlx::AssertSqlSafe(
                OPEN_AND_CLAIM_SQL.as_str(),
            )))
            .bind(sandbox_id.as_uuid())
            .bind(generation.get())
            .bind(pod_uid.as_str())
            .bind(&previous)
            .fetch_optional((&mut tx).into_sqlx())
            .await
            .map_err(DbError::from);
        let claimed = row
            .as_ref()
            .ok()
            .and_then(|row| row.as_ref().map(|row| row.claimed));
        let opened = row.map(|row| row.map(|row| (row.opened_epoch, row.opened_in)));
        match first
            .resolve_in(&mut tx, sandbox_id, opened, Some(&from))
            .await?
        {
            lifecycle_lease::first_write::Resolved::Opened => {
                let xact = lifecycle_lease::fence_xact(sandbox_id);
                tx.commit().await?;
                if let Some(xact) = xact {
                    lifecycle_lease::note_open_committed(sandbox_id, &xact);
                }
                return Ok(claimed == Some(true));
            }
            lifecycle_lease::first_write::Resolved::Missed => {
                tx.commit().await?;
                return Ok(false);
            }
            lifecycle_lease::first_write::Resolved::Retry(again) => first = again,
        }
    }
}

/// [`claim_from`]'s fused statement: `$1` to `$7` the open
/// ([`lifecycle_lease::first_write::FirstOpen::bind`]), `$8` the sandbox,
/// `$9` the generation, `$10` the pod UID, `$11` the lifecycles it claims
/// from. The lifecycle the open records as its origin is the one it found,
/// so `claimed` reads it back.
static OPEN_AND_CLAIM_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    sql!(concat!(
        "UPDATE sandboxes s_w
            SET lifecycle = CASE
                    WHEN s.lifecycle = ANY($11::TEXT[])
                     AND s.execution_generation = $9
                     AND s.execution_active
                     AND s.execution_pod_uid = $10
                     AND s.execution_state = 'running'
                    THEN 'suspending'
                    ELSE s.lifecycle
                END, ",
        crate::open_set!("s"),
        "
          FROM (SELECT p.id, p.hold_reason, p.last_outcome, p.last_outcome_at, p.failing_run,
                       p.lifecycle, p.lifecycle_epoch,
                       p.op_key, p.op_key_epoch, p.op_kind, p.op_superseded_keys, x.execution_active,
                       x.execution_generation, x.execution_pod_uid, x.execution_state
                  FROM sandboxes p
                  JOIN sandbox_execution x ON x.execution_sandbox_id = p.id
                 WHERE p.id = $8
                   FOR NO KEY UPDATE OF p FOR SHARE OF x) s
          WHERE s_w.id = s.id
            AND (s.lifecycle = ANY($11::TEXT[]) OR s.lifecycle = 'suspending')
            AND ",
        crate::open_guard!("s"),
        "
            AND ",
        crate::open_unsuperseded!("s"),
        "
         RETURNING ",
        crate::open_returning!("s_w"),
        ", s_w.lifecycle = 'suspending' AND s_w.op_origin <> 'suspending' AS claimed"
    ))
});

#[derive(sqlx::FromRow)]
struct OpenedClaim {
    opened_epoch: i64,
    opened_in: Option<String>,
    claimed: bool,
}

async fn claim_any(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: ExecutionGeneration,
    pod_uid: &PodUid,
    previous: &[String],
) -> Result<bool, DbError> {
    let claimed = sqlx::query(crate::lease_sql!(
        "UPDATE sandboxes s_w SET lifecycle = 'suspending'
                  FROM (SELECT p.*, x.* FROM sandboxes p JOIN sandbox_execution x ON x.execution_sandbox_id = p.id WHERE p.id = $1 FOR NO KEY UPDATE OF p FOR SHARE OF x) s WHERE s_w.id = s.id AND s.id = $1
                    AND s.lifecycle = ANY($4)
                    AND s.execution_generation = $2
                    AND s.execution_active
                    AND s.execution_pod_uid = $3
                    AND s.execution_state = 'running'
                    AND ",
        crate::fence_row!("s", "$5")
    ))
    .bind(sandbox_id.as_uuid())
    .bind(generation.get())
    .bind(pod_uid.as_str())
    .bind(previous)
    .bind(lifecycle_lease::fence_epoch(sandbox_id))
    .execute(executor.into_sqlx())
    .await?;
    Ok(claimed.rows_affected() == 1)
}

/// **Operation step.** Record the artifact a node committed for the
/// in-flight suspend as the row's current local artifact marker (origin
/// `suspend`). Returns whether the row was still `suspending`.
///
/// The only guard is `lifecycle = 'suspending'`, which the statement also
/// re-assigns. The caller locks the row first and, in the same transaction,
/// fences a `deleting` artifact and marks the execution suspend-committed. The
/// caller must pass its open transaction.
pub async fn record_committed_artifact<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
    artifact_kind: ArtifactKind,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let updated = sqlx::query(crate::lease_sql!(
        "UPDATE sandboxes
                SET lifecycle = 'suspending',
                    current_local_artifact_id = $2,
                    current_local_artifact_kind = $3,
                    current_local_artifact_origin = 'suspend'
              WHERE id = $1
                AND lifecycle = 'suspending'
                AND ",
        crate::fence_row!("sandboxes", "$4")
    ))
    .bind(sandbox_id.as_uuid())
    .bind(artifact_id.as_uuid())
    .bind(artifact_kind.as_str())
    .bind(lifecycle_lease::fence_epoch(sandbox_id))
    .execute(tx.into_sqlx())
    .await?;
    Ok(updated.rows_affected() == 1)
}

/// **Operation step.** Finalize a committed suspend: retire the active
/// execution, invalidate open port exposures and leave the row `suspended`
/// and unplaced, with `artifact_id` as its current local `suspend` artifact.
///
/// One statement: it retires the execution on the row itself and a CTE
/// writes the port exposures. It has no lifecycle predicate of its own: it
/// relies on the caller's sandbox row lock and the re-checks it made under
/// it in the same transaction. Its only other test is the lease fence, on
/// the row, so a refused fence is the one way it matches no row. The caller
/// must pass its open transaction.
pub async fn finalize_with_committed_artifact<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
    artifact_kind: ArtifactKind,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let epoch = lifecycle_lease::fence_epoch(sandbox_id);
    let finalized = sqlx::query(crate::lease_sql!(
        "WITH candidate AS MATERIALIZED (
                 SELECT p.id
                   FROM sandboxes p
                   JOIN sandbox_execution x ON x.execution_sandbox_id = p.id
                  WHERE p.id = $1
                    AND ",
        crate::fence_row!("p", "$5"),
        "
                    FOR NO KEY UPDATE OF p FOR SHARE OF x
             ),
             reset_port_exposures AS (\n\
                 UPDATE sandbox_port_exposures spe\n\
                    SET apply_state = 'pending',\n\
                        last_applied_node_id = NULL,\n\
                        last_error = NULL,\n\
                        last_bridge_status = NULL,\n\
                        last_applied_bridge_generation = NULL,\n\
                        last_observed_at = NULL,\n\
                        updated_at = NOW()\n\
                   FROM candidate\n\
                  WHERE spe.sandbox_id = candidate.id\n\
                    AND spe.desired_state = 'open'\n\
                  RETURNING spe.sandbox_id\n\
             ),
             finalized AS (
             UPDATE sandboxes s
                SET lifecycle = 'suspended',
                    placement = 'unplaced',
                    active_node_id = NULL,
                    command_ready_pending = FALSE,
                    current_local_artifact_id = $2,\n\
                    current_local_artifact_kind = $3,\n\
                    current_local_artifact_origin = $4,
                    op_kind = NULL, op_owner = NULL, op_origin = NULL,
                    op_opened_at = NULL, op_deadline = NULL,
                    last_outcome = CASE WHEN s.op_kind IS NULL THEN s.last_outcome ELSE 'completed' END,
                    last_outcome_at = CASE WHEN s.op_kind IS NULL THEN s.last_outcome_at ELSE now() END
               FROM candidate
              WHERE s.id = candidate.id
                AND ",
        // Rechecked on the row the update locks, beside the candidate's read.
        crate::fence_row!("s", "$5"),
        "
              RETURNING s.id
             ),
             -- Nothing reads this, so it runs after `finalized`, and only
             -- on the row it wrote.
             retired_execution AS (
                 UPDATE sandbox_execution x
                    SET ",
        crate::retire_execution_set!("x", "'suspended'"),
        "
                   FROM finalized
                  WHERE x.execution_sandbox_id = finalized.id
             )
             SELECT 1 FROM finalized"
    ))
    .bind(sandbox_id)
    .bind(artifact_id.as_uuid())
    .bind(artifact_kind.as_str())
    .bind(ArtifactOrigin::Suspend.as_str())
    .bind(epoch)
    .execute((&mut *tx).into_sqlx())
    .await?;
    // The lease's test is the only one besides the id: no row is a refusal,
    // or a gone row.
    if finalized.rows_affected() == 0 {
        lifecycle_lease::refuse_if_present(&mut *tx, sandbox_id).await?;
    }
    // The suspend's final write: it closed the operation (once its
    // transaction commits).
    lifecycle_lease::note_closed(sandbox_id, true);
    Ok(())
}

/// Hands a `suspending` row a restore superseded the suspend of
/// ([`lifecycle_lease::supersede`]) to that restore, once the suspended
/// execution's pod is gone: the row reads `restoring`, unplaced, with the
/// execution at `generation` on `pod_uid` retired. The current local
/// artifact stays the suspend's capture, so the restore resumes it from the
/// source node's local copy, and it stays pinned whatever the restore does.
/// The superseded suspend's upload carries on and its writes are stale.
///
/// It lands only under the caller's superseding restore (fenced at its
/// epoch, with the captured step carried to it), on that exact execution.
/// Returns whether it landed. The caller must pass its open transaction.
pub async fn hand_off_superseded_suspend<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    generation: i64,
    pod_uid: &str,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let epoch = lifecycle_lease::fence_epoch(sandbox_id);
    let handed: Option<i32> = sqlx::query_scalar(crate::lease_sql!(
        "WITH candidate AS MATERIALIZED (
                 SELECT p.id
                   FROM sandboxes p
                   JOIN sandbox_execution x ON x.execution_sandbox_id = p.id
                  WHERE p.id = $1
                    AND LOWER(TRIM(p.lifecycle)) = 'suspending'
                    AND p.op_kind = 'restore'
                    AND p.op_captured_epoch = p.lifecycle_epoch
                    AND x.execution_active
                    AND x.execution_generation = $2
                    AND x.execution_pod_uid = $3
                    AND ",
        crate::fence_row!("p", "$4"),
        "
                    FOR NO KEY UPDATE OF p FOR UPDATE OF x
             ),
             reset_port_exposures AS (
                 UPDATE sandbox_port_exposures spe
                    SET apply_state = 'pending',
                        last_applied_node_id = NULL,
                        last_error = NULL,
                        last_bridge_status = NULL,
                        last_applied_bridge_generation = NULL,
                        last_observed_at = NULL,
                        updated_at = NOW()
                   FROM candidate
                  WHERE spe.sandbox_id = candidate.id
                    AND spe.desired_state = 'open'
                  RETURNING spe.sandbox_id
             ),
             handed AS (
                 UPDATE sandboxes s
                    SET lifecycle = 'restoring',
                        placement = 'unplaced',
                        active_node_id = NULL,
                        command_ready_pending = FALSE
                   FROM candidate
                  WHERE s.id = candidate.id
                    AND ",
        crate::fence_row!("s", "$4"),
        "
                  RETURNING s.id
             ),
             retired_execution AS (
                 UPDATE sandbox_execution x
                    SET ",
        crate::retire_execution_set!("x", "'suspended'"),
        "
                   FROM handed
                  WHERE x.execution_sandbox_id = handed.id
             )
             SELECT 1 FROM handed"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .bind(pod_uid)
    .bind(epoch)
    .fetch_optional((&mut *tx).into_sqlx())
    .await?;
    Ok(handed.is_some())
}

/// **Inference.** Finalize a `suspending` row whose pod went missing, from
/// the current snapshot: leave it `suspended` and unplaced, clearing the
/// current local artifact marker when `clear_marker` (the caller's
/// `missing_suspending_pod_revert_eligibility` answer) says it is stale.
///
/// Matches the row by id alone, with no lifecycle predicate of its own: it
/// relies on the caller's sandbox row lock, its eligibility select and its
/// retirement of the active execution, all in the same transaction. The caller
/// must pass its open transaction.
pub async fn finalize_missing_pod_from_current_snapshot<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    clear_marker: bool,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let finalized = sqlx::query(crate::lease_sql!(
        "UPDATE sandboxes s SET lifecycle = 'suspended',
                    placement = 'unplaced',
                    active_node_id = NULL,
                    command_ready_pending = FALSE,
                    current_local_artifact_id = CASE WHEN $2 THEN NULL ELSE s.current_local_artifact_id END,\n\
                    current_local_artifact_kind = CASE WHEN $2 THEN NULL ELSE s.current_local_artifact_kind END,\n\
                    current_local_artifact_origin = CASE WHEN $2 THEN NULL ELSE s.current_local_artifact_origin END WHERE s.id = $1 AND ",
        crate::fence_row!("s", "$3")
    ))
    .bind(sandbox_id)
    .bind(clear_marker)
    .bind(lifecycle_lease::fence_epoch(sandbox_id))
    .execute((&mut *tx).into_sqlx())
    .await?;
    if finalized.rows_affected() == 0 {
        lifecycle_lease::refuse_if_present(&mut *tx, sandbox_id).await?;
    }
    Ok(())
}
