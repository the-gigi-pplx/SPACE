//! Writes the Kubernetes suspend flow makes to `sandboxes`: claiming a
//! suspend, recording its committed artifact, and finalizing the suspended
//! row, including the missing-pod finalization from the current snapshot.
//!
//! Also the sandbox row lock the pod retirement takes on a row that still
//! carries the committed suspend artifact
//! ([`lock_committed_artifact`]); the suspend commit's id-only lock is
//! [`crate::row_locks::lock_id`].
//!
//! The caller keeps everything around them: the execution row locks
//! (`SELECT ... FOR UPDATE` on `sandbox_k8s_executions`), the transactions
//! the locks last for, the execution-row writes beside each step, and the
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
        "UPDATE sandboxes s
                    SET lifecycle = 'suspending'
                   FROM sandbox_k8s_executions e
                  WHERE s.id = $1
                    AND s.lifecycle = $4
                    AND e.sandbox_id = s.id
                    AND e.generation = $2
                    AND e.active
                    AND e.pod_uid = $3
                    AND e.state = 'running'
                    AND ",
        crate::lease_allows!("$1", "$5")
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
/// in one statement. A deferred suspend
/// ([`lifecycle_lease::open_must_run`]) opens in the same transaction, so
/// the open and the claim share one commit; otherwise the claim is the one
/// statement. Returns whether the row flipped.
pub async fn claim_from(
    db: &Db,
    sandbox_id: SandboxId,
    generation: ExecutionGeneration,
    pod_uid: &PodUid,
    previous: &[SandboxLifecycle],
) -> Result<bool, DbError> {
    let previous: Vec<String> = previous.iter().map(|l| l.as_str().to_owned()).collect();
    // A refused or cancelled scope takes the open path too, which raises
    // the refusal: its claim mustn't land unfenced.
    if !lifecycle_lease::open_must_run(sandbox_id) {
        return claim_any(db, sandbox_id, generation, pod_uid, &previous).await;
    }
    let mut tx = db.begin().await?;
    // The open also takes a row already `suspending`: a retried suspend
    // continues that claim (the caller's `Existing`) under a real epoch.
    let mut from: Vec<&str> = previous.iter().map(String::as_str).collect();
    from.push(SandboxLifecycle::Suspending.as_str());
    lifecycle_lease::open_pending_from(&mut tx, sandbox_id, &from).await?;
    let claimed = claim_any(&mut tx, sandbox_id, generation, pod_uid, &previous).await?;
    tx.commit().await?;
    Ok(claimed)
}

async fn claim_any(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: ExecutionGeneration,
    pod_uid: &PodUid,
    previous: &[String],
) -> Result<bool, DbError> {
    let claimed = sqlx::query(crate::lease_sql!(
        "UPDATE sandboxes s
                    SET lifecycle = 'suspending'
                   FROM sandbox_k8s_executions e
                  WHERE s.id = $1
                    AND s.lifecycle = ANY($4)
                    AND e.sandbox_id = s.id
                    AND e.generation = $2
                    AND e.active
                    AND e.pod_uid = $3
                    AND e.state = 'running'
                    AND ",
        crate::lease_allows!("$1", "$5")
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
        crate::lease_allows!("$1", "$4")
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
/// One statement whose CTEs also write `sandbox_k8s_executions` and the port
/// exposures. It has no lifecycle
/// predicate of its own and matches the row by id alone: it relies on the
/// caller's sandbox and execution row locks and the re-checks it made under
/// them in the same transaction. The caller must pass its open transaction.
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
    sqlx::query(sql!(
        "WITH candidate AS MATERIALIZED (
                 SELECT id
                   FROM sandboxes
                  WHERE id = $1
                    AND public.sandbox_lifecycle_fence_assert($1, $5)
             ),
             lease_closed AS (
                 UPDATE sandbox_lifecycle_leases l
                    SET op_kind = NULL, op_owner = NULL, op_origin = NULL,
                        op_opened_at = NULL, op_deadline = NULL,
                        last_outcome = 'completed', last_outcome_at = now()
                   FROM candidate
                  WHERE l.sandbox_id = candidate.id
                    AND l.epoch = $5
                    AND l.op_kind IS NOT NULL
             ),
             retired_execution AS (\n\
                 UPDATE sandbox_k8s_executions e\n\
                    SET active = FALSE,\n\
                        state = 'suspended',\n\
                        pod_ip = NULL,\n\
                        terminated_at = COALESCE(e.terminated_at, NOW()),\n\
                        updated_at = NOW()\n\
                   FROM candidate\n\
                  WHERE e.sandbox_id = candidate.id\n\
                    AND e.active\n\
                  RETURNING e.sandbox_id\n\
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
             )
             UPDATE sandboxes s
                SET lifecycle = 'suspended',
                    placement = 'unplaced',
                    active_node_id = NULL,
                    command_ready_pending = FALSE,
                    current_local_artifact_id = $2,\n\
                    current_local_artifact_kind = $3,\n\
                    current_local_artifact_origin = $4
               FROM candidate
              WHERE s.id = candidate.id"
    ))
    .bind(sandbox_id)
    .bind(artifact_id.as_uuid())
    .bind(artifact_kind.as_str())
    .bind(ArtifactOrigin::Suspend.as_str())
    .bind(epoch)
    .execute(tx.into_sqlx())
    .await?;
    // The suspend's final write: it closed the operation (once its
    // transaction commits).
    lifecycle_lease::note_closed(sandbox_id, true);
    Ok(())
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
    sqlx::query(sql!(
        "UPDATE sandboxes s SET lifecycle = 'suspended',
                    placement = 'unplaced',
                    active_node_id = NULL,
                    command_ready_pending = FALSE,
                    current_local_artifact_id = CASE WHEN $2 THEN NULL ELSE s.current_local_artifact_id END,\n\
                    current_local_artifact_kind = CASE WHEN $2 THEN NULL ELSE s.current_local_artifact_kind END,\n\
                    current_local_artifact_origin = CASE WHEN $2 THEN NULL ELSE s.current_local_artifact_origin END WHERE s.id = $1 AND public.sandbox_lifecycle_fence_assert($1, $3)"
    ))
        .bind(sandbox_id)
        .bind(clear_marker)
        .bind(lifecycle_lease::fence_epoch(sandbox_id))
        .execute(tx.into_sqlx())
        .await?;
    Ok(())
}
