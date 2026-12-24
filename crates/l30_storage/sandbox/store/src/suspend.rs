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

use pplx_space_k8s_ids::PodUid;
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId, SandboxLifecycle};
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId};

use pplx_space_postgres_pool::{Db, DbError, Executor, Tx};
use pplx_space_sandbox_aggregate_model::{Actor, Command, OperationKind};
use pplx_space_sql_locator::sql;

use crate::aggregate_enforce::{self, EnforceError, Plan};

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
    let claimed = sqlx::query(sql!(
        "UPDATE sandboxes s
                    SET lifecycle = 'suspending'
                   FROM sandbox_k8s_executions e
                  WHERE s.id = $1
                    AND s.lifecycle = $4
                    AND e.sandbox_id = s.id
                    AND e.generation = $2
                    AND e.active
                    AND e.pod_uid = $3
                    AND e.state = 'running'"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(generation.get())
    .bind(pod_uid.as_str())
    .bind(previous.as_str())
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
    let updated = sqlx::query(sql!(
        "UPDATE sandboxes
                SET lifecycle = 'suspending',
                    current_local_artifact_id = $2,
                    current_local_artifact_kind = $3,
                    current_local_artifact_origin = 'suspend'
              WHERE id = $1
                AND lifecycle = 'suspending'"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(artifact_id.as_uuid())
    .bind(artifact_kind.as_str())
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
    sqlx::query(sql!(
        "WITH candidate AS MATERIALIZED (
                 SELECT id
                   FROM sandboxes
                  WHERE id = $1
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
    .execute(tx.into_sqlx())
    .await?;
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
                    current_local_artifact_origin = CASE WHEN $2 THEN NULL ELSE s.current_local_artifact_origin END WHERE s.id = $1"
    ))
        .bind(sandbox_id)
        .bind(clear_marker)
        .execute(tx.into_sqlx())
        .await?;
    Ok(())
}

/// **Operation step**, enforce mode ([`crate::aggregate_enforce`]): the
/// document decides [`claim`]. Opens a Suspend operation from whichever
/// lifecycle the document allows one from (`started` or `paused`), and
/// projects `suspending` while the execution at `generation` tracking
/// `pod_uid` is still the active `running` one. Returns whether the suspend
/// was claimed; a refused or lost claim writes nothing.
///
/// The document records the step as the reconciler's: the substrate that
/// claims doesn't know who asked for the suspend.
///
/// # Errors
///
/// The database's or the document's errors.
pub async fn claim_enforced(
    db: &Db,
    sandbox_id: SandboxId,
    generation: ExecutionGeneration,
    pod_uid: &PodUid,
) -> Result<bool, EnforceError> {
    let mut tx = db.begin().await?;
    let begin = Command::Begin {
        kind: OperationKind::Suspend,
        actor: Actor::Reconciler,
        deadline: None,
    };
    let plan = match aggregate_enforce::plan(&mut tx, sandbox_id, &begin).await {
        Err(EnforceError::Refused(_)) => return Ok(false),
        plan => plan?,
    };
    let claimed = sqlx::query(sql!(
        "UPDATE sandboxes s
            SET lifecycle = 'suspending'
          WHERE s.id = $1
            AND EXISTS (
                SELECT 1
                  FROM sandbox_k8s_executions e
                 WHERE e.sandbox_id = s.id
                   AND e.generation = $2
                   AND e.active
                   AND e.pod_uid = $3
                   AND e.state = 'running'
            )"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(generation.get())
    .bind(pod_uid.as_str())
    .execute(Executor::into_sqlx(&mut tx))
    .await
    .map_err(DbError::from)?
    .rows_affected()
        == 1;
    if !claimed {
        return Ok(false);
    }
    match aggregate_enforce::commit(&mut tx, plan).await {
        Err(EnforceError::Raced(_)) => return Ok(false),
        committed => committed?,
    };
    tx.commit().await?;
    Ok(true)
}

/// **Inference**, enforce mode: whether the row's current local artifact is
/// `artifact_id` of `artifact_kind`, from a suspend. The unlocked check
/// [`lock_committed_artifact`] makes under its lock, without the lifecycle
/// filter: the document decides the lifecycle.
///
/// # Errors
///
/// The database's error.
pub async fn committed_artifact_matches(
    tx: &mut Tx<'_>,
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
    artifact_kind: ArtifactKind,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar::<_, bool>(sql!(
        "SELECT EXISTS (
             SELECT 1
               FROM sandboxes
              WHERE id = $1
                AND current_local_artifact_id = $2
                AND current_local_artifact_kind = $3
                AND current_local_artifact_origin = $4
         )"
    ))
    .bind(sandbox_id)
    .bind(artifact_id.as_uuid())
    .bind(artifact_kind.as_str())
    .bind(ArtifactOrigin::Suspend.as_str())
    .fetch_one(Executor::into_sqlx(&mut *tx))
    .await?)
}

/// Enforce mode: plan settling the open Suspend operation. The plan writes
/// nothing when the document already settled it (`suspended`, nothing
/// open); the caller then has nothing to finalize.
///
/// # Errors
///
/// [`EnforceError::Refused`] when no Suspend operation is open and the
/// sandbox isn't `suspended`, and the database's or the document's errors.
pub async fn settle_plan(tx: &mut Tx<'_>, sandbox_id: SandboxId) -> Result<Plan, EnforceError> {
    let settle = Command::Settle {
        kind: OperationKind::Suspend,
        owner: None,
        node: None,
    };
    aggregate_enforce::plan(tx, sandbox_id, &settle).await
}

/// **Operation step**, enforce mode: [`finalize_with_committed_artifact`]
/// as the projection of `plan` (from [`settle_plan`]), then the plan's
/// document writes.
///
/// # Errors
///
/// [`EnforceError::Raced`] when the document moved after the plan read it,
/// and the database's or the document's errors.
pub async fn finalize_enforced(
    tx: &mut Tx<'_>,
    plan: Plan,
    artifact_id: LocalArtifactId,
    artifact_kind: ArtifactKind,
) -> Result<(), EnforceError> {
    finalize_with_committed_artifact(&mut *tx, plan.sandbox_id(), artifact_id, artifact_kind)
        .await?;
    aggregate_enforce::commit(tx, plan).await?;
    Ok(())
}
