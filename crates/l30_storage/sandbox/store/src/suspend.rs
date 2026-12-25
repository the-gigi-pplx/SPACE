//! Writes the Kubernetes suspend flow makes to `sandboxes`: claiming a
//! suspend, committing its artifact, and finalizing the suspended row,
//! including the missing-pod finalization from the current snapshot.
//!
//! Each step is CAS-first: its guarded `UPDATE` on the sandbox row is the
//! step's first statement and its only lock round trip, and the execution
//! writes ride in the same statement, joined on the row it claimed. There
//! is no separate `SELECT ... FOR UPDATE`. The claim returns the suspend's
//! [`LifecycleEpoch`], and the commit and the finalize name it, so a step
//! of a suspend the aggregate has since moved past matches nothing. Checks that read other tables
//! run after the CAS in the same transaction, and the caller rolls back
//! when one fails. Every write runs on the executor its caller passes.

use pplx_space_k8s_ids::PodUid;
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId};
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId};

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;

use crate::lifecycle_epoch::LifecycleEpoch;

/// **Operation step.** Claim the suspend of the execution at `generation`
/// tracking `pod_uid`: flip the row from `started` or `paused` to
/// `suspending` while that execution is still the active `running` one.
/// Returns the suspend's epoch (the one the flip bumped to), or `None` when
/// another writer won or the execution moved on.
pub async fn claim(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: ExecutionGeneration,
    pod_uid: &PodUid,
) -> Result<Option<LifecycleEpoch>, DbError> {
    Ok(sqlx::query_scalar::<_, LifecycleEpoch>(sql!(
        "UPDATE sandboxes s
                    SET lifecycle = 'suspending'
                   FROM sandbox_k8s_executions e
                  WHERE s.id = $1
                    AND s.lifecycle IN ('started', 'paused')
                    AND e.sandbox_id = s.id
                    AND e.generation = $2
                    AND e.active
                    AND e.pod_uid = $3
                    AND e.state = 'running'
              RETURNING s.lifecycle_epoch"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(generation.get())
    .bind(pod_uid.as_str())
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// What [`commit_artifact`] wrote.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommitArtifact {
    /// The `suspending` row took the artifact marker (and its row lock).
    pub sandbox: bool,
    /// The execution moved to (or stayed in) `suspended_state`.
    pub execution: bool,
}

impl CommitArtifact {
    /// Both writes landed; anything else must roll back.
    pub fn committed(self) -> bool {
        self.sandbox && self.execution
    }
}

/// **Operation step.** Record the artifact a node committed for the
/// in-flight suspend at `epoch` of the active execution at `generation`
/// tracking `pod_uid`: set it as the `suspending` row's current local artifact
/// marker (origin `suspend`) and move that execution from `running_state`
/// to `suspended_state` (or touch it when it is already there).
///
/// One statement, sandbox first: the sandbox CAS is the step's only lock
/// round trip, and the execution write re-checks its own guard on the row
/// it locks. When only the sandbox half lands ([`CommitArtifact::committed`]
/// is false) the caller must roll back. Checks that read other tables (the
/// deleting-artifact fence) go after it, in the same transaction, so they
/// see every writer the row lock serialized. The caller must pass its open
/// transaction.
#[allow(clippy::too_many_arguments, reason = "distinct fences and states")]
pub async fn commit_artifact<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    epoch: LifecycleEpoch,
    generation: ExecutionGeneration,
    pod_uid: &PodUid,
    artifact_id: LocalArtifactId,
    artifact_kind: ArtifactKind,
    suspended_state: &str,
    running_state: &str,
) -> Result<CommitArtifact, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let (sandbox, execution) = sqlx::query_as::<_, (bool, bool)>(sql!(
        "WITH committed_sandbox AS (
                 UPDATE sandboxes s
                    SET current_local_artifact_id = $4,
                        current_local_artifact_kind = $5,
                        current_local_artifact_origin = 'suspend'
                  WHERE s.id = $1
                    AND s.lifecycle = 'suspending'
                    AND s.lifecycle_epoch = $8
                    AND EXISTS (
                        SELECT 1
                          FROM sandbox_k8s_executions x
                         WHERE x.sandbox_id = s.id
                           AND x.generation = $2
                           AND x.active
                           AND x.pod_uid = $3
                           AND x.state IN ($6, $7)
                    )
                 RETURNING s.id
             ),
             committed_execution AS (
                 UPDATE sandbox_k8s_executions e
                    SET state = $6,
                        updated_at = NOW()
                   FROM committed_sandbox
                  WHERE e.sandbox_id = committed_sandbox.id
                    AND e.generation = $2
                    AND e.active
                    AND e.pod_uid = $3
                    AND e.state IN ($6, $7)
                 RETURNING e.sandbox_id
             )
             SELECT EXISTS (SELECT 1 FROM committed_sandbox),
                    EXISTS (SELECT 1 FROM committed_execution)"
    ))
    .bind(sandbox_id)
    .bind(generation.get())
    .bind(pod_uid.as_str())
    .bind(artifact_id.as_uuid())
    .bind(artifact_kind.as_str())
    .bind(suspended_state)
    .bind(running_state)
    .bind(epoch)
    .fetch_one(tx.into_sqlx())
    .await?;
    Ok(CommitArtifact { sandbox, execution })
}

/// **Test staging.** Record the artifact a node committed for the
/// in-flight suspend as the row's current local artifact marker (origin
/// `suspend`), with no execution write. Returns whether the row was still
/// `suspending`. The product's commit is [`commit_artifact`]; tests use
/// this single-statement CAS to stage a committed suspend.
#[cfg(any(test, feature = "test-support"))]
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
                SET current_local_artifact_id = $2,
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

/// **Operation step.** Finalize the committed suspend at `epoch` of the
/// execution at `generation` tracking `pod_uid`: leave the `suspending` row
/// that carries
/// `artifact_id` as its `suspend` marker `suspended` and unplaced, retire
/// that execution (active, in `suspended_state`) and invalidate open port
/// exposures. Returns whether it finalized.
///
/// One statement led by the sandbox CAS, which takes the row lock; the
/// execution and port writes join on it, so nothing else is locked first.
/// The execution write re-checks its own guard on the row it locks; when it
/// misses (`false` with the sandbox half written) the caller must roll back.
/// The caller must pass its open transaction.
#[allow(clippy::too_many_arguments, reason = "distinct fences and states")]
pub async fn finalize<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    epoch: LifecycleEpoch,
    generation: ExecutionGeneration,
    pod_uid: &PodUid,
    artifact_id: LocalArtifactId,
    artifact_kind: ArtifactKind,
    suspended_state: &str,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_scalar::<_, bool>(sql!(
        "WITH finalized AS (
                 UPDATE sandboxes s
                    SET lifecycle = 'suspended',
                        placement = 'unplaced',
                        active_node_id = NULL,
                        command_ready_pending = FALSE
                  WHERE s.id = $1
                    AND s.lifecycle = 'suspending'
                    AND s.lifecycle_epoch = $8
                    AND s.current_local_artifact_id = $4
                    AND s.current_local_artifact_kind = $5
                    AND s.current_local_artifact_origin = $6
                    AND EXISTS (
                        SELECT 1
                          FROM sandbox_k8s_executions x
                         WHERE x.sandbox_id = s.id
                           AND x.generation = $2
                           AND x.active
                           AND x.pod_uid = $3
                           AND x.state = $7
                    )
                 RETURNING s.id
             ),
             retired_execution AS (
                 UPDATE sandbox_k8s_executions e
                    SET active = FALSE,
                        pod_ip = NULL,
                        terminated_at = COALESCE(e.terminated_at, NOW()),
                        updated_at = NOW()
                   FROM finalized
                  WHERE e.sandbox_id = finalized.id
                    AND e.generation = $2
                    AND e.active
                    AND e.pod_uid = $3
                    AND e.state = $7
                 RETURNING e.sandbox_id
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
                   FROM finalized
                  WHERE spe.sandbox_id = finalized.id
                    AND spe.desired_state = 'open'
                 RETURNING spe.sandbox_id
             )
             SELECT EXISTS (SELECT 1 FROM retired_execution)"
    ))
    .bind(sandbox_id)
    .bind(generation.get())
    .bind(pod_uid.as_str())
    .bind(artifact_id.as_uuid())
    .bind(artifact_kind.as_str())
    .bind(ArtifactOrigin::Suspend.as_str())
    .bind(suspended_state)
    .bind(epoch)
    .fetch_one(tx.into_sqlx())
    .await?)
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

#[cfg(test)]
mod tests;
