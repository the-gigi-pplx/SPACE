//! The `execution_*` columns of `sandboxes`: the current Kubernetes execution
//! of a Kubernetes-managed sandbox.
//!
//! This module holds the table's unlocked reads. Each runs on the executor
//! its caller passes, so one issued inside a transaction stays in it, and
//! keeps its comparisons with the database clock in the SQL.
//!
//! Its submodules, each named for the transition or the path that issues
//! them, hold the execution-ownership transitions and their lock verbs, as
//! [`activation_fence`] does for the activation attempt's fence and route
//! publication. Each guarded write there keeps its guard whole, bound to the
//! caller's values, and returns its outcome; each `FOR UPDATE` read is a
//! `lock_…` verb on the caller's transaction, its lock clause verbatim (see
//! "Guarded state transitions" and "Locks the caller relies on after the
//! statement" in the `space-data-store-development` skill). Some are correct
//! only under locks their caller holds, as [`activation_fence`]'s claims are
//! after [`activation_fence::lock_attempt_owner`], so the callers keep their
//! transactions, their lock order (the sandbox row before its executions),
//! their re-checks between statements and the decision on each outcome.

use pplx_space_accounts::{ClientId, NodeId};
use pplx_space_k8s_ids::PodUid;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxActivationAttemptId, SandboxId};
use pplx_space_sql_locator::{sql, sql_concat};
use uuid::Uuid;

use crate::SandboxStoreError;

pub mod activation_fence;
pub mod auto_lifecycle_delete;
pub mod backup_generation_fence;
pub mod claim;
pub mod materialize;
#[cfg(test)]
pub(crate) mod ownership_test_fixture;
pub mod pod_less_giveup;
pub mod pod_placement;
pub mod pod_tracking;
pub mod pool_claim;
pub mod quarantine_recovery;
pub mod quarantine_rollback;
pub mod retire;
pub mod runtime_attribution;
pub mod started_recovery;
pub mod stopped_evacuation;
pub mod stopped_runtime_upgrade;
pub mod suspend;
pub mod suspended_reaper;
pub mod transient_sweeper;
pub mod transition;

/// The `SET` items that retire the active Kubernetes execution of sandbox
/// row `$row` as `$state` (a quoted SQL literal) in the same update as the
/// row's own lifecycle write: `retire_execution_set!("s", "'suspended'")`. A
/// row whose execution is already retired, that has none, or whose execution
/// is Direct's (see [`pplx_space_sandbox_execution::k8s_execution!`]) keeps
/// it as it is: the Direct substrate retires its own.
#[macro_export]
macro_rules! retire_execution_set {
    ($row:literal, $state:literal) => {
        concat!(
            "execution_state = CASE WHEN ",
            $row,
            ".execution_active AND ",
            pplx_space_sandbox_execution::k8s_execution!($row),
            " THEN ",
            $state,
            " ELSE ",
            $row,
            ".execution_state END, ",
            "execution_pod_ip = CASE WHEN ",
            $row,
            ".execution_active AND ",
            pplx_space_sandbox_execution::k8s_execution!($row),
            " THEN NULL ELSE ",
            $row,
            ".execution_pod_ip END, ",
            "execution_terminated_at = CASE WHEN ",
            $row,
            ".execution_active AND ",
            pplx_space_sandbox_execution::k8s_execution!($row),
            " THEN COALESCE(",
            $row,
            ".execution_terminated_at, NOW()) ELSE ",
            $row,
            ".execution_terminated_at END, ",
            "execution_updated_at = CASE WHEN ",
            $row,
            ".execution_active AND ",
            pplx_space_sandbox_execution::k8s_execution!($row),
            " THEN NOW() ELSE ",
            $row,
            ".execution_updated_at END, ",
            "execution_active = ",
            $row,
            ".execution_active AND NOT ",
            pplx_space_sandbox_execution::k8s_execution!($row)
        )
    };
}

/// The sandbox's active execution, as [`active_execution`] reads it.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct ActiveExecutionRecord {
    pub generation: i64,
    pub pod_name: String,
    /// Trimmed non-blank pod UID, or `None`.
    pub pod_uid: Option<String>,
    /// The row records a non-blank pod UID.
    pub pod_materialized: bool,
    /// Raw `state`; the caller parses it.
    pub state: String,
    /// `updated_at` is at least the caller's age limit old, by the database
    /// clock.
    pub create_age_expired: bool,
    pub updated_at: time::OffsetDateTime,
    pub activation_attempt_id: Option<SandboxActivationAttemptId>,
    pub route_activation_id: Option<SandboxActivationAttemptId>,
}

/// The sandbox's active execution, if it has one, with whether it was last
/// updated at least `create_age_limit_secs` ago.
pub async fn active_execution(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    create_age_limit_secs: i64,
) -> Result<Option<ActiveExecutionRecord>, DbError> {
    Ok(sqlx::query_as::<_, ActiveExecutionRecord>(sql!(
        "SELECT execution_generation AS generation, execution_pod_name AS pod_name,
                u.uid AS pod_uid,
                u.uid IS NOT NULL AS pod_materialized,
                execution_state AS state,
                execution_updated_at <= NOW() - make_interval(secs => $2) AS create_age_expired,
                execution_updated_at AS updated_at,
                execution_activation_attempt_id AS activation_attempt_id, execution_route_activation_id AS route_activation_id
         FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) sandboxes
         CROSS JOIN LATERAL (SELECT NULLIF(BTRIM(execution_pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') AS uid) u
         WHERE id = $1 AND execution_active"
    ))
    .bind(sandbox_id)
    .bind(create_age_limit_secs)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// One observation of the generation and its bootstrap route, not the
/// independent (and renewable) operation lease.
#[derive(sqlx::FromRow)]
pub struct ExecutionCurrency {
    pub active: bool,
    pub pod_uid: Option<String>,
    pub route_activation_id: Option<SandboxActivationAttemptId>,
}

/// Whether the sandbox's execution `generation` is its active one, when
/// that execution's pod was placed on one of `node_ids` (its Kubernetes node
/// is registered as one of them). `None` when there is no such execution, or
/// it ran elsewhere.
///
/// The row keeps only the current execution, so a generation older than it
/// reads as retired (`active` false) to a caller on any node the sandbox's
/// executions recorded: the current one's, or one a claim kept in
/// `stopped_residue_k8s_node_names`. Which of those nodes ran that older
/// generation isn't kept, and the answer is the same for each: generations
/// only go up, so an older one can't be current again.
pub async fn execution_currency_on_nodes(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: ExecutionGeneration,
    node_ids: &[NodeId],
) -> Result<Option<ExecutionCurrency>, DbError> {
    Ok(sqlx::query_as::<_, ExecutionCurrency>(sql!(
        "SELECT s.execution_generation = $2 AND s.execution_active AS active,
                CASE WHEN s.execution_generation = $2 THEN s.execution_pod_uid END AS pod_uid,
                CASE WHEN s.execution_generation = $2
                     THEN s.execution_route_activation_id END AS route_activation_id
           FROM (SELECT x.execution_sandbox_id AS id, x.* FROM sandbox_execution x) s
          WHERE s.id = $1
            AND s.execution_generation >= $2
            AND EXISTS (
                SELECT 1
                  FROM node_k8s nk
                 WHERE nk.node_id = ANY($3)
                   AND (nk.k8s_node_name = s.execution_k8s_node_name
                        OR (s.execution_generation > $2
                            AND nk.k8s_node_name = ANY (s.stopped_residue_k8s_node_names)))
            )"
    ))
    .bind(sandbox_id)
    .bind(generation.get())
    .bind(node_ids)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// Milliseconds left, by the database clock and never negative, until the
/// newest active execution at or past `generation` is `lease_ttl_secs` past
/// its last update. `None` when there is no such execution.
pub async fn started_recovery_lease_remaining_millis(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    lease_ttl_secs: i64,
) -> Result<Option<i64>, DbError> {
    Ok(sqlx::query_scalar::<_, i64>(sql!(
        "SELECT GREATEST(
                    CEIL(EXTRACT(EPOCH FROM (
                        execution_updated_at + make_interval(secs => $3) - NOW()
                    )) * 1000)::BIGINT,
                    0::BIGINT
                )
         FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) sandboxes
         WHERE id = $1 AND execution_generation >= $2 AND execution_active
         ORDER BY execution_generation DESC
         LIMIT 1"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .bind(lease_ttl_secs)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// A started recovery still inside its lease, as [`fresh_started_recovery`]
/// reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FreshStartedRecovery {
    pub generation: i64,
    /// Milliseconds left on the lease by the database clock, never negative.
    pub lease_remaining_millis: i64,
}

/// The sandbox's active execution in `recovering_state` that was last
/// updated less than `lease_ttl_secs` ago by the database clock, with the
/// time its lease has left. `None` when there is no such execution.
pub async fn fresh_started_recovery(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    recovering_state: &str,
    lease_ttl_secs: i64,
) -> Result<Option<FreshStartedRecovery>, DbError> {
    let row = sqlx::query_as::<_, (i64, i64)>(sql!(
        "SELECT execution_generation AS generation,
                    GREATEST(
                        CEIL(EXTRACT(EPOCH FROM (
                            execution_updated_at + make_interval(secs => $3) - NOW()
                        )) * 1000)::BIGINT,
                        0::BIGINT
                    ) AS lease_remaining_millis
             FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) sandboxes
             WHERE id = $1 AND execution_active AND execution_state = $2
               AND execution_updated_at > NOW() - make_interval(secs => $3)"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(recovering_state)
    .bind(lease_ttl_secs)
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(row.map(
        |(generation, lease_remaining_millis)| FreshStartedRecovery {
            generation,
            lease_remaining_millis,
        },
    ))
}

/// Whether a failed sandbox's active execution still holds a first activation
/// that never finished, and whether that activation's lease has expired by
/// the database clock, as [`list_failed_active_executions`] defines them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, sqlx::FromRow)]
pub struct FirstActivationRecord {
    pub first_activation_unfinished: bool,
    pub first_activation_abandoned: bool,
}

/// One `failed` sandbox with an active execution, as
/// [`list_failed_active_executions`] lists it: the execution's pod fence and
/// its first activation.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct FailedActiveExecutionRecord {
    pub id: SandboxId,
    pub k8s_node_name: Option<String>,
    pub pod_name: String,
    pub activation_attempt_id: Option<SandboxActivationAttemptId>,
    pub generation: i64,
    /// Blank UIDs read as `None`.
    pub pod_uid: Option<PodUid>,
    pub route_activation_id: Option<SandboxActivationAttemptId>,
    pub first_activation_unfinished: bool,
    pub first_activation_abandoned: bool,
}

/// Failed-cleanup candidates for the transient lifecycle sweeper: up to
/// `limit` `failed` rows managed by `managed_by` (the sweeper passes
/// [`SubstrateKind::Kubernetes`] only) that still carry an active execution,
/// in sandbox id order after `after` (from the first when `None`): the
/// sweeper keeps the cursor, so rotating past a persistent failure is a read,
/// not a write on the sandbox row. The sweeper captures each row's pod fence here,
/// before it probes the pod, and the retire after the probe fences on that
/// capture.
///
/// `first_activation_unfinished` says the execution's first activation, for
/// a cold create the create itself, never finished: the execution never
/// reached `running` (still `creating`, or `created` once its pod UID was
/// written; the wake dial can record a pod IP without moving it on), and
/// it still holds an activation attempt, the route's or a later one.
/// `first_activation_abandoned` adds that the attempt's lease has expired. It
/// is the same predicate the repair CAS
/// ([`crate::sweeper::repair_failed_active_execution`]) refuses, without the
/// expiry. A finished activation leaves the execution `running`, and a
/// started recovery `recovering`, even when the best-effort release of its
/// attempt was missed. Like the sweep's `creating` owner check, it reads
/// whichever attempt the execution holds. Unlike it, it needs no full age
/// window past the expiry: that window spares a create that may still
/// finish, and this row is already `failed`, so its create can't. An owner
/// that finds its row failed rolls the create back and deletes the sandbox.
///
/// An execution that never reached `running` and whose last owner gave up its
/// activation without dispatching it counts too: it holds no attempt, but
/// keeps the expiry `give_up_activation_attempt_best_effort` cut to when it
/// gave up, so it reads as abandoned once that passes. A start that adopts a
/// crashed create's row and fails before its wake leaves this shape when it
/// never recorded the pod as running. A finished activation clears its expiry
/// along with its attempt, so it can't take this shape, and an execution with
/// no lease at all (a non-blocking warm-pool adoption never takes one) counts
/// as finished. A start that found the pod up records it first
/// (`ensure_pod_exists` moves the execution to `running`), and a `running`
/// execution counts as finished here: the sweep still fails that row (no
/// attempt is left for a completion receipt to finish it), but if its retire
/// doesn't complete, the sweeper's repair can put it back to `started`.
pub async fn list_failed_active_executions(
    executor: impl Executor<'_>,
    managed_by: SubstrateKind,
    after: Option<SandboxId>,
    limit: i64,
) -> Result<Vec<FailedActiveExecutionRecord>, DbError> {
    Ok(sqlx::query_as::<_, FailedActiveExecutionRecord>(sql_concat!("SELECT s.id, s.execution_k8s_node_name AS k8s_node_name, s.execution_pod_name AS pod_name, s.execution_activation_attempt_id AS activation_attempt_id, s.execution_generation AS generation,
                NULLIF(BTRIM(s.execution_pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') AS pod_uid, s.execution_route_activation_id AS route_activation_id,
                COALESCE(
                    s.execution_state IN ('creating', 'created')
                        AND (s.execution_activation_attempt_id IS NOT NULL
                             OR s.execution_activation_attempt_expires_at IS NOT NULL),
                    FALSE
                ) AS first_activation_unfinished,
                COALESCE(
                    s.execution_state IN ('creating', 'created')
                        AND (s.execution_activation_attempt_id IS NOT NULL
                             OR s.execution_activation_attempt_expires_at IS NOT NULL)
                        AND s.execution_activation_attempt_expires_at < NOW(),
                    FALSE
                ) AS first_activation_abandoned
         FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) s
         WHERE ", pplx_space_sandbox_execution::k8s_execution!("s"), " AND s.managed_by = $1
           AND s.lifecycle = 'failed'
           AND s.execution_active
           AND ($2::uuid IS NULL OR s.id > $2)
         ORDER BY s.id
         LIMIT $3"))
    .bind(managed_by)
    .bind(after)
    .bind(limit)
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// Re-read one failed-cleanup candidate's first activation just before an
/// alive retire, so an execution that reached `running` since the listing
/// (and the probe) moves it off the retire. Its two columns are
/// [`list_failed_active_executions`]'s, spelled the same way. `None`: the
/// sandbox is no longer a `failed` row managed by `managed_by` with an active
/// execution.
pub async fn first_activation(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    managed_by: SubstrateKind,
) -> Result<Option<FirstActivationRecord>, DbError> {
    Ok(sqlx::query_as::<_, FirstActivationRecord>(sql_concat!("SELECT COALESCE(
                    s.execution_state IN ('creating', 'created')
                        AND (s.execution_activation_attempt_id IS NOT NULL
                             OR s.execution_activation_attempt_expires_at IS NOT NULL),
                    FALSE
                ) AS first_activation_unfinished,
                COALESCE(
                    s.execution_state IN ('creating', 'created')
                        AND (s.execution_activation_attempt_id IS NOT NULL
                             OR s.execution_activation_attempt_expires_at IS NOT NULL)
                        AND s.execution_activation_attempt_expires_at < NOW(),
                    FALSE
                ) AS first_activation_abandoned
         FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) s
         WHERE ", pplx_space_sandbox_execution::k8s_execution!("s"), " AND s.id = $1
           AND s.managed_by = $2
           AND s.lifecycle = 'failed'
           AND s.execution_active"))
    .bind(sandbox_id)
    .bind(managed_by)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// Whether `sandbox_id` has an active execution row. A plain read: run it in
/// the caller's transaction to see that transaction's writes.
pub async fn exists(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<bool, SandboxStoreError> {
    Ok(sqlx::query_scalar::<_, bool>(sql!(
        "SELECT EXISTS (
                     SELECT 1
                       FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) sandboxes
                      WHERE id = $1
                        AND execution_active
                 )"
    ))
    .bind(sandbox_id)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// One pod name the sandbox has had, with the namespace and generation its
/// execution row recorded for it.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct ExecutionPodRef {
    /// Decoded as [`ExecutionGeneration`], so a stored value that isn't one
    /// fails the database read rather than reaching the node.
    pub generation: ExecutionGeneration,
    pub pod_namespace: String,
    pub pod_name: String,
}

/// Every pod name `sandbox_id`'s execution rows recorded, newest generation
/// first: a live pod is likeliest under the newest name.
pub async fn newest_first(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Vec<ExecutionPodRef>, SandboxStoreError> {
    Ok(sqlx::query_as::<_, ExecutionPodRef>(sql_concat!("SELECT execution_generation AS generation, execution_pod_namespace AS pod_namespace, execution_pod_name AS pod_name
           FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) sandboxes
          WHERE ", pplx_space_sandbox_execution::k8s_execution!("sandboxes"), " AND id = $1
          ORDER BY execution_generation DESC"))
    .bind(sandbox_id)
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// The Kubernetes node the newest execution of `sandbox_id` that recorded one
/// ran on; `None` when none did. That's the current execution's node, else
/// the last node in `stopped_residue_k8s_node_names`, which a claim keeps
/// newest last (trimmed, so a replaced execution's name comes back trimmed).
pub async fn latest_k8s_node_name(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<String>, DbError> {
    Ok(sqlx::query_scalar::<_, Option<String>>(sql!(
        "SELECT COALESCE(
                    s.execution_k8s_node_name,
                    s.stopped_residue_k8s_node_names[cardinality(s.stopped_residue_k8s_node_names)]
                )
           FROM (SELECT x.execution_sandbox_id AS id, x.* FROM sandbox_execution x) s
          WHERE s.id = $1"
    ))
    .bind(sandbox_id)
    .fetch_optional(executor.into_sqlx())
    .await?
    .flatten())
}

/// The trimmed, distinct Kubernetes node names the inactive executions of
/// `sandbox_id` recorded, sorted; blank names are skipped. Those are the
/// nodes of the executions a claim replaced (`stopped_residue_k8s_node_names`)
/// and the current execution's node when it's retired.
pub async fn inactive_k8s_node_names(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Vec<String>, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT DISTINCT BTRIM(node)
               FROM (SELECT x.execution_sandbox_id AS id, x.* FROM sandbox_execution x) s
              CROSS JOIN LATERAL UNNEST(
                  s.stopped_residue_k8s_node_names
                  || CASE WHEN s.execution_active THEN '{}'::TEXT[]
                          ELSE ARRAY[s.execution_k8s_node_name] END
              ) AS node
              WHERE s.id = $1
                AND NULLIF(BTRIM(node), '') IS NOT NULL
              ORDER BY 1"
    ))
    .bind(sandbox_id)
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// The route activation the active execution of `sandbox_id` at
/// `generation` tracking `pod_uid` has published; `None` when there is no
/// such execution or it has published none.
pub async fn active_route_activation_id(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    pod_uid: &str,
) -> Result<Option<Uuid>, DbError> {
    let route_activation_id = sqlx::query_scalar::<_, Option<Uuid>>(sql!(
        "SELECT execution_route_activation_id AS route_activation_id
               FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) sandboxes
              WHERE id = $1
                AND execution_generation = $2
                AND execution_active
                AND execution_pod_uid = $3"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .bind(pod_uid)
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(route_activation_id.flatten())
}

/// Whether the active execution of `sandbox_id` at `generation` was created
/// no later than the sandbox's last lifecycle change, while that sandbox is
/// `stopped`: the execution its stop retired rather than one booted after.
/// Both timestamps come from the database clock.
pub async fn predates_current_stop(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar(sql_concat!("SELECT EXISTS (
                SELECT 1 FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) sandbox
                WHERE ", pplx_space_sandbox_execution::k8s_execution!("sandbox"), " AND sandbox.id = $1 AND sandbox.execution_generation = $2
                  AND sandbox.execution_active AND sandbox.lifecycle = 'stopped'
                  AND sandbox.execution_created_at <= sandbox.lifecycle_changed_at
            )"))
    .bind(sandbox_id)
    .bind(generation)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// The generation a new execution claim for `sandbox_id` would take now,
/// one past the highest it has recorded (`1` for none, and at least the
/// current fencing token's epoch under one), or `None` when an
/// active execution exists and a claim would reuse it. Taken without a lock,
/// it is a hint: a concurrent claim can take that generation first.
///
/// Mirrors the claim's generation allocation, [`claim::mint_generation`];
/// change them together.
pub async fn unclaimed_generation(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<i64>, DbError> {
    Ok(sqlx::query_scalar::<_, Option<i64>>(sql_concat!("SELECT CASE
                        WHEN BOOL_OR(execution_active) THEN NULL
                        WHEN MAX(execution_generation) IS NULL THEN 1
                        ELSE GREATEST(MAX(execution_generation) + 1, COALESCE($2::BIGINT, 0))
                    END
             FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) sandboxes
             WHERE ", pplx_space_sandbox_execution::k8s_execution!("sandboxes"), " AND id = $1"))
    .bind(sandbox_id)
    .bind(crate::lifecycle_lease::fence_epoch(sandbox_id))
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Whether `sandbox_id`'s active execution is the one at `generation`.
pub async fn active_is_generation(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT EXISTS(
                 SELECT 1
                   FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) sandboxes
                  WHERE id = $1
                    AND execution_generation = $2
                    AND execution_active
             )"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Whether the active execution of `sandbox_id` at `generation` is in
/// `state`; `None` when that generation isn't the active execution.
pub async fn active_in_state(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    state: &str,
) -> Result<Option<bool>, DbError> {
    Ok(sqlx::query_scalar::<_, bool>(sql!(
        "SELECT execution_state = $3
             FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) sandboxes
             WHERE id = $1 AND execution_generation = $2 AND execution_active"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .bind(state)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// Whether `sandbox_id` has an execution newer than `generation`, in any
/// state.
pub async fn successor_exists(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar::<_, bool>(sql!(
        "SELECT EXISTS (
                     SELECT 1
                       FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) sandboxes
                      WHERE id = $1
                        AND execution_generation > $2
                 )"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Whether the execution of `sandbox_id` at `generation` that names
/// `pod_name` is retired: it's the current execution and inactive, or a
/// later generation replaced it. `false` when the sandbox has no execution at
/// or past `generation`.
pub async fn generation_retired(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    pod_name: &str,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar::<_, bool>(sql!(
        "SELECT EXISTS (
                 SELECT 1
                   FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) sandboxes
                  WHERE id = $1
                    AND (execution_generation > $2
                         OR (execution_generation = $2
                             AND execution_pod_name = $3
                             AND NOT execution_active))
             )"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .bind(pod_name)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// The current execution of a sandbox as [`execution_gc_bound`] reads it.
#[derive(Clone, Debug, PartialEq, Eq, sqlx::FromRow)]
pub struct ExecutionGcBound {
    pub generation: i64,
    pub active: bool,
    /// The recorded pod name; `None` when blank.
    pub pod_name: Option<String>,
}

/// The current execution of `sandbox_id`: its generation, whether it's
/// active, and its recorded pod name; `None` when it has none. Every earlier
/// generation is retired, and a successor's generation is greater, so
/// teardown collects the pods of the generations at or below it (below it,
/// when it's active) by label, and the recorded name of the current one.
pub async fn execution_gc_bound(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<ExecutionGcBound>, DbError> {
    Ok(sqlx::query_as::<_, ExecutionGcBound>(sql_concat!("SELECT execution_generation AS generation,
                execution_active AS active,
                NULLIF(BTRIM(execution_pod_name), '') AS pod_name
               FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) sandboxes
              WHERE id = $1
                AND ", pplx_space_sandbox_execution::k8s_execution!("sandboxes")))
    .bind(sandbox_id)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// The active execution a started-recovery follower waits on, with its
/// sandbox's lifecycle.
#[derive(Clone, Debug, sqlx::FromRow)]
pub struct RecoveringExecution {
    pub generation: i64,
    pub state: String,
    pub pod_name: String,
    /// `host(pod_ip)`; `None` before the pod has an address.
    pub pod_ip: Option<String>,
    pub lifecycle: String,
}

/// The active execution of `sandbox_id` at `generation` or newer whose state
/// is one of `live_states`, the states the caller counts as a recovery still
/// in progress or done; `None` when there is none.
pub async fn recovering_execution(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    live_states: [&str; 3],
) -> Result<Option<RecoveringExecution>, DbError> {
    let [first, second, third] = live_states;
    Ok(sqlx::query_as::<_, RecoveringExecution>(sql_concat!("SELECT s.execution_generation AS generation, s.execution_state AS state, s.execution_pod_name AS pod_name, host(s.execution_pod_ip) AS pod_ip, s.lifecycle
             FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) s
             WHERE ", pplx_space_sandbox_execution::k8s_execution!("s"), " AND s.id = $1 AND s.execution_generation >= $2 AND s.execution_active
               AND s.execution_state IN ($3, $4, $5)"))
    .bind(sandbox_id)
    .bind(generation)
    .bind(first)
    .bind(second)
    .bind(third)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// The active execution of a sandbox with the parts of its row the
/// Kubernetes substrate reads beside it. `state` is the stored text: the
/// caller owns that vocabulary.
#[derive(Clone, Debug, sqlx::FromRow)]
pub struct ActiveExecutionStatus {
    pub generation: i64,
    pub pod_name: String,
    /// `None` for a blank UID as well as a missing one.
    pub pod_uid: Option<PodUid>,
    /// `host(pod_ip)`.
    pub pod_ip: Option<String>,
    pub k8s_node_name: Option<String>,
    /// The sandbox's `active_node_id`.
    pub current_node_id: Option<NodeId>,
    /// Whether the sandbox is placed on an active node matching any target node.
    pub pod_node_placed: bool,
    pub state: String,
    pub lifecycle: String,
    /// Whether the execution row was last updated at least `create_ttl_secs`
    /// ago by the database clock.
    pub create_age_expired: bool,
    pub activation_attempt_id: Option<SandboxActivationAttemptId>,
    /// Whether `activation_attempt_id` is set with an unexpired DB-clock lease.
    pub activation_attempt_live: bool,
    pub route_activation_id: Option<SandboxActivationAttemptId>,
    pub activating_client_id: Option<ClientId>,
    pub updated_at: time::OffsetDateTime,
    /// Whether the active execution records a stay-stopped runtime upgrade
    /// (`runtime_upgrade_operation_id IS NOT NULL`).
    pub records_stopped_runtime_upgrade: bool,
}

/// [`ActiveExecutionStatus`] of `sandbox_id`'s active execution; `None` when
/// it has none.
pub async fn active_execution_status(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    create_ttl_secs: i64,
) -> Result<Option<ActiveExecutionStatus>, DbError> {
    Ok(sqlx::query_as::<_, ActiveExecutionStatus>(sql_concat!("SELECT s.execution_generation AS generation, s.execution_pod_name AS pod_name, NULLIF(BTRIM(s.execution_pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') AS pod_uid,
                    host(s.execution_pod_ip) AS pod_ip, s.active_node_id AS current_node_id,
                    (s.placement = 'on_node' AND s.active_node_id IS NOT NULL AND (s.target_node_id IS NULL OR s.target_node_id = s.active_node_id)) AS pod_node_placed,
                    s.execution_k8s_node_name AS k8s_node_name, s.execution_state AS state, s.lifecycle,
                    s.execution_updated_at <= NOW() - make_interval(secs => $2) AS create_age_expired,
                    s.execution_activation_attempt_id AS activation_attempt_id,
                    COALESCE(s.execution_activation_attempt_id IS NOT NULL AND s.execution_activation_attempt_expires_at > GREATEST(NOW(), clock_timestamp()), FALSE) AS activation_attempt_live,
                    s.execution_route_activation_id AS route_activation_id, s.activating_client_id, s.execution_updated_at AS updated_at,
                    s.execution_runtime_upgrade_operation_id IS NOT NULL AS records_stopped_runtime_upgrade
             FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) s
             WHERE ", pplx_space_sandbox_execution::k8s_execution!("s"), " AND s.id = $1 AND s.execution_active"))
    .bind(sandbox_id)
    .bind(create_ttl_secs)
    .fetch_optional(executor.into_sqlx())
    .await?)
}
