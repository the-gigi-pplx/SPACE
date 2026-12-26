//! `sandbox_execution` rows: [`seed_execution`], and `force_execution`
//! for this crate's own tests.

use std::net::IpAddr;

use pplx_space_sandbox_model::SandboxId;
use uuid::Uuid;

use crate::{DbError, DbTime, Executor};

/// The execution row [`seed_execution`] inserts for a sandbox. [`Default`]
/// gives generation 1, a pod name unique to the row, namespace `space`, and
/// for every other field what the column default writes: state `creating`,
/// active, no pod identity, created and updated at `NOW()`, not terminated.
/// Columns not listed here take their column defaults.
///
/// `state` is the column's text: the executions table has no typed state
/// vocabulary for a fixture to borrow.
#[derive(Clone, Debug)]
pub struct ExecutionSeed {
    pub generation: i64,
    /// `None` writes `sbx-fixture-<sandbox id>-g<generation>`, unique per
    /// execution.
    pub pod_name: Option<String>,
    pub pod_namespace: String,
    pub pod_uid: Option<String>,
    pub pod_ip: Option<IpAddr>,
    pub k8s_node_name: Option<String>,
    pub state: String,
    pub active: bool,
    pub created_at: DbTime,
    pub updated_at: DbTime,
    pub terminated_at: Option<DbTime>,
}

impl Default for ExecutionSeed {
    fn default() -> Self {
        Self {
            generation: 1,
            pod_name: None,
            pod_namespace: "space".to_owned(),
            pod_uid: None,
            pod_ip: None,
            k8s_node_name: None,
            state: "creating".to_owned(),
            active: true,
            created_at: DbTime::Now,
            updated_at: DbTime::Now,
            terminated_at: None,
        }
    }
}

/// Make the execution `seed` describes the current one of `sandbox_id` and
/// return its id, which is the sandbox's. A current execution it replaces
/// leaves its node in the stopped residue and, if it had a pod, the
/// supersession floor, as a claim records them; a generation that isn't
/// newer than the current one is an error.
///
/// Stands in for an execution no store verb can create from a test in that
/// state: one created or last updated long ago (time passing), one a crash
/// left between a pod's creation and its retirement, or one an older
/// release recorded. A test that needs an execution a store verb creates or
/// moves, such as a claim, a pod placement or a retirement, should run that
/// verb.
pub async fn seed_execution(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    seed: ExecutionSeed,
) -> Result<Uuid, DbError> {
    let pod_name = seed
        .pod_name
        .unwrap_or_else(|| format!("sbx-fixture-{sandbox_id}-g{}", seed.generation));
    let id = sqlx::query_scalar::<_, Uuid>(pplx_space_sql_locator::sql_concat!(
        "UPDATE sandbox_execution
             SET execution_generation = $2,
                 execution_pod_name = $3,
                 execution_pod_namespace = $4,
                 execution_pod_uid = $5,
                 execution_pod_ip = $6::INET,
                 execution_k8s_node_name = $7,
                 execution_state = $8,
                 execution_active = $9,
                 execution_created_at = NOW() + $10::BIGINT * INTERVAL '1 microsecond',
                 execution_updated_at = NOW() + $11::BIGINT * INTERVAL '1 microsecond',
                 execution_terminated_at = NOW() + $12::BIGINT * INTERVAL '1 microsecond',
                 execution_activation_attempt_id = NULL,
                 execution_activation_attempt_expires_at = NULL,
                 execution_activation_attempt_target_state = NULL,
                 execution_route_activation_id = NULL,
                 execution_pod_materialized_at = NULL,
                 execution_runtime_upgrade_operation_id = NULL,
                 execution_runtime_upgrade_target_environment_ref = NULL,
                 execution_runtime_upgrade_authorization_id = NULL,
                 ",
        pplx_space_sandbox_store::execution_replacement_set!("TRUE"),
        "
             WHERE execution_sandbox_id = $1
               AND (execution_generation IS NULL OR execution_generation < $2)
         RETURNING execution_sandbox_id"
    ))
    .bind(sandbox_id)
    .bind(seed.generation)
    .bind(pod_name)
    .bind(seed.pod_namespace)
    .bind(seed.pod_uid)
    .bind(seed.pod_ip.map(|ip| ip.to_string()))
    .bind(seed.k8s_node_name)
    .bind(seed.state)
    .bind(seed.active)
    .bind(seed.created_at.offset_micros())
    .bind(seed.updated_at.offset_micros())
    .bind(seed.terminated_at.map(DbTime::offset_micros))
    .fetch_one(executor.into_sqlx())
    .await?;
    Ok(id)
}

/// The columns [`force_execution`] sets; `None` leaves a column as it is. A
/// nullable column takes `Some(None)` to write SQL NULL. The table has no
/// triggers, so `updated_at` changes only when forced.
#[cfg(test)]
#[derive(Clone, Debug, Default)]
pub(crate) struct ExecutionForce {
    pub state: Option<String>,
    pub active: Option<bool>,
    pub pod_uid: Option<Option<String>>,
    pub pod_ip: Option<Option<IpAddr>>,
    pub k8s_node_name: Option<Option<String>>,
    pub created_at: Option<DbTime>,
    pub updated_at: Option<DbTime>,
    pub terminated_at: Option<Option<DbTime>>,
}

/// Set the columns `force` names on `sandbox_id`'s execution at
/// `generation`, with no guard. Fails if no such row exists.
///
/// Stands in for a state that only time passing, a crash between two
/// writes, or an older release could leave on an existing execution: an
/// execution aged past a deadline, a state or `active` flag a retirement or
/// recovery never finished, a pod identity an older release recorded. A
/// test should run the store verb that makes the transition whenever one
/// can produce the state; the guard it keeps is part of what the test
/// exercises.
///
/// Crate-private, and built only for this crate's tests: outside this crate,
/// the only raw writes it offers to an existing row are the reason modules'
/// scenarios, which name why.
#[cfg(test)]
pub(crate) async fn force_execution(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    force: ExecutionForce,
) -> Result<(), DbError> {
    sqlx::query_scalar::<_, Uuid>(pplx_space_sql_locator::sql!(
        "UPDATE sandbox_execution
            SET execution_state = COALESCE($3, execution_state),
                execution_active = COALESCE($4, execution_active),
                execution_pod_uid = CASE WHEN $5 THEN $6 ELSE execution_pod_uid END,
                execution_pod_ip = CASE WHEN $7 THEN $8::INET ELSE execution_pod_ip END,
                execution_k8s_node_name = CASE WHEN $9 THEN $10 ELSE execution_k8s_node_name END,
                execution_created_at = COALESCE(
                    NOW() + $11::BIGINT * INTERVAL '1 microsecond',
                    execution_created_at
                ),
                execution_updated_at = COALESCE(
                    NOW() + $12::BIGINT * INTERVAL '1 microsecond',
                    execution_updated_at
                ),
                execution_terminated_at = CASE
                    WHEN $13 THEN NOW() + $14::BIGINT * INTERVAL '1 microsecond'
                    ELSE execution_terminated_at
                END
          WHERE execution_pod_name IS NOT NULL AND (execution_sandbox_id = $1
            AND execution_generation = $2)
          RETURNING execution_sandbox_id"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .bind(force.state)
    .bind(force.active)
    .bind(force.pod_uid.is_some())
    .bind(force.pod_uid.flatten())
    .bind(force.pod_ip.is_some())
    .bind(force.pod_ip.flatten().map(|ip| ip.to_string()))
    .bind(force.k8s_node_name.is_some())
    .bind(force.k8s_node_name.flatten())
    .bind(force.created_at.map(DbTime::offset_micros))
    .bind(force.updated_at.map(DbTime::offset_micros))
    .bind(force.terminated_at.is_some())
    .bind(force.terminated_at.flatten().map(DbTime::offset_micros))
    .fetch_one(executor.into_sqlx())
    .await?;
    Ok(())
}
