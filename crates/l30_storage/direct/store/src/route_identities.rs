//! A Direct sandbox's route identity: the route its traffic takes now, kept
//! on the sandbox's `sandbox_execution` row, the row a Kubernetes sandbox's
//! execution lives on (`docs/transmuter/c2-on-c1`, slice E).
//!
//! A route is the row's active execution with no pod: its generation (the
//! route and execution generations are one), its node
//! (`execution_node_id`) and the activation attempt that published it
//! (`execution_route_activation_id`). A receipt writes it (a node's accepted
//! receipt, an owned restore's identity, or a pooled claim's), and a clear
//! retires it: the row goes inactive and keeps its generation, which the
//! lifecycle epoch's floor reads. The `sandboxes` row's lifecycle and
//! placement stay with `pplx-space-sandbox-store`.
//!
//! Every write locks the `sandboxes` row first (`FOR NO KEY UPDATE`) and
//! then writes the execution row, the order every execution writer takes.
//! None writes a Kubernetes sandbox's row: a row with a pod is left alone.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{SandboxId, SandboxRouteIdentity};
use pplx_space_sql_locator::sql_concat;
use sqlx::FromRow;
use uuid::Uuid;

/// A sandbox's stored route identity, as its columns hold it. The caller
/// validates it into a [`SandboxRouteIdentity`]. Both generations are the
/// execution's one generation, the substrate is always `space`, and a
/// Direct route has no pod UID.
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct RouteIdentityRow {
    pub route_generation: i64,
    pub current_node_id: Uuid,
    pub substrate_kind: String,
    pub execution_generation: i64,
    pub activation_attempt_id: Uuid,
    pub pod_uid: Option<String>,
}

/// The sandbox's route identity, or `None` when it has none.
pub async fn get(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<RouteIdentityRow>, DbError> {
    Ok(sqlx::query_as::<_, RouteIdentityRow>(sql_concat!(
        "SELECT x.execution_generation AS route_generation,
                x.execution_node_id AS current_node_id,
                'space' AS substrate_kind,
                x.execution_generation,
                x.execution_route_activation_id AS activation_attempt_id,
                NULL::TEXT AS pod_uid
           FROM sandbox_execution x
          WHERE x.execution_sandbox_id = $1
            AND ",
        pplx_space_sandbox_execution::direct_route!("x"),
        "
            AND x.execution_node_id IS NOT NULL
            AND x.execution_route_activation_id IS NOT NULL"
    ))
    .bind(sandbox_id.as_uuid())
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// The generation of the sandbox's last Direct execution, active or
/// retired: a retired execution keeps its generation. `None` when the
/// sandbox has never had one, or its execution is a Kubernetes one.
pub async fn last_generation(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<i64>, DbError> {
    Ok(sqlx::query_scalar::<_, Option<i64>>(sql_concat!(
        "SELECT x.execution_generation
           FROM sandbox_execution x
          WHERE x.execution_sandbox_id = $1
            AND NOT ",
        pplx_space_sandbox_execution::k8s_execution!("x")
    ))
    .bind(sandbox_id.as_uuid())
    .fetch_optional(executor.into_sqlx())
    .await?
    .flatten())
}

/// The `SET` list that makes `$2` to `$4` (generation, node, attempt) the
/// route of execution row `x_w`.
macro_rules! route_set {
    () => {
        "execution_generation = $2,
             execution_active = TRUE,
             execution_state = 'running',
             execution_node_id = $3,
             execution_route_activation_id = $4,
             execution_created_at = CASE
                 WHEN x_w.execution_active AND x_w.execution_generation = $2 THEN x_w.execution_created_at
                 ELSE NOW()
             END,
             execution_updated_at = NOW(),
             execution_terminated_at = NULL"
    };
}

/// Guarded write: stores `identity` as the sandbox's route unless the stored
/// one is newer. Returns `false`, and changes nothing, when a stored route has
/// a higher generation, or the sandbox's row is a Kubernetes execution.
///
/// The guard compares generations only. Whatever else the write needs, such
/// as the restore lease it is made under, the caller checks first in the same
/// transaction. The caller must pass its open transaction.
pub async fn store_unless_newer<C>(
    tx: &mut C,
    identity: &SandboxRouteIdentity,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let persisted = sqlx::query_scalar::<_, i64>(sql_concat!(
        "UPDATE sandbox_execution x_w
            SET ",
        route_set!(),
        "
           FROM (SELECT p.id FROM sandboxes p WHERE p.id = $1 FOR NO KEY UPDATE) p
          WHERE x_w.execution_sandbox_id = p.id
            AND NOT ",
        pplx_space_sandbox_execution::k8s_execution!("x_w"),
        "
            AND (NOT x_w.execution_active OR x_w.execution_generation <= $2)
         RETURNING x_w.execution_generation"
    ))
    .bind(identity.sandbox_id().as_uuid())
    .bind(generation(identity))
    .bind(identity.current_node_id().as_uuid())
    .bind(identity.activation_attempt_id().as_uuid())
    .fetch_optional(tx.into_sqlx())
    .await?;
    Ok(persisted.is_some())
}

/// Guarded write: accepts a node's receipt for `identity` as the sandbox's
/// route. Returns `false`, and changes nothing, when it is refused as stale:
///
/// - on the stored route's node, when the stored route is newer (a higher
///   generation, or the same one with a later activation attempt);
/// - on another node, unless the `sandboxes` row's `active_node_id` is
///   already that node.
///
/// A sandbox with no stored route always accepts; a Kubernetes sandbox's row
/// never does. The guard reads the `sandboxes` row it locks; a caller that
/// changes it first, in the same transaction, already holds that lock. The
/// caller must pass its open transaction.
pub async fn accept_receipt<C>(tx: &mut C, identity: &SandboxRouteIdentity) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let persisted = sqlx::query_scalar::<_, i64>(sql_concat!(
        "UPDATE sandbox_execution x_w
            SET ",
        route_set!(),
        "
           FROM (SELECT p.id, p.active_node_id FROM sandboxes p WHERE p.id = $1 FOR NO KEY UPDATE) p
          WHERE x_w.execution_sandbox_id = p.id
            AND NOT ",
        pplx_space_sandbox_execution::k8s_execution!("x_w"),
        "
            AND (
                NOT x_w.execution_active
                OR (
                    x_w.execution_node_id = $3
                    AND (
                        x_w.execution_generation < $2
                        OR (
                            x_w.execution_generation = $2
                            AND x_w.execution_route_activation_id <= $4
                        )
                    )
                )
                OR (
                    x_w.execution_node_id IS DISTINCT FROM $3
                    AND p.active_node_id = $3
                )
            )
         RETURNING x_w.execution_generation"
    ))
    .bind(identity.sandbox_id().as_uuid())
    .bind(generation(identity))
    .bind(identity.current_node_id().as_uuid())
    .bind(identity.activation_attempt_id().as_uuid())
    .fetch_optional(tx.into_sqlx())
    .await?;
    Ok(persisted.is_some())
}

/// Retires the sandbox's route, if it has one: its execution goes inactive
/// and keeps its generation.
pub async fn delete(executor: impl Executor<'_>, sandbox_id: SandboxId) -> Result<(), DbError> {
    sqlx::query(sql_concat!(
        "UPDATE sandbox_execution x_w
            SET execution_active = FALSE,
                execution_state = 'terminated',
                execution_node_id = NULL,
                execution_route_activation_id = NULL,
                execution_terminated_at = NOW(),
                execution_updated_at = NOW()
           FROM (SELECT p.id FROM sandboxes p WHERE p.id = $1 FOR NO KEY UPDATE) p
          WHERE x_w.execution_sandbox_id = p.id
            AND ",
        pplx_space_sandbox_execution::direct_route!("x_w")
    ))
    .bind(sandbox_id.as_uuid())
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// The one generation `identity` is stored at: its route and execution
/// generations are one clock, so the higher of the two. A reservation sets
/// both to the lifecycle epoch, so they're equal unless a node reports
/// otherwise.
fn generation(identity: &SandboxRouteIdentity) -> i64 {
    let route = i64::try_from(identity.route_generation().get()).unwrap_or(i64::MAX);
    route.max(identity.execution_generation().get())
}
