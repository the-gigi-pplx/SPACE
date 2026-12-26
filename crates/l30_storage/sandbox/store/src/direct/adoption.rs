//! The reads a Direct live-execution adoption decides from: whether an
//! unplaced row's route identity trails the execution a worker still runs,
//! and the candidate row the adoption locks before
//! [`super::adopt_live_execution`] places it. Both read the row, its route
//! identity (the row's active Direct execution in `sandbox_execution`) and
//! its lifecycle epoch in one statement, so they come from one snapshot.
//! A reservation takes its generation from the epoch, and the epoch only
//! grows, so a generation at or below the epoch is one the control plane
//! has reserved.

use pplx_space_accounts::NodeId;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sql_locator::sql_concat;

#[cfg(test)]
mod tests;

/// Whether the Direct row with no active node, still in `read_lifecycle`
/// (compared case- and whitespace-insensitively) and holding no
/// restore-lease token, has a route identity on `node_id` older than
/// `record_generation`, a generation its lifecycle epoch has already
/// reserved.
/// Takes no lock.
pub async fn route_identity_trails_record(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    node_id: NodeId,
    record_generation: i64,
    read_lifecycle: SandboxLifecycle,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar::<_, bool>(sql_concat!(
        "SELECT TRUE
               FROM (SELECT sp.*, sx.* FROM sandboxes sp JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) s
              WHERE s.id = $1
                AND ", pplx_space_sandbox_execution::direct_route!("s"), "
                AND s.managed_by = $4
                AND s.active_node_id IS NULL
                AND LOWER(TRIM(s.lifecycle)) = $5
                AND LOWER(TRIM(s.lifecycle)) <> 'restoring'
                AND s.execution_node_id = $2
                AND s.execution_generation < $3
                AND s.lifecycle_epoch >= $3"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(node_id.as_uuid())
    .bind(record_generation)
    .bind(SubstrateKind::Space)
    .bind(read_lifecycle.as_str())
    .fetch_optional(executor.into_sqlx())
    .await?
    .is_some())
}

/// The generations [`lock_live_adoption_candidate`] read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, sqlx::FromRow)]
pub struct LiveAdoptionGenerations {
    /// The route identity's execution generation.
    pub execution_generation: i64,
    /// The lifecycle epoch: the highest generation a reservation can have
    /// taken.
    pub lifecycle_epoch: i64,
}

/// Locks the `sandboxes` row a live execution on `node_id` at
/// `execution_generation` may be adopted into, and returns its route
/// identity's generation and its lifecycle epoch; `None` when the row fails the
/// guard. The lock (`FOR NO KEY UPDATE OF s`) lasts until the caller's
/// transaction ends.
///
/// Guarded in the statement: Direct's row, no active node, still in
/// `read_lifecycle` (compared case- and whitespace-insensitively), no live
/// lifecycle operation but the caller's own, a route identity on `node_id`
/// no newer than `execution_generation`, an epoch that has reserved it, and
/// either a row not `restoring` or all three at that one generation. A
/// row that fails the guard in the statement's snapshot returns no row
/// without waiting, so a row another operation owns inside its deadline is
/// not waited on. A row that passes it after a wait is re-checked against its new
/// version.
///
/// The lock covers the `sandboxes` row and its execution row: Postgres locks
/// every table a locked derived table reads. `NO KEY UPDATE` is the lock an
/// update of either row takes; `FOR UPDATE` would also block the
/// foreign-key check (`FOR KEY SHARE`) of an insert into a child table. The
/// caller must pass its open transaction.
pub async fn lock_live_adoption_candidate<C>(
    transaction: &mut C,
    sandbox_id: SandboxId,
    read_lifecycle: SandboxLifecycle,
    node_id: NodeId,
    execution_generation: i64,
) -> Result<Option<LiveAdoptionGenerations>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(
        sqlx::query_as::<_, LiveAdoptionGenerations>(crate::lease_sql!(
            "SELECT s.execution_generation, s.lifecycle_epoch
               FROM (SELECT sp.*, sx.* FROM sandboxes sp JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) s
              WHERE s.id = $1
                AND ",
            pplx_space_sandbox_execution::direct_route!("s"),
            "
                AND s.managed_by = $2
                AND s.active_node_id IS NULL
                AND LOWER(TRIM(s.lifecycle)) = $3
                AND ",
            crate::no_foreign_live_op!("s", "$6"),
            "
                AND s.execution_node_id = $4
                AND s.execution_generation <= $5
                AND s.lifecycle_epoch >= $5
                AND (
                    LOWER(TRIM(s.lifecycle)) <> 'restoring'
                    OR (s.execution_generation = $5 AND s.lifecycle_epoch = $5)
                )
              FOR NO KEY UPDATE OF s"
        ))
        .bind(sandbox_id.as_uuid())
        .bind(SubstrateKind::Space)
        .bind(read_lifecycle.as_str())
        .bind(node_id)
        .bind(execution_generation)
        .bind(crate::lifecycle_lease::fence_epoch(sandbox_id))
        .fetch_optional(transaction.into_sqlx())
        .await?,
    )
}
