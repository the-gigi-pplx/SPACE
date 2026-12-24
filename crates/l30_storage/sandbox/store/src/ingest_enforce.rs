//! Enforce mode ([`crate::aggregate_enforce`]) for the internal API's
//! node-state ingest of a restored runtime: the observed projection that
//! can settle the slice's Restore operation before the controller's own
//! completion does. The suspend counterpart is
//! [`crate::suspend::finalize_observed_enforced`].

use pplx_space_accounts::NodeId;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor, Tx};
use pplx_space_sandbox_aggregate_model::{Command, OperationKind, StoredLifecycle, Versioned};
use pplx_space_sandbox_aggregate_store::DocumentStoreError;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle, SandboxTransitionReceiptKind};
use sqlx::types::{Json, JsonValue};
use uuid::Uuid;

use crate::aggregate_enforce::{self, EnforceError};
use crate::ingest::{CONVERGE_RESTORING_PRELOCK, CONVERGE_RESTORING_UPDATE};

/// How many times [`converge_published_restoring_to_started_enforced`]
/// re-plans a sandbox whose document moved between its plan and its commit.
const OBSERVED_COMMIT_ATTEMPTS: usize = 3;

/// The command an observed restore decides on the document, as caught up
/// to the row: settle an open unowned Restore operation (one a legacy claim
/// left), or else mirror the node's report as `started`, which closes the
/// Restore an enforced claim holds, as the shadow follower would.
fn observed_restore(current: &Versioned) -> Command {
    match &current.document.operation {
        Some(op) if op.kind == OperationKind::Restore && op.owner.is_none() => Command::Settle {
            kind: OperationKind::Restore,
            owner: None,
            node: None,
        },
        _ => Command::Observe {
            lifecycle: StoredLifecycle::Live(SandboxLifecycle::Started),
            node: current.document.node,
            changed_at: current.document.lifecycle_changed_at,
        },
    }
}

/// **Observed projection**, enforce mode:
/// [`crate::ingest::converge_published_restoring_to_started`] in the
/// caller's transaction, with each converged row's document settled in it
/// too, so the document doesn't trail the row until the shadow follower's
/// next tick. The same lock and the same statement as the legacy converge;
/// a plan per locked row goes between them, under the row locks, and each
/// converged row's document commits after the statement, re-planned on a
/// race.
///
/// When any locked row's document refuses or doesn't decode (a newer
/// schema), or its lifecycle doesn't parse, the whole batch falls back to
/// the legacy write, which the trigger fences. Clears the transaction's
/// enforce mark before returning, so the caller's later writes in the same
/// transaction stay legacy writes the trigger fences.
///
/// # Errors
///
/// [`EnforceError::Raced`] when a document kept moving after
/// [`OBSERVED_COMMIT_ATTEMPTS`] plans, and the database's or the document's
/// errors.
pub async fn converge_published_restoring_to_started_enforced(
    tx: &mut Tx<'_>,
    node_id: NodeId,
    rows: JsonValue,
) -> Result<Vec<SandboxId>, EnforceError> {
    let locked: Vec<Uuid> =
        sqlx::query_scalar(sqlx::AssertSqlSafe(CONVERGE_RESTORING_PRELOCK.as_str()))
            .bind(node_id)
            .bind(Json(&rows))
            .bind(SandboxTransitionReceiptKind::ActivationCompleted.as_str())
            .bind(SubstrateKind::Kubernetes)
            .fetch_all(Executor::into_sqlx(&mut *tx))
            .await
            .map_err(DbError::from)?;
    if locked.is_empty() {
        return Ok(Vec::new());
    }
    let mut plans = Vec::with_capacity(locked.len());
    let mut refused = false;
    for id in &locked {
        let sandbox_id = SandboxId::from_uuid(*id);
        match aggregate_enforce::plan_with(tx, sandbox_id, observed_restore).await {
            Ok(plan) => plans.push(plan),
            Err(
                EnforceError::Refused(_)
                | EnforceError::Unreadable { .. }
                | EnforceError::Document(DocumentStoreError::Decode { .. }),
            ) => {
                refused = true;
                break;
            }
            Err(error) => return Err(error),
        }
    }
    if refused {
        aggregate_enforce::unmark(tx).await?;
    }
    let converged: Vec<SandboxId> =
        sqlx::query_scalar(sqlx::AssertSqlSafe(CONVERGE_RESTORING_UPDATE.as_str()))
            .bind(node_id)
            .bind(Json(&rows))
            .bind(SandboxTransitionReceiptKind::ActivationCompleted.as_str())
            .bind(SubstrateKind::Kubernetes)
            .bind(&locked)
            .fetch_all(Executor::into_sqlx(&mut *tx))
            .await
            .map_err(DbError::from)?;
    if refused {
        return Ok(converged);
    }
    for plan in plans {
        let sandbox_id = plan.sandbox_id();
        if !converged.contains(&sandbox_id) {
            continue;
        }
        let mut attempt = plan;
        let mut attempts = 1;
        loop {
            match aggregate_enforce::commit(tx, attempt).await {
                Err(EnforceError::Raced(_)) if attempts < OBSERVED_COMMIT_ATTEMPTS => {
                    attempts += 1;
                    attempt =
                        aggregate_enforce::plan_with(tx, sandbox_id, observed_restore).await?;
                }
                committed => {
                    committed?;
                    break;
                }
            }
        }
    }
    aggregate_enforce::unmark(tx).await?;
    Ok(converged)
}
