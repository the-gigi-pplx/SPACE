//! Enforce mode ([`crate::aggregate_enforce`]) for the internal API's
//! node-state ingest of an activated runtime: the observed projections that
//! finish a start or restore before the controller's own completion does.
//! The suspend counterpart is [`crate::suspend::finalize_observed_enforced`].
//!
//! Each runs the legacy lock and statement in the caller's transaction,
//! with a plan per locked row between them, under the row locks, and each
//! projected row's document committed after the statement, so the document
//! doesn't trail the row until the shadow follower's next tick. When any
//! locked row's document refuses or doesn't decode (a newer schema), or its
//! lifecycle doesn't parse, the batch falls back to the legacy write, which
//! the trigger fences. Each clears the transaction's enforce mark before
//! returning, so the caller's later writes in the same transaction stay
//! legacy writes the trigger fences.

use std::str::FromStr;

use pplx_space_accounts::NodeId;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor, Tx};
use pplx_space_sandbox_aggregate_model::{Command, OperationKind, StoredLifecycle, Versioned};
use pplx_space_sandbox_aggregate_store::DocumentStoreError;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle, SandboxTransitionReceiptKind};
use sqlx::types::{Json, JsonValue};
use uuid::Uuid;

use crate::aggregate_enforce::{self, EnforceError, Plan};
use crate::ingest::{
    CONVERGE_RESTORING_PRELOCK, CONVERGE_RESTORING_UPDATE, RELEASE_COMPLETED_PRELOCK,
    RELEASE_COMPLETED_UPDATE,
};

/// How many times a projected sandbox is re-planned when its document
/// moved between its plan and its commit.
const OBSERVED_COMMIT_ATTEMPTS: usize = 3;

/// The command an observed activation into `target` decides on the
/// document, as caught up to the row: settle an open unowned operation that
/// ends in `target` (one a legacy claim left, or one the trigger fenced),
/// or else mirror the node's report, which closes an operation an enforced
/// claim holds, as the shadow follower would.
fn observed(target: SandboxLifecycle) -> impl Fn(&Versioned) -> Command {
    move |current| match &current.document.operation {
        Some(op)
            if op.owner.is_none()
                && op.kind != OperationKind::Checkpoint
                && op.kind.target() == StoredLifecycle::Live(target) =>
        {
            Command::Settle {
                kind: op.kind,
                owner: None,
                node: None,
                execution: None,
            }
        }
        _ => Command::Observe {
            lifecycle: StoredLifecycle::Live(target),
            node: current.document.node,
            changed_at: current.document.lifecycle_changed_at,
        },
    }
}

/// Plan each `(sandbox, target)`; `None` when one refuses or doesn't decode,
/// with the transaction's enforce mark cleared for the legacy write.
async fn plan_locked(
    tx: &mut Tx<'_>,
    targets: &[(SandboxId, SandboxLifecycle)],
) -> Result<Option<Vec<(Plan, SandboxLifecycle)>>, EnforceError> {
    let mut plans = Vec::with_capacity(targets.len());
    for &(sandbox_id, target) in targets {
        match aggregate_enforce::plan_with(tx, sandbox_id, observed(target)).await {
            Ok(plan) => plans.push((plan, target)),
            Err(
                EnforceError::Refused(_)
                | EnforceError::Unreadable { .. }
                | EnforceError::Document(DocumentStoreError::Decode { .. }),
            ) => {
                aggregate_enforce::unmark(tx).await?;
                return Ok(None);
            }
            Err(error) => return Err(error),
        }
    }
    Ok(Some(plans))
}

/// Commit the plans of the sandboxes the statement projected, re-planning
/// on a race, then clear the transaction's enforce mark.
async fn commit_projected(
    tx: &mut Tx<'_>,
    plans: Vec<(Plan, SandboxLifecycle)>,
    projected: &[SandboxId],
) -> Result<(), EnforceError> {
    for (plan, target) in plans {
        let sandbox_id = plan.sandbox_id();
        if !projected.contains(&sandbox_id) {
            continue;
        }
        let mut attempt = plan;
        let mut attempts = 1;
        loop {
            match aggregate_enforce::commit(tx, attempt).await {
                Err(EnforceError::Raced(_)) if attempts < OBSERVED_COMMIT_ATTEMPTS => {
                    attempts += 1;
                    attempt =
                        aggregate_enforce::plan_with(tx, sandbox_id, observed(target)).await?;
                }
                committed => {
                    committed?;
                    break;
                }
            }
        }
    }
    aggregate_enforce::unmark(tx).await?;
    Ok(())
}

/// **Observed projection**, enforce mode:
/// [`crate::ingest::converge_published_restoring_to_started`], with each
/// converged row's document settled `started` in the same transaction.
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
    let targets: Vec<_> = locked
        .iter()
        .map(|id| (SandboxId::from_uuid(*id), SandboxLifecycle::Started))
        .collect();
    let plans = plan_locked(tx, &targets).await?;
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
    if let Some(plans) = plans {
        commit_projected(tx, plans, &converged).await?;
    }
    Ok(converged)
}

/// The target lifecycle `rows` publishes for `sandbox_id` with an
/// activation-completed receipt, as the release's lock matches it.
fn receipt_target(rows: &JsonValue, sandbox_id: Uuid) -> Option<SandboxLifecycle> {
    let id = sandbox_id.to_string();
    let kind = SandboxTransitionReceiptKind::ActivationCompleted.as_str();
    rows.as_array()?.iter().find_map(|row| {
        let field = |name: &str| row.get(name).and_then(JsonValue::as_str);
        let target = field("transition_receipt_target_state")?;
        (field("sandbox_id") == Some(id.as_str())
            && field("transition_receipt_kind") == Some(kind)
            && field("published_lifecycle") == Some(target))
        .then(|| SandboxLifecycle::from_str(target).ok())
        .flatten()
    })
}

/// **Operation step**, enforce mode:
/// [`crate::ingest::release_completed_activations`], with each projected
/// row's document settled in the receipt's target lifecycle in the same
/// transaction. A locked row whose receipt target doesn't parse falls the
/// batch back to the legacy write.
///
/// # Errors
///
/// [`EnforceError::Raced`] when a document kept moving after
/// [`OBSERVED_COMMIT_ATTEMPTS`] plans, and the database's or the document's
/// errors.
pub async fn release_completed_activations_enforced(
    tx: &mut Tx<'_>,
    node_id: NodeId,
    rows: JsonValue,
) -> Result<Vec<SandboxId>, EnforceError> {
    let locked: Vec<Uuid> =
        sqlx::query_scalar(sqlx::AssertSqlSafe(RELEASE_COMPLETED_PRELOCK.as_str()))
            .bind(node_id)
            .bind(Json(&rows))
            .bind(SandboxTransitionReceiptKind::ActivationCompleted.as_str())
            .fetch_all(Executor::into_sqlx(&mut *tx))
            .await
            .map_err(DbError::from)?;
    if locked.is_empty() {
        return Ok(Vec::new());
    }
    let targets: Option<Vec<_>> = locked
        .iter()
        .map(|id| Some((SandboxId::from_uuid(*id), receipt_target(&rows, *id)?)))
        .collect();
    let plans = match targets {
        Some(targets) => plan_locked(tx, &targets).await?,
        None => None,
    };
    let projected: Vec<SandboxId> =
        sqlx::query_scalar(sqlx::AssertSqlSafe(RELEASE_COMPLETED_UPDATE.as_str()))
            .bind(node_id)
            .bind(Json(&rows))
            .bind(SandboxTransitionReceiptKind::ActivationCompleted.as_str())
            .bind(&locked)
            .fetch_all(Executor::into_sqlx(&mut *tx))
            .await
            .map_err(DbError::from)?;
    if let Some(plans) = plans {
        commit_projected(tx, plans, &projected).await?;
    }
    Ok(projected)
}
