//! Enforce mode's execution generations: one clock. A new execution of a
//! sandbox takes the epoch of the document operation that creates it
//! ([`SandboxDocument::next_execution_generation`]) instead of one past the
//! highest generation its rows hold, and the document records it in the
//! same transaction as the `sandbox_k8s_executions` row.
//!
//! The generation stays monotonic: never below one past the highest row,
//! so a sandbox whose earlier executions a legacy build numbered one by one
//! never goes backwards, and a legacy minter after an enforced one (a
//! mixed-version rollout, or a rollback) takes one past the enforced
//! generation. Gaps between generations are expected.
//!
//! [`SandboxDocument::next_execution_generation`]: pplx_space_sandbox_aggregate_model::SandboxDocument::next_execution_generation

use pplx_space_postgres_pool::{DbError, Executor, Tx};
use pplx_space_sandbox_aggregate_model::Command;
use pplx_space_sandbox_aggregate_store::{DocumentDecodeError, DocumentStoreError};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;

use super::{EnforceError, Plan};

/// A generation [`mint`] took, for [`record`] once the execution row is in.
#[derive(Debug)]
#[must_use = "an enforced generation is recorded only by `record`"]
pub enum Minted {
    /// The legacy allocation, one past the highest row: the sandbox has no
    /// document, or one the aggregate can't write (a newer schema, a
    /// tombstone, a lifecycle it doesn't read).
    Legacy(i64),
    /// The document's clock, with the plan that records it.
    Enforced { generation: i64, plan: Box<Plan> },
}

impl Minted {
    /// The generation the execution row takes.
    pub fn generation(&self) -> i64 {
        match self {
            Self::Legacy(generation) | Self::Enforced { generation, .. } => *generation,
        }
    }
}

/// Mint the generation of `sandbox_id`'s next execution on the document's
/// clock. As [`crate::k8s_executions::claim::mint_generation`], correct only under the caller's
/// `FOR UPDATE` lock on the `sandboxes` row with the execution row's insert
/// next in the same transaction; this also locks the document row (the
/// row-then-document order the lifecycle trigger takes), so no other writer
/// moves the document before [`record`].
///
/// # Errors
///
/// The database's or the document's errors.
pub async fn mint(tx: &mut Tx<'_>, sandbox_id: SandboxId) -> Result<Minted, EnforceError> {
    let recorded: Option<i64> = sqlx::query_scalar(sql!(
        "SELECT MAX(generation) FROM sandbox_k8s_executions WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(Executor::into_sqlx(&mut *tx))
    .await
    .map_err(DbError::from)?;
    let locked: Option<i32> = sqlx::query_scalar(sql!(
        "SELECT 1 FROM sandbox_documents WHERE sandbox_id = $1 FOR UPDATE"
    ))
    .bind(sandbox_id.as_uuid())
    .fetch_optional(Executor::into_sqlx(&mut *tx))
    .await
    .map_err(DbError::from)?;
    // `mint_generation`'s allocation, from the same read.
    let legacy = Minted::Legacy(recorded.map_or(1, |recorded| recorded.saturating_add(1)));
    if locked.is_none() {
        return Ok(legacy);
    }
    let recorded_u64 = recorded.and_then(|recorded| u64::try_from(recorded).ok());
    let plan = match super::plan_with(tx, sandbox_id, |_| Command::RecordExecution {
        recorded: recorded_u64,
    })
    .await
    {
        Ok(plan) => plan,
        // A newer build's document is held, never rewritten: the store
        // refuses to decode it.
        Err(
            EnforceError::Refused(_)
            | EnforceError::Unreadable { .. }
            | EnforceError::Document(DocumentStoreError::Decode {
                source: DocumentDecodeError::UnknownSchema { .. },
                ..
            }),
        ) => {
            super::unmark(tx).await?;
            return Ok(legacy);
        }
        Err(error) => return Err(error),
    };
    super::unmark(tx).await?;
    let generation = plan
        .document
        .document
        .execution_generation
        .and_then(|generation| i64::try_from(generation).ok());
    match generation {
        Some(generation) => Ok(Minted::Enforced {
            generation,
            plan: Box::new(plan),
        }),
        None => Ok(legacy),
    }
}

/// Record `minted` on the document after the execution row's insert:
/// `inserted` is whether the insert wrote the row (a conflict wrote
/// nothing, and neither does this). Leaves the transaction unmarked, so its
/// later lifecycle writes are legacy ones the trigger fences.
///
/// # Errors
///
/// The database's or the document's errors; [`EnforceError::Raced`] can't
/// happen under [`mint`]'s document lock, and rolls the claim back if it
/// does.
pub async fn record(tx: &mut Tx<'_>, minted: Minted, inserted: bool) -> Result<(), EnforceError> {
    let Minted::Enforced { plan, .. } = minted else {
        return Ok(());
    };
    if !inserted {
        return Ok(());
    }
    super::commit(tx, *plan).await?;
    Ok(())
}

#[cfg(test)]
mod tests;
