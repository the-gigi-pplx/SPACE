//! The lifecycle epoch: the version of the sandbox aggregate, and the one
//! fence lifecycle steps use.
//!
//! `sandboxes.lifecycle_epoch` starts at 1, the create's epoch. The
//! `sandboxes_touch_lifecycle_changed_at` trigger bumps it in the same
//! `UPDATE` whenever the lifecycle or the restore lease token changes, for
//! every writer, so a reader that sees the same epoch twice saw the same
//! lifecycle and the same restore operation. The trigger refuses nothing.
//!
//! An operation that opens with a claim (a suspend) gets the epoch from the
//! claim's `RETURNING`, and each later step of it adds
//! `AND lifecycle_epoch = $epoch` to its guarded write. A one-statement step
//! (an action stamp, a wake's completion) that guards on another table, such
//! as an unsettled runtime-upgrade dispatch, runs as an epoch CAS:
//!
//! ```sql
//! WITH snap AS MATERIALIZED (
//!     SELECT s.lifecycle_epoch AS epoch, <every guard, cross-table ones too> AS eligible
//!       FROM sandboxes s WHERE s.id = $id
//! ), written AS (
//!     UPDATE sandboxes SET ... FROM snap
//!      WHERE sandboxes.id = $id AND snap.eligible
//!        AND sandboxes.lifecycle_epoch = snap.epoch
//!     RETURNING 1
//! )
//! SELECT EXISTS (SELECT 1 FROM written), COALESCE((SELECT eligible FROM snap), FALSE)
//! ```
//!
//! When the row it waits on commits a new version, PostgreSQL re-checks the
//! row's own predicates (the epoch) against that version but keeps the
//! subquery answers from the statement's snapshot. A writer that moved the
//! aggregate meanwhile bumped the epoch, so the `UPDATE` writes nothing
//! (`eligible` but not `written`), and [`run`] runs it again on a fresh
//! snapshot that sees that writer's other tables too. That covers every
//! dispatch producer, since the producer contract
//! ([`crate::runtime_upgrade_dispatches::record_dispatch`], W1) rotates the
//! restore lease token in the same transaction. A lock-only producer that
//! changes another table without moving the aggregate is outside the
//! contract and isn't seen.
//!
//! No step takes a lock-only round trip: an uncontended step is one
//! statement, and only a lost race pays another.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use sqlx::Postgres;
use sqlx::postgres::PgArguments;
use sqlx::query::QueryAs;

use crate::runtime_upgrade_dispatches::guard_tx::Sealed;

/// A sandbox's lifecycle epoch as a claim returned it, for the later steps
/// of the same operation to name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, sqlx::Type)]
#[sqlx(transparent)]
pub struct LifecycleEpoch(i64);

impl LifecycleEpoch {
    /// The epoch of a sandbox no lifecycle write has moved since its create.
    pub const CREATE: Self = Self(1);

    /// The epoch as stored.
    pub fn get(self) -> i64 {
        self.0
    }

    /// An epoch read from `sandboxes.lifecycle_epoch`, for callers that carry
    /// it outside the store.
    pub fn from_stored(value: i64) -> Self {
        Self(value)
    }
}

impl std::fmt::Display for LifecycleEpoch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// How many times [`run`] tries before it reports the write refused. Each
/// retry needs another writer to move the aggregate inside the previous
/// statement's lock wait.
pub(crate) const ATTEMPTS: usize = 3;

/// Run the epoch CAS `query` builds until it writes, its guards refuse the
/// row, or [`ATTEMPTS`] runs lost the row to newer epochs. `query` returns
/// `(written, eligible)` as the module docs shape it. Returns whether it
/// wrote.
pub(crate) async fn run<'q, H, F>(executor: &mut H, mut query: F) -> Result<bool, DbError>
where
    H: Sealed,
    F: FnMut() -> QueryAs<'q, Postgres, (bool, bool), PgArguments> + Send,
{
    for _ in 0..ATTEMPTS {
        let (written, eligible) = executor.fetch_pair(query()).await?;
        if written {
            return Ok(true);
        }
        if !eligible {
            return Ok(false);
        }
    }
    Ok(false)
}

/// Lock `sandbox_id`'s row for the rest of the caller's transaction and read
/// its epoch, `None` when the row is gone. Only for a step's rare path that
/// must read other tables before it decides (a suspend commit replayed after
/// pod cleanup); the live steps lock nothing first. The caller must pass its
/// open transaction.
pub async fn lock<C>(tx: &mut C, sandbox_id: SandboxId) -> Result<Option<LifecycleEpoch>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_scalar(sql!(
        "SELECT lifecycle_epoch FROM sandboxes WHERE id = $1 FOR UPDATE"
    ))
    .bind(sandbox_id)
    .fetch_optional(tx.into_sqlx())
    .await?)
}

/// `sandbox_id`'s current epoch, `None` when the row is gone. A plain read:
/// a step must not name an epoch it read this way unless it owns the
/// operation that epoch opened.
pub async fn read(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<LifecycleEpoch>, DbError> {
    Ok(
        sqlx::query_scalar(sql!("SELECT lifecycle_epoch FROM sandboxes WHERE id = $1"))
            .bind(sandbox_id)
            .fetch_optional(executor.into_sqlx())
            .await?,
    )
}

#[cfg(test)]
mod tests;
