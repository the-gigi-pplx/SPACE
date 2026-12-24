//! The sandbox aggregate prototype's enforce mode
//! (`docs/transmuter/c2-sandbox-aggregate/README.md`), for one vertical
//! slice: Kubernetes suspend and restore. Off by default; with
//! [`ENFORCE_ENV`] on, the slice's writes decide each lifecycle step on the
//! sandbox's document (`sandbox_documents`) and derive `sandboxes.lifecycle`
//! from it in the same transaction, instead of deciding it with the row
//! locks and guarded compare-and-sets the legacy writes use.
//!
//! One enforced step, in the caller's transaction:
//!
//! 1. [`plan`] reads the document, then the row, unlocked, and decides in
//!    memory: it catches the document up to a row a legacy writer moved
//!    ([`Command::Observe`]), then applies the slice's command. Reading the
//!    document first means a legacy write that lands between the two reads
//!    has already bumped the version the plan holds, so step 3 fails. A
//!    sandbox with no document yet has nothing for the trigger to bump, so
//!    for it alone the row read takes the row lock (`FOR NO KEY UPDATE`)
//!    until the first document commits;
//! 2. the caller writes the row the plan decided (its projection), with only
//!    the slice's business preconditions in the `WHERE` (an execution that
//!    is still running, a snapshot that isn't on disk); the `UPDATE` takes
//!    the row lock;
//! 3. [`commit`] re-reads the row, refuses one the projection didn't leave
//!    where the plan said, and compare-and-sets the document at the version
//!    the plan read.
//!
//! Step 3 is the step's only exclusion. Two enforced writers serialize on
//! the document row, and the later one's compare-and-set fails. A legacy
//! writer (a process without the flag, or a path outside the slice) is
//! fenced by the `sandboxes_aggregate_change` trigger: a lifecycle or
//! restore-lease-token change made outside an enforced transaction bumps the
//! document's version and drops its operation's owner, so an enforced step
//! that read before it fails at step 3, and a lease owner a legacy writer
//! took over is refused. An enforced transaction marks itself with the
//! [`WRITER_SETTING`] setting so the trigger lets its own writes through.
//! Steps write the row before the document, the order the trigger locks
//! them in, so the two don't deadlock.

use std::sync::OnceLock;

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{DbError, Executor, Tx};
use pplx_space_sandbox_aggregate_model::{
    Command, DocumentVersion, Outcome, Refusal, SandboxDocument, StoredLifecycle, Versioned, apply,
    to_document_precision,
};
use pplx_space_sandbox_aggregate_store::{
    DocumentStoreError, compare_and_set_document, document_by_id, insert_document,
};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::StoredSandboxLifecycle;

/// The flag that turns enforce mode on for every process that runs the
/// slice's writes. Read once per process.
pub const ENFORCE_ENV: &str = "SPACE_SANDBOX_AGGREGATE_ENFORCE";

/// The transaction-local setting an enforced step sets, which the
/// `sandboxes_aggregate_change` trigger reads to tell its writes from a
/// legacy writer's.
pub const WRITER_SETTING: &str = "space.sandbox_aggregate_writer";

/// Whether this process enforces: [`ENFORCE_ENV`], read on first use.
pub fn enforced() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| pplx_space_env_vars::env_flag_var(ENFORCE_ENV, false))
}

/// Why an enforced step didn't happen. Anything but [`Self::Db`] and
/// [`Self::Document`] means the caller's transaction must roll back
/// without writing: the step lost, or the document refused it.
#[derive(Debug, thiserror::Error)]
pub enum EnforceError {
    #[error(transparent)]
    Db(#[from] DbError),
    #[error(transparent)]
    Document(#[from] DocumentStoreError),
    #[error("sandbox {0} has no row")]
    Missing(SandboxId),
    #[error("sandbox {sandbox_id}'s lifecycle {value:?} isn't one the aggregate reads")]
    Unreadable {
        sandbox_id: SandboxId,
        value: String,
    },
    #[error(transparent)]
    Refused(#[from] Refusal),
    /// The document moved after the plan read it: another enforced step, or
    /// a legacy write the trigger fenced.
    #[error("sandbox {0}'s document moved during the step")]
    Raced(SandboxId),
    /// The caller's projection didn't leave the row where the plan decided.
    #[error("sandbox {sandbox_id}'s row is {found}, the plan decided {decided}")]
    Projection {
        sandbox_id: SandboxId,
        decided: StoredLifecycle,
        found: StoredLifecycle,
    },
}

impl EnforceError {
    /// The database error behind this one, if it is one.
    ///
    /// # Errors
    ///
    /// `self` when the step failed without a database error.
    pub fn into_db(self) -> Result<DbError, Self> {
        match self {
            Self::Db(error) | Self::Document(DocumentStoreError::Database(error)) => Ok(error),
            other => Err(other),
        }
    }
}

/// Where the plan's first write lands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Base {
    /// The sandbox had no document; the first write inserts one.
    Absent,
    /// The document at this version.
    At(DocumentVersion),
}

/// A decided step: the row's lifecycle as read, the one the step leaves it
/// in, and the document writes that record it, for [`commit`] after the
/// caller's projection.
#[derive(Clone, Debug)]
#[must_use = "a plan writes nothing until it is committed"]
pub struct Plan {
    sandbox_id: SandboxId,
    /// The row's lifecycle when the plan read it.
    pub from: StoredLifecycle,
    /// The lifecycle the step leaves the row in.
    pub to: StoredLifecycle,
    /// The row's node when the plan read it.
    pub node: Option<NodeId>,
    /// The transaction's `now()`, the instant the step decided at and the one
    /// the lifecycle trigger stamps on the row.
    pub now: OffsetDateTime,
    /// The document as the step leaves it.
    pub document: Versioned,
    base: Base,
    writes: Vec<SandboxDocument>,
    decided: bool,
}

impl Plan {
    /// The sandbox the plan is for.
    pub fn sandbox_id(&self) -> SandboxId {
        self.sandbox_id
    }

    /// Whether the step writes the document. A step that writes nothing
    /// (a settle retried after it landed) leaves the row alone too.
    pub fn writes(&self) -> bool {
        !self.writes.is_empty()
    }

    /// Whether the slice's command itself writes, as opposed to only the
    /// catch-up to a row a legacy writer moved (or the first document).
    pub fn decided(&self) -> bool {
        self.decided
    }

    /// The owner of the operation the step leaves open, if any.
    pub fn owner(&self) -> Option<Uuid> {
        self.document
            .document
            .operation
            .as_ref()
            .and_then(|op| op.owner)
    }

    /// The deadline of the operation the step leaves open, if any.
    pub fn deadline(&self) -> Option<OffsetDateTime> {
        self.document
            .document
            .operation
            .as_ref()
            .map(|op| op.deadline)
    }
}

type RowTuple = (String, Option<Uuid>, OffsetDateTime, OffsetDateTime);

fn stored(sandbox_id: SandboxId, value: String) -> Result<StoredLifecycle, EnforceError> {
    match value.parse::<StoredSandboxLifecycle>() {
        Ok(StoredSandboxLifecycle::Live(lifecycle)) => Ok(StoredLifecycle::Live(lifecycle)),
        Ok(StoredSandboxLifecycle::Deleted) => Ok(StoredLifecycle::Deleted),
        Err(_) => Err(EnforceError::Unreadable { sandbox_id, value }),
    }
}

/// Decide `command` for the sandbox in the caller's transaction, and mark
/// the transaction enforced. Writes nothing but the mark.
///
/// # Errors
///
/// [`EnforceError::Refused`] when the document refuses the command, and the
/// database's or the document's errors.
pub async fn plan(
    tx: &mut Tx<'_>,
    sandbox_id: SandboxId,
    command: &Command,
) -> Result<Plan, EnforceError> {
    plan_with(tx, sandbox_id, |_| command.clone()).await
}

/// [`plan`] for a command that depends on the document: `command` gets the
/// document as caught up to the row, before the command applies.
///
/// # Errors
///
/// As [`plan`].
pub async fn plan_with(
    tx: &mut Tx<'_>,
    sandbox_id: SandboxId,
    command: impl FnOnce(&Versioned) -> Command,
) -> Result<Plan, EnforceError> {
    sqlx::query(sql!("SELECT set_config($1, 'enforce', TRUE)"))
        .bind(WRITER_SETTING)
        .execute(Executor::into_sqlx(&mut *tx))
        .await
        .map_err(DbError::from)?;
    // The document before the row: see the module docs.
    let read = document_by_id(&mut *tx, sandbox_id).await?;
    let row: Option<RowTuple> = if read.is_some() {
        sqlx::query_as(sql!(
            "SELECT lifecycle, active_node_id, lifecycle_changed_at, now()
               FROM sandboxes
              WHERE id = $1"
        ))
        .bind(sandbox_id.as_uuid())
        .fetch_optional(Executor::into_sqlx(&mut *tx))
        .await
        .map_err(DbError::from)?
    } else {
        sqlx::query_as(sql!(
            "SELECT lifecycle, active_node_id, lifecycle_changed_at, now()
               FROM sandboxes
              WHERE id = $1
                FOR NO KEY UPDATE"
        ))
        .bind(sandbox_id.as_uuid())
        .fetch_optional(Executor::into_sqlx(&mut *tx))
        .await
        .map_err(DbError::from)?
    };
    let Some((lifecycle, node, changed_at, now)) = row else {
        return Err(EnforceError::Missing(sandbox_id));
    };
    let from = stored(sandbox_id, lifecycle)?;
    let node = node.map(NodeId::from_uuid);
    let (base, mut current, mut writes) = match read {
        Some(read) => (Base::At(read.version), read, Vec::new()),
        None => {
            let document = SandboxDocument::observed(from, node, changed_at);
            let first = Versioned {
                version: DocumentVersion::FIRST,
                document: document.clone(),
            };
            (Base::Absent, first, vec![document])
        }
    };
    let catch_up = Command::Observe {
        lifecycle: from,
        node,
        changed_at,
    };
    if let Outcome::Write { document, .. } = apply(&current, &catch_up, now)? {
        current = Versioned {
            version: current.version.next(),
            document: document.clone(),
        };
        writes.push(document);
    }
    let command = command(&current);
    let decided = match apply(&current, &command, now)? {
        Outcome::Write { document, .. } => {
            current = Versioned {
                version: current.version.next(),
                document: document.clone(),
            };
            writes.push(document);
            true
        }
        Outcome::Unchanged => false,
    };
    Ok(Plan {
        sandbox_id,
        from,
        to: current.document.lifecycle,
        node,
        now,
        document: current,
        base,
        writes,
        decided,
    })
}

/// Clear the transaction's enforce mark, so its later lifecycle writes are
/// legacy writes the trigger fences again.
///
/// # Errors
///
/// The database's error.
pub async fn unmark(tx: &mut Tx<'_>) -> Result<(), EnforceError> {
    sqlx::query(sql!("SELECT set_config($1, '', TRUE)"))
        .bind(WRITER_SETTING)
        .execute(Executor::into_sqlx(&mut *tx))
        .await
        .map_err(DbError::from)?;
    Ok(())
}

/// Write `sandboxes.lifecycle` as the plan decided, with no other column or
/// precondition: the projection for a step whose only row change is the
/// lifecycle. Returns whether the row was there.
///
/// # Errors
///
/// The database's error.
pub async fn project_lifecycle(tx: &mut Tx<'_>, plan: &Plan) -> Result<bool, EnforceError> {
    let updated = sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
        .bind(plan.sandbox_id.as_uuid())
        .bind(plan.to.as_str())
        .execute(Executor::into_sqlx(&mut *tx))
        .await
        .map_err(DbError::from)?
        .rows_affected();
    Ok(updated == 1)
}

/// Record the plan's document writes after the caller's projection. Returns
/// the document as written.
///
/// Re-reads the row first: one the projection didn't leave in the plan's
/// lifecycle is refused, and the document takes the row's lifecycle
/// timestamp, so a write that stamps it past the trigger's (a fresh restore
/// claim's cutoff) doesn't read as a re-entry to the next observation.
///
/// # Errors
///
/// [`EnforceError::Raced`] when the document moved after the plan read it,
/// [`EnforceError::Projection`] for a row the projection left elsewhere, and
/// the database's or the document's errors.
pub async fn commit(tx: &mut Tx<'_>, mut plan: Plan) -> Result<Versioned, EnforceError> {
    let sandbox_id = plan.sandbox_id;
    if plan.writes.is_empty() {
        return Ok(plan.document);
    }
    let row: Option<(String, OffsetDateTime)> = sqlx::query_as(sql!(
        "SELECT lifecycle, lifecycle_changed_at FROM sandboxes WHERE id = $1"
    ))
    .bind(sandbox_id.as_uuid())
    .fetch_optional(Executor::into_sqlx(&mut *tx))
    .await
    .map_err(DbError::from)?;
    let Some((lifecycle, changed_at)) = row else {
        return Err(EnforceError::Missing(sandbox_id));
    };
    let found = stored(sandbox_id, lifecycle)?;
    if found != plan.to {
        return Err(EnforceError::Projection {
            sandbox_id,
            decided: plan.to,
            found,
        });
    }
    let changed_at = to_document_precision(changed_at);
    if let Some(last) = plan.writes.last_mut() {
        last.lifecycle_changed_at = changed_at;
    }
    plan.document.document.lifecycle_changed_at = changed_at;
    let mut version = match plan.base {
        Base::Absent => None,
        Base::At(version) => Some(version),
    };
    for document in &plan.writes {
        version = match version {
            None => insert_document(&mut *tx, sandbox_id, document)
                .await?
                .then_some(DocumentVersion::FIRST),
            Some(expected) => {
                compare_and_set_document(&mut *tx, sandbox_id, expected, document).await?
            }
        };
        if version.is_none() {
            return Err(EnforceError::Raced(sandbox_id));
        }
    }
    Ok(plan.document)
}

pub mod execution;

#[cfg(test)]
mod tests;
