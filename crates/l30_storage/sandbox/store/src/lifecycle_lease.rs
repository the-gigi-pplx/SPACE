//! The sandbox row as the lifecycle aggregate: `sandboxes.lifecycle_epoch`
//! and the `op_*` columns are the one lease per sandbox, the only lifecycle
//! serialization (`docs/transmuter/c2-on-c1`).
//!
//! Every verb that changes the lease is one conditional `UPDATE` of the row:
//!
//! - [`acquire`] opens an operation and bumps the epoch, only while none is
//!   open and no hold is set;
//! - [`close`] and [`quarantine`] end it, only under its current epoch;
//! - [`take_over`] supersedes an operation past its deadline, only from the
//!   epoch the caller read, and bumps the epoch again.
//!
//! Every write of a sandbox's lifecycle carries [`fence_epoch`], and lands
//! only while the lease allows it, checked in the write's own statement:
//!
//! - an owner's write (inside [`fenced`]) only while the row is still at its
//!   epoch;
//! - any other write (a sweeper's, a node report's, a repair's, a drain's)
//!   only while no operation is open and no hold is set; a background one
//!   ([`idle_write`]) also bumps the epoch, so a late write of an operation
//!   that closed before it is stale.
//!
//! A write of the sandbox row checks the lease on the row it writes
//! ([`fence_row!`](crate::fence_row)): the check and the write are one row
//! version, and Postgres rechecks the condition on the newest version when a
//! concurrent opener or takeover updated the row first, so a write that comes
//! after one matches nothing, which its caller already reads as "another
//! writer won". A write of another table checks it first by locking the row
//! `FOR NO KEY UPDATE` ([`assert_fence`]), so an acquire or a takeover waits
//! for a write that passed it. An operation's
//! final write closes the lease in the same `SET`
//! ([`closing_write!`](crate::closing_write)), so a successful operation
//! costs its acquire and nothing else.
//!
//! Deadlines are on the database clock (`now()`), the same clock the takeover
//! compares against, so actors on different hosts agree on expiry.

use std::time::Duration;

use pplx_space_golden_lifecycle::admission;
use pplx_space_golden_lifecycle::classify::{Facts, ObservedFact, StoredFact};
use pplx_space_golden_lifecycle::graph::OperationKind;
use pplx_space_golden_lifecycle::lease::{Epoch, LeaseView, OpenOperation, Outcome};
use pplx_space_postgres_pool::{Db, DbError, Executor};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle, is_tombstone};
use pplx_space_sql_locator::sql;
use sqlx::FromRow;
use time::OffsetDateTime;

/// A lease verb failed.
#[derive(Debug, thiserror::Error)]
pub enum LeaseError {
    #[error(transparent)]
    Db(#[from] DbError),
    /// A stored value no type in this prototype parses: a newer release
    /// wrote it, or the row was edited by hand.
    #[error("sandbox {sandbox_id}: unreadable lease column {column}: {value:?}")]
    Unreadable {
        sandbox_id: SandboxId,
        column: &'static str,
        value: String,
    },
}

impl From<sqlx::Error> for LeaseError {
    fn from(error: sqlx::Error) -> Self {
        Self::Db(error.into())
    }
}

/// What [`acquire`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Acquired {
    /// The operation is open under `epoch`; `origin` is the lifecycle it
    /// opened from. `retry`: a retry of the operation (the same key) whose
    /// attempt at the previous epoch failed; it opens at a new epoch like
    /// any other attempt. It's read from the statement's snapshot, so a
    /// concurrent opener can make it wrong; it's for logs, not decisions.
    Opened {
        epoch: Epoch,
        origin: SandboxLifecycle,
        retry: bool,
    },
    /// Another operation is open. `join` is the join identity its opener
    /// gave ([`acquire_joinable`]), if any.
    Busy {
        kind: OperationKind,
        epoch: Epoch,
        join: Option<String>,
    },
    /// An operator hold blocks every operation.
    Held { reason: String },
    /// Nothing is open or held, but this start or restore would continue a
    /// run of failures past its retry bound ([`PendingOpen::retry_bound`]),
    /// so nothing opened. The caller records the hold
    /// ([`retries::hold_exhausted_retries`]); until it lands, nothing holds.
    Exhausted,
    /// No live sandbox has the ID.
    NotFound,
    /// The open's key is a suspend's that a wake superseded after its
    /// capture ([`supersede::supersede_captured_suspend`]): a redelivery of
    /// that suspend, refused for good whatever the row holds now.
    Superseded,
    /// The lease was free on the statement's snapshot, but a racing opener
    /// took it first; the caller may retry.
    Contended,
}

#[derive(Debug, FromRow)]
struct LeaseRow {
    epoch: i64,
    op_kind: Option<String>,
    op_owner: Option<String>,
    op_origin: Option<String>,
    op_opened_at: Option<OffsetDateTime>,
    op_deadline: Option<OffsetDateTime>,
    op_captured: bool,
    hold_reason: Option<String>,
}

fn unreadable(sandbox_id: SandboxId, column: &'static str, value: &str) -> LeaseError {
    LeaseError::Unreadable {
        sandbox_id,
        column,
        value: value.to_owned(),
    }
}

impl LeaseRow {
    fn into_view(self, sandbox_id: SandboxId) -> Result<LeaseView, LeaseError> {
        let open = match (
            self.op_kind,
            self.op_owner,
            self.op_origin,
            self.op_opened_at,
            self.op_deadline,
        ) {
            (Some(kind), Some(owner), Some(origin), Some(opened_at), Some(deadline)) => {
                Some(OpenOperation {
                    kind: kind
                        .parse()
                        .map_err(|_| unreadable(sandbox_id, "op_kind", &kind))?,
                    epoch: Epoch::new(self.epoch),
                    owner,
                    origin: origin
                        .parse()
                        .map_err(|_| unreadable(sandbox_id, "op_origin", &origin))?,
                    opened_at,
                    deadline,
                    captured: self.op_captured,
                })
            }
            // The table's check keeps the columns all set or all NULL.
            _ => None,
        };
        Ok(LeaseView {
            epoch: Epoch::new(self.epoch),
            open,
            hold: self.hold_reason,
        })
    }
}

fn secs(duration: Duration) -> f64 {
    duration.as_secs_f64()
}

/// Opens `kind` on the sandbox: one conditional `UPDATE` of its row that
/// bumps the epoch, only while no operation is open and no hold is set, and
/// records the stored lifecycle as the origin and `now() + deadline`. It only
/// opens from a lifecycle this release knows; any other is
/// [`LeaseError::Unreadable`], with nothing committed.
///
/// Every sandbox has the lease columns from its insert on, so there's no
/// insert path. The same statement reads the lease as it stood before the
/// update, which says why a refusal refused. A refusal matches no row, so it
/// waits on no lock and writes nothing.
///
/// `key` names the operation (a public operation's ID), bound to the epoch
/// it opened (`op_key_epoch`). Every attempt bumps the epoch, a retry of
/// the same key after a `failed` close included: an attempt's epoch is
/// also the generation a Direct activation it starts carries, so two
/// attempts never share one. The key alone ties a retry to the operation
/// ([`Acquired::Opened`]'s `retry`).
///
/// A bumped epoch also jumps past the generation of the sandbox's execution,
/// live or retired (a Kubernetes pod's or a Direct route's): generations and
/// epochs are one clock. A Direct activation's generation is the epoch it
/// runs under; a Kubernetes execution's is the epoch that created it
/// ([`crate::k8s_executions::claim::mint_generation`]), except generation 1:
/// a sandbox's first Kubernetes execution is always 1, whichever epoch mints
/// it. The
/// floor ([`epoch_floor!`](crate::epoch_floor)) locks the sandbox row and
/// then its `sandbox_execution` row (`FOR SHARE`, which follows a committed
/// update to the newest version) and reads the generation there, so a mint
/// still in flight under the current epoch (it holds the sandbox row lock)
/// commits first and the jump clears it too.
///
/// The origin is the lifecycle of the row version the update writes, which
/// Postgres rereads after waiting for a concurrent writer, so it never trails
/// a write that committed first.
pub async fn acquire(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    kind: OperationKind,
    owner: &str,
    key: Option<&str>,
    deadline: Duration,
) -> Result<Acquired, LeaseError> {
    acquire_joinable(executor, sandbox_id, kind, owner, key, deadline, None).await
}

/// [`acquire_joinable`]'s statement, also [`open_pending`]'s inside an
/// operation's first transaction. Its `prior` read locks nothing; the floor
/// locks the sandbox row and then its execution row, the order every writer
/// of either takes (see the lock order in the c2-on-c1 README), and the
/// update then writes the sandbox row it already holds. `$8`, when set, limits the open to a row in one of those
/// lifecycles ([`open_pending_from`]); a row in another one isn't waited on.
macro_rules! acquire_sql {
    () => {
        concat!(
            "WITH prior AS (
             SELECT s.lifecycle_epoch, s.op_kind, s.op_join, s.hold_reason, s.last_outcome_at, s.lifecycle,
                    ",
            crate::failing_run_exhausted!("s", "$2", "$9::DOUBLE PRECISION"),
            " AS exhausted,
                    $6::TEXT IS NOT NULL
                    AND s.op_key IS NOT DISTINCT FROM $6
                    AND s.op_key_epoch IS NOT DISTINCT FROM s.lifecycle_epoch
                    AND s.last_outcome IS NOT DISTINCT FROM 'failed' AS retry,
                    COALESCE($6 = ANY(s.op_superseded_keys), FALSE) AS superseded
               FROM sandboxes s
              WHERE s.id = $1
                AND ($8::TEXT[] IS NULL OR LOWER(TRIM(s.lifecycle)) = ANY($8))
         ),
         opened AS (
             UPDATE sandboxes s
                SET (lifecycle_epoch, op_key_epoch) = (
                        SELECT bump.epoch, bump.epoch
                          FROM (SELECT ",
            crate::epoch_floor!("s"),
            " AS epoch) bump
                    ),
                    op_kind = $2,
                    op_owner = $3,
                    op_origin = s.lifecycle,
                    op_opened_at = clock_timestamp(),
                    op_deadline = clock_timestamp() + make_interval(secs => $4),
                    op_key = $6,
                    op_join = $7,
                    ",
            crate::failing_run_open!("s", "$2", "$4"),
            "
               FROM prior
              WHERE s.id = $1
                AND s.op_kind IS NULL
                AND s.hold_reason IS NULL
                AND s.lifecycle_epoch = prior.lifecycle_epoch
                AND s.last_outcome_at IS NOT DISTINCT FROM prior.last_outcome_at
                AND NOT COALESCE($6 = ANY(s.op_superseded_keys), FALSE)
                AND s.lifecycle = ANY($5)
                AND ($8::TEXT[] IS NULL OR LOWER(TRIM(s.lifecycle)) = ANY($8))
                AND NOT ",
            crate::failing_run_exhausted!("s", "$2", "$9::DOUBLE PRECISION"),
            "
             RETURNING s.lifecycle_epoch, prior.retry, s.op_origin
         )
         SELECT opened.lifecycle_epoch AS opened_epoch, opened.retry, opened.op_origin AS opened_origin,
                prior.lifecycle_epoch AS prior_epoch, prior.op_kind AS prior_kind,
                prior.op_join AS prior_join, prior.hold_reason AS prior_hold, prior.lifecycle AS prior_lifecycle,
                prior.exhausted AS prior_exhausted, prior.superseded AS prior_superseded,
                pg_current_xact_id_if_assigned()::text AS xact
           FROM prior
           LEFT JOIN opened ON true"
        )
    };
}

/// [`acquire`] for an operation others may join: `join` names what it does
/// (the opening action), and a refused opener sees it in
/// [`Acquired::Busy`]. Two wakes of the same kind can still differ (a Direct
/// start of a suspended sandbox boots it without a snapshot, a restore
/// selects one), so a joiner only joins an operation with its own identity.
/// A takeover clears it: nothing joins the reconciler's repair.
pub async fn acquire_joinable(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    kind: OperationKind,
    owner: &str,
    key: Option<&str>,
    deadline: Duration,
    join: Option<&str>,
) -> Result<Acquired, LeaseError> {
    acquire_with(
        executor.into_sqlx(),
        crate::lease_sql!(acquire_sql!()),
        Open {
            sandbox_id,
            kind,
            owner,
            key,
            deadline,
            join,
            only_from: None,
            retry_bound: None,
        },
    )
    .await
}

/// What an acquire opens.
#[derive(Debug, Clone, Copy)]
struct Open<'a> {
    sandbox_id: SandboxId,
    kind: OperationKind,
    owner: &'a str,
    key: Option<&'a str>,
    deadline: Duration,
    join: Option<&'a str>,
    /// The lifecycles the open may start from ([`open_pending_from`]).
    only_from: Option<&'a [&'a str]>,
    /// [`PendingOpen::retry_bound`]; `None` for every other open.
    retry_bound: Option<Duration>,
}

/// Runs `statement` ([`acquire_sql!`]) for `open` and says what it did.
async fn acquire_with(
    executor: impl sqlx::PgExecutor<'_>,
    statement: &'static str,
    open: Open<'_>,
) -> Result<Acquired, LeaseError> {
    let sandbox_id = open.sandbox_id;
    acquired_from(sandbox_id, acquire_row(executor, statement, open).await?)
}

/// Runs `statement` ([`acquire_sql!`]) for `open`.
async fn acquire_row(
    executor: impl sqlx::PgExecutor<'_>,
    statement: &'static str,
    open: Open<'_>,
) -> Result<Option<AcquireRow>, LeaseError> {
    // The open only counts `prior`'s lifecycle as its origin while the
    // epoch and last close it read still stand: the row lock may come after
    // another operation opened, moved the row and closed.
    let row: Option<AcquireRow> = sqlx::query_as(statement)
        .bind(open.sandbox_id)
        .bind(open.kind.as_str())
        .bind(open.owner)
        .bind(secs(open.deadline))
        .bind(known_lifecycles())
        .bind(open.key)
        .bind(open.join)
        .bind(open.only_from)
        .bind(open.retry_bound.map(secs))
        .fetch_optional(executor)
        .await?;
    Ok(row)
}

/// What an [`acquire_sql!`] statement's `row` says it did.
fn acquired_from(sandbox_id: SandboxId, row: Option<AcquireRow>) -> Result<Acquired, LeaseError> {
    let Some(row) = row else {
        return Ok(Acquired::NotFound);
    };
    if let (Some(epoch), Some(retry), Some(origin)) =
        (row.opened_epoch, row.retry, &row.opened_origin)
    {
        let origin = origin
            .parse()
            .map_err(|_| unreadable(sandbox_id, "lifecycle", origin))?;
        return Ok(Acquired::Opened {
            epoch: Epoch::new(epoch),
            origin,
            retry,
        });
    }
    if let Some(reason) = row.prior_hold {
        return Ok(Acquired::Held { reason });
    }
    if row.prior_superseded {
        return Ok(Acquired::Superseded);
    }
    if let Some(open_kind) = row.prior_kind {
        let kind = open_kind
            .parse()
            .map_err(|_| unreadable(sandbox_id, "op_kind", &open_kind))?;
        return Ok(Acquired::Busy {
            kind,
            epoch: Epoch::new(row.prior_epoch),
            join: row.prior_join,
        });
    }
    if is_tombstone(&row.prior_lifecycle) {
        return Ok(Acquired::NotFound);
    }
    if row.prior_lifecycle.parse::<SandboxLifecycle>().is_err() {
        return Err(unreadable(sandbox_id, "lifecycle", &row.prior_lifecycle));
    }
    // Free, but this attempt would continue a run of failures past the
    // gate's bound: refused, and the gate then records the hold
    // ([`retries::hold_exhausted_retries`]).
    if row.prior_exhausted {
        return Ok(Acquired::Exhausted);
    }
    // Free on this statement's snapshot, but a racing opener won the row,
    // or an operation opened and closed before the row lock.
    Ok(Acquired::Contended)
}

#[derive(Debug, FromRow)]
struct AcquireRow {
    opened_epoch: Option<i64>,
    retry: Option<bool>,
    opened_origin: Option<String>,
    prior_epoch: i64,
    prior_kind: Option<String>,
    prior_join: Option<String>,
    prior_hold: Option<String>,
    prior_lifecycle: String,
    /// The open would continue a run of failures past its bound
    /// ([`failing_run_exhausted!`](crate::failing_run_exhausted)).
    prior_exhausted: bool,
    /// The open's key is a superseded suspend's ([`Acquired::Superseded`]).
    prior_superseded: bool,
    /// The transaction the statement ran in, once it wrote: an open inside
    /// a caller's transaction ([`open_pending`]) checks later that it
    /// committed.
    xact: Option<String>,
}

/// Closes the open operation with `outcome`, only under `epoch`. `false`:
/// the epoch is stale (or nothing is open), and nothing changed.
pub async fn close(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    epoch: Epoch,
    outcome: Outcome,
) -> Result<bool, LeaseError> {
    let closed = sqlx::query(crate::lease_sql!(
        "UPDATE sandboxes
            SET op_kind = NULL, op_owner = NULL, op_origin = NULL,
                op_opened_at = NULL, op_deadline = NULL,
                last_outcome = $3, last_outcome_at = now(), ",
        crate::failing_run_set!("sandboxes", "$3"),
        "
          WHERE id = $1
            AND lifecycle_epoch = $2
            AND op_kind IS NOT NULL"
    ))
    .bind(sandbox_id)
    .bind(epoch.get())
    .bind(outcome.as_str())
    .execute(executor.into_sqlx())
    .await?;
    Ok(closed.rows_affected() == 1)
}

/// Closes the open operation as failed, only under `epoch`, for a refusal to
/// admit it (a rate limit or a capacity cap): nothing ran, so the failure
/// doesn't count toward a run of failures, and moving `last_outcome_at` ends
/// any ([`failing_run_set!`](crate::failing_run_set) with no outcome). A
/// healthy sandbox that's only rate limited is never held for retrying.
/// `false`: the epoch is stale (or nothing is open), and nothing changed.
pub async fn close_refused(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    epoch: Epoch,
) -> Result<bool, LeaseError> {
    let closed = sqlx::query(crate::lease_sql!(
        "UPDATE sandboxes
            SET op_kind = NULL, op_owner = NULL, op_origin = NULL,
                op_opened_at = NULL, op_deadline = NULL,
                last_outcome = 'failed', last_outcome_at = now(), ",
        crate::failing_run_set!("sandboxes", "NULL"),
        "
          WHERE id = $1
            AND lifecycle_epoch = $2
            AND op_kind IS NOT NULL"
    ))
    .bind(sandbox_id)
    .bind(epoch.get())
    .execute(executor.into_sqlx())
    .await?;
    Ok(closed.rows_affected() == 1)
}

/// Closes the open operation as quarantined and sets a hold, only under
/// `epoch`. `false`: the epoch is stale.
pub async fn quarantine(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    epoch: Epoch,
    reason: &str,
) -> Result<bool, LeaseError> {
    let held = sqlx::query(sql!(
        "UPDATE sandboxes
            SET op_kind = NULL, op_owner = NULL, op_origin = NULL,
                op_opened_at = NULL, op_deadline = NULL,
                last_outcome = 'quarantined', last_outcome_at = now(),
                hold_reason = $3
          WHERE id = $1
            AND lifecycle_epoch = $2
            AND op_kind IS NOT NULL"
    ))
    .bind(sandbox_id)
    .bind(epoch.get())
    .bind(reason)
    .execute(executor.into_sqlx())
    .await?;
    Ok(held.rows_affected() == 1)
}

/// What [`record_captured`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CapturedStep {
    /// The step is recorded at the caller's epoch (again: a no-op).
    Recorded,
    /// The caller holds no lifecycle fence: an unfenced suspend (a node
    /// drain's) has no operation to record the step on. Nothing changed, and
    /// the suspend carries on.
    Unfenced,
    /// No suspend is open at the caller's epoch any more (it was superseded
    /// or taken over). Nothing changed, and the suspend must stop.
    Superseded,
}

/// Records that the open suspend's local capture landed on its node, under
/// the caller's fence ([`fence_epoch`]): the step a wake may supersede the
/// suspend after (`op_captured_epoch`). With `artifact`, the same write pins
/// the capture as the row's current local artifact (origin `suspend`), so
/// the row names the bytes the step refers to before they're durable. A
/// pinning caller holds the sandbox row lock and has refused an artifact
/// whose snapshot is claimed for deletion, in the same transaction, as every
/// pin of a current local artifact does.
pub async fn record_captured(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    artifact: Option<(
        pplx_space_snapshot_model::LocalArtifactId,
        pplx_space_snapshot_model::ArtifactKind,
    )>,
) -> Result<CapturedStep, LeaseError> {
    let Some(epoch) = fence_epoch(sandbox_id) else {
        return Ok(CapturedStep::Unfenced);
    };
    let recorded = sqlx::query(sql!(
        "UPDATE sandboxes
            SET op_captured_epoch = lifecycle_epoch,
                current_local_artifact_id = COALESCE($3, current_local_artifact_id),
                current_local_artifact_kind = CASE
                    WHEN $3 IS NULL THEN current_local_artifact_kind ELSE $4 END,
                current_local_artifact_origin = CASE
                    WHEN $3 IS NULL THEN current_local_artifact_origin ELSE 'suspend' END
          WHERE id = $1
            AND lifecycle_epoch = $2
            AND op_kind = 'suspend'"
    ))
    .bind(sandbox_id)
    .bind(epoch)
    .bind(artifact.map(|(id, _)| id.as_uuid()))
    .bind(artifact.map(|(_, kind)| kind.as_str()))
    .execute(executor.into_sqlx())
    .await?;
    Ok(if recorded.rows_affected() == 1 {
        CapturedStep::Recorded
    } else {
        CapturedStep::Superseded
    })
}

/// The hold a suspend that failed after its capture closes with: the row
/// stays `suspending`, and the node keeps the local copy pinned for an
/// operator.
pub const SUSPEND_NOT_DURABLE_HOLD: &str = "suspend_not_durable";

/// Closes a failed suspend whose capture landed as quarantined, with
/// [`SUSPEND_NOT_DURABLE_HOLD`], only under `epoch` and only while the
/// pinned capture isn't durable: its upload or register didn't land in
/// time, so the local copy is the only one, and nothing may open until an
/// operator clears the hold. `false`: the epoch is stale, the open operation
/// isn't a suspend, its capture never landed, or the pinned capture has a
/// ready suspend snapshot (the suspend failed after durability, as in a pod
/// deletion), and nothing changed: the caller closes it as failed.
pub async fn quarantine_captured(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    epoch: Epoch,
) -> Result<bool, LeaseError> {
    let held = sqlx::query(sql!(
        "UPDATE sandboxes
            SET op_kind = NULL, op_owner = NULL, op_origin = NULL,
                op_opened_at = NULL, op_deadline = NULL,
                last_outcome = 'quarantined', last_outcome_at = now(),
                hold_reason = $3
          WHERE id = $1
            AND lifecycle_epoch = $2
            AND op_kind = 'suspend'
            AND op_captured_epoch = $2
            AND NOT EXISTS (
                SELECT 1
                  FROM snapshots sn
                  JOIN snapshot_storage_locations l ON l.snapshot_id = sn.id
                 WHERE sn.sandbox_id = sandboxes.id
                   AND sn.local_artifact_id = sandboxes.current_local_artifact_id
                   AND sn.artifact_kind = sandboxes.current_local_artifact_kind
                   AND sn.artifact_origin = 'suspend'
                   AND sn.state = 'ready'
                   AND l.orphaned_at IS NULL
            )"
    ))
    .bind(sandbox_id)
    .bind(epoch.get())
    .bind(SUSPEND_NOT_DURABLE_HOLD)
    .execute(executor.into_sqlx())
    .await?;
    Ok(held.rows_affected() == 1)
}

/// Whether the row is held, with no operation open, at `epoch` or a later
/// one: the operation opened at `epoch` ended in quarantine, its own or the
/// reconciler's after a takeover moved it to a later epoch. A hold that
/// cleared and came back for a later operation answers `true` as well,
/// which a caller deciding whether to retry the operation over the row
/// wants too.
pub async fn held_at(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    epoch: Epoch,
) -> Result<bool, LeaseError> {
    let held: Option<i32> = sqlx::query_scalar(sql!(
        "SELECT 1
           FROM sandboxes
          WHERE id = $1
            AND lifecycle_epoch >= $2
            AND op_kind IS NULL
            AND hold_reason IS NOT NULL"
    ))
    .bind(sandbox_id)
    .bind(epoch.get())
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(held.is_some())
}

/// Clears an operator hold. `false`: there was none.
pub async fn clear_hold(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<bool, LeaseError> {
    let cleared = sqlx::query(sql!(
        "UPDATE sandboxes
            SET hold_reason = NULL
          WHERE id = $1
            AND hold_reason IS NOT NULL"
    ))
    .bind(sandbox_id)
    .execute(executor.into_sqlx())
    .await?;
    Ok(cleared.rows_affected() == 1)
}

/// The owner a memory drop's seal opens its operation under: `memory-drop:`
/// and the drop's token.
pub fn seal_owner(token: uuid::Uuid) -> String {
    format!("{SEAL_OWNER_PREFIX}{token}")
}

const SEAL_OWNER_PREFIX: &str = "memory-drop:";

/// While a memory drop holds sandbox row `$row` sealed, as SQL over the row:
/// it has a live seal open (a suspend from `suspended` opened by
/// [`seal_owner`]), on the database wall clock.
#[macro_export]
macro_rules! sealed_by_drop {
    ($row:literal) => {
        concat!(
            "(",
            $row,
            ".op_kind = 'suspend' AND ",
            $row,
            ".op_owner LIKE 'memory-drop:%' AND ",
            $row,
            ".op_deadline > clock_timestamp())"
        )
    };
}

/// The statement that opens a memory drop's seal: a suspend operation from
/// `suspended` on sandbox `$1`, owned by `$2` ([`seal_owner`]), with its
/// deadline `$3` milliseconds past `clock_timestamp()`, only while the row is
/// idle ([`idle_fence!`](crate::idle_fence): no operation open, no hold) and
/// `row_guard` (over `sandboxes s`) holds. An expired seal is an open
/// operation like any other: the reconciler takes it over and closes it
/// before a retry can seal. Both tests are on the `UPDATE`'s target row, so a
/// seal that waited on an acquire's update rechecks the row the acquire wrote
/// and refuses the operation it opened. It bumps the epoch, so a background
/// write or an operation that closed before it is stale, and it moves no
/// lifecycle: the row stays `suspended`. Returns the epoch it opened, which
/// the drop renews ([`renew`]), commits and releases ([`close_at`]) under.
pub(crate) fn seal_open_statement(row_guard: &str) -> String {
    format!(
        "UPDATE sandboxes s_w
            SET lifecycle_epoch = {floor},
                op_kind = 'suspend', op_owner = $2, op_origin = 'suspended',
                op_opened_at = now(),
                op_deadline = clock_timestamp() + ($3::bigint * INTERVAL '1 millisecond'),
                op_key = NULL, op_key_epoch = NULL, op_join = NULL
           FROM {locked} s
          WHERE s_w.id = s.id
            AND {free}
            AND {row_guard}
         RETURNING s_w.lifecycle_epoch",
        free = crate::idle_fence!("s"),
        floor = crate::epoch_floor!("s"),
        locked = crate::locked_sandbox!("$1"),
    )
}

/// Extends the open operation's deadline to at least `deadline` past the
/// clock at the write, only under `epoch`: what a long step (a memory drop's
/// copy, a Direct restore's wait) renews while it runs. `false`: the epoch is
/// stale or nothing is open. Locks the row in a subquery (which runs once,
/// ahead of the scan that computes the new deadline) before it reads
/// `clock_timestamp()`, so a renewal that waited on the row lock lasts
/// `deadline` from when the wait ended: an `UPDATE` that waits on a
/// lock-only holder keeps the values it computed before the wait, and
/// `now()` is the statement's start.
pub async fn renew(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    epoch: Epoch,
    deadline: Duration,
) -> Result<bool, LeaseError> {
    let renewed = sqlx::query(sql!(
        "UPDATE sandboxes
            SET op_deadline = GREATEST(op_deadline, clock_timestamp() + make_interval(secs => $3))
          WHERE id = (SELECT id FROM sandboxes WHERE id = $1 FOR NO KEY UPDATE)
            AND lifecycle_epoch = $2
            AND op_kind IS NOT NULL"
    ))
    .bind(sandbox_id)
    .bind(epoch.get())
    .bind(secs(deadline))
    .execute(executor.into_sqlx())
    .await?;
    Ok(renewed.rows_affected() == 1)
}

/// [`renew`] for an owner that holds only its epoch's raw value (a
/// restore's materialization renewing before it claims the execution), and
/// only while the operation is still inside its deadline: one past it may
/// already be the reconciler's to take over. A claim made outside any
/// operation (no operation open, no hold) still owns the row while the
/// epoch hasn't moved, so that renews nothing and holds. `false`: stale
/// epoch, a hold, or an operation past its deadline. Locks the row either
/// way.
pub async fn renew_live(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    epoch: i64,
    deadline_secs: i64,
) -> Result<bool, DbError> {
    let renewed = sqlx::query(sql!(
        "UPDATE sandboxes
            SET op_deadline = CASE
                    WHEN op_kind IS NULL THEN NULL
                    ELSE GREATEST(op_deadline, now() + make_interval(secs => $3))
                END
          WHERE id = $1
            AND lifecycle_epoch = $2
            AND CASE
                    WHEN op_kind IS NULL THEN hold_reason IS NULL
                    ELSE op_deadline > now()
                END"
    ))
    .bind(sandbox_id)
    .bind(epoch)
    .bind(deadline_secs)
    .execute(executor.into_sqlx())
    .await?;
    Ok(renewed.rows_affected() == 1)
}

/// The SQL, over sandbox row `row`, for "no operation is open whose deadline
/// passed less than `age_param` seconds ago": an owner that overran its
/// deadline by a full age window is presumed gone. What the sweeper's
/// `restoring` convergence used to ask of an expired restore lease.
pub(crate) fn no_op_within(row: &str, age_param: &str) -> String {
    format!(
        "NOT ({row}.op_kind IS NOT NULL
              AND {row}.op_deadline >= NOW() - make_interval(secs => {age_param}::BIGINT))"
    )
}

/// Takes over the open operation, only while it's past its deadline and still
/// at `expected`: bumps the epoch (past every execution generation, as
/// [`acquire`] does), keeps the kind and origin, drops the key and the
/// epoch it was bound to (the new epoch is the taker's, so no retry of the
/// original operation may reuse it and no joiner of it is answered by the
/// taker's close, [`closed_join`]), carries a capture the operation recorded
/// ([`record_captured`]) to the new epoch, so a later scan still sees it, and
/// gives `owner` until `now() + deadline`. `None`: someone else moved first, or the
/// operation hasn't expired.
///
/// A suspend that recorded its capture keeps its key, unbound from the new
/// epoch so it's no retry's: a wake may still supersede it, and the
/// supersede records that key so the suspend's redelivery is refused
/// ([`Acquired::Superseded`]).
pub async fn take_over(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    expected: Epoch,
    owner: &str,
    deadline: Duration,
) -> Result<Option<Epoch>, LeaseError> {
    let epoch: Option<i64> = sqlx::query_scalar(crate::lease_sql!(
        "UPDATE sandboxes
            SET lifecycle_epoch = ",
        crate::epoch_floor!("sandboxes"),
        ",
                op_captured_epoch = CASE WHEN op_captured_epoch = lifecycle_epoch THEN ",
        crate::epoch_floor!("sandboxes"),
        " ELSE op_captured_epoch END,
                op_owner = $3,
                op_key = CASE WHEN op_kind = 'suspend' AND op_captured_epoch = lifecycle_epoch
                              THEN op_key END,
                op_key_epoch = NULL,
                op_join = NULL,
                op_deadline = now() + make_interval(secs => $4)
          WHERE id = $1
            AND lifecycle_epoch = $2
            AND op_kind IS NOT NULL
            AND op_deadline < now()
         RETURNING lifecycle_epoch"
    ))
    .bind(sandbox_id)
    .bind(expected.get())
    .bind(owner)
    .bind(secs(deadline))
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(epoch.map(Epoch::new))
}

/// Closes the open operation with `outcome` only under `epoch` and only
/// while the sandbox's row holds `lifecycle`, in one statement over the row.
/// A repair closes this way so it never finalizes a lease on a row that
/// moved after the repair read it. `false`: stale epoch, nothing
/// open, or the row moved; nothing changed.
pub async fn close_at(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    epoch: Epoch,
    outcome: Outcome,
    lifecycle: SandboxLifecycle,
) -> Result<bool, LeaseError> {
    let closed = sqlx::query(crate::lease_sql!(
        "UPDATE sandboxes
            SET op_kind = NULL, op_owner = NULL, op_origin = NULL,
                op_opened_at = NULL, op_deadline = NULL,
                last_outcome = $3, last_outcome_at = now(), ",
        crate::failing_run_set!("sandboxes", "$3"),
        "
          WHERE id = $1
            AND lifecycle_epoch = $2
            AND op_kind IS NOT NULL
            AND lifecycle = $4"
    ))
    .bind(sandbox_id)
    .bind(epoch.get())
    .bind(outcome.as_str())
    .bind(lifecycle)
    .execute(executor.into_sqlx())
    .await?;
    Ok(closed.rows_affected() == 1)
}

/// [`close_at`], and only while the placement and the node report still are
/// what `witness` read, so a report or a move that lands between a repair's
/// read and its close sends the repair back to an operator instead of
/// finalizing on evidence that's gone.
///
/// The close first takes the per-sandbox observation lock node-state
/// publication holds shared while it writes
/// ([`crate::orphan::lock_orphan_observation`]), in its own statement, so
/// its `READ COMMITTED` check reads the observation after any publication in
/// flight, a first report included, and none lands until the close commits.
pub async fn close_at_witnessed(
    db: &Db,
    sandbox_id: SandboxId,
    epoch: Epoch,
    outcome: Outcome,
    lifecycle: SandboxLifecycle,
    witness: &Witness,
) -> Result<bool, LeaseError> {
    let mut tx = db.begin().await?;
    sqlx::query(sql!("SET TRANSACTION ISOLATION LEVEL READ COMMITTED"))
        .execute((&mut tx).into_sqlx())
        .await?;
    crate::orphan::lock_orphan_observation(&mut tx, sandbox_id).await?;
    let closed = sqlx::query(crate::lease_sql!(
        "UPDATE sandboxes
            SET op_kind = NULL, op_owner = NULL, op_origin = NULL,
                op_opened_at = NULL, op_deadline = NULL,
                last_outcome = $3, last_outcome_at = now(), ",
        crate::failing_run_set!("sandboxes", "$3"),
        "
          WHERE id = $1
            AND lifecycle_epoch = $2
            AND op_kind IS NOT NULL
            AND lifecycle = $4
            AND active_node_id IS NOT DISTINCT FROM $5
            AND CASE WHEN $6::UUID IS NULL THEN NOT EXISTS (
                     SELECT 1 FROM sandbox_observed_states o WHERE o.sandbox_id = $1
                 ) ELSE EXISTS (
                     SELECT 1
                       FROM sandbox_observed_states o
                      WHERE o.sandbox_id = $1
                        AND o.node_id = $6
                        AND o.status IS NOT DISTINCT FROM $7
                 ) END"
    ))
    .bind(sandbox_id)
    .bind(epoch.get())
    .bind(outcome.as_str())
    .bind(lifecycle)
    .bind(witness.active_node_id)
    .bind(witness.observed_node_id)
    .bind(witness.observed_status.as_deref())
    .execute((&mut tx).into_sqlx())
    .await?;
    tx.commit().await?;
    Ok(closed.rows_affected() == 1)
}

/// Moves `sandboxes.lifecycle` from `from` to `to`, only while `epoch` holds
/// the open operation, checked on the row it writes: a concurrent takeover
/// waits for this write to commit, and one that committed first makes it
/// match nothing. `false`: stale epoch or the row moved.
pub async fn write_lifecycle_fenced(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    epoch: Epoch,
    from: SandboxLifecycle,
    to: SandboxLifecycle,
) -> Result<bool, LeaseError> {
    let written = sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle = $4
          WHERE id = $1
            AND lifecycle_epoch = $2
            AND op_kind IS NOT NULL
            AND lifecycle = $3"
    ))
    .bind(sandbox_id)
    .bind(epoch.get())
    .bind(from)
    .bind(to)
    .execute(executor.into_sqlx())
    .await?;
    Ok(written.rows_affected() == 1)
}

/// A background lifecycle write: `statement`, an `UPDATE` of `sandboxes`
/// (aliased `row`, possibly after its own `WITH` entries) whose text ends with
/// its `WHERE` clause and an optional final `RETURNING`, rewritten so each
/// row lands only while it has no open operation and no hold, and each row
/// that lands bumps its epoch in the same `SET`.
///
/// That's how the drain, the sweepers, node-state publication and the other
/// background writers take part in the lease: a write of theirs is a
/// one-statement operation. It can't land inside a user operation (the check
/// is on the row it writes, which Postgres rechecks on the newest version
/// after waiting for an acquire, so a write that comes after one matches
/// nothing, which its caller already reads as "another writer won"), and
/// the bump makes any later write of the operation that closed before it
/// stale, such as its detached work's.
///
/// The statement's rows come back as they were.
pub fn idle_write(statement: &str, row: &str) -> String {
    background_write(statement, row, None)
}

/// [`idle_write`] for a sweeper write that may also land on a row whose
/// open `restore` or `suspend` operation's deadline passed before `cutoff`
/// (a SQL timestamp expression over the statement's binds): a restore, or a
/// memory drop's seal, that overran its deadline by the sweep's whole age
/// window is presumed abandoned, as the retired restore lease's expiry was.
/// Such a write closes that operation as `rolled_back` along with the epoch
/// bump, so its stale owner can't write at its epoch again. Any other open
/// operation, or a hold, still refuses the write, and so does one past its
/// capture: a suspend that recorded it, or the restore that superseded one
/// ([`supersede`]). Its capture may be the only copy, so the reconciler
/// quarantines it rather than a sweep rolling it back.
pub fn idle_write_reclaiming(statement: &str, row: &str, cutoff: &str) -> String {
    background_write(statement, row, Some((cutoff, reclaim_failing_run(row))))
}

/// [`idle_write_reclaiming`] for a write that lands the sandbox where its
/// restore was headed (the sweeper converging a restore it found alive): the
/// write ends the sandbox's failing run, like any other landing, instead of
/// counting the operation it reclaims against it.
pub fn idle_landing_reclaiming(statement: &str, row: &str, cutoff: &str) -> String {
    background_write(
        statement,
        row,
        Some((cutoff, crate::failing_run_end!().to_owned())),
    )
}

fn background_write(statement: &str, row: &str, reclaim_before: Option<(&str, String)>) -> String {
    let (idle, close) = match reclaim_before {
        None => (format!("{row}.op_kind IS NULL"), String::new()),
        Some((cutoff, failing)) => (
            format!(
                "({row}.op_kind IS NULL OR ({row}.op_kind IN ('restore', 'suspend') AND {row}.op_deadline < {cutoff} \
                  AND {row}.op_captured_epoch IS DISTINCT FROM {row}.lifecycle_epoch))"
            ),
            format!(
                ", op_kind = NULL, op_owner = NULL, op_origin = NULL, op_opened_at = NULL, \
                 op_deadline = NULL, \
                 last_outcome = CASE WHEN {row}.op_kind IS NULL THEN {row}.last_outcome ELSE 'rolled_back' END, \
                 last_outcome_at = CASE WHEN {row}.op_kind IS NULL THEN {row}.last_outcome_at ELSE now() END, {failing}"
            ),
        ),
    };
    write_when_idle(statement, row, &idle, &close)
}

/// The `failing_run` item of a reclaiming write over row `row`: what
/// [`crate::failing_run_set!`] sets for a roll back of an open operation,
/// and nothing for an idle row (a `NULL` outcome).
fn reclaim_failing_run(row: &str) -> String {
    format!(
        crate::failing_run_set!(
            "{row}",
            "(CASE WHEN {row}.op_kind IS NULL THEN NULL ELSE 'rolled_back' END)"
        ),
        row = row
    )
}

/// `statement` landing only while `idle` holds of the sandbox row it
/// updates (`row`) and no hold is set, bumping the row's epoch and setting
/// `close` (`, column = value, ...`) with it.
fn write_when_idle(statement: &str, row: &str, idle: &str, close: &str) -> String {
    // The statement's own `WITH` entries (and `sql!`'s locator comment) stay
    // in front; the last `UPDATE sandboxes` is the outer one.
    let main = statement
        .rfind("UPDATE sandboxes")
        .expect("a background lifecycle write updates sandboxes");
    let (head, update) = statement.split_at(main);
    // The final `RETURNING` is the outer update's: it comes after it.
    let (update, returning) = match update
        .rfind("RETURNING")
        .and_then(|at| update.split_at_checked(at))
    {
        Some((update, returning)) => (update, returning),
        None => (update, ""),
    };
    let set = top_level_keywords(update, "SET")
        .first()
        .map(|at| at + "SET".len())
        .expect("a background lifecycle write sets columns");
    let (target, assignments) = update.split_at(set);
    // Parenthesize the update's own filter, so a top-level `OR` or a trailing
    // line comment in it can't swallow the lease check.
    let (assignments, filter) = top_level_keywords(assignments, "WHERE")
        .last()
        .and_then(|at| assignments.split_at_checked(*at))
        .expect("a background lifecycle write filters its rows");
    format!(
        "{head}{target} lifecycle_epoch = {floor}{close},{assignments}WHERE ({}\n) \
         AND {idle} AND {row}.hold_reason IS NULL\n{returning}",
        filter.trim_start_matches("WHERE"),
        floor = epoch_floor(row),
    )
}

/// Byte offsets of `keyword` in `statement` outside any parentheses, string
/// or comment, in order.
fn top_level_keywords(statement: &str, keyword: &str) -> Vec<usize> {
    let bytes = statement.as_bytes();
    let at_byte = |at: usize| bytes.get(at).copied();
    let word = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let (mut depth, mut at, mut found) = (0_i32, 0, Vec::new());
    while let Some(byte) = at_byte(at) {
        match byte {
            b'\'' => {
                at += 1;
                while at_byte(at).is_some_and(|b| b != b'\'') {
                    at += 1;
                }
            }
            b'-' if at_byte(at + 1) == Some(b'-') => {
                while at_byte(at).is_some_and(|b| b != b'\n') {
                    at += 1;
                }
            }
            b'/' if at_byte(at + 1) == Some(b'*') => {
                at = bytes
                    .get(at..)
                    .and_then(|rest| rest.windows(2).position(|pair| pair == b"*/"))
                    .map_or(bytes.len(), |end| at + end + 1);
            }
            b'(' => depth += 1,
            b')' => depth -= 1,
            _ if depth == 0
                && bytes
                    .get(at..)
                    .is_some_and(|rest| rest.starts_with(keyword.as_bytes()))
                && !at.checked_sub(1).and_then(at_byte).is_some_and(word)
                && !at_byte(at + keyword.len()).is_some_and(word) =>
            {
                found.push(at);
            }
            _ => {}
        }
        at += 1;
    }
    found
}

/// The sandbox's lease, `None` when there's no such sandbox.
pub async fn read(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<LeaseView>, LeaseError> {
    let row: Option<LeaseRow> = sqlx::query_as(sql!(
        "SELECT lifecycle_epoch AS epoch, op_kind, op_owner, op_origin, op_opened_at, op_deadline,
                op_captured_epoch IS NOT DISTINCT FROM lifecycle_epoch AS op_captured, hold_reason
           FROM sandboxes
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_optional(executor.into_sqlx())
    .await?;
    row.map(|row| row.into_view(sandbox_id)).transpose()
}

#[derive(Debug, FromRow)]
struct FactsRow {
    id: SandboxId,
    lifecycle: String,
    lifecycle_changed_at: OffsetDateTime,
    observed_status: Option<String>,
    /// The report came from a node other than the current placement, or
    /// the sandbox has no placement any more.
    observed_stale: bool,
    observed_node_id: Option<uuid::Uuid>,
    active_node_id: Option<uuid::Uuid>,
    epoch: i64,
    op_kind: Option<String>,
    op_owner: Option<String>,
    op_origin: Option<String>,
    op_opened_at: Option<OffsetDateTime>,
    op_deadline: Option<OffsetDateTime>,
    op_captured: bool,
    hold_reason: Option<String>,
}

impl FactsRow {
    fn witness(&self) -> Witness {
        Witness {
            active_node_id: self.active_node_id,
            observed_node_id: self.observed_node_id,
            observed_status: self.observed_status.clone(),
        }
    }

    fn into_facts(self) -> Result<(SandboxId, Facts), LeaseError> {
        let stored = if self.lifecycle == "deleted" {
            StoredFact::Tombstone
        } else {
            match self.lifecycle.parse() {
                Ok(lifecycle) => StoredFact::Live(lifecycle),
                Err(_) => StoredFact::Unknown(self.lifecycle),
            }
        };
        // Every sandbox row carries its lease.
        let lease = Some(
            LeaseRow {
                epoch: self.epoch,
                op_kind: self.op_kind,
                op_owner: self.op_owner,
                op_origin: self.op_origin,
                op_opened_at: self.op_opened_at,
                op_deadline: self.op_deadline,
                op_captured: self.op_captured,
                hold_reason: self.hold_reason,
            }
            .into_view(self.id)?,
        );
        Ok((
            self.id,
            Facts {
                stored,
                lifecycle_changed_at: self.lifecycle_changed_at,
                observed: if self.observed_stale {
                    ObservedFact::Stale
                } else if self.observed_node_id.is_some() && self.observed_status.is_none() {
                    // A degraded report: a node holds the sandbox but can't
                    // say in what state. That's not an absence, which
                    // agrees with a suspended, stopped or created row.
                    ObservedFact::Unknown("reported without a status".to_owned())
                } else {
                    ObservedFact::parse(self.observed_status.as_deref())
                },
                lease,
            },
        ))
    }
}

/// One scan's result: the database's `now()` to classify at, the facts of
/// every row it could read, and the rows it couldn't (a value this release
/// doesn't know, written by a newer one), kept apart so one unreadable row
/// doesn't stop the rest from being classified and repaired.
#[derive(Debug)]
pub struct Scan {
    pub now: OffsetDateTime,
    pub facts: Vec<(SandboxId, Facts)>,
    pub unreadable: Vec<(SandboxId, LeaseError)>,
}

async fn scan(executor: impl Executor<'_> + Copy, rows: Vec<FactsRow>) -> Result<Scan, LeaseError> {
    let now = db_now(executor).await?;
    let mut facts = Vec::with_capacity(rows.len());
    let mut unreadable = Vec::new();
    for row in rows {
        let id = row.id;
        match row.into_facts() {
            Ok(read) => facts.push(read),
            Err(error) => unreadable.push((id, error)),
        }
    }
    Ok(Scan {
        now,
        facts,
        unreadable,
    })
}

/// The classifier's facts for up to `limit` sandboxes, most recently changed
/// first. The prototype's census reads a bounded page; a fleet-wide census
/// would page by ID.
pub async fn census(executor: impl Executor<'_> + Copy, limit: i64) -> Result<Scan, LeaseError> {
    let rows: Vec<FactsRow> = sqlx::query_as(sql!(
        "SELECT s.id, s.lifecycle, s.lifecycle_changed_at, o.status AS observed_status,
                COALESCE(o.sandbox_id IS NOT NULL
                         AND (o.node_id IS DISTINCT FROM s.active_node_id
                              OR (s.op_deadline < now() AND o.observed_at < s.op_deadline)),
                         FALSE) AS observed_stale,
                o.node_id AS observed_node_id, s.active_node_id,
                s.lifecycle_epoch AS epoch, s.op_kind, s.op_owner, s.op_origin, s.op_opened_at, s.op_deadline,
                s.op_captured_epoch IS NOT DISTINCT FROM s.lifecycle_epoch AS op_captured, s.hold_reason
           FROM sandboxes s
           LEFT JOIN sandbox_observed_states o ON o.sandbox_id = s.id
          ORDER BY s.lifecycle_changed_at DESC, s.id
          LIMIT $1"
    ))
    .bind(limit)
    .fetch_all(executor.into_sqlx())
    .await?;
    scan(executor, rows).await
}

/// The facts of up to `limit` sandboxes whose open operation is past its
/// deadline, oldest deadline first. Only operations this release can read
/// (kind and origin it knows) are scanned, so a page of a newer release's
/// leases can't starve the repairs behind it. With `delete_managed_by` set,
/// a delete or a create is scanned only on rows that substrate manages: a
/// reconciler retries a delete's teardown and runs a create's discard only
/// through its own substrate, and another's can't starve its page either.
pub async fn expired(
    executor: impl Executor<'_> + Copy,
    limit: i64,
    delete_managed_by: Option<&str>,
) -> Result<Scan, LeaseError> {
    let rows: Vec<FactsRow> = sqlx::query_as(sql!(
        "SELECT s.id, s.lifecycle, s.lifecycle_changed_at, o.status AS observed_status,
                COALESCE(o.sandbox_id IS NOT NULL
                         AND (o.node_id IS DISTINCT FROM s.active_node_id
                              OR (s.op_deadline < now() AND o.observed_at < s.op_deadline)),
                         FALSE) AS observed_stale,
                o.node_id AS observed_node_id, s.active_node_id,
                s.lifecycle_epoch AS epoch, s.op_kind, s.op_owner, s.op_origin, s.op_opened_at, s.op_deadline,
                s.op_captured_epoch IS NOT DISTINCT FROM s.lifecycle_epoch AS op_captured, s.hold_reason
           FROM sandboxes s
           LEFT JOIN sandbox_observed_states o ON o.sandbox_id = s.id
          WHERE s.op_deadline < now()
            AND s.op_kind = ANY($2)
            AND s.op_origin = ANY($3)
            AND ($4::TEXT IS NULL OR s.op_kind NOT IN ('create', 'delete') OR s.managed_by = $4)
          ORDER BY s.op_deadline, s.id
          LIMIT $1"
    ))
    .bind(limit)
    .bind(known_operations())
    .bind(known_lifecycles())
    .bind(delete_managed_by)
    .fetch_all(executor.into_sqlx())
    .await?;
    scan(executor, rows).await
}

/// The epoch the last operation opened at (`op_key_epoch`; `None` if the
/// last open recorded none, such as a memory drop's seal) and how the last
/// operation ended (`None` if none has closed yet). `None`: no such sandbox.
/// A joiner reads it once the operation it joined has closed, because a
/// failed recovery of a `started` sandbox leaves the row `started`. Only an
/// open moves `op_key_epoch`, so a background write's bump after the close
/// (a node's activation receipt, say) leaves it naming that operation.
pub async fn last_outcome(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<(Option<Epoch>, Option<Outcome>)>, LeaseError> {
    let row: Option<(Option<i64>, Option<String>)> = sqlx::query_as(sql!(
        "SELECT op_key_epoch, last_outcome
           FROM sandboxes
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_optional(executor.into_sqlx())
    .await?;
    row.map(|(epoch, outcome)| {
        let outcome = outcome
            .map(|value| {
                value
                    .parse()
                    .map_err(|_| unreadable(sandbox_id, "last_outcome", &value))
            })
            .transpose()?;
        Ok((epoch.map(Epoch::new), outcome))
    })
    .transpose()
}

/// The epoch and join key of the operation that opened last, while nothing
/// is open or held: what a wake that lost its open to it checks before that
/// operation answers it. Every open records its epoch with its keys
/// (`op_key_epoch`) and no other bump does, so a key read here is the one
/// that operation opened with at that epoch, whichever release wrote the
/// bump, and a background write's bump since (a node's activation receipt
/// lands right after a restore closes) leaves it standing.
pub async fn closed_join(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<(Epoch, Option<String>)>, LeaseError> {
    let row: Option<(i64, Option<String>)> = sqlx::query_as(sql!(
        "SELECT op_key_epoch, op_join
           FROM sandboxes
          WHERE id = $1 AND op_kind IS NULL AND hold_reason IS NULL
            AND op_key_epoch IS NOT NULL"
    ))
    .bind(sandbox_id)
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(row.map(|(epoch, join)| (Epoch::new(epoch), join)))
}

/// One sandbox's current facts, for a repair to re-read after its takeover
/// instead of trusting a scan that may be many repairs old. `None`: no row.
pub async fn facts_of(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<Facts>, LeaseError> {
    Ok(facts_witnessed(executor, sandbox_id, None)
        .await?
        .map(|(facts, _)| facts))
}

/// The node evidence a repair decided on, for [`close_at_witnessed`] to
/// recheck: the placement and the node report as they were read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Witness {
    active_node_id: Option<uuid::Uuid>,
    observed_node_id: Option<uuid::Uuid>,
    observed_status: Option<String>,
}

/// [`facts_of`], with the [`Witness`] its node evidence came from. A node
/// report older than `evidence_after` reads as stale: a repair passes the
/// deadline of the operation it took over, which its takeover replaced.
pub async fn facts_witnessed(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    evidence_after: Option<OffsetDateTime>,
) -> Result<Option<(Facts, Witness)>, LeaseError> {
    let row: Option<FactsRow> = sqlx::query_as(sql!(
        "SELECT s.id, s.lifecycle, s.lifecycle_changed_at, o.status AS observed_status,
                COALESCE(o.sandbox_id IS NOT NULL
                         AND (o.node_id IS DISTINCT FROM s.active_node_id
                              OR (s.op_deadline < now() AND o.observed_at < s.op_deadline)
                              OR o.observed_at < $2),
                         FALSE) AS observed_stale,
                o.node_id AS observed_node_id, s.active_node_id,
                s.lifecycle_epoch AS epoch, s.op_kind, s.op_owner, s.op_origin, s.op_opened_at, s.op_deadline,
                s.op_captured_epoch IS NOT DISTINCT FROM s.lifecycle_epoch AS op_captured, s.hold_reason
           FROM sandboxes s
           LEFT JOIN sandbox_observed_states o ON o.sandbox_id = s.id
          WHERE s.id = $1"
    ))
    .bind(sandbox_id)
    .bind(evidence_after)
    .fetch_optional(executor.into_sqlx())
    .await?;
    row.map(|row| {
        let witness = row.witness();
        row.into_facts().map(|(_, facts)| (facts, witness))
    })
    .transpose()
}

/// Every lifecycle this release knows. `acquire` only opens from one of these,
/// so it never commits a lease whose origin it can't read back.
fn known_lifecycles() -> Vec<String> {
    SandboxLifecycle::all()
        .iter()
        .map(ToString::to_string)
        .collect()
}

fn known_operations() -> Vec<&'static str> {
    OperationKind::ALL
        .iter()
        .map(|kind| kind.as_str())
        .collect()
}

async fn db_now(executor: impl Executor<'_>) -> Result<OffsetDateTime, LeaseError> {
    Ok(sqlx::query_scalar(sql!("SELECT now()"))
        .fetch_one(executor.into_sqlx())
        .await?)
}

/// Runs `operation` fenced at `epoch` on `sandbox_id`: every lifecycle write
/// it makes, however deep, carries `epoch` (see [`fence_epoch`]). It's a
/// task-local, so detached work the operation spawns re-enters it with
/// `pplx_space_fencing_token::current` and `scope`.
pub fn fenced<T>(
    sandbox_id: SandboxId,
    epoch: Epoch,
    operation: impl std::future::Future<Output = T>,
) -> impl std::future::Future<Output = T> {
    let token = u64::try_from(epoch.get())
        .ok()
        .map(|value| pplx_space_fencing_token::Token::new(sandbox_id.as_uuid(), value));
    pplx_space_fencing_token::scope(token, operation)
}

/// Runs a create, whose insert opens its operation
/// ([`crate::create::insert_unplaced_at`]): the scope starts unfenced, and
/// the insert fences it at the row's first epoch ([`fence_inserted`]), so
/// every write after it is the create's. Returns the operation's result,
/// the epoch the insert fenced the scope at (`None`: nothing was inserted),
/// and whether the create's own final write closed the operation.
pub async fn inserting<T>(
    sandbox_id: SandboxId,
    operation: impl std::future::Future<Output = T>,
) -> (T, Option<Epoch>, bool) {
    let ((output, epoch), closed) = pplx_space_fencing_token::scope_releasing(None, async {
        let output = operation.await;
        (output, fence_epoch(sandbox_id).map(Epoch::new))
    })
    .await;
    (output, epoch, closed)
}

/// Fences the current [`inserting`] scope at `epoch`, the first epoch of the
/// row a create's insert wrote. Outside a scope it does nothing.
pub(crate) fn fence_inserted(sandbox_id: SandboxId, epoch: i64) {
    if let Ok(value) = u64::try_from(epoch) {
        let _ = pplx_space_fencing_token::set(pplx_space_fencing_token::Token::new(
            sandbox_id.as_uuid(),
            value,
        ));
    }
}

/// [`fenced`], plus whether the operation's own final write closed the
/// lease ([`closing_write!`](crate::closing_write)). When it did, the caller
/// has nothing left to close.
pub async fn fenced_closing<T>(
    sandbox_id: SandboxId,
    epoch: Epoch,
    operation: impl std::future::Future<Output = T>,
) -> (T, bool) {
    let token = u64::try_from(epoch.get())
        .ok()
        .map(|value| pplx_space_fencing_token::Token::new(sandbox_id.as_uuid(), value));
    pplx_space_fencing_token::scope_releasing(token, operation).await
}

/// What a gate's read of the lease ([`peek`]) found before a [`deferred`]
/// operation runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Peeked {
    /// No operation open and no hold set: the operation may run, and its
    /// first write opens it, or refuses if that changed meanwhile.
    Free,
    /// What [`acquire`] would have refused with: [`Acquired::Busy`],
    /// [`Acquired::Held`], or [`Acquired::NotFound`] for a sandbox (or
    /// lease) that isn't there.
    Refused(Acquired),
}

/// [`peek`]'s row: epoch, open kind, join, hold, lifecycle.
type PeekRow = (
    i64,
    Option<String>,
    Option<String>,
    Option<String>,
    String,
    Option<Vec<String>>,
);

/// Reads `sandbox_id`'s lease, writing nothing: whether an operation could
/// open now, as [`acquire`] would answer it. One indexed read, no lock.
pub async fn peek(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Peeked, LeaseError> {
    Ok(peek_lifecycle(executor, sandbox_id).await?.peeked)
}

/// What [`peek_lifecycle`] read.
struct PeekedRow {
    peeked: Peeked,
    /// The stored lifecycle of a row it found.
    lifecycle: Option<String>,
    /// The keys of the suspends wakes superseded
    /// ([`Acquired::Superseded`]).
    superseded_keys: Vec<String>,
}

/// [`peek`], with the stored lifecycle and superseded keys of a row it found.
async fn peek_lifecycle(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<PeekedRow, LeaseError> {
    let row: Option<PeekRow> = sqlx::query_as(sql!(
        "SELECT lifecycle_epoch, op_kind, op_join, hold_reason, lifecycle, op_superseded_keys
               FROM sandboxes
              WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_optional(executor.into_sqlx())
    .await?;
    let Some((epoch, open_kind, join, hold, lifecycle, superseded_keys)) = row else {
        return Ok(PeekedRow {
            peeked: Peeked::Refused(Acquired::NotFound),
            lifecycle: None,
            superseded_keys: Vec::new(),
        });
    };
    Ok(PeekedRow {
        peeked: peeked(sandbox_id, epoch, open_kind, join, hold, &lifecycle)?,
        lifecycle: Some(lifecycle),
        superseded_keys: superseded_keys.unwrap_or_default(),
    })
}

fn peeked(
    sandbox_id: SandboxId,
    epoch: i64,
    open_kind: Option<String>,
    join: Option<String>,
    hold: Option<String>,
    lifecycle: &str,
) -> Result<Peeked, LeaseError> {
    if let Some(reason) = hold {
        return Ok(Peeked::Refused(Acquired::Held { reason }));
    }
    if let Some(open_kind) = open_kind {
        let kind = open_kind
            .parse()
            .map_err(|_| unreadable(sandbox_id, "op_kind", &open_kind))?;
        return Ok(Peeked::Refused(Acquired::Busy {
            kind,
            epoch: Epoch::new(epoch),
            join,
        }));
    }
    if is_tombstone(lifecycle) {
        return Ok(Peeked::Refused(Acquired::NotFound));
    }
    if lifecycle.parse::<SandboxLifecycle>().is_err() {
        return Err(unreadable(sandbox_id, "lifecycle", lifecycle));
    }
    Ok(Peeked::Free)
}

/// The lease columns of a sandbox row a caller already read (the API's
/// sandbox read), for [`peeked_from`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LeaseColumns {
    pub epoch: i64,
    pub op_kind: Option<String>,
    pub op_join: Option<String>,
    pub hold_reason: Option<String>,
}

/// A row's lease columns and stored lifecycle as the caller read them, for
/// a gate's first check ([`peeked_from`]).
pub type Seen<'a> = (&'a LeaseColumns, &'a str);

/// [`peek`]'s answer from a row the caller already read, with `lifecycle`
/// its stored lifecycle: no statement of its own. The operation's first
/// write checks the lease again when it opens, so a read a moment old
/// answers the same as a fresh one would have.
pub fn peeked_from(
    sandbox_id: SandboxId,
    lease: &LeaseColumns,
    lifecycle: &str,
) -> Result<Peeked, LeaseError> {
    peeked(
        sandbox_id,
        lease.epoch,
        lease.op_kind.clone(),
        lease.op_join.clone(),
        lease.hold_reason.clone(),
        lifecycle,
    )
}

/// An operation whose open its gate defers to the operation's own first
/// write ([`deferred`]): what [`acquire_joinable`] would open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingOpen {
    pub kind: OperationKind,
    pub owner: String,
    pub key: Option<String>,
    pub deadline: Duration,
    pub join: Option<String>,
    /// The caller's own deadline (a wake's ready timeout): an open that
    /// lands past it is refused before the operation dispatches work.
    pub open_by: Option<std::time::Instant>,
    /// The gate's retry bound, `None` when it's off: the open of a start or
    /// restore is refused when it would continue a run of failures that
    /// has outlasted it ([`retries`]). An open with a bound never fuses
    /// into a first write ([`first_write::take`]), whose statements don't
    /// bind it.
    pub retry_bound: Option<Duration>,
    /// The open supersedes a suspend that recorded its capture
    /// ([`supersede`]): a wake's restore that opens over that suspend, at a
    /// new epoch, instead of finding the lease free. It opens on its own
    /// ([`open_pending`]), never fused into a first write.
    pub supersede: bool,
}

/// How a [`deferred`] operation's open went.
#[derive(Debug)]
pub enum DeferredEnd {
    /// Nothing opened: the operation made no first write that opens
    /// ([`open_pending`], [`settle`]), or the sandbox was gone.
    Unopened,
    /// The first write opened the operation at `epoch`. `closed`: its final
    /// write closed it, or it left it open for the reconciler, so the gate
    /// has nothing left to close (as [`fenced_closing`] reports it).
    /// `opened_in`: the transaction the open ran in. It may have rolled
    /// back after the open (the operation failed in it), and then a later
    /// opener can hold `epoch`: the gate checks [`open_landed`] before it
    /// closes anything at `epoch`.
    Opened {
        epoch: Epoch,
        closed: bool,
        opened_in: Option<String>,
    },
    /// The open was refused (another operation open, a hold, a racing
    /// opener) or failed; the first write raised and nothing landed.
    Refused(Result<Acquired, LeaseError>),
    /// The operation's only write was its result ([`settle`]), which opened
    /// and closed it in one statement.
    Settled,
    /// That one result write was refused: an operation is open, a hold is
    /// set, or the row moved on.
    SettleRefused,
    /// The first write's open landed past the caller's deadline
    /// ([`PendingOpen::open_by`]) and was refused, so nothing opened.
    Late,
}

#[derive(Debug)]
enum DeferredState {
    Pending(PendingOpen),
    Opening,
    Opened {
        epoch: Epoch,
        opened_in: Option<String>,
        open: PendingOpen,
    },
    NotFound,
    Refused(Option<Result<Acquired, LeaseError>>),
    Settled,
    SettleRefused,
}

/// The open a [`deferred`] scope carries, shared by every task in it.
#[derive(Debug)]
struct Deferral {
    sandbox_id: SandboxId,
    state: std::sync::Mutex<DeferredState>,
    /// Set once the gate has returned: no gate is left to close an open,
    /// so work that outlives it (a detached wake) can't open again.
    ended: std::sync::atomic::AtomicBool,
    /// Set when the open landed past the caller's deadline
    /// ([`PendingOpen::open_by`]) and was refused for it.
    late: std::sync::atomic::AtomicBool,
    /// Set once the substrate admitted the restore a pending supersede
    /// opens ([`admit_supersede`]). Until then the supersede is refused
    /// busy, as one over an uncaptured suspend is.
    admitted: std::sync::atomic::AtomicBool,
}

impl Deferral {
    fn state(&self) -> std::sync::MutexGuard<'_, DeferredState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// The deferral in scope for `sandbox_id`, if any.
fn deferral(sandbox_id: SandboxId) -> Option<std::sync::Arc<Deferral>> {
    pplx_space_fencing_token::attachment()
        .and_then(|attached| attached.downcast::<Deferral>().ok())
        .filter(|deferral| deferral.sandbox_id == sandbox_id)
}

/// Runs `operation` with its open deferred to its first write: the gate
/// commits nothing of its own. The first transaction that opens
/// ([`open_pending`]) opens `open` inside itself and fences the operation
/// at the epoch from there on, for every task in the scope; a refusal
/// fails there as busy ([`is_busy`]), so that transaction lands nothing. An operation whose only
/// write is its result ([`settle`]) opens and closes in that one statement.
/// Writes before the first open run as writes outside any operation: they
/// land only while no operation is open and no hold is set.
pub async fn deferred<T>(
    sandbox_id: SandboxId,
    open: PendingOpen,
    operation: impl std::future::Future<Output = T>,
) -> (T, DeferredEnd) {
    let deferral = std::sync::Arc::new(Deferral {
        sandbox_id,
        state: std::sync::Mutex::new(DeferredState::Pending(open)),
        ended: std::sync::atomic::AtomicBool::new(false),
        late: std::sync::atomic::AtomicBool::new(false),
        admitted: std::sync::atomic::AtomicBool::new(false),
    });
    // Dropped before the end below (the request was cancelled), the scope
    // still refuses a pending open: detached work mustn't open without a
    // gate to close it.
    let _cancelled = RefusePendingOnDrop(&deferral);
    let (output, closed) =
        pplx_space_fencing_token::scope_releasing_attached(deferral.clone(), operation).await;
    let end = {
        let mut state = deferral.state();
        // Work the scope left running (a detached wake) may still reach a
        // first write after the gate is gone. It mustn't open without a gate
        // to close it: a pending open is refused, and so is a reopen after a
        // rolled-back open ([`open_with`]). What did open stays in place, so
        // its later writes still check the transaction that opened it
        // ([`fence_xact`], [`scope_open_status`]).
        deferral
            .ended
            .store(true, std::sync::atomic::Ordering::SeqCst);
        match &mut *state {
            DeferredState::Pending(_) => {
                *state = DeferredState::Refused(None);
                DeferredEnd::Unopened
            }
            DeferredState::Opened {
                epoch, opened_in, ..
            } => DeferredEnd::Opened {
                epoch: *epoch,
                closed,
                opened_in: opened_in.clone(),
            },
            DeferredState::Refused(_)
                if deferral.late.load(std::sync::atomic::Ordering::SeqCst) =>
            {
                DeferredEnd::Late
            }
            DeferredState::Refused(refusal) => {
                DeferredEnd::Refused(refusal.take().unwrap_or(Ok(Acquired::Contended)))
            }
            DeferredState::Settled => DeferredEnd::Settled,
            DeferredState::SettleRefused => DeferredEnd::SettleRefused,
            DeferredState::Opening | DeferredState::NotFound => DeferredEnd::Unopened,
        }
    };
    (output, end)
}

/// Refuses a [`deferred`] scope's pending open when dropped.
struct RefusePendingOnDrop<'a>(&'a Deferral);

impl Drop for RefusePendingOnDrop<'_> {
    fn drop(&mut self) {
        self.0
            .ended
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let mut state = self.0.state();
        if matches!(*state, DeferredState::Pending(_)) {
            *state = DeferredState::Refused(None);
        }
    }
}

/// How many times an open inside a transaction retries a racing opener's
/// win before it refuses: a later statement reads the winner, so the retry
/// becomes a `Busy` the gate can join.
const OPEN_CONTENDED_RETRIES: u32 = 3;

/// **Operation step.** Opens the operation a [`deferred`] scope carries for
/// `sandbox_id`, inside the caller's transaction: its first write, which
/// lands with the open in one commit. It locks only the sandbox row, like a
/// standalone acquire. Once it opens,
/// the scope is fenced at the epoch ([`fence_epoch`]) and the rest of the
/// transaction writes under it. A refusal fails with the lease's typed busy
/// result ([`is_busy`]) before any write of the operation runs, and the gate
/// answers for it; the error rolls back the transaction as it propagates,
/// so nothing the transaction wrote lands. Nothing to open (no deferred scope, or it already
/// opened) does nothing, and a gone sandbox opens nothing: the operation
/// reports its own not-found. Answers whether the open landed in `conn`'s
/// transaction, for a first write that folds the fence check into its own
/// statement when it didn't ([`open_pending_fenced`] without the check).
///
/// The open's own update takes the sandbox's row lock, so a first write that
/// doesn't already run under it needs no lock statement of its own: the
/// lease is the sandbox row, with no second row to lock in order.
pub async fn open_pending<C>(conn: &mut C, sandbox_id: SandboxId) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    open_with(conn, sandbox_id, None).await
}

/// [`open_pending`], then the fence check of a write with no row count to
/// refuse through ([`assert_fence`]), for a first write that needs both. An
/// open that lands here, in the caller's transaction, set the scope's epoch
/// under the row lock that transaction now holds, so the check only runs
/// when nothing opened here: an operation that opened in an earlier write,
/// or a scope that's fenced without opening.
pub async fn open_pending_fenced<C>(conn: &mut C, sandbox_id: SandboxId) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    if open_with(&mut *conn, sandbox_id, None).await? {
        return Ok(());
    }
    if fence_epoch(sandbox_id).is_some() {
        assert_fence(conn, sandbox_id).await?;
    }
    Ok(())
}

/// Records that transaction `xact`, which the [`deferred`] scope for
/// `sandbox_id` opened in, committed: its later writes and the gate's close
/// then don't check its status ([`open_landed`]). Only the open that `xact`
/// recorded is marked.
pub fn note_open_committed(sandbox_id: SandboxId, xact: &str) {
    let Some(deferral) = deferral(sandbox_id) else {
        return;
    };
    if let DeferredState::Opened { opened_in, .. } = &mut *deferral.state()
        && opened_in.as_deref() == Some(xact)
    {
        *opened_in = None;
    }
}

/// Whether the [`deferred`] scope for `sandbox_id` has opened.
pub fn scope_opened(sandbox_id: SandboxId) -> bool {
    deferral(sandbox_id)
        .is_some_and(|deferral| matches!(*deferral.state(), DeferredState::Opened { .. }))
}

/// [`open_pending`] for a first write that only lands from `lifecycles`
/// (lowercase), such as a claim. A row in another lifecycle opens nothing
/// and isn't waited on (the open's `prior` read locks nothing and finds no
/// row): the operation stays pending, its claim matches nothing, and a
/// later opening write tries again. That keeps the open from queueing
/// behind a row lock the claim itself would have skipped.
pub async fn open_pending_from<C>(
    conn: &mut C,
    sandbox_id: SandboxId,
    lifecycles: &[&str],
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    open_with(conn, sandbox_id, Some(lifecycles))
        .await
        .map(|_| ())
}

/// Opens the scope's pending operation in `conn`'s transaction, if one is
/// pending. Returns whether this call opened it there.
async fn open_with<C>(
    conn: &mut C,
    sandbox_id: SandboxId,
    lifecycles: Option<&[&str]>,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let Some(deferral) = deferral(sandbox_id) else {
        return Ok(false);
    };
    // Bound first: the guard mustn't outlive the statement. From here the
    // state is `Opening` until this open resolves; `restore` puts back what
    // it held if this future is dropped or fails before then.
    let prior = std::mem::replace(&mut *deferral.state(), DeferredState::Opening);
    let mut restore = RestoreOnDrop {
        deferral: &deferral,
        state: None,
    };
    let ended = deferral.ended.load(std::sync::atomic::Ordering::SeqCst);
    let open = match prior {
        // The gate is gone (a cancelled op's detached work): nothing is left
        // to close an open, so it's refused.
        DeferredState::Pending(_) if ended => {
            restore.state = Some(DeferredState::Refused(None));
            drop(restore);
            return refuse(sandbox_id);
        }
        DeferredState::Pending(open) => open,
        DeferredState::Opened {
            epoch,
            opened_in,
            open,
        } => {
            // A later opening write, or the first one retried: if the
            // transaction that opened rolled back, the open never landed and
            // a later opener can hold `epoch`, so it opens again here.
            let Some(xact) = opened_in.clone() else {
                restore.state = Some(DeferredState::Opened {
                    epoch,
                    opened_in,
                    open,
                });
                return Ok(false);
            };
            restore.state = Some(DeferredState::Opened {
                epoch,
                opened_in,
                open,
            });
            if !open_landed(&mut *conn, &xact).await? {
                if ended {
                    drop(restore);
                    return refuse(sandbox_id);
                }
                let Some(DeferredState::Opened { open, .. }) = restore.state.take() else {
                    unreachable!("the open being verified is held until it resolves");
                };
                open
            } else {
                return Ok(false);
            }
        }
        DeferredState::Refused(refusal) => {
            restore.state = Some(DeferredState::Refused(refusal));
            drop(restore);
            return refuse(sandbox_id);
        }
        other => {
            restore.state = Some(other);
            return Ok(false);
        }
    };
    // Dropped or failed from here, nothing opened: the open is pending again.
    restore.state = Some(DeferredState::Pending(open));
    let Some(DeferredState::Pending(open)) = restore.state.as_ref() else {
        unreachable!("the pending open is held until it resolves");
    };
    let mut tries = 0;
    let (acquired, opened_in) = loop {
        if open.supersede {
            let admitted = deferral.admitted.load(std::sync::atomic::Ordering::SeqCst);
            break supersede::open_superseding(&mut *conn, sandbox_id, open, admitted).await?;
        }
        let row = acquire_row(
            (&mut *conn).into_sqlx(),
            crate::lease_sql!(acquire_sql!()),
            Open {
                sandbox_id,
                kind: open.kind,
                owner: &open.owner,
                key: open.key.as_deref(),
                deadline: open.deadline,
                join: open.join.as_deref(),
                only_from: lifecycles,
                retry_bound: open.retry_bound,
            },
        )
        .await;
        let (acquired, opened_in) = match row {
            Ok(row) => {
                let opened_in = row.as_ref().and_then(|row| row.xact.clone());
                (acquired_from(sandbox_id, row), opened_in)
            }
            Err(error) => (Err(error), None),
        };
        match acquired {
            Ok(Acquired::Contended) if tries < OPEN_CONTENDED_RETRIES => tries += 1,
            // The transaction failed, not the open: the operation fails with
            // it, and nothing opened.
            Err(LeaseError::Db(error)) => return Err(error),
            acquired => break (acquired, opened_in),
        }
    };
    match acquired {
        Ok(Acquired::Opened { .. })
            if deferral.ended.load(std::sync::atomic::Ordering::SeqCst)
                || open
                    .open_by
                    .is_some_and(|by| std::time::Instant::now() >= by) =>
        {
            // The gate went away while this open waited (the request was
            // cancelled), or the caller's deadline passed: nothing would
            // close it, or the work it opens for is too late. The refusal
            // rolls back the transaction the open ran in as it propagates,
            // so the open doesn't land.
            if !deferral.ended.load(std::sync::atomic::Ordering::SeqCst) {
                deferral
                    .late
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
            restore.state = Some(DeferredState::Refused(None));
            drop(restore);
            refuse(sandbox_id)
        }
        Ok(Acquired::Opened { epoch, .. }) => {
            let token = u64::try_from(epoch.get())
                .ok()
                .map(|value| pplx_space_fencing_token::Token::new(sandbox_id.as_uuid(), value));
            if let Some(token) = token {
                pplx_space_fencing_token::set(token);
            }
            let Some(DeferredState::Pending(open)) = restore.state.take() else {
                unreachable!("the pending open is held until it resolves");
            };
            restore.state = Some(DeferredState::Opened {
                epoch,
                opened_in,
                open,
            });
            Ok(true)
        }
        Ok(Acquired::NotFound) if lifecycles.is_some() => {
            // Not in a lifecycle the write lands from, or gone. The write
            // runs next, and the row can move into one of those lifecycles
            // before it does, so the scope is fenced at an epoch no lease
            // holds: the write matches nothing rather than landing outside
            // an operation. A later opening write opens and lifts it.
            fence_unheld(sandbox_id);
            Ok(false)
        }
        Ok(Acquired::NotFound) => {
            restore.state = Some(DeferredState::NotFound);
            Ok(false)
        }
        refusal => {
            restore.state = Some(DeferredState::Refused(Some(refusal)));
            drop(restore);
            refuse(sandbox_id)
        }
    }
}

/// Fences the scope at an epoch no lease holds, after a claim's open
/// missed: the claim then matches nothing.
fn fence_unheld(sandbox_id: SandboxId) {
    pplx_space_fencing_token::set(pplx_space_fencing_token::Token::new(
        sandbox_id.as_uuid(),
        pplx_space_fencing_token::UNHELD,
    ));
}

/// Puts `state` back into a deferral when dropped: the state an open in
/// flight resolves to, or held while it's in flight so that a cancelled or
/// failed open leaves the deferral as it found it.
struct RestoreOnDrop<'a> {
    deferral: &'a Deferral,
    state: Option<DeferredState>,
}

impl Drop for RestoreOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(state) = self.state.take() {
            *self.deferral.state() = state;
        }
    }
}

/// Whether the open in transaction `xact` ([`DeferredEnd::Opened`]) holds
/// its epoch: `xact` committed (or is too old to tell), or it's the
/// transaction `executor` is running. A transaction still in progress
/// elsewhere doesn't count, since a dropped one's rollback can still be on
/// its way and free the epoch for another opener.
pub async fn open_landed(executor: impl Executor<'_>, xact: &str) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar::<_, bool>(sql!(
        "SELECT COALESCE($1::xid8 = pg_current_xact_id_if_assigned(), FALSE)
             OR COALESCE(pg_xact_status($1::xid8), 'committed') = 'committed'"
    ))
    .bind(xact)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Whether the open of the [`deferred`] scope this task runs in, if it
/// opened, committed ([`open_landed`]). Work that outlives its request (a
/// cancelled wake's redrive) checks it before it writes at the scope's
/// epoch: a cancelled open rolled back, and another operation can hold
/// that epoch now. Outside a scope, or with nothing opened, it's `true`.
pub async fn scope_open_landed(db: &Db, sandbox_id: SandboxId) -> Result<bool, DbError> {
    let Some(deferral) = deferral(sandbox_id) else {
        return Ok(true);
    };
    let xact = match &*deferral.state() {
        DeferredState::Opened {
            opened_in: Some(xact),
            ..
        } => xact.clone(),
        DeferredState::Refused(_) => return Ok(false),
        _ => return Ok(true),
    };
    open_landed(db, &xact).await
}

/// Opens again, in a transaction of its own, a [`deferred`] scope whose open
/// rolled back with the transaction it ran in (one that failed, or gave up
/// its work), and answers whether it did. A result write the lease refused
/// was fenced at that open's epoch, which never landed; the caller writes it
/// again at the epoch this open lands. `false` when the open landed,
/// nothing opened, or anything moved the lease since (another operation, or
/// a write outside one, landed at or past the freed epoch): the result is
/// then older than what the row holds, and the refusal stands. Only a
/// refused write pays for this.
pub async fn reopen_after_rollback(db: &Db, sandbox_id: SandboxId) -> Result<bool, DbError> {
    let Some(deferral) = deferral(sandbox_id) else {
        return Ok(false);
    };
    let Some(freed) = fence_epoch(sandbox_id) else {
        return Ok(false);
    };
    if !matches!(*deferral.state(), DeferredState::Opened { .. })
        || scope_open_landed(db, sandbox_id).await?
    {
        return Ok(false);
    }
    let mut tx = db.begin().await?;
    // Locked through the open, so nothing lands between the check and it.
    let epoch: Option<i64> = sqlx::query_scalar(sql!(
        "SELECT lifecycle_epoch FROM sandboxes WHERE id = $1 FOR NO KEY UPDATE"
    ))
    .bind(sandbox_id)
    .fetch_optional((&mut tx).into_sqlx())
    .await?;
    if epoch.is_none_or(|epoch| epoch >= freed) {
        tx.rollback().await?;
        return Ok(false);
    }
    open_pending(&mut tx, sandbox_id).await?;
    tx.commit().await?;
    Ok(true)
}

/// Where the open of the [`deferred`] scope this task runs in stands
/// ([`scope_open_status`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScopeOpen {
    /// It committed, or nothing opened, or there's no scope.
    Landed,
    /// It rolled back, or the scope's open was refused.
    NotLanded,
    /// Its transaction is still in progress on another connection (a
    /// detached wake's claim): it can still go either way.
    InProgress,
}

/// [`scope_open_landed`], telling an open whose transaction is still in
/// progress elsewhere apart from one that rolled back, for work that can
/// wait for the outcome (a cancelled wake's redrive).
pub async fn scope_open_status(db: &Db, sandbox_id: SandboxId) -> Result<ScopeOpen, DbError> {
    let Some(deferral) = deferral(sandbox_id) else {
        return Ok(ScopeOpen::Landed);
    };
    let xact = match &*deferral.state() {
        DeferredState::Opened {
            opened_in: Some(xact),
            ..
        } => xact.clone(),
        DeferredState::Refused(_) => return Ok(ScopeOpen::NotLanded),
        // An open is resolving on another task: it can still go either way.
        DeferredState::Opening => return Ok(ScopeOpen::InProgress),
        _ => return Ok(ScopeOpen::Landed),
    };
    let status: Option<String> = sqlx::query_scalar(sql!("SELECT pg_xact_status($1::xid8)"))
        .bind(&xact)
        .fetch_one(db.into_sqlx())
        .await?;
    Ok(match status.as_deref() {
        Some("in progress") => ScopeOpen::InProgress,
        Some("aborted") => ScopeOpen::NotLanded,
        _ => ScopeOpen::Landed,
    })
}

/// The lease's refusal of an open for `sandbox_id` (another operation is
/// open, a hold is set, a racing opener won, or the gate is gone): the
/// typed busy result [`is_fence_refusal`] and [`is_busy`] read. It's decided
/// here, before the first write runs, so no statement runs for it and the
/// server logs no error: nothing of the operation landed, and the error
/// rolls back the transaction it was refused in as it propagates.
fn refuse<T>(sandbox_id: SandboxId) -> Result<T, DbError> {
    Err(DbError::client_raised(
        FENCE_REFUSED_SQLSTATE,
        format!("sandbox {sandbox_id} is busy: the lifecycle lease refuses this operation's open"),
    ))
}

/// Raises the lease's refusal (`LF001`) for `sandbox_id` while its row is
/// there, and does nothing for a gone row: for a write whose only test
/// besides the id is the lease's ([`fence_row!`](crate::fence_row)), under
/// the caller's row lock, when it matched no row. One statement, only on
/// that path.
pub async fn refuse_if_present(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "SELECT sandbox_lifecycle_fence_assert(id, $2) FROM sandboxes WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(i64::MAX)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// [`open_pending`] committed on its own: for an operation that must hold
/// the lease before work it can't write first, such as a node call it
/// can't take back. Nothing pending commits nothing. The open is one
/// autocommitted statement ([`first_write::open_alone`]), committed
/// synchronously like any other; an open the fused statement doesn't take
/// (one under the retry bound, a supersede, a refused scope) runs in a
/// transaction of its own.
pub async fn open_pending_now(db: &Db, sandbox_id: SandboxId) -> Result<(), DbError> {
    open_now(db, sandbox_id, None).await
}

async fn open_now(
    db: &Db,
    sandbox_id: SandboxId,
    lifecycles: Option<&[&str]>,
) -> Result<(), DbError> {
    if !open_must_run(sandbox_id) || first_write::open_alone(db, sandbox_id, lifecycles).await? {
        return Ok(());
    }
    let mut tx = db.begin().await?;
    open_with(&mut tx, sandbox_id, lifecycles).await?;
    tx.commit().await
}

/// [`open_pending_now`] for an operation that may only open from
/// `lifecycles` ([`open_pending_from`]): a row in another lifecycle, or a
/// gone one, opens nothing and leaves the open pending
/// ([`open_must_run`]), so the caller can refuse before its node call.
pub async fn open_pending_now_from(
    db: &Db,
    sandbox_id: SandboxId,
    lifecycles: &[&str],
) -> Result<(), DbError> {
    open_now(db, sandbox_id, Some(lifecycles)).await
}

/// [`open_pending_now_from`] in `tx`, which the caller began and commits,
/// for a caller with a budget: the open waits at most `lock_wait` for each
/// row lock it takes, or less where a shorter `lock_timeout` is already in
/// force (two more statements, to read and lower it). One that waits longer
/// fails with `55P03` and rolls back in the database. `lock_timeout` bounds
/// each lock wait, not the open, which locks more than one row and can try
/// again on contention, so a caller bounds the whole open by cutting this
/// future off at its deadline. That's safe because nothing commits here:
/// dropped, the open is pending again and `tx` rolls back when dropped. The
/// caller commits outside its cutoff, so no open is left with its commit in
/// doubt.
pub async fn open_pending_in(
    tx: &mut pplx_space_postgres_pool::Tx<'_>,
    sandbox_id: SandboxId,
    lock_wait: Duration,
    lifecycles: &[&str],
) -> Result<(), DbError> {
    if !open_must_run(sandbox_id) {
        return Ok(());
    }
    // Under a millisecond isn't a bound Postgres takes. The bound lasts
    // until the commit, so there's nothing to restore.
    let _ = tx
        .lower_local_lock_timeout(lock_wait.max(Duration::from_millis(1)))
        .await?;
    open_pending_from(tx, sandbox_id, lifecycles).await
}

/// Whether a write to `sandbox_id` must run [`open_pending`] first: the
/// [`deferred`] scope's open is still pending, or it was refused (a refused
/// or cancelled operation), which that open raises again rather than let
/// the write land unfenced.
pub fn open_must_run(sandbox_id: SandboxId) -> bool {
    deferral(sandbox_id).is_some_and(|deferral| {
        matches!(
            *deferral.state(),
            DeferredState::Pending(_) | DeferredState::Refused(_)
        )
    })
}

/// Whether a [`deferred`] scope for `sandbox_id` still has a supersede
/// pending ([`PendingOpen::supersede`]): the wake that carries it hasn't
/// opened its restore over the captured suspend yet.
pub fn supersede_is_pending(sandbox_id: SandboxId) -> bool {
    deferral(sandbox_id).is_some_and(
        |deferral| matches!(&*deferral.state(), DeferredState::Pending(open) if open.supersede),
    )
}

/// Records that the substrate admitted the restore the [`deferred`] scope
/// for `sandbox_id`'s pending supersede opens ([`PendingOpen::supersede`]):
/// its live slot reserved and its charge paid. A supersede opens only once
/// admitted, so a wake the cap or the limiter refuses never opens over the
/// suspend, and a refusal after the open can't quarantine for an ordinary
/// admission answer. Nothing else in scope does nothing.
pub fn admit_supersede(sandbox_id: SandboxId) {
    if supersede_is_pending(sandbox_id)
        && let Some(deferral) = deferral(sandbox_id)
    {
        deferral
            .admitted
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Whether a [`deferred`] scope for `sandbox_id` still has its open
/// pending: its first write is still to come.
pub fn open_is_pending(sandbox_id: SandboxId) -> bool {
    deferral(sandbox_id)
        .is_some_and(|deferral| matches!(*deferral.state(), DeferredState::Pending(_)))
}

/// The generation an activation of `sandbox_id` runs at: generations and
/// epochs are one clock. Inside a lifecycle operation it's the operation's
/// epoch ([`fence_epoch`]), and nothing is written; the caller checks the
/// fence. Under a Direct restore claimed outside an operation
/// ([`claim_restore_lease`](crate::direct::claim_restore_lease)), it's
/// `restore_epoch`, the epoch the claim bumped to, while the row is still
/// at it with no operation open and no hold set; nothing is written. Outside
/// both (an implicit wake) the activation is an operation of one write, fused
/// into this statement: it bumps the epoch past the row's own and its
/// execution's generation, like any write outside an operation
/// ([`idle_write`]), and returns the new epoch. That lands only while no
/// operation is open and no hold is set. `None` means another writer owns
/// the row. Run it on the caller's open transaction, after locking the row.
pub async fn activation_generation<C>(
    conn: &mut C,
    sandbox_id: SandboxId,
    restore_epoch: Option<i64>,
) -> Result<Option<i64>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    if let Some(epoch) = fence_epoch(sandbox_id) {
        return Ok(Some(epoch));
    }
    if let Some(epoch) = restore_epoch {
        return Ok(sqlx::query_scalar::<_, i64>(crate::lease_sql!(
            "SELECT s.lifecycle_epoch FROM sandboxes s WHERE s.id = $1 AND ",
            crate::epoch_owns!("s", "$2"),
            " AND ",
            crate::idle_fence!("s")
        ))
        .bind(sandbox_id)
        .bind(epoch)
        .fetch_optional(conn.into_sqlx())
        .await?);
    }
    Ok(sqlx::query_scalar::<_, i64>(crate::lease_sql!(
        "UPDATE sandboxes s SET ",
        crate::idle_bump!("s"),
        " WHERE s.id = $1 AND ",
        crate::idle_fence!("s"),
        " RETURNING s.lifecycle_epoch"
    ))
    .bind(sandbox_id)
    .fetch_optional(conn.into_sqlx())
    .await?)
}

/// Takes a pending open for the operation's one result write ([`settle`]),
/// which then opens and closes it.
fn take_pending_for_settle(
    sandbox_id: SandboxId,
) -> Option<(std::sync::Arc<Deferral>, PendingOpen)> {
    let deferral = deferral(sandbox_id)?;
    let taken = {
        let mut state = deferral.state();
        match std::mem::replace(&mut *state, DeferredState::Opening) {
            DeferredState::Pending(_)
                if deferral.ended.load(std::sync::atomic::Ordering::SeqCst) =>
            {
                *state = DeferredState::Refused(None);
                None
            }
            // A supersede opens on its own ([`open_pending`]), before any
            // result: a result write that comes first lands only while
            // nothing is open, so the open suspend refuses it.
            DeferredState::Pending(open) if !open.supersede => Some(open),
            other => {
                *state = other;
                None
            }
        }
    };
    taken.map(|open| (deferral, open))
}

/// Leaves the operation in scope open for the reconciler: the gate running
/// it in [`fenced_closing`] then closes nothing. For an operation whose node
/// work succeeded but whose result write failed, which neither outcome
/// describes; the reconciler takes it over at its deadline and repairs it
/// from the facts.
pub fn leave_open_for_reconciler() {
    pplx_space_fencing_token::mark_released();
}

/// Whether the operation in the current [`inserting`] or [`fenced_closing`]
/// scope no longer needs its gate: its closing write landed, or it was left
/// open for the reconciler ([`leave_open_for_reconciler`]). `false` outside
/// one.
pub fn scope_released() -> bool {
    pplx_space_fencing_token::released()
}

/// Records that a final write closed the operation's lease, when `closed`
/// and the task runs in [`fenced_closing`].
pub(crate) fn note_closed(sandbox_id: SandboxId, closed: bool) {
    if closed && fence_epoch(sandbox_id).is_some() {
        pplx_space_fencing_token::mark_released();
    }
}

/// The result an operation writes when its node work succeeds ([`settle`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Settle {
    /// `started`, after a resume.
    Started,
    /// `started` and `on_node` after a start, dropping a `disk` artifact pin
    /// and keeping a `full` one. A disk pin names the bytes of a stopped
    /// rootfs, and a started guest can write past them, so once the start
    /// lands the pin describes nothing current (the node drops its own when a
    /// cold start completes). A `full` pin stays: a start can also restore a
    /// suspended sandbox, and the node keeps that pin across a restore.
    StartedOnNode,
    /// `paused`, after a pause.
    Paused,
    /// `stopped`, after a stop or a kill.
    Stopped,
    /// `suspended`, after a suspend on a substrate whose suspend doesn't
    /// commit the lifecycle itself (Direct).
    Suspended,
}

impl Settle {
    /// The lifecycles this result refuses to overwrite when it's its
    /// operation's only write ([`deferred`]): what another operation that
    /// finished during this one's node call leaves, by the same rule main's
    /// stamps keep (a pause, a resume or a suspend doesn't land on a
    /// `stopped`, `restoring` or `suspended` row, a stop not on `suspended`).
    /// The control plane's stop, kill, pause and resume open before their
    /// node call, so there only a Direct suspend's result is its only write;
    /// they keep the rule by opening only from [`opens_from`].
    pub const fn one_write_refuses(self) -> &'static [&'static str] {
        match self {
            Self::Started | Self::Paused => &["restoring", "suspended", "stopped"],
            Self::Suspended => &["restoring", "stopped"],
            Self::Stopped => &["suspended"],
            Self::StartedOnNode => &[],
        }
    }

    /// The lifecycle this result writes.
    pub const fn lifecycle(self) -> SandboxLifecycle {
        match self {
            Self::Started | Self::StartedOnNode => SandboxLifecycle::Started,
            Self::Paused => SandboxLifecycle::Paused,
            Self::Stopped => SandboxLifecycle::Stopped,
            Self::Suspended => SandboxLifecycle::Suspended,
        }
    }
}

/// The lifecycles a guarded open of `kind` before its node call
/// ([`open_pending_now_from`]) lands on: the admission gate's
/// ([`admission::guarded_open_from`]), from `kind`'s graph. Each is one its
/// result write lands on too (`settle_filter!`'s list), so an open never
/// lands where its result can't.
pub fn opens_from(kind: OperationKind) -> Vec<&'static str> {
    admission::guarded_open_from(kind)
        .into_iter()
        .map(SandboxLifecycle::as_str)
        .collect()
}

/// The `SET` of [`settle`]'s write: `$2` the lifecycle, `$3` whether it's a
/// start's result ([`Settle::StartedOnNode`]).
macro_rules! settle_set {
    () => {
        "lifecycle = $2,
                placement = CASE WHEN $3 THEN 'on_node' ELSE placement END,
                current_local_artifact_id = CASE
                    WHEN $3 AND current_local_artifact_kind = 'disk' THEN NULL
                    ELSE current_local_artifact_id
                END,
                current_local_artifact_kind = CASE
                    WHEN $3 AND current_local_artifact_kind = 'disk' THEN NULL
                    ELSE current_local_artifact_kind
                END,
                current_local_artifact_origin = CASE
                    WHEN $3 AND current_local_artifact_kind = 'disk' THEN NULL
                    ELSE current_local_artifact_origin
                END"
    };
}

/// The lifecycles [`settle_filter!`] lets a result write land on, the
/// same list. Not `created`, `deleting`, `quarantined` or `failed`.
#[cfg(test)]
pub(crate) const SETTLES_FROM: &[&str] = &[
    "creating",
    "starting",
    "started",
    "restoring",
    "pausing",
    "paused",
    "resuming",
    "suspending",
    "suspended",
    "stopping",
    "stopped",
    "checkpointing",
];

/// The filter of [`settle`]'s write: `$1` the sandbox.
macro_rules! settle_filter {
    () => {
        "id = $1
            AND LOWER(TRIM(lifecycle)) IN (
                'creating', 'starting', 'started', 'restoring',
                'pausing', 'paused', 'resuming', 'suspending', 'suspended',
                'stopping', 'stopped', 'checkpointing'
            )
            AND (
                SELECT 1
                  FROM sandbox_runtime_upgrade_dispatches d
                 WHERE d.sandbox_id = sandboxes.id
                   AND d.settled_at IS NULL
            ) IS NULL"
    };
}

/// [`settle`] outside an operation: a write that lands only while the lease
/// is idle, and bumps its epoch ([`idle_write`]).
static SETTLE_IDLE_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    idle_write(
        &sql!(concat!(
            "UPDATE sandboxes SET ",
            settle_set!(),
            "\n WHERE ",
            settle_filter!(),
            "\n RETURNING id"
        )),
        "sandboxes",
    )
});

/// [`settle`] as a whole operation ([`deferred`]): the idle write, which
/// also records the operation it opened and closed as completed. Nothing
/// was open while its node call ran, so another operation may have
/// finished in between; `$4` lists the lifecycles such an operation leaves
/// that this result mustn't overwrite ([`Settle::one_write_refuses`]). One
/// statement on the one row: the open, the result and the close are one row
/// version.
static SETTLE_ONE_WRITE_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    write_when_idle(
        &sql!(concat!(
            "UPDATE sandboxes SET ",
            settle_set!(),
            "\n WHERE ",
            settle_filter!(),
            "\n AND LOWER(TRIM(lifecycle)) <> ALL($4::TEXT[])",
            "\n RETURNING id"
        )),
        "sandboxes",
        "sandboxes.op_kind IS NULL",
        // It opens with no key, so the outcome it records isn't the last
        // keyed open's ([`closed_join`]).
        ", last_outcome = 'completed', last_outcome_at = now(), op_key_epoch = NULL",
    )
});

/// **Operation step.** Write `result` onto the row: the final write of the
/// operation in scope ([`fenced`]), which lands only while the lease is
/// still at its epoch and closes it in the same statement. No other check
/// is needed for who else may have moved the row: every other lifecycle
/// writer is refused while an operation is open. Outside an operation it's
/// a write that lands only while no operation is open and no hold is set.
/// Either way it never brings back a terminal row (failed, quarantined,
/// deleting, deleted or a retired stored value) and refuses one with an
/// unsettled runtime-upgrade dispatch (that dispatch owns the row). Returns whether
/// the row was written; `false` means another writer won or the row is gone.
pub async fn settle(
    executor: impl Executor<'_>,
    id: SandboxId,
    result: Settle,
) -> Result<bool, DbError> {
    let start = result == Settle::StartedOnNode;
    let written = match fence_epoch(id) {
        Some(epoch) => {
            sqlx::query_scalar::<_, i64>(crate::lease_sql!(crate::closing_write!(
                "sandboxes",
                "$4",
                "$5",
                settle_set!(),
                settle_filter!()
            )))
            .bind(id)
            .bind(result.lifecycle().as_str())
            .bind(start)
            .bind(epoch)
            .bind(fence_xact(id))
            .fetch_one(executor.into_sqlx())
            .await?
                > 0
        }
        None => {
            // A deferred operation whose result is its first write opens and
            // closes in this one statement: it lands only while no operation
            // is open and no hold is set, like any write outside one, bumps
            // the epoch, and records the operation as completed.
            let pending = take_pending_for_settle(id);
            let statement = if pending.is_some() {
                SETTLE_ONE_WRITE_SQL.as_str()
            } else {
                SETTLE_IDLE_SQL.as_str()
            };
            let query = sqlx::query_scalar::<_, SandboxId>(sqlx::AssertSqlSafe(statement))
                .bind(id)
                .bind(result.lifecycle().as_str())
                .bind(start);
            let query = if pending.is_some() {
                query.bind(result.one_write_refuses())
            } else {
                query
            };
            let written = query.fetch_optional(executor.into_sqlx()).await;
            if let Some((deferral, open)) = pending {
                *deferral.state() = match &written {
                    Ok(Some(_)) => DeferredState::Settled,
                    Ok(None) => DeferredState::SettleRefused,
                    // Nothing landed, so the open is still to come: a retry
                    // of the write opens it.
                    Err(_) => DeferredState::Pending(open),
                };
            }
            written?.is_some()
        }
    };
    note_closed(id, written);
    Ok(written)
}

/// The `SET` of [`settle_pooled_wake`]'s write: `$1` the
/// sandbox, `$2` the node it woke on. The same terminal and runtime-upgrade
/// guard as [`settle`].
macro_rules! pooled_wake_set {
    () => {
        "lifecycle = 'started',
                placement = 'on_node',
                active_node_id = $2,
                placement_changed_at = NOW()"
    };
}

/// The filter of [`settle_pooled_wake`]'s write, with [`pooled_wake_set!`].
macro_rules! pooled_wake_filter {
    () => {
        "id = $1
            AND LOWER(TRIM(lifecycle)) IN (
                'creating', 'starting', 'started', 'restoring',
                'pausing', 'paused', 'resuming', 'suspending', 'suspended',
                'stopping', 'stopped', 'checkpointing'
            )
            AND (
                SELECT 1
                  FROM sandbox_runtime_upgrade_dispatches d
                 WHERE d.sandbox_id = sandboxes.id
                   AND d.settled_at IS NULL
            ) IS NULL"
    };
}

/// [`settle_pooled_wake`]'s whole `UPDATE`, for its idle write.
macro_rules! pooled_wake_update {
    () => {
        concat!(
            "UPDATE sandboxes\n            SET ",
            pooled_wake_set!(),
            "\n          WHERE ",
            pooled_wake_filter!()
        )
    };
}

/// [`settle_pooled_wake`] outside an operation ([`idle_write`]).
static POOLED_WAKE_IDLE_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    idle_write(
        &sql!(concat!(pooled_wake_update!(), "\n RETURNING id")),
        "sandboxes",
    )
});

/// **Operation step.** Write a pooled create's completed wake, `started`
/// and `on_node` on `active_node_id`: [`settle`] for the `create` the
/// warm claim opens in its commit. Inside that operation ([`fenced`])
/// it's the closing write; outside one it's an idle write. Returns whether
/// the row was written; `false` means the row is gone, another writer took
/// the lease, or the row is terminal, and the caller surfaces that rather
/// than report the sandbox started.
pub async fn settle_pooled_wake(
    executor: impl Executor<'_>,
    id: SandboxId,
    active_node_id: Option<pplx_space_accounts::NodeId>,
) -> Result<bool, DbError> {
    let written = match fence_epoch(id) {
        Some(epoch) => {
            sqlx::query_scalar::<_, i64>(crate::lease_sql!(crate::closing_write!(
                "sandboxes",
                "$3",
                "$4",
                pooled_wake_set!(),
                pooled_wake_filter!()
            )))
            .bind(id)
            .bind(active_node_id)
            .bind(epoch)
            .bind(fence_xact(id))
            .fetch_one(executor.into_sqlx())
            .await?
                > 0
        }
        None => {
            sqlx::query_scalar::<_, SandboxId>(sqlx::AssertSqlSafe(POOLED_WAKE_IDLE_SQL.as_str()))
                .bind(id)
                .bind(active_node_id)
                .fetch_optional(executor.into_sqlx())
                .await?
                .is_some()
        }
    };
    note_closed(id, written);
    Ok(written)
}

/// The deadline of the `create` a warm claim opens ([`open_pooled_create`]):
/// its prepare's in-place retries and the wake. Past it the reconciler takes
/// the create over and discards it (the row deleted, the pod torn down)
/// unless the wake already settled `started`.
pub const POOLED_CREATE_DEADLINE: Duration = Duration::from_secs(300);

/// Opens a warm claim's `create` (from Warm, see
/// [`pplx_space_golden_lifecycle::graph::GoldenState::Warm`]) on the
/// `paused` row its claim just inserted, in the claim's own transaction,
/// after the claim's executions are written (so the epoch clears their
/// generations). The row holds the adopted runtime's `paused`, which the
/// create records as its origin; the claim's open is the same statement
/// [`acquire`] runs for any operation, so the claim's statements don't
/// change. The create runs its prepare, rollback and wake under the
/// returned epoch ([`fenced`]), and [`settle_pooled_wake`] closes it.
/// `owner` names the claim. Anything but [`Acquired::Opened`] means another writer reached a
/// row this transaction inserted, which is a bug; it comes back as
/// [`LeaseError::Unreadable`] naming what the lease held.
pub async fn open_pooled_create(
    executor: impl Executor<'_>,
    id: SandboxId,
    owner: &str,
) -> Result<Epoch, LeaseError> {
    match acquire(
        executor,
        id,
        OperationKind::Create,
        owner,
        None,
        POOLED_CREATE_DEADLINE,
    )
    .await?
    {
        Acquired::Opened { epoch, .. } => Ok(epoch),
        other => Err(LeaseError::Unreadable {
            sandbox_id: id,
            column: "op_kind",
            value: format!("{other:?}"),
        }),
    }
}

/// The SQLSTATE `sandbox_lifecycle_fence_assert` raises for a refused write.
pub const FENCE_REFUSED_SQLSTATE: &str = "LF001";

/// Whether `error` is the lease refusing a write: [`assert_fence`] or a
/// fenced statement raising it, or an open refused before its first write
/// ran ([`is_busy`]).
pub fn is_fence_refusal(error: &DbError) -> bool {
    error.sqlstate() == Some(FENCE_REFUSED_SQLSTATE)
}

/// Whether `error` is an open the lease refused before its first write ran:
/// the sandbox is busy with another operation (or held, or its gate is
/// gone). Nothing of the operation landed, and no statement ran for it.
pub fn is_busy(error: &DbError) -> bool {
    is_fence_refusal(error) && error.is_client_raised()
}

/// Fails with [`FENCE_REFUSED_SQLSTATE`] unless this task's lifecycle write
/// to `sandbox_id` may land (see the module docs), for a write that has no
/// row count to refuse through. Run it on the write's open transaction,
/// before the write; the sandbox row stays locked `FOR NO KEY UPDATE` until
/// that transaction ends, so an acquire or a takeover can't commit in
/// between.
pub async fn assert_fence(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    sqlx::query(sql!("SELECT sandbox_lifecycle_fence_assert($1, $2)"))
        .bind(sandbox_id)
        .bind(fence_epoch(sandbox_id))
        .execute(executor.into_sqlx())
        .await?;
    Ok(())
}

/// The epoch a lifecycle write to `sandbox_id` binds: the one [`fenced`] set
/// for this sandbox, or `None` outside it, which lands only while no
/// operation is open. A value past `i64::MAX` can't be an epoch, so it binds
/// as one that matches no row and fails closed.
pub fn fence_epoch(sandbox_id: SandboxId) -> Option<i64> {
    pplx_space_fencing_token::current_for(sandbox_id.as_uuid())
        .map(|value| i64::try_from(value).unwrap_or(i64::MAX))
}

/// The transaction that opened the [`deferred`] scope's operation at its
/// [`fence_epoch`], if the scope opened one: a closing write checks it
/// landed ([`closing_write!`]). `None` outside a scope or before its open.
pub fn fence_xact(sandbox_id: SandboxId) -> Option<String> {
    let deferral = deferral(sandbox_id)?;
    match &*deferral.state() {
        DeferredState::Opened { opened_in, .. } => opened_in.clone(),
        _ => None,
    }
}

/// Sandbox `$id`'s row and its execution as one derived row, for a write
/// of the sandbox row that reads execution columns: `UPDATE sandboxes s_w
/// SET ... FROM locked_sandbox!("$1") s WHERE s_w.id = s.id AND ...`. It
/// locks the sandbox row (`FOR NO KEY UPDATE`) and then the execution row
/// (`FOR SHARE`), the order every execution writer takes, so the write's
/// filter reads the newest committed execution and nothing changes it
/// before the statement commits. A write of the execution row doesn't need
/// it: `UPDATE sandbox_execution sx_w SET ... FROM (SELECT p.id FROM
/// sandboxes p WHERE p.id = $1 FOR NO KEY UPDATE) s WHERE
/// sx_w.execution_sandbox_id = s.id AND ...` locks the sandbox row first
/// the same way, and the `UPDATE` itself then locks the execution row and
/// rechecks its filter on the newest version.
#[macro_export]
macro_rules! locked_sandbox {
    ($id:literal) => {
        concat!(
            "(SELECT p.*, x.* FROM sandboxes p JOIN sandbox_execution x ON x.execution_sandbox_id = p.id WHERE p.id = ",
            $id,
            " FOR NO KEY UPDATE OF p FOR SHARE OF x)"
        )
    };
}

/// A lifecycle statement assembled from literal parts, with the same
/// locator comment `sql!` adds: `lease_sql!("UPDATE sandboxes s ... WHERE ",
/// fence_row!("s", "$2"))`. It's a `&'static str`, so the statement is
/// one constant like every other.
#[macro_export]
macro_rules! lease_sql {
    ($($part:tt)+) => {
        concat!("/*", module_path!(), ":", line!(), "*/ ", $($part)+)
    };
}

/// The lease check of a lifecycle write of the sandbox row itself, as SQL
/// for its `WHERE` over the row it writes: `fence_row!("s", "$2")` holds
/// while row `s` is at epoch `$2` (the caller's [`fence_epoch`]), or, for
/// `$2` NULL, while no operation is open and no hold is set. Postgres
/// rechecks it on the newest row version after waiting for a concurrent
/// writer, so it needs no lock of its own. Also right for a statement that
/// locks the row `FOR UPDATE` or `FOR NO KEY UPDATE` and checks it there.
#[macro_export]
macro_rules! fence_row {
    ($row:literal, $epoch:literal) => {
        concat!(
            "CASE WHEN ",
            $epoch,
            "::BIGINT IS NULL THEN ",
            $row,
            ".op_kind IS NULL AND ",
            $row,
            ".hold_reason IS NULL ELSE ",
            $row,
            ".lifecycle_epoch = ",
            $epoch,
            " END"
        )
    };
}

/// The restore owner's check, as SQL for a `WHERE` over sandbox row `$row`:
/// `epoch_owns!("s", "$2")` holds while row `s` is still at epoch `$2`, the
/// epoch the owner's restore claim ran under. It replaces the restore lease
/// token: every opened operation, takeover and background write bumps the
/// epoch, so a claim another operation or writer moved past matches nothing.
/// For a statement over another table, [`epoch_owns_id!`](crate::epoch_owns_id).
/// On the row an `UPDATE`, a `DELETE` or a `FOR UPDATE` read writes or
/// locks, Postgres rechecks it on the newest version after waiting for a
/// takeover's write, so an owner's write and a takeover serialize on the row
/// without a lock of their own.
#[macro_export]
macro_rules! epoch_owns {
    ($row:literal, $epoch:literal) => {
        concat!("(", $row, ".lifecycle_epoch = ", $epoch, ")")
    };
}

/// [`epoch_owns!`](crate::epoch_owns) for a statement that doesn't read the
/// sandbox row: sandbox `$id` is still at epoch `$epoch`. A plain read of
/// the row; the caller's own row lock orders it.
#[macro_export]
macro_rules! epoch_owns_id {
    ($id:literal, $epoch:literal) => {
        concat!(
            "EXISTS (SELECT 1 FROM sandboxes ro WHERE ro.id = ",
            $id,
            " AND ro.lifecycle_epoch = ",
            $epoch,
            " FOR SHARE)"
        )
    };
}

/// While the operation sandbox row `$row` opened at epoch `$epoch` is still
/// open and inside its deadline, as SQL over the row, on the database wall
/// clock: a restore owner's liveness, where the retired restore lease's
/// expiry was.
#[macro_export]
macro_rules! restore_live {
    ($row:literal, $epoch:literal) => {
        concat!(
            "(",
            $row,
            ".lifecycle_epoch = ",
            $epoch,
            " AND ",
            $row,
            ".op_kind IS NOT NULL AND ",
            $row,
            ".op_deadline > clock_timestamp())"
        )
    };
}

/// While sandbox row `$row` has no operation open inside its deadline at an
/// epoch other than `$epoch` (a `::BIGINT` bind; `NULL` outside an
/// operation, when any live one is foreign), as SQL over the row: no other
/// operation still owns it.
#[macro_export]
macro_rules! no_foreign_live_op {
    ($row:literal, $epoch:literal) => {
        concat!(
            "NOT (",
            $row,
            ".op_kind IS NOT NULL AND ",
            $row,
            ".op_deadline > NOW() AND ",
            $row,
            ".lifecycle_epoch IS DISTINCT FROM ",
            $epoch,
            "::BIGINT)"
        )
    };
}

/// While sandbox row `$row` has no operation open inside its deadline, as
/// SQL over the row: an operation past its deadline is one whose owner is
/// presumed gone (the reconciler takes it over). What a reader that used to
/// ask whether a row's restore lease was live asks now.
#[macro_export]
macro_rules! no_live_op {
    ($row:literal) => {
        concat!(
            "NOT (",
            $row,
            ".op_kind IS NOT NULL AND ",
            $row,
            ".op_deadline > NOW())"
        )
    };
}

/// While sandbox row `$row` has no operation open, as SQL over the row: what
/// a reader that used to ask whether a row's restore lease had lapsed asks
/// now.
#[macro_export]
macro_rules! no_open_op {
    ($row:literal) => {
        concat!("(", $row, ".op_kind IS NULL)")
    };
}

/// While sandbox row `$row` has no operation open inside its deadline, as
/// SQL over the row, on the statement's clock: what a census read of the
/// retired restore lease's expiry asks now.
#[macro_export]
macro_rules! no_live_op_at_statement {
    ($row:literal) => {
        concat!(
            "NOT (",
            $row,
            ".op_kind IS NOT NULL AND ",
            $row,
            ".op_deadline > statement_timestamp())"
        )
    };
}

/// Seconds left on sandbox row `$row`'s open operation of kind `$kind` at an
/// epoch other than `$epoch` (NULL: any), floored at zero, as a SQL
/// expression over the row; `0` when none is open. What a restore gate reads
/// instead of the retired restore lease's expiry.
#[macro_export]
macro_rules! foreign_op_remaining {
    ($row:literal, $kind:literal, $epoch:literal) => {
        concat!(
            "(CASE WHEN ",
            $row,
            ".op_kind = ",
            $kind,
            " AND ",
            $row,
            ".lifecycle_epoch IS DISTINCT FROM ",
            $epoch,
            "::BIGINT THEN GREATEST(EXTRACT(EPOCH FROM (",
            $row,
            ".op_deadline - NOW())), 0.0)::float8 ELSE 0.0::float8 END)"
        )
    };
}

/// The check of a background lifecycle write ([`idle_write`]) for a
/// statement that can't be rewritten whole, such as one whose `sandboxes`
/// update is a `WITH` entry: `idle_fence!("s")` holds while row `s`, the
/// sandbox row the statement updates, has no open operation and no hold.
/// Pair it with [`idle_bump!`](crate::idle_bump) in the same update's `SET`.
#[macro_export]
macro_rules! idle_fence {
    ($row:literal) => {
        concat!(
            "(",
            $row,
            ".op_kind IS NULL AND ",
            $row,
            ".hold_reason IS NULL)"
        )
    };
}

/// The epoch bump of a background lifecycle write ([`idle_write`]), as a
/// `SET` item of the update of sandbox row `$row`: `idle_bump!("s")`.
#[macro_export]
macro_rules! idle_bump {
    ($row:literal) => {
        concat!("lifecycle_epoch = ", $crate::epoch_floor!($row))
    };
}

pub(crate) use epoch_floor::epoch_floor;

/// The `SET` items that close the open operation of sandbox row `$row` as
/// `completed`, for a final write that lands under its epoch. A row with no
/// operation open keeps its last outcome. Either way the landing ends any
/// run of failures ([`failing_run_end!`](crate::failing_run_end)). A write
/// with no fence (`$epoch` NULL, outside any operation) is a background
/// lifecycle write and bumps the epoch as one does
/// ([`epoch_floor!`](crate::epoch_floor)), so a writer fenced at the epoch
/// it moved past is refused. A fenced write keeps the epoch: the second
/// closer of a joined wake lands at the same one.
#[macro_export]
macro_rules! close_set {
    ($row:literal, $epoch:literal) => {
        concat!(
            "op_kind = NULL, op_owner = NULL, op_origin = NULL, op_opened_at = NULL, op_deadline = NULL, ",
            $crate::failing_run_end!(), ", ",
            "last_outcome = CASE WHEN ", $row, ".op_kind IS NULL THEN ", $row, ".last_outcome ELSE 'completed' END, ",
            "last_outcome_at = CASE WHEN ", $row, ".op_kind IS NULL THEN ", $row, ".last_outcome_at ELSE now() END, ",
            "lifecycle_epoch = CASE WHEN ", $epoch, "::BIGINT IS NULL THEN ", $crate::epoch_floor!($row),
            " ELSE ", $row, ".lifecycle_epoch END"
        )
    };
}

/// An operation's final write, which closes its lease in the same `UPDATE`:
/// `closing_write!("s", "$2", "$3", "lifecycle = ...", "s.id = $1 AND ...")` is
/// `UPDATE sandboxes s SET lifecycle = ..., <close> WHERE (s.id = $1 AND
/// ...) AND <fence>`: it lands only while row `s` is at epoch `$2` (the
/// caller's [`fence_epoch`]), or for `$2` NULL while no operation is open and
/// no hold is set, and closes the open operation as `completed`
/// ([`close_set!`](crate::close_set)) in the same row version, so two closers
/// of one epoch (a joined wake) serialize on the row and the second keeps the
/// first's outcome. A write with `$2` NULL bumps the epoch. `$xact` is the transaction that opened at `$epoch`
/// ([`fence_xact`]): the write also requires it to be this one or committed,
/// since an epoch whose open rolled back can be a later opener's, which this
/// write mustn't land on or close. The statement selects the number of rows
/// written; its caller reports a landed write with [`note_closed`].
#[macro_export]
macro_rules! closing_write {
    ($row:literal, $epoch:literal, $xact:literal, $set:expr, $filter:expr $(,)?) => {
        concat!(
            "WITH written AS (UPDATE sandboxes ",
            $row,
            " SET ",
            $set,
            ", ",
            $crate::close_set!($row, $epoch),
            " WHERE (",
            $filter,
            ") AND ",
            $crate::fence_row!($row, $epoch),
            " AND (",
            $xact,
            "::TEXT IS NULL OR COALESCE(",
            $xact,
            "::xid8 = pg_current_xact_id_if_assigned(), FALSE) OR COALESCE(pg_xact_status(",
            $xact,
            "::xid8), 'committed') = 'committed')",
            " RETURNING ",
            $row,
            ".id) SELECT count(*) FROM written"
        )
    };
}

mod epoch_floor;
pub mod first_write;
mod refusal;
pub mod retries;
pub mod supersede;
pub mod unfinished_create;
pub use refusal::{RefusalFacts, admission_facts, refusal_facts, seen_admission_facts};
pub use unfinished_create::adopt_legacy_created;

#[cfg(test)]
mod row_fence_tests;
#[cfg(test)]
mod tests;
