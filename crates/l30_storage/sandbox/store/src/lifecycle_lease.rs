//! `sandbox_lifecycle_leases`: one lease per sandbox, the only lifecycle
//! serialization (`docs/transmuter/c1-golden-lifecycle`).
//!
//! Every verb that changes the lease is one conditional statement:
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
//! - an owner's write (inside [`fenced`]) only while the lease is still at
//!   its epoch;
//! - any other write (a sweeper's, a node report's, a repair's, a drain's)
//!   only while no operation is open and no hold is set; a background one
//!   ([`idle_write`]) also bumps the epoch, so a late write of an operation
//!   that closed before it is stale.
//!
//! The check reads the lease row `FOR SHARE` (`FOR NO KEY UPDATE` for a
//! write that closes it), so an acquire or a takeover waits for a write that
//! passed it, and a write that comes after one matches nothing, which its
//! caller already reads as "another writer won". An operation's final write
//! closes the lease in the same statement
//! ([`closing_write!`](crate::closing_write)), so a successful operation
//! costs its acquire and nothing else.
//!
//! Deadlines are on the database clock (`now()`), the same clock the takeover
//! compares against, so actors on different hosts agree on expiry.

use std::time::Duration;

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
    /// opened from. `reused`: a retry of the operation that opened `epoch`,
    /// after its attempt failed, reopened at the same epoch. It's read from
    /// the statement's snapshot, so a concurrent opener can make it wrong;
    /// it's for logs, not decisions.
    Opened {
        epoch: Epoch,
        origin: SandboxLifecycle,
        reused: bool,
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
    /// No live sandbox has the ID.
    NotFound,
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

/// Opens `kind` on the sandbox: one conditional `UPDATE` of its lease that
/// bumps the epoch, only while no operation is open and no hold is set, and
/// records the stored lifecycle as the origin and `now() + deadline`. It only
/// opens from a lifecycle this release knows; any other is
/// [`LeaseError::Unreadable`], with nothing committed.
///
/// Every sandbox has its lease row from its insert on (a trigger), so there's
/// no insert path. The same statement reads the lease as it stood before the
/// update, which says why a refusal refused. A refusal matches no row, so it
/// waits on no lock and writes nothing.
///
/// `key` names the operation (a public operation's ID). A retry of the
/// operation that opened the current epoch, after its attempt closed
/// `failed`, reopens at that epoch instead of bumping it: it's the same
/// actor's claim, and a bump per attempt would churn the epoch for nothing.
/// The key is bound to the epoch it opened (`op_key_epoch`). Any other
/// opener, a `None` key, and every outcome but `failed` (a takeover's
/// included) bump it.
///
/// A bumped epoch also jumps past every execution generation the sandbox has
/// (the Kubernetes and the direct substrate's): generations and epochs are
/// one clock, and an execution's generation is the epoch that created it
/// ([`crate::k8s_executions::claim::mint_generation`]), except generation 1:
/// a sandbox's first execution is always 1, whichever epoch mints it. The
/// floor (`sandbox_lifecycle_generation_floor`) locks the lease row before it
/// reads the generations, so a mint still in flight under the current epoch
/// commits first and the jump clears it too.
///
/// The origin is read on the statement's snapshot. An idle write that held
/// the lease row and committed while this statement waited for it isn't in
/// that snapshot, so the origin can trail it. The operation itself re-reads
/// the row, and a repair that finds the row at neither the origin nor the
/// target quarantines, so a trailing origin can only make a repair more
/// cautious.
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
    // The open only counts `prior`'s lifecycle as its origin while the
    // epoch and last close it read still stand: the row lock may come after
    // another operation opened, moved the row and closed.
    let row: Option<AcquireRow> = sqlx::query_as(sql!(
        "WITH prior AS (
             SELECT l.epoch, l.op_kind, l.op_join, l.hold_reason, l.last_outcome_at, s.lifecycle
               FROM sandbox_lifecycle_leases l
               JOIN sandboxes s ON s.id = l.sandbox_id
              WHERE l.sandbox_id = $1
         ),
         opened AS (
             UPDATE sandbox_lifecycle_leases l
                SET (epoch, op_key_epoch) = (
                        SELECT bump.epoch, bump.epoch
                          FROM (SELECT CASE
                                           WHEN $6::TEXT IS NOT NULL
                                            AND l.op_key = $6
                                            AND l.op_key_epoch = l.epoch
                                            AND l.last_outcome = 'failed'
                                           THEN l.epoch
                                           ELSE GREATEST(
                                                    l.epoch + 1,
                                                    public.sandbox_lifecycle_generation_floor(l.sandbox_id)
                                                )
                                       END AS epoch) bump
                    ),
                    op_kind = $2,
                    op_owner = $3,
                    op_origin = prior.lifecycle,
                    op_opened_at = now(),
                    op_deadline = now() + make_interval(secs => $4),
                    op_key = $6,
                    op_join = $7
               FROM prior
              WHERE l.sandbox_id = $1
                AND l.op_kind IS NULL
                AND l.hold_reason IS NULL
                AND l.epoch = prior.epoch
                AND l.last_outcome_at IS NOT DISTINCT FROM prior.last_outcome_at
                AND prior.lifecycle = ANY($5)
             RETURNING l.epoch, l.epoch = prior.epoch AS reused
         )
         SELECT opened.epoch AS opened_epoch, opened.reused,
                prior.epoch AS prior_epoch, prior.op_kind AS prior_kind,
                prior.op_join AS prior_join, prior.hold_reason AS prior_hold, prior.lifecycle AS prior_lifecycle
           FROM prior
           LEFT JOIN opened ON true"
    ))
    .bind(sandbox_id)
    .bind(kind.as_str())
    .bind(owner)
    .bind(secs(deadline))
    .bind(known_lifecycles())
    .bind(key)
    .bind(join)
    .fetch_optional(executor.into_sqlx())
    .await?;
    let Some(row) = row else {
        return Ok(Acquired::NotFound);
    };
    if let (Some(epoch), Some(reused)) = (row.opened_epoch, row.reused) {
        let origin = row
            .prior_lifecycle
            .parse()
            .map_err(|_| unreadable(sandbox_id, "lifecycle", &row.prior_lifecycle))?;
        return Ok(Acquired::Opened {
            epoch: Epoch::new(epoch),
            origin,
            reused,
        });
    }
    if let Some(reason) = row.prior_hold {
        return Ok(Acquired::Held { reason });
    }
    if let Some(open) = row.prior_kind {
        let kind = open
            .parse()
            .map_err(|_| unreadable(sandbox_id, "op_kind", &open))?;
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
    // Free on this statement's snapshot, but a racing opener won the row,
    // or an operation opened and closed before the row lock.
    Ok(Acquired::Contended)
}

#[derive(Debug, FromRow)]
struct AcquireRow {
    opened_epoch: Option<i64>,
    reused: Option<bool>,
    prior_epoch: i64,
    prior_kind: Option<String>,
    prior_join: Option<String>,
    prior_hold: Option<String>,
    prior_lifecycle: String,
}

/// Closes the open operation with `outcome`, only under `epoch`. `false`:
/// the epoch is stale (or nothing is open), and nothing changed.
pub async fn close(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    epoch: Epoch,
    outcome: Outcome,
) -> Result<bool, LeaseError> {
    let closed = sqlx::query(sql!(
        "UPDATE sandbox_lifecycle_leases
            SET op_kind = NULL, op_owner = NULL, op_origin = NULL,
                op_opened_at = NULL, op_deadline = NULL,
                last_outcome = $3, last_outcome_at = now()
          WHERE sandbox_id = $1
            AND epoch = $2
            AND op_kind IS NOT NULL"
    ))
    .bind(sandbox_id)
    .bind(epoch.get())
    .bind(outcome.as_str())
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
        "UPDATE sandbox_lifecycle_leases
            SET op_kind = NULL, op_owner = NULL, op_origin = NULL,
                op_opened_at = NULL, op_deadline = NULL,
                last_outcome = 'quarantined', last_outcome_at = now(),
                hold_reason = $3
          WHERE sandbox_id = $1
            AND epoch = $2
            AND op_kind IS NOT NULL"
    ))
    .bind(sandbox_id)
    .bind(epoch.get())
    .bind(reason)
    .execute(executor.into_sqlx())
    .await?;
    Ok(held.rows_affected() == 1)
}

/// Clears an operator hold. `false`: there was none.
pub async fn clear_hold(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<bool, LeaseError> {
    let cleared = sqlx::query(sql!(
        "UPDATE sandbox_lifecycle_leases
            SET hold_reason = NULL
          WHERE sandbox_id = $1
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

/// While sandbox `$id`'s lease would let a memory drop seal it, as SQL: no
/// hold, and no operation open other than an expired seal, which a retry of
/// the drop replaces. On the database wall clock (`clock_timestamp()`).
#[macro_export]
macro_rules! seal_free {
    ($id:literal) => {
        concat!(
            "NOT EXISTS (SELECT 1 FROM sandbox_lifecycle_leases sf WHERE sf.sandbox_id = ",
            $id,
            " AND (sf.hold_reason IS NOT NULL OR (sf.op_kind IS NOT NULL AND NOT \
               (sf.op_owner LIKE 'memory-drop:%' AND sf.op_deadline <= clock_timestamp()))))"
        )
    };
}

/// While a memory drop holds sandbox `$id` sealed, as SQL: its lease has a
/// live seal open (a suspend from `suspended` opened by
/// [`seal_owner`]), on the database wall clock.
#[macro_export]
macro_rules! sealed_by_drop {
    ($id:literal) => {
        concat!(
            "EXISTS (SELECT 1 FROM sandbox_lifecycle_leases sd WHERE sd.sandbox_id = ",
            $id,
            " AND sd.op_kind = 'suspend' AND sd.op_owner LIKE 'memory-drop:%' \
               AND sd.op_deadline > clock_timestamp())"
        )
    };
}

/// The statement that opens a memory drop's seal: a suspend operation from
/// `suspended` on sandbox `$1`'s lease, owned by `$2` ([`seal_owner`]), with
/// its deadline `$3` milliseconds past `clock_timestamp()`, only while the
/// lease is free for a seal (as [`seal_free!`](crate::seal_free) says) and
/// `row_guard` (over `sandboxes s`) holds. The lease's own test is on the
/// `UPDATE`'s target row, not a subquery, so a seal that waited on an
/// acquire's update rechecks the row the acquire wrote and refuses the
/// operation it opened. It bumps the epoch, so a background write or an operation that
/// closed before it is stale, and it moves no lifecycle: the row stays
/// `suspended`. Returns the epoch it opened.
pub(crate) fn seal_open_statement(row_guard: &str) -> String {
    format!(
        "UPDATE sandbox_lifecycle_leases l
            SET epoch = GREATEST(l.epoch + 1, public.sandbox_lifecycle_generation_floor(l.sandbox_id)),
                op_kind = 'suspend', op_owner = $2, op_origin = 'suspended',
                op_opened_at = now(),
                op_deadline = clock_timestamp() + ($3::bigint * INTERVAL '1 millisecond'),
                op_key = NULL, op_key_epoch = NULL, op_join = NULL
          WHERE l.sandbox_id = $1
            AND l.hold_reason IS NULL
            AND (l.op_kind IS NULL
                 OR (l.op_owner LIKE 'memory-drop:%' AND l.op_deadline <= clock_timestamp()))
            AND EXISTS (SELECT 1 FROM sandboxes s WHERE s.id = l.sandbox_id AND {row_guard})
         RETURNING l.epoch"
    )
}

/// The statement that ends a memory drop's seal owned by `$owner` with
/// `update`, an `UPDATE sandboxes s ... WHERE ...` whose filter this
/// extends: the update lands only while the seal is still open under that
/// owner (an expired one nothing replaced included), and then closes it as
/// `completed`, in the same statement. Selects the number of rows written.
pub(crate) fn seal_closing_statement(update: &str, owner: &str) -> String {
    format!(
        "WITH written AS ({update}
            AND EXISTS (SELECT 1 FROM sandbox_lifecycle_leases sc
                         WHERE sc.sandbox_id = s.id AND sc.op_kind = 'suspend' AND sc.op_owner = {owner}
                         FOR NO KEY UPDATE)
          RETURNING s.id),
         lease_closed AS (UPDATE sandbox_lifecycle_leases l
            SET op_kind = NULL, op_owner = NULL, op_origin = NULL, op_opened_at = NULL,
                op_deadline = NULL, last_outcome = 'completed', last_outcome_at = now()
           FROM written WHERE l.sandbox_id = written.id AND l.op_owner = {owner})
         SELECT count(*) FROM written"
    )
}

/// Pushes a memory drop's seal deadline to `ttl` past `clock_timestamp()`,
/// while `owner` still holds it on a `suspended` row (an expired seal that
/// nothing replaced is still the drop's). `false`: the seal is gone (a
/// takeover or a newer seal replaced it) and the drop must not commit.
/// Locks the row `FOR UPDATE` before it reads the clock (the subquery runs
/// once, ahead of the lease scan), so a renewal that waited on the row lock
/// lasts `ttl` from when the wait ended.
pub async fn renew_seal(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    owner: &str,
    ttl: Duration,
) -> Result<bool, LeaseError> {
    let renewed = sqlx::query(sql!(
        "UPDATE sandbox_lifecycle_leases l
            SET op_deadline = clock_timestamp() + ($3::bigint * INTERVAL '1 millisecond')
          WHERE l.sandbox_id = (
                    SELECT s.id FROM sandboxes s
                     WHERE s.id = $1 AND s.lifecycle = 'suspended'
                       FOR UPDATE
                )
            AND l.op_kind = 'suspend'
            AND l.op_owner = $2"
    ))
    .bind(sandbox_id)
    .bind(owner)
    .bind(i64::try_from(ttl.as_millis()).unwrap_or(i64::MAX))
    .execute(executor.into_sqlx())
    .await?;
    Ok(renewed.rows_affected() == 1)
}

/// Lifts a memory drop's seal without writing the row, while `owner` still
/// holds it: the drop refused after sealing, or its copy failed. Closes the
/// operation as `failed`. `false`: the seal was already gone.
pub async fn release_seal(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    owner: &str,
) -> Result<bool, LeaseError> {
    let released = sqlx::query(sql!(
        "UPDATE sandbox_lifecycle_leases
            SET op_kind = NULL, op_owner = NULL, op_origin = NULL,
                op_opened_at = NULL, op_deadline = NULL,
                last_outcome = 'failed', last_outcome_at = now()
          WHERE sandbox_id = $1
            AND op_kind = 'suspend'
            AND op_owner = $2"
    ))
    .bind(sandbox_id)
    .bind(owner)
    .execute(executor.into_sqlx())
    .await?;
    Ok(released.rows_affected() == 1)
}

/// Extends the open operation's deadline to at least `now() + deadline`,
/// only under `epoch`: what a long step (a memory drop's copy, a Direct
/// restore's wait) renews while it runs. `false`: the epoch is stale or
/// nothing is open.
pub async fn renew(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    epoch: Epoch,
    deadline: Duration,
) -> Result<bool, LeaseError> {
    let renewed = sqlx::query(sql!(
        "UPDATE sandbox_lifecycle_leases
            SET op_deadline = GREATEST(op_deadline, now() + make_interval(secs => $3))
          WHERE sandbox_id = $1
            AND epoch = $2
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
/// epoch, a hold, or an operation past its deadline. Locks the lease row
/// either way.
pub async fn renew_live(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    epoch: i64,
    deadline_secs: i64,
) -> Result<bool, DbError> {
    let renewed = sqlx::query(sql!(
        "UPDATE sandbox_lifecycle_leases
            SET op_deadline = CASE
                    WHEN op_kind IS NULL THEN NULL
                    ELSE GREATEST(op_deadline, now() + make_interval(secs => $3))
                END
          WHERE sandbox_id = $1
            AND epoch = $2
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

/// The SQL for "no operation is open on sandbox `id`'s lease whose deadline
/// passed less than `age_param` seconds ago": an owner that overran its
/// deadline by a full age window is presumed gone. What the sweeper's
/// `restoring` convergence used to ask of an expired restore lease.
pub(crate) fn no_op_within(id: &str, age_param: &str) -> String {
    format!(
        "NOT EXISTS (SELECT 1 FROM sandbox_lifecycle_leases lw
                      WHERE lw.sandbox_id = {id} AND lw.op_kind IS NOT NULL
                        AND lw.op_deadline >= NOW() - make_interval(secs => {age_param}::BIGINT))"
    )
}

/// Takes over the open operation, only while it's past its deadline and still
/// at `expected`: bumps the epoch (past every execution generation, as
/// [`acquire`] does), keeps the kind and origin, drops the key
/// (the new epoch is the taker's, so no retry of the original operation may
/// reuse it), and gives `owner` until `now() + deadline`. `None`: someone else moved first, or the
/// operation hasn't expired.
pub async fn take_over(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    expected: Epoch,
    owner: &str,
    deadline: Duration,
) -> Result<Option<Epoch>, LeaseError> {
    let epoch: Option<i64> = sqlx::query_scalar(sql!(
        "UPDATE sandbox_lifecycle_leases
            SET epoch = GREATEST(epoch + 1, public.sandbox_lifecycle_generation_floor($1)),
                op_owner = $3,
                op_key = NULL,
                op_join = NULL,
                op_deadline = now() + make_interval(secs => $4)
          WHERE sandbox_id = $1
            AND epoch = $2
            AND op_kind IS NOT NULL
            AND op_deadline < now()
         RETURNING epoch"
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
/// while the sandbox's row holds `lifecycle`, in one statement that locks the
/// row it checks. A repair closes this way so it never finalizes a lease on a
/// row that moved after the repair read it. `false`: stale epoch, nothing
/// open, or the row moved; nothing changed.
pub async fn close_at(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    epoch: Epoch,
    outcome: Outcome,
    lifecycle: SandboxLifecycle,
) -> Result<bool, LeaseError> {
    let closed = sqlx::query(sql!(
        "UPDATE sandbox_lifecycle_leases l
            SET op_kind = NULL, op_owner = NULL, op_origin = NULL,
                op_opened_at = NULL, op_deadline = NULL,
                last_outcome = $3, last_outcome_at = now()
          WHERE l.sandbox_id = $1
            AND l.epoch = $2
            AND l.op_kind IS NOT NULL
            AND EXISTS (
                SELECT 1
                  FROM sandboxes s
                 WHERE s.id = l.sandbox_id
                   AND s.lifecycle = $4
                   FOR SHARE
            )"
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
    let closed = sqlx::query(sql!(
        "UPDATE sandbox_lifecycle_leases l
            SET op_kind = NULL, op_owner = NULL, op_origin = NULL,
                op_opened_at = NULL, op_deadline = NULL,
                last_outcome = $3, last_outcome_at = now()
          WHERE l.sandbox_id = $1
            AND l.epoch = $2
            AND l.op_kind IS NOT NULL
            AND EXISTS (
                SELECT 1
                  FROM sandboxes s
                 WHERE s.id = l.sandbox_id
                   AND s.lifecycle = $4
                   AND s.active_node_id IS NOT DISTINCT FROM $5
                   FOR SHARE
            )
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
/// the open operation. The lease row is read `FOR SHARE`, so a concurrent
/// takeover waits for this write to commit, and a takeover that committed
/// first makes the fence match nothing. `false`: stale epoch or the row moved.
pub async fn write_lifecycle_fenced(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    epoch: Epoch,
    from: SandboxLifecycle,
    to: SandboxLifecycle,
) -> Result<bool, LeaseError> {
    let written = sqlx::query(sql!(
        "WITH fence AS (
             SELECT sandbox_id
               FROM sandbox_lifecycle_leases
              WHERE sandbox_id = $1
                AND epoch = $2
                AND op_kind IS NOT NULL
                FOR SHARE
         )
         UPDATE sandboxes s
            SET lifecycle = $4
           FROM fence
          WHERE s.id = fence.sandbox_id
            AND s.lifecycle = $3"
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
/// row lands only while the row's lease has no open operation and no hold,
/// and each row that lands bumps its lease's epoch.
///
/// That's how the drain, the sweepers, node-state publication and the other
/// background writers take part in the lease: a write of theirs is a
/// one-statement operation. It can't land inside a user operation (the check
/// reads the lease row `FOR NO KEY UPDATE`, so an acquire waits for a write
/// that passed it and a write that comes after an acquire matches nothing,
/// which its caller already reads as "another writer won"), and the bump
/// makes any later write of the operation that closed before it stale, such
/// as its detached work's.
///
/// The statement's rows come back as they were, plus a trailing
/// `bg_lease_sandbox_id` column that row decoders ignore.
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
/// operation, or a hold, still refuses the write.
pub fn idle_write_reclaiming(statement: &str, row: &str, cutoff: &str) -> String {
    background_write(statement, row, Some(cutoff))
}

fn background_write(statement: &str, row: &str, reclaim_before: Option<&str>) -> String {
    let (idle, close) = match reclaim_before {
        None => ("bgl.op_kind IS NULL".to_owned(), String::new()),
        Some(cutoff) => (
            format!(
                "(bgl.op_kind IS NULL OR (bgl.op_kind IN ('restore', 'suspend') AND bgl.op_deadline < {cutoff}))"
            ),
            ", op_kind = NULL, op_owner = NULL, op_origin = NULL, op_opened_at = NULL, \
             op_deadline = NULL, \
             last_outcome = CASE WHEN bl.op_kind IS NULL THEN bl.last_outcome ELSE 'rolled_back' END, \
             last_outcome_at = CASE WHEN bl.op_kind IS NULL THEN bl.last_outcome_at ELSE now() END"
                .to_owned(),
        ),
    };
    // Keep `sql!`'s locator comment in front, where it leads the statement.
    let statement = statement.trim_start();
    let (locator, statement) = match statement
        .strip_prefix("/*")
        .and_then(|rest| rest.split_once("*/"))
    {
        Some((comment, rest)) => (format!("/*{comment}*/ "), rest.trim_start()),
        None => (String::new(), statement),
    };
    // The statement's own `WITH` entries join this one's list: a nested
    // `WITH` can't hold a data-modifying entry.
    let main = statement.rfind("UPDATE sandboxes").unwrap_or(0);
    let (head, update) = statement.split_at_checked(main).unwrap_or(("", statement));
    let entries = match head.trim_end().strip_prefix("WITH") {
        Some(entries) => format!("{},", entries.trim()),
        None => String::new(),
    };
    // The final `RETURNING` is the outer update's: it comes after it.
    let (update, returning) = match update
        .rfind("RETURNING")
        .and_then(|at| update.split_at_checked(at))
    {
        Some((update, returning)) => (
            update,
            format!(
                "{}, {row}.id AS bg_lease_sandbox_id",
                returning.trim_start_matches("RETURNING").trim()
            ),
        ),
        None => (update, format!("{row}.id AS bg_lease_sandbox_id")),
    };
    // Parenthesize the update's own filter, so a top-level `OR` or a trailing
    // line comment in it can't swallow the lease check.
    let (set, filter) = top_level_where(update)
        .and_then(|at| update.split_at_checked(at))
        .expect("a background lifecycle write filters its rows");
    let update = format!("{set}WHERE ({}\n)", filter.trim_start_matches("WHERE"));
    format!(
        "{locator}WITH {entries} bg_written AS ({update}\n AND EXISTS (SELECT 1 FROM sandbox_lifecycle_leases bgl \
         WHERE bgl.sandbox_id = {row}.id AND {idle} AND bgl.hold_reason IS NULL \
         FOR NO KEY UPDATE) RETURNING {returning}), \
         bg_bumped AS (UPDATE sandbox_lifecycle_leases bl \
         SET epoch = GREATEST(bl.epoch + 1, public.sandbox_lifecycle_generation_floor(bl.sandbox_id)){close} \
         FROM bg_written WHERE bl.sandbox_id = bg_written.bg_lease_sandbox_id) \
         SELECT * FROM bg_written"
    )
}

/// Byte offset of `statement`'s `WHERE` outside any parentheses, string or
/// comment, if it has one.
fn top_level_where(statement: &str) -> Option<usize> {
    let bytes = statement.as_bytes();
    let at_byte = |at: usize| bytes.get(at).copied();
    let (mut depth, mut at, mut found) = (0_i32, 0, None);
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
            b'W' if depth == 0
                && bytes
                    .get(at..)
                    .is_some_and(|rest| rest.starts_with(b"WHERE"))
                && !at
                    .checked_sub(1)
                    .and_then(at_byte)
                    .is_some_and(|b| b.is_ascii_alphanumeric())
                && !at_byte(at + "WHERE".len()).is_some_and(|b| b.is_ascii_alphanumeric()) =>
            {
                found = Some(at);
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
        "SELECT epoch, op_kind, op_owner, op_origin, op_opened_at, op_deadline, hold_reason
           FROM sandbox_lifecycle_leases
          WHERE sandbox_id = $1"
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
    epoch: Option<i64>,
    op_kind: Option<String>,
    op_owner: Option<String>,
    op_origin: Option<String>,
    op_opened_at: Option<OffsetDateTime>,
    op_deadline: Option<OffsetDateTime>,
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
        let lease = match self.epoch {
            None => None,
            Some(epoch) => Some(
                LeaseRow {
                    epoch,
                    op_kind: self.op_kind,
                    op_owner: self.op_owner,
                    op_origin: self.op_origin,
                    op_opened_at: self.op_opened_at,
                    op_deadline: self.op_deadline,
                    hold_reason: self.hold_reason,
                }
                .into_view(self.id)?,
            ),
        };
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
                              OR (l.op_deadline < now() AND o.observed_at < l.op_deadline)),
                         FALSE) AS observed_stale,
                o.node_id AS observed_node_id, s.active_node_id,
                l.epoch, l.op_kind, l.op_owner, l.op_origin, l.op_opened_at, l.op_deadline,
                l.hold_reason
           FROM sandboxes s
           LEFT JOIN sandbox_observed_states o ON o.sandbox_id = s.id
           LEFT JOIN sandbox_lifecycle_leases l ON l.sandbox_id = s.id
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
/// leases can't starve the repairs behind it.
pub async fn expired(executor: impl Executor<'_> + Copy, limit: i64) -> Result<Scan, LeaseError> {
    let rows: Vec<FactsRow> = sqlx::query_as(sql!(
        "SELECT s.id, s.lifecycle, s.lifecycle_changed_at, o.status AS observed_status,
                COALESCE(o.sandbox_id IS NOT NULL
                         AND (o.node_id IS DISTINCT FROM s.active_node_id
                              OR (l.op_deadline < now() AND o.observed_at < l.op_deadline)),
                         FALSE) AS observed_stale,
                o.node_id AS observed_node_id, s.active_node_id,
                l.epoch, l.op_kind, l.op_owner, l.op_origin, l.op_opened_at, l.op_deadline,
                l.hold_reason
           FROM sandbox_lifecycle_leases l
           JOIN sandboxes s ON s.id = l.sandbox_id
           LEFT JOIN sandbox_observed_states o ON o.sandbox_id = s.id
          WHERE l.op_deadline < now()
            AND l.op_kind = ANY($2)
            AND l.op_origin = ANY($3)
          ORDER BY l.op_deadline, l.sandbox_id
          LIMIT $1"
    ))
    .bind(limit)
    .bind(known_operations())
    .bind(known_lifecycles())
    .fetch_all(executor.into_sqlx())
    .await?;
    scan(executor, rows).await
}

/// The lease's epoch and how its last operation ended (`None` if none has
/// closed yet). `None`: no lease row. A joiner reads it once the operation it
/// joined has closed, because a failed recovery of a `started` sandbox
/// leaves the row `started`.
pub async fn last_outcome(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<(Epoch, Option<Outcome>)>, LeaseError> {
    let row: Option<(i64, Option<String>)> = sqlx::query_as(sql!(
        "SELECT epoch, last_outcome
           FROM sandbox_lifecycle_leases
          WHERE sandbox_id = $1"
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
        Ok((Epoch::new(epoch), outcome))
    })
    .transpose()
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
                              OR (l.op_deadline < now() AND o.observed_at < l.op_deadline)
                              OR o.observed_at < $2),
                         FALSE) AS observed_stale,
                o.node_id AS observed_node_id, s.active_node_id,
                l.epoch, l.op_kind, l.op_owner, l.op_origin, l.op_opened_at, l.op_deadline,
                l.hold_reason
           FROM sandboxes s
           LEFT JOIN sandbox_observed_states o ON o.sandbox_id = s.id
           LEFT JOIN sandbox_lifecycle_leases l ON l.sandbox_id = s.id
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

/// Leaves the operation in scope open for the reconciler: the gate running
/// it in [`fenced_closing`] then closes nothing. For an operation whose node
/// work succeeded but whose result write failed, which neither outcome
/// describes; the reconciler takes it over at its deadline and repairs it
/// from the facts.
pub fn leave_open_for_reconciler() {
    pplx_space_fencing_token::mark_released();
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

/// The `SET` and filter of [`settle`]'s write: `$1` the sandbox, `$2` the
/// lifecycle, `$3` whether it's a start's result ([`Settle::StartedOnNode`]).
macro_rules! settle_update {
    () => {
        "UPDATE sandboxes
            SET lifecycle = $2,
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
                END
          WHERE id = $1
            AND LOWER(TRIM(lifecycle)) IN (
                'created', 'creating', 'starting', 'started', 'restoring',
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
        &sql!(concat!(settle_update!(), "\n RETURNING id")),
        "sandboxes",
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
                "$1",
                "$4",
                settle_update!()
            )))
            .bind(id)
            .bind(result.lifecycle().as_str())
            .bind(start)
            .bind(epoch)
            .fetch_one(executor.into_sqlx())
            .await?
                > 0
        }
        None => sqlx::query_scalar::<_, SandboxId>(sqlx::AssertSqlSafe(SETTLE_IDLE_SQL.as_str()))
            .bind(id)
            .bind(result.lifecycle().as_str())
            .bind(start)
            .fetch_optional(executor.into_sqlx())
            .await?
            .is_some(),
    };
    note_closed(id, written);
    Ok(written)
}

/// The `SET` and filter of [`settle_pooled_wake`]'s write: `$1` the
/// sandbox, `$2` the node it woke on. The same terminal and runtime-upgrade
/// guard as [`settle`].
macro_rules! pooled_wake_update {
    () => {
        "UPDATE sandboxes
            SET lifecycle = 'started',
                placement = 'on_node',
                active_node_id = $2,
                placement_changed_at = NOW()
          WHERE id = $1
            AND LOWER(TRIM(lifecycle)) IN (
                'created', 'creating', 'starting', 'started', 'restoring',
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

/// [`settle_pooled_wake`] outside an operation ([`idle_write`]).
static POOLED_WAKE_IDLE_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    idle_write(
        &sql!(concat!(pooled_wake_update!(), "\n RETURNING id")),
        "sandboxes",
    )
});

/// **Operation step.** Write a pooled create's completed wake, `started`
/// and `on_node` on `active_node_id`: [`settle`] for the `resume` operation
/// the pooled claim opens in its commit. Inside that operation ([`fenced`])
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
                "$1",
                "$3",
                pooled_wake_update!()
            )))
            .bind(id)
            .bind(active_node_id)
            .bind(epoch)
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

/// The deadline of the `resume` operation a pooled create opens
/// ([`open_pooled_create`]): its prepare's in-place retries and the wake.
/// Past it the reconciler takes the operation over and repairs the row.
pub const POOLED_CREATE_DEADLINE: Duration = Duration::from_secs(300);

/// Opens a pooled create's `resume` operation on the `paused` row its claim
/// just inserted, in the claim's own transaction, after the claim's
/// executions are written (so the epoch clears their generations). The
/// create runs its prepare, rollback and wake under the returned epoch
/// ([`fenced`]), and [`settle_pooled_wake`] closes it. `owner` names the
/// claim. Anything but [`Acquired::Opened`] means another writer reached a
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
        OperationKind::Resume,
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

/// Whether `error` is [`assert_fence`] refusing a write.
pub fn is_fence_refusal(error: &DbError) -> bool {
    error.sqlstate() == Some(FENCE_REFUSED_SQLSTATE)
}

/// Fails with [`FENCE_REFUSED_SQLSTATE`] unless this task's lifecycle write
/// to `sandbox_id` may land (see the module docs), for a write that has no
/// row count to refuse through. Run it on the write's open transaction,
/// before the write; the lease row stays locked `FOR SHARE` until that
/// transaction ends, so an acquire or a takeover can't commit in between.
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
/// operation is open. A value past `i64::MAX` can't be a lease's epoch, so it
/// binds as one that matches no lease and fails closed.
pub fn fence_epoch(sandbox_id: SandboxId) -> Option<i64> {
    pplx_space_fencing_token::current_for(sandbox_id.as_uuid())
        .map(|value| i64::try_from(value).unwrap_or(i64::MAX))
}

/// A lifecycle statement assembled from literal parts, with the same
/// locator comment `sql!` adds: `lease_sql!("UPDATE ... WHERE ",
/// lease_allows!("$1", "$2"))`. It's a `&'static str`, so the statement is
/// one constant like every other.
#[macro_export]
macro_rules! lease_sql {
    ($($part:tt)+) => {
        concat!("/*", module_path!(), ":", line!(), "*/ ", $($part)+)
    };
}

/// The lease check of a lifecycle write, as SQL for its `WHERE`:
/// `lease_allows!("$1", "$2")` holds while sandbox `$1`'s lease is at epoch
/// `$2` (the caller's [`fence_epoch`]), or, for `$2` NULL, while no operation
/// is open and no hold is set. It reads the lease row `FOR SHARE`.
#[macro_export]
macro_rules! lease_allows {
    ($id:literal, $epoch:literal) => {
        concat!(
            "EXISTS (SELECT 1 FROM sandbox_lifecycle_leases gl WHERE gl.sandbox_id = ",
            $id,
            " AND CASE WHEN ",
            $epoch,
            "::BIGINT IS NULL THEN gl.op_kind IS NULL AND gl.hold_reason IS NULL ELSE gl.epoch = ",
            $epoch,
            " END FOR SHARE)"
        )
    };
}

/// The restore owner's check, as SQL for a `WHERE`: `epoch_owns!("s.id",
/// "$2")` holds while sandbox `s.id`'s lease is still at epoch `$2`, the
/// epoch the owner's restore claim ran under. It replaces the restore lease
/// token: every opened operation, takeover and background write bumps the
/// epoch, so a claim another operation or writer moved past matches nothing.
/// It locks the lease row `FOR SHARE`: a takeover waiting to bump the epoch
/// waits for the owner's write to commit, and an owner's write that waits on
/// a takeover reads the epoch it left, so the two serialize instead of the
/// owner writing on a snapshot from before the takeover.
#[macro_export]
macro_rules! epoch_owns {
    ($id:literal, $epoch:literal) => {
        concat!(
            "EXISTS (SELECT 1 FROM sandbox_lifecycle_leases ro WHERE ro.sandbox_id = ",
            $id,
            " AND ro.epoch = ",
            $epoch,
            " FOR SHARE)"
        )
    };
}

/// While the operation sandbox `$id`'s lease opened at epoch `$epoch` is
/// still open and inside its deadline, as SQL, on the database wall clock: a
/// restore owner's liveness, where the retired restore lease's expiry was.
#[macro_export]
macro_rules! restore_live {
    ($id:literal, $epoch:literal) => {
        concat!(
            "EXISTS (SELECT 1 FROM sandbox_lifecycle_leases rl WHERE rl.sandbox_id = ",
            $id,
            " AND rl.epoch = ",
            $epoch,
            " AND rl.op_kind IS NOT NULL AND rl.op_deadline > clock_timestamp())"
        )
    };
}

/// While sandbox `$id`'s lease has no operation open inside its deadline at
/// an epoch other than `$epoch` (a `::BIGINT` bind; `NULL` outside an
/// operation, when any live one is foreign), as SQL: no other operation
/// still owns the row. A plain read of the lease row.
#[macro_export]
macro_rules! no_foreign_live_op {
    ($id:literal, $epoch:literal) => {
        concat!(
            "NOT EXISTS (SELECT 1 FROM sandbox_lifecycle_leases fl WHERE fl.sandbox_id = ",
            $id,
            " AND fl.op_kind IS NOT NULL AND fl.op_deadline > NOW() AND fl.epoch IS DISTINCT FROM ",
            $epoch,
            "::BIGINT)"
        )
    };
}

/// While sandbox `$id`'s lease has no operation open inside its deadline, as
/// SQL: an operation past its deadline is one whose owner is presumed gone
/// (the reconciler takes it over). What a reader that used to ask whether a
/// row's restore lease was live asks now. A plain read of the lease row.
#[macro_export]
macro_rules! no_live_op {
    ($id:literal) => {
        concat!(
            "NOT EXISTS (SELECT 1 FROM sandbox_lifecycle_leases ll WHERE ll.sandbox_id = ",
            $id,
            " AND ll.op_kind IS NOT NULL AND ll.op_deadline > NOW())"
        )
    };
}

/// While sandbox `$id`'s lease has no operation open, as SQL: what a reader
/// that used to ask whether a row's restore lease had lapsed asks now. A
/// plain read of the lease row.
#[macro_export]
macro_rules! no_open_op {
    ($id:literal) => {
        concat!(
            "NOT EXISTS (SELECT 1 FROM sandbox_lifecycle_leases nl WHERE nl.sandbox_id = ",
            $id,
            " AND nl.op_kind IS NOT NULL)"
        )
    };
}

/// While sandbox `$id`'s lease has no operation open inside its deadline,
/// as SQL, on the statement's clock: what a census read of the retired
/// restore lease's expiry asks now.
#[macro_export]
macro_rules! no_live_op_at_statement {
    ($id:literal) => {
        concat!(
            "NOT EXISTS (SELECT 1 FROM sandbox_lifecycle_leases ll WHERE ll.sandbox_id = ",
            $id,
            " AND ll.op_kind IS NOT NULL AND ll.op_deadline > statement_timestamp())"
        )
    };
}

/// Seconds left on sandbox `$id`'s open operation of kind `$kind` at an
/// epoch other than `$epoch` (NULL: any), floored at zero, as a SQL
/// expression; `0` when none is open. What a restore gate reads instead of
/// the retired restore lease's expiry.
#[macro_export]
macro_rules! foreign_op_remaining {
    ($id:literal, $kind:literal, $epoch:literal) => {
        concat!(
            "COALESCE((SELECT GREATEST(EXTRACT(EPOCH FROM (fo.op_deadline - NOW())), 0.0)::float8 \
               FROM sandbox_lifecycle_leases fo WHERE fo.sandbox_id = ",
            $id,
            " AND fo.op_kind = ",
            $kind,
            " AND fo.epoch IS DISTINCT FROM ",
            $epoch,
            "::BIGINT), 0.0)::float8"
        )
    };
}

/// The check of a background lifecycle write ([`idle_write`]) for a
/// statement that can't be wrapped whole, such as one whose `sandboxes`
/// update is a `WITH` entry: `idle_fence!("s")` holds while row `s`'s lease
/// has no open operation and no hold, and locks the lease row
/// `FOR NO KEY UPDATE`. Pair it with [`idle_bump!`](crate::idle_bump).
#[macro_export]
macro_rules! idle_fence {
    ($row:literal) => {
        concat!(
            "EXISTS (SELECT 1 FROM sandbox_lifecycle_leases bgl WHERE bgl.sandbox_id = ",
            $row,
            ".id AND bgl.op_kind IS NULL AND bgl.hold_reason IS NULL FOR NO KEY UPDATE)"
        )
    };
}

/// The epoch bump of a background lifecycle write ([`idle_write`]), as a
/// `WITH` entry: `idle_bump!("recovered", "id")` bumps the lease of every row
/// `WITH` entry `recovered` returned, by its `id` column.
#[macro_export]
macro_rules! idle_bump {
    ($written:literal, $id:literal) => {
        concat!(
            "bg_bumped AS (UPDATE sandbox_lifecycle_leases bl SET epoch = ",
            "GREATEST(bl.epoch + 1, public.sandbox_lifecycle_generation_floor(bl.sandbox_id)) FROM ",
            $written,
            " WHERE bl.sandbox_id = ",
            $written,
            ".",
            $id,
            ")"
        )
    };
}

/// An operation's final write, which closes its lease in the same
/// statement: `closing_write!("$1", "$2", "UPDATE sandboxes SET ... WHERE id = $1 AND ...")`
/// appends the lease check to the update's `WHERE` (sandbox `$1`'s lease at
/// epoch `$2`, the caller's [`fence_epoch`], or for `$2` NULL no operation
/// open and no hold set), returns the written row, and only when the write
/// landed closes the open operation at epoch `$2` as `completed`. A
/// data-modifying `WITH` entry always runs, so the close reads the write's
/// rows rather than guarding it. The check locks the lease row
/// `FOR NO KEY UPDATE`, which the close then needs, so two closers of one
/// epoch (a joined wake) wait on each other instead of deadlocking on a lock
/// upgrade, and an acquire or a takeover waits for the write. The statement
/// selects the number of rows written; its caller reports a landed write with
/// [`note_closed`].
#[macro_export]
macro_rules! closing_write {
    ($id:literal, $epoch:literal, $update:ident!() $(,)?) => {
        $crate::closing_write!(@ $id, $epoch, $update!())
    };
    ($id:literal, $epoch:literal, $($update:literal),+ $(,)?) => {
        $crate::closing_write!(@ $id, $epoch, $($update),+)
    };
    (@ $id:literal, $epoch:literal, $($update:expr),+) => {
        concat!(
            "WITH written AS (",
            $($update,)+
            " AND EXISTS (SELECT 1 FROM sandbox_lifecycle_leases gl WHERE gl.sandbox_id = ",
            $id,
            " AND CASE WHEN ",
            $epoch,
            "::BIGINT IS NULL THEN gl.op_kind IS NULL AND gl.hold_reason IS NULL ELSE gl.epoch = ",
            $epoch,
            " END FOR NO KEY UPDATE) RETURNING id), ",
            "lease_closed AS (UPDATE sandbox_lifecycle_leases l SET ",
            "op_kind = NULL, op_owner = NULL, op_origin = NULL, op_opened_at = NULL, op_deadline = NULL, ",
            "last_outcome = 'completed', last_outcome_at = now() ",
            "FROM written WHERE l.sandbox_id = written.id AND l.epoch = ",
            $epoch,
            " AND l.op_kind IS NOT NULL) ",
            "SELECT count(*) FROM written"
        )
    };
}

#[cfg(test)]
mod tests;
