//! Bounded retries: a client that keeps retrying a failing start or restore
//! can't keep the sandbox failing past one operation deadline.
//!
//! Each attempt is its own operation, with its own deadline, so a deadline
//! alone bounds one attempt, not a client's loop of them. `failing_run`
//! carries the bound across attempts: the run of failed or rolled-back starts
//! and restores, from the first one's close to the latest's. The close of
//! such an operation extends it ([`failing_run_set!`](crate::failing_run_set)),
//! and the open of a start or restore drops it when the last close is older
//! than the operation's own deadline ([`failing_run_open!`](crate::failing_run_open)),
//! so a run never spans an idle gap. The run counts only while its upper
//! bound is `last_outcome_at`: any other close, a close by a writer that
//! doesn't keep the column included, ends it without touching it. A close
//! extends it only past an open that could have dropped it
//! (`failing_run_vetted`), so an operation an older release opened starts a
//! new run.
//!
//! With the gate's bound on ([`super::PendingOpen::retry_bound`]), the open
//! of a start or restore refuses, in its own guarded update, an attempt that
//! would continue a run that has outlasted the bound
//! ([`failing_run_exhausted!`](crate::failing_run_exhausted)); the gate
//! records the hold ([`hold_exhausted_retries`]). The test is on the row the
//! open locks, so no attempt, a joiner's or a racing one's, can open past
//! it, and one failure alone never exhausts a run: a run lasts from its
//! first failure to its latest, so it takes retries to outlast the bound.

use pplx_space_postgres_pool::Executor;
use pplx_space_sandbox_model::SandboxId;

use pplx_space_golden_lifecycle::graph::OperationKind;

use super::{LeaseError, secs};

/// The `SET` item of a close of sandbox row `$row`'s open operation with
/// outcome `$outcome` (SQL expressions; every column reads the row before
/// the update) that keeps `failing_run`: a start or restore that failed or
/// rolled back extends a run that's still current (its upper bound is the
/// last close) to this close, and starts one at this close otherwise, so one
/// failure alone spans nothing. Any other close leaves the column, and moving
/// `last_outcome_at` ends the run.
///
/// The close extends a run only when `failing_run_vetted` is set: the
/// operation's open dropped an ended run ([`failing_run_open!`]). An older
/// release's open drops nothing and leaves the flag as the last close
/// cleared it, so a close of its operation (a reconciler's roll back, say)
/// starts a new run rather than extend one across an idle gap. The flag is
/// set at the open and read at the close, so a takeover or a lease
/// extension in between can't change it. Every close that keeps the column
/// clears it.
#[macro_export]
macro_rules! failing_run_set {
    ($row:literal, $outcome:literal) => {
        concat!(
            "failing_run = CASE WHEN ",
            $row,
            ".op_kind IN ('start', 'restore') AND ",
            $outcome,
            " IN ('failed', 'rolled_back') THEN tstzrange(CASE WHEN upper(",
            $row,
            ".failing_run) = ",
            $row,
            ".last_outcome_at AND ",
            $row,
            ".failing_run_vetted IS TRUE THEN lower(",
            $row,
            ".failing_run) ELSE now() END, now(), '[]') ELSE ",
            $row,
            ".failing_run END, failing_run_vetted = false"
        )
    };
}

/// The `SET` items of the open of operation kind `$kind` with a deadline of
/// `$deadline` seconds (SQL expressions) on sandbox row `$row` that keep
/// `failing_run`: a start or restore drops the run when the last close is
/// older than its deadline, so the run its failure would extend has ended,
/// and sets `failing_run_vetted`, so its close may extend what's left
/// ([`failing_run_set!`](crate::failing_run_set)).
#[macro_export]
macro_rules! failing_run_open {
    ($row:literal, $kind:literal, $deadline:literal) => {
        concat!(
            "failing_run = CASE WHEN ",
            $kind,
            " IN ('start', 'restore') AND ",
            $row,
            ".last_outcome_at < clock_timestamp() - make_interval(secs => ",
            $deadline,
            ") THEN NULL ELSE ",
            $row,
            ".failing_run END, failing_run_vetted = ",
            $kind,
            " IN ('start', 'restore')"
        )
    };
}

/// The `SET` item of a write that lands a lifecycle without failing (a
/// closing write's [`close_set!`](crate::close_set), or a background write
/// that brings the sandbox up, such as ingest converging a published
/// restore to `started`): it ends any run of failures. A closing write
/// inside an operation ends it by moving `last_outcome_at` too, but one that
/// lands outside an operation, or a background write, closes nothing, so
/// without this a run that preceded the landing could still hold the
/// sandbox once it fails again.
#[macro_export]
macro_rules! failing_run_end {
    () => {
        "failing_run = NULL"
    };
}

/// Whether the open of operation kind `$kind` on sandbox row `$row` would
/// continue a run of failures that has outlasted `$bound` seconds (SQL
/// expressions; `$bound` `NULL` when the bound is off): `$kind` is a start
/// or a restore, the last close is the current run's latest failure, the
/// run began over `$bound` ago, and its latest failure closed within
/// `$bound` of now, so the run hasn't stopped. Never `NULL`: a row with no
/// run, or no close yet, isn't exhausted.
#[macro_export]
macro_rules! failing_run_exhausted {
    ($row:literal, $kind:literal, $bound:literal) => {
        concat!(
            "COALESCE(",
            $bound,
            " IS NOT NULL AND ",
            $kind,
            " IN ('start', 'restore') AND ",
            $row,
            ".last_outcome IN ('failed', 'rolled_back') AND upper(",
            $row,
            ".failing_run) = ",
            $row,
            ".last_outcome_at AND lower(",
            $row,
            ".failing_run) < clock_timestamp() - make_interval(secs => ",
            $bound,
            ") AND ",
            $row,
            ".last_outcome_at >= clock_timestamp() - make_interval(secs => ",
            $bound,
            "), false)"
        )
    };
}

/// The hold [`hold_exhausted_retries`] sets.
pub const RETRIES_EXHAUSTED: &str = "retries_exhausted";

/// Holds `sandbox_id` for an operator, closing nothing, when an attempt at
/// `kind` would continue a run of failures that has outlasted `bound`
/// ([`failing_run_exhausted!`](crate::failing_run_exhausted)) and no
/// operation is open or hold set. A run that stopped a while ago isn't held:
/// the next open drops it.
///
/// The open refuses such an attempt atomically, as
/// [`Acquired::Exhausted`](super::Acquired::Exhausted)
/// ([`super::PendingOpen::retry_bound`]); the gate then runs this to record
/// the hold, so every later attempt is refused by the hold itself. The hold
/// bumps the epoch, so the failed operation's detached work (a delayed
/// completion or compensation at its epoch) can't land on the held row. It
/// reads one row by key and writes only when it holds. `Some` is the hold it
/// set; `None`, nothing changed.
pub async fn hold_exhausted_retries(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    kind: OperationKind,
    bound: std::time::Duration,
) -> Result<Option<String>, LeaseError> {
    Ok(sqlx::query_scalar(crate::lease_sql!(
        "UPDATE sandboxes s
            SET lifecycle_epoch = s.lifecycle_epoch + 1,
                last_outcome = 'quarantined', last_outcome_at = now(), hold_reason = $4
          WHERE s.id = $1
            AND s.op_kind IS NULL
            AND s.hold_reason IS NULL
            AND ",
        crate::failing_run_exhausted!("s", "$2", "$3::DOUBLE PRECISION"),
        "
          RETURNING s.hold_reason"
    ))
    .bind(sandbox_id)
    .bind(kind.as_str())
    .bind(secs(bound))
    .bind(RETRIES_EXHAUSTED)
    .fetch_optional(executor.into_sqlx())
    .await?)
}
