//! The golden-lifecycle reconciler: each tick classifies a page of sandboxes
//! (the census) and repairs every operation past its deadline.
//!
//! A repair starts with a takeover, the conditional write that bumps the
//! epoch from the one the scan read. Only one actor wins it, so several API
//! replicas can run this loop: a replica that loses the takeover skips the
//! sandbox. After the takeover the actor that opened the operation holds a
//! stale epoch, and its late completion is rejected.
//!
//! A delete that failed after its mark is never reverted: the reconciler
//! retries its teardown and finalization ([`DeleteRetry`]) each time it
//! expires, fenced at the epoch its takeover won, until the row is gone or
//! the delete has been open longer than [`Config::delete_retry_window`],
//! when it's quarantined, still `deleting` and not-found to users. A
//! reconciler retries only the deletes of its own substrate (the row's
//! `managed_by`), since the teardown runs through that substrate, and it
//! runs them after the other repairs: a few per pass, at once and each
//! under a timeout, so a slow teardown holds a pass up by at most that.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt as _;
use pplx_space_golden_lifecycle::classify::{
    Cell, Repair, StoredFact, classify, decide_expired, decide_expired_retaining_claims,
};
use pplx_space_golden_lifecycle::graph::OperationKind;
use pplx_space_golden_lifecycle::lease::{Epoch, OpenOperation, Outcome};
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::lifecycle_lease::{self as lease, LeaseError};
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;

use super::Config;

/// How many marked deletes one pass retries, all at once.
const DELETE_RETRY_CONCURRENCY: usize = 4;
/// The longest one delete retry runs before the pass gives up on it and the
/// operation waits for its next expiry.
const DELETE_RETRY_TIMEOUT: Duration = Duration::from_secs(120);

/// Runs a marked delete's teardown and finalization again: `Ok` once the
/// row is gone. The reconciler runs it fenced at its takeover's epoch.
pub type DeleteRun = Arc<
    dyn Fn(SandboxId) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>> + Send + Sync,
>;

/// The reconciler's delete retry: which substrate's deletes it retries and
/// how, and how it discards an expired create.
#[derive(Clone)]
pub struct DeleteRetry {
    /// The `managed_by` of the rows whose deletes this reconciler retries;
    /// `None` retries every row's (a single-substrate test).
    managed_by: Option<&'static str>,
    run: DeleteRun,
    /// Discards an expired create: marks its row `deleting` and runs
    /// delete's teardown and finalization once, which deletes the row and
    /// tears down the pod (Absent). `Ok` once the row is gone. Without one,
    /// an expired create is quarantined.
    discard: Option<DeleteRun>,
    /// Whether the substrate's teardown runs for a row naming no node; the
    /// legacy cleanup adopts unplaced `created` rows only then.
    unplaced_teardown: bool,
}

impl DeleteRetry {
    pub fn new(managed_by: Option<&'static str>, run: DeleteRun) -> Self {
        Self {
            managed_by,
            run,
            discard: None,
            unplaced_teardown: false,
        }
    }

    /// With `unplaced` for whether the substrate tears down a row naming no
    /// node (`SubstrateCapabilities::tears_down_unplaced_execution`).
    pub fn with_unplaced_teardown(mut self, unplaced: bool) -> Self {
        self.unplaced_teardown = unplaced;
        self
    }

    /// With `discard` for an expired create.
    pub fn with_discard(mut self, discard: DeleteRun) -> Self {
        self.discard = Some(discard);
        self
    }
}

/// The settings and the delete retry a repair runs with.
#[derive(Clone, Copy)]
pub(crate) struct Repairs<'a> {
    pub(crate) deadline: Duration,
    pub(crate) delete_retry_window: Duration,
    pub(crate) retry_delete: &'a DeleteRetry,
    /// [`Config::discard_expired_claims`].
    pub(crate) discard_expired_claims: bool,
}

impl<'a> Repairs<'a> {
    pub(crate) fn new(config: &Config, retry_delete: &'a DeleteRetry) -> Self {
        Self {
            deadline: config.op_deadline,
            delete_retry_window: config.delete_retry_window,
            retry_delete,
            discard_expired_claims: config.discard_expired_claims,
        }
    }
}

/// What one tick saw and did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TickReport {
    /// Census cells by label: golden, converging, problem.
    pub cells: BTreeMap<&'static str, usize>,
    /// Repairs applied, by label: converge, roll_back, retry_delete (and
    /// retry_delete_failed), quarantine; retry_delete_deferred counts
    /// expired deletes left for the next pass.
    pub repairs: BTreeMap<&'static str, usize>,
    /// Expired operations another actor moved first.
    pub lost_takeovers: usize,
    /// Rows this release couldn't read, skipped (the larger of the two
    /// scans' counts).
    pub unreadable: usize,
}

/// Runs ticks every `config.reconcile_interval` until `shutdown`.
pub async fn run(
    db: Db,
    config: Config,
    owner: String,
    retry_delete: DeleteRetry,
    shutdown: CancellationToken,
) {
    tracing::info!(
        op_deadline_secs = config.op_deadline.as_secs(),
        interval_secs = config.reconcile_interval.as_secs(),
        "golden lifecycle: reconciler started"
    );
    loop {
        // A shutdown ends a pass mid-way: each repair's writes are fenced
        // and the next owner's takeover finishes what's left.
        let pass = tokio::select! {
            () = shutdown.cancelled() => return,
            pass = tick(&db, &config, &owner, &retry_delete) => pass,
        };
        match pass {
            Ok(report) => tracing::info!(
                golden = report.cells.get("golden").copied().unwrap_or(0),
                converging = report.cells.get("converging").copied().unwrap_or(0),
                problem = report.cells.get("problem").copied().unwrap_or(0),
                repairs = ?report.repairs,
                lost_takeovers = report.lost_takeovers,
                unreadable = report.unreadable,
                "golden lifecycle: census"
            ),
            Err(error) => tracing::warn!(%error, "golden lifecycle: tick failed"),
        }
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = tokio::time::sleep(config.reconcile_interval) => {}
        }
    }
}

/// One census and one pass over the expired operations.
pub async fn tick(
    db: &Db,
    config: &Config,
    owner: &str,
    retry_delete: &DeleteRetry,
) -> Result<TickReport, LeaseError> {
    let repairs = Repairs::new(config, retry_delete);
    let mut report = TickReport::default();
    let census = lease::census(db, config.scan_limit).await?;
    for (sandbox_id, facts) in &census.facts {
        let cell = classify(facts, census.now, config.bounds);
        *report.cells.entry(cell.label()).or_default() += 1;
        if let Cell::Problem(problem) = &cell {
            tracing::debug!(
                %sandbox_id, kind = ?problem.kind, repair = problem.repair.label(),
                "golden lifecycle: problem"
            );
        }
    }
    let expired = lease::expired(db, config.scan_limit, retry_delete.managed_by).await?;
    // A row this release can't read (a newer release's operation) is left
    // for that release or an operator; the rest are still repaired.
    for (sandbox_id, error) in census.unreadable.iter().chain(&expired.unreadable) {
        tracing::warn!(%sandbox_id, %error, "golden lifecycle: unreadable row skipped");
    }
    report.unreadable = census.unreadable.len().max(expired.unreadable.len());
    // Elapsed since the scan, so a slow pass judges each delete's retry
    // window against the database clock as it is now, not at the scan.
    let scanned = std::time::Instant::now();
    let mut deletes = Vec::new();
    for (sandbox_id, facts) in expired.facts {
        let Some(open) = facts.lease.as_ref().and_then(|l| l.open.clone()) else {
            continue;
        };
        // An expired operation whose only report is from a node the sandbox
        // no longer runs on waits for its current placement to report.
        if let Cell::Converging(waiting) = classify(&facts, expired.now, config.bounds) {
            tracing::debug!(%sandbox_id, ?waiting, "golden lifecycle: awaiting a current report");
            *report.repairs.entry("awaiting_report").or_default() += 1;
            continue;
        }
        // An expired create's discard runs delete's teardown, so it's
        // batched with the delete retries.
        if matches!(open.kind, OperationKind::Delete | OperationKind::Create) {
            deletes.push((sandbox_id, open));
            continue;
        }
        let now = expired.now + scanned.elapsed();
        tally(
            &mut report,
            repair_expired(db, repairs, owner, now, sandbox_id, open).await?,
        );
    }
    // Customers' expired deletes and creates take the teardown slots before
    // the legacy cleanup's discards; the sort is stable, so each group keeps
    // the scan's deadline order.
    deletes.sort_by_key(|(_, open)| is_legacy_created(open));
    let customer = deletes
        .iter()
        .filter(|(_, open)| !is_legacy_created(open))
        .count();
    // At most one round of retries per pass, so a pass waits for at most
    // one retry's timeout; the rest, still expired, come first next pass.
    let deferred = deletes.len().saturating_sub(DELETE_RETRY_CONCURRENCY);
    deletes.truncate(DELETE_RETRY_CONCURRENCY);
    if deferred > 0 {
        *report.repairs.entry("retry_delete_deferred").or_default() += deferred;
    }
    let retried: Vec<_> = futures_util::stream::iter(deletes)
        .map(|(sandbox_id, open)| async move {
            let now = expired.now + scanned.elapsed();
            repair_expired(db, repairs, owner, now, sandbox_id, open).await
        })
        .buffer_unordered(DELETE_RETRY_CONCURRENCY)
        .collect()
        .await;
    for applied in retried {
        tally(&mut report, applied?);
    }
    // A legacy `created` row becomes an expired create, which the next pass
    // discards with delete's teardown. The store adopts only until the
    // outstanding adoptions (not yet discarded, any awaiting a report or
    // taken over included, across replicas) fill what the customers leave
    // of the teardown slots, so the cleanup never queues ahead of them. It
    // runs after this pass's retries, so they never wait on it, and its
    // failure fails only the cleanup.
    let free = DELETE_RETRY_CONCURRENCY.saturating_sub(customer);
    if config.discard_legacy_created && free > 0 {
        let limit = i64::try_from(free).unwrap_or(i64::MAX);
        match lease::adopt_legacy_created(
            db,
            limit,
            retry_delete.managed_by,
            retry_delete.unplaced_teardown,
        )
        .await
        {
            Ok(0) => {}
            Ok(adopted) => {
                tracing::info!(
                    adopted,
                    "golden lifecycle: adopted legacy created rows to discard"
                );
                *report.repairs.entry("discard_legacy_created").or_default() += adopted;
            }
            Err(error) => {
                tracing::warn!(%error, "golden lifecycle: legacy created adoption failed");
                *report
                    .repairs
                    .entry("discard_legacy_created_failed")
                    .or_default() += 1;
            }
        }
    }
    Ok(report)
}

/// Whether `open` is a legacy `created` row's adopted create
/// ([`lease::adopt_legacy_created`]).
fn is_legacy_created(open: &OpenOperation) -> bool {
    open.kind == OperationKind::Create && open.origin == SandboxLifecycle::Created
}

fn tally(report: &mut TickReport, applied: Option<&'static str>) {
    match applied {
        Some(label) => *report.repairs.entry(label).or_default() += 1,
        None => report.lost_takeovers += 1,
    }
}

/// Takes the expired operation over and applies its one repair. `None`: the
/// takeover lost, so another actor owns the sandbox now.
///
/// The repair is decided from facts re-read after the takeover, not from the
/// scan, which may be many repairs old. It never writes the sandbox row: a
/// converge or roll back only closes the lease, and only while the row still
/// rests at the state the repair read (`close_at`).
pub(crate) async fn repair_expired(
    db: &Db,
    repairs: Repairs<'_>,
    owner: &str,
    now: OffsetDateTime,
    sandbox_id: SandboxId,
    open: OpenOperation,
) -> Result<Option<&'static str>, LeaseError> {
    let superseded = open.epoch;
    let deadline = repairs.deadline;
    let Some(epoch) = lease::take_over(db, sandbox_id, superseded, owner, deadline).await? else {
        return Ok(None);
    };
    let op = open.kind.as_str();
    tracing::info!(
        %sandbox_id, op, superseded = superseded.get(), epoch = epoch.get(),
        previous_owner = %open.owner, "golden lifecycle: took over expired operation"
    );
    // Evidence older than the deadline it took over stays stale: the
    // takeover moved the deadline itself.
    let Some((facts, witness)) =
        lease::facts_witnessed(db, sandbox_id, Some(open.deadline)).await?
    else {
        // The row went away; its lease cascaded with it.
        return Ok(None);
    };
    let opened_at = open.opened_at;
    // A capture recorded after the scan read the lease, the takeover
    // carried forward: the facts' lease is the one the takeover wrote.
    let captured = open.captured
        || facts
            .lease
            .as_ref()
            .and_then(|lease| lease.open.as_ref())
            .is_some_and(|taken| taken.captured);
    let taken = OpenOperation {
        epoch,
        captured,
        ..open
    };
    let repair = if repairs.discard_expired_claims {
        decide_expired(&taken, &facts)
    } else {
        decide_expired_retaining_claims(&taken, &facts)
    };
    let applied = match repair {
        Repair::Converge { to, .. } | Repair::RollBack { to, .. } => {
            let outcome = if matches!(repair, Repair::Converge { .. }) {
                Outcome::Converged
            } else {
                Outcome::RolledBack
            };
            let finalized = match (&facts.stored, to.lifecycle()) {
                (StoredFact::Live(stored), Some(to)) if *stored == to => {
                    lease::close_at_witnessed(db, sandbox_id, epoch, outcome, to, &witness).await?
                }
                _ => false,
            };
            if finalized {
                tracing::info!(
                    %sandbox_id, op, epoch = epoch.get(), repair = repair.label(),
                    to = to.as_str(), "golden lifecycle: repaired"
                );
                repair.label()
            } else {
                // The row, its placement or its node report moved after the
                // repair read them: hold it for an operator rather than
                // guess.
                quarantine(db, sandbox_id, epoch, op, "facts moved during repair").await?
            }
        }
        Repair::RetryDelete { .. } if now > opened_at + repairs.delete_retry_window => {
            quarantine(
                db,
                sandbox_id,
                epoch,
                op,
                "delete still failing past its retry window",
            )
            .await?
        }
        Repair::RetryDelete { .. } => {
            let retry = lease::fenced(sandbox_id, epoch, (repairs.retry_delete.run)(sandbox_id));
            match tokio::time::timeout(deadline.min(DELETE_RETRY_TIMEOUT), retry).await {
                Ok(Ok(())) => {
                    // The finalize removed the row and its lease with it;
                    // a row still standing closes completed.
                    lease::close(db, sandbox_id, epoch, Outcome::Completed).await?;
                    tracing::info!(
                        %sandbox_id, op, epoch = epoch.get(),
                        "golden lifecycle: retried delete finished"
                    );
                    repair.label()
                }
                // The operation stays open under the takeover's deadline,
                // so the next expiry retries it.
                Ok(Err(error)) => {
                    tracing::warn!(
                        %sandbox_id, op, epoch = epoch.get(), %error,
                        "golden lifecycle: retried delete failed; retrying at its deadline"
                    );
                    "retry_delete_failed"
                }
                Err(_) => {
                    tracing::warn!(
                        %sandbox_id, op, epoch = epoch.get(),
                        "golden lifecycle: retried delete outlasted its deadline"
                    );
                    "retry_delete_failed"
                }
            }
        }
        Repair::DiscardCreate { .. } => {
            let Some(discard) = repairs.retry_delete.discard.as_ref() else {
                return Ok(Some(
                    quarantine(db, sandbox_id, epoch, op, "create discard not wired").await?,
                ));
            };
            let discarded = lease::fenced(sandbox_id, epoch, discard(sandbox_id));
            match tokio::time::timeout(deadline.min(DELETE_RETRY_TIMEOUT), discarded).await {
                Ok(Ok(())) => {
                    // The finalize removed the row and its lease with it; a
                    // row still standing closes completed.
                    lease::close(db, sandbox_id, epoch, Outcome::Completed).await?;
                    tracing::info!(
                        %sandbox_id, op, epoch = epoch.get(),
                        "golden lifecycle: discarded expired create"
                    );
                    repair.label()
                }
                // A pod may still be on a node: hold the row for an
                // operator, never Absent and never back to creating.
                Ok(Err(error)) => {
                    tracing::warn!(
                        %sandbox_id, op, epoch = epoch.get(), %error,
                        "golden lifecycle: create discard failed"
                    );
                    quarantine(db, sandbox_id, epoch, op, "create discard failed").await?
                }
                Err(_) => {
                    quarantine(
                        db,
                        sandbox_id,
                        epoch,
                        op,
                        "create discard outlasted its deadline",
                    )
                    .await?
                }
            }
        }
        Repair::ReleaseLegacyCreated { .. } => {
            let created = SandboxLifecycle::Created;
            if lease::close_at_witnessed(
                db,
                sandbox_id,
                epoch,
                Outcome::RolledBack,
                created,
                &witness,
            )
            .await?
            {
                tracing::info!(
                    %sandbox_id, op, epoch = epoch.get(), repair = repair.label(),
                    "golden lifecycle: released an operation on a legacy created row"
                );
                repair.label()
            } else {
                quarantine(db, sandbox_id, epoch, op, "facts moved during repair").await?
            }
        }
        // decide_expired never names the legacy discard: it's for a row
        // with no operation open, which this pass doesn't read.
        Repair::Quarantine { .. } | Repair::OperatorHold | Repair::DiscardLegacyCreated => {
            quarantine(
                db,
                sandbox_id,
                epoch,
                op,
                "facts show neither target nor origin",
            )
            .await?
        }
    };
    Ok(Some(applied))
}

async fn quarantine(
    db: &Db,
    sandbox_id: SandboxId,
    epoch: Epoch,
    op: &str,
    why: &str,
) -> Result<&'static str, LeaseError> {
    let reason = format!("expired {op}: {why}");
    if !lease::quarantine(db, sandbox_id, epoch, &reason).await? {
        tracing::warn!(%sandbox_id, epoch = epoch.get(), "golden lifecycle: quarantine fenced out");
    } else {
        tracing::warn!(%sandbox_id, op, epoch = epoch.get(), %reason, "golden lifecycle: quarantined");
    }
    Ok("quarantine")
}
