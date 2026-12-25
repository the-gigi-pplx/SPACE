//! The golden-lifecycle reconciler: each tick classifies a page of sandboxes
//! (the census) and repairs every operation past its deadline.
//!
//! A repair starts with a takeover, the conditional write that bumps the
//! epoch from the one the scan read. Only one actor wins it, so several API
//! replicas can run this loop: a replica that loses the takeover skips the
//! sandbox. After the takeover the actor that opened the operation holds a
//! stale epoch, and its late completion is rejected.

use std::collections::BTreeMap;
use std::time::Duration;

use pplx_space_golden_lifecycle::classify::{Cell, Repair, StoredFact, classify, decide_expired};
use pplx_space_golden_lifecycle::lease::{Epoch, OpenOperation, Outcome};
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::lifecycle_lease::{self as lease, LeaseError};
use tokio_util::sync::CancellationToken;

use super::Config;

/// What one tick saw and did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TickReport {
    /// Census cells by label: golden, converging, problem.
    pub cells: BTreeMap<&'static str, usize>,
    /// Repairs applied, by label: converge, roll_back, quarantine.
    pub repairs: BTreeMap<&'static str, usize>,
    /// Expired operations another actor moved first.
    pub lost_takeovers: usize,
    /// Rows this release couldn't read, skipped (the larger of the two
    /// scans' counts).
    pub unreadable: usize,
}

/// Runs ticks every `config.reconcile_interval` until `shutdown`.
pub async fn run(db: Db, config: Config, owner: String, shutdown: CancellationToken) {
    tracing::info!(
        op_deadline_secs = config.op_deadline.as_secs(),
        interval_secs = config.reconcile_interval.as_secs(),
        "golden lifecycle: reconciler started"
    );
    loop {
        match tick(&db, &config, &owner).await {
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
pub async fn tick(db: &Db, config: &Config, owner: &str) -> Result<TickReport, LeaseError> {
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
    let expired = lease::expired(db, config.scan_limit).await?;
    // A row this release can't read (a newer release's operation) is left
    // for that release or an operator; the rest are still repaired.
    for (sandbox_id, error) in census.unreadable.iter().chain(&expired.unreadable) {
        tracing::warn!(%sandbox_id, %error, "golden lifecycle: unreadable row skipped");
    }
    report.unreadable = census.unreadable.len().max(expired.unreadable.len());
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
        match repair_expired(db, config.op_deadline, owner, sandbox_id, open).await? {
            Some(label) => *report.repairs.entry(label).or_default() += 1,
            None => report.lost_takeovers += 1,
        }
    }
    Ok(report)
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
    deadline: Duration,
    owner: &str,
    sandbox_id: SandboxId,
    open: OpenOperation,
) -> Result<Option<&'static str>, LeaseError> {
    let superseded = open.epoch;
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
    let repair = decide_expired(&OpenOperation { epoch, ..open }, &facts);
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
        Repair::Quarantine { .. } | Repair::OperatorHold => {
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
