//! Shadow follower for the sandbox aggregate prototype
//! (`docs/transmuter/c2-sandbox-aggregate/README.md`).
//!
//! Off by default (`SPACE_SANDBOX_AGGREGATE_SHADOW_ENABLED`). When on, each
//! tick reads every `sandboxes` row a page at a time and mirrors its stored
//! lifecycle and node into the sandbox's document in `sandbox_documents`,
//! through the aggregate's own compare-and-set path
//! ([`pplx_space_sandbox_aggregate_model::apply`] with `Command::Observe`).
//! It compares as it goes: each lifecycle change a legacy writer made is
//! sorted by whether the aggregate's operations explain it
//! ([`EdgeKind`]), and each document is classified into its golden-state
//! cell. The tick logs both.
//!
//! It writes only `sandbox_documents` and decides nothing: no other loop or
//! path reads the documents, so turning it on or off changes no behavior.
//! It runs on the elected leader only (`run_reconcilers`) and stops between
//! rows when leadership ends. Each tick also deletes a bounded number of
//! documents whose `sandboxes` row tombstone retention removed.
//!
//! A scan sees each row's lifecycle at the scan, so a transition that
//! starts and finishes between two ticks is invisible to it. Each tick also
//! heartbeats and drains the lifecycle change feed
//! ([`pplx_space_sandbox_aggregate_store::feed`]), which the database
//! appends every lifecycle change to while the follower heartbeats, and
//! sorts each change it drains the same way ([`TickReport::feed_edges`]).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::{Duration, Instant};

use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_aggregate_model::lifecycle_graph::classify_edge;
use pplx_space_sandbox_aggregate_model::{
    CasOutcome, Command, CreateOutcome, EdgeKind, Outcome, SandboxDocument, SandboxDocumentStore,
    StoredLifecycle, Versioned, apply, classify,
};
use pplx_space_sandbox_aggregate_store::feed::{
    LifecycleChange, drain_lifecycle_changes, heartbeat_feed_consumer,
};
use pplx_space_sandbox_aggregate_store::{
    DocumentStoreError, PgDocumentStore, StoredDocument, delete_documents, document_ids_high_water,
    document_ids_page, documents_by_ids,
};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::StoredSandboxLifecycle;
use pplx_space_sandbox_store::aggregate_shadow_source::{
    ShadowSourceRow, existing_sandbox_ids, shadow_source_high_water, shadow_source_page,
    shadow_source_row,
};
use time::OffsetDateTime;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

use crate::env_config::EnvConfig;

pub(crate) const ENABLED_ENV: &str = "SPACE_SANDBOX_AGGREGATE_SHADOW_ENABLED";
pub(crate) const TICK_ENV: &str = "SPACE_SANDBOX_AGGREGATE_SHADOW_TICK_SECS";
const DEFAULT_TICK: Duration = Duration::from_secs(5);
const PAGE_SIZE: u32 = 500;
/// Compare-and-sets a mirror retries after losing one, within a tick.
const RETRIES: u32 = 3;
/// Pages of feed changes a tick drains at most; the rest wait for the next.
const FEED_PAGES: u32 = 20;
/// How often the follower heartbeats the feed between ticks, well inside
/// the trigger's five-minute expiry, so a tick longer than that (a long
/// configured tick, or a first backfill) leaves no gap in the feed.
const FEED_HEARTBEAT: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Config {
    pub(crate) enabled: bool,
    pub(crate) tick: Duration,
    pub(crate) page_size: u32,
}

impl Config {
    pub(crate) fn from_env() -> Self {
        Self::from_environment(&pplx_space_env_vars::ProcessEnvironment)
    }

    pub(crate) fn from_environment(env: &dyn pplx_space_env_vars::Environment) -> Self {
        let env = EnvConfig(env);
        Self {
            enabled: env.flag(ENABLED_ENV, false),
            tick: env.duration_secs(TICK_ENV, DEFAULT_TICK),
            page_size: PAGE_SIZE,
        }
    }
}

/// What one tick saw and did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct TickReport {
    /// `sandboxes` rows read.
    pub(crate) rows: u64,
    /// Rows whose lifecycle text isn't a stored lifecycle; not mirrored.
    pub(crate) unparsed: u64,
    /// Documents created for rows that had none.
    pub(crate) created: u64,
    /// Documents rewritten to mirror a changed row.
    pub(crate) mirrored: u64,
    /// Documents that already matched their row.
    pub(crate) unchanged: u64,
    /// Compare-and-sets lost to another writer.
    pub(crate) conflicts: u64,
    /// Rows re-read before a write because the paged read predates the
    /// document read.
    pub(crate) rereads: u64,
    /// Rows removed after the page read (found gone by a later read); not
    /// mirrored or counted.
    pub(crate) vanished: u64,
    /// Documents deleted because their `sandboxes` row is gone.
    pub(crate) pruned: u64,
    /// The tick stopped early on shutdown or lost leadership.
    pub(crate) cancelled: bool,
    /// Documents this code can't read (a newer schema, say); held as they
    /// are.
    pub(crate) undecodable: u64,
    /// Documents that still differ from their row after the tick.
    pub(crate) mismatched: u64,
    /// Rows whose mirror lost every compare-and-set retry this tick; their
    /// document isn't known to match and isn't in the census.
    pub(crate) unresolved: u64,
    /// Lifecycle changes mirrored, by how the aggregate explains them.
    pub(crate) edges: BTreeMap<(StoredLifecycle, StoredLifecycle, EdgeKind), u64>,
    /// Documents by golden-state cell.
    pub(crate) census: BTreeMap<&'static str, u64>,
    /// Feed changes drained.
    pub(crate) feed_changes: u64,
    /// Feed changes an enforced step made.
    pub(crate) feed_enforced: u64,
    /// Every lifecycle change the feed recorded, by how the aggregate's
    /// graph explains the edge, including ones no scan saw.
    pub(crate) feed_edges: BTreeMap<(StoredLifecycle, StoredLifecycle, EdgeKind), u64>,
}

impl TickReport {
    fn edges_of(&self, kind: EdgeKind) -> u64 {
        Self::of(&self.edges, kind)
    }

    fn feed_edges_of(&self, kind: EdgeKind) -> u64 {
        Self::of(&self.feed_edges, kind)
    }

    fn of(
        edges: &BTreeMap<(StoredLifecycle, StoredLifecycle, EdgeKind), u64>,
        kind: EdgeKind,
    ) -> u64 {
        edges
            .iter()
            .filter(|((_, _, k), _)| *k == kind)
            .map(|(_, n)| n)
            .sum()
    }

    fn log(&self, elapsed: Duration) {
        let census = self
            .census
            .iter()
            .map(|(cell, n)| format!("{cell}={n}"))
            .collect::<Vec<_>>()
            .join(",");
        let unexplained = self
            .edges
            .iter()
            .filter(|((_, _, k), _)| matches!(k, EdgeKind::Repair | EdgeKind::Illegal))
            .map(|((from, to, k), n)| format!("{from}->{to}:{}={n}", k.as_str()))
            .collect::<Vec<_>>()
            .join(",");
        tracing::info!(
            rows = self.rows,
            unparsed = self.unparsed,
            created = self.created,
            mirrored = self.mirrored,
            unchanged = self.unchanged,
            conflicts = self.conflicts,
            rereads = self.rereads,
            vanished = self.vanished,
            pruned = self.pruned,
            cancelled = self.cancelled,
            undecodable = self.undecodable,
            mismatched = self.mismatched,
            unresolved = self.unresolved,
            edges_direct = self.edges_of(EdgeKind::Direct),
            edges_skipped = self.edges_of(EdgeKind::Skipped),
            edges_repair = self.edges_of(EdgeKind::Repair),
            edges_missed = self.edges_of(EdgeKind::Missed),
            edges_illegal = self.edges_of(EdgeKind::Illegal),
            unexplained = %unexplained,
            feed_changes = self.feed_changes,
            feed_enforced = self.feed_enforced,
            feed_direct = self.feed_edges_of(EdgeKind::Direct),
            feed_skipped = self.feed_edges_of(EdgeKind::Skipped),
            feed_repair = self.feed_edges_of(EdgeKind::Repair),
            feed_missed = self.feed_edges_of(EdgeKind::Missed),
            feed_illegal = self.feed_edges_of(EdgeKind::Illegal),
            census = %census,
            elapsed_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
            "sandbox aggregate shadow tick"
        );
    }
}

pub(crate) async fn run(config: Config, db: Db, shutdown_token: CancellationToken) {
    let store = PgDocumentStore::new(db);
    tracing::info!(
        tick_secs = config.tick.as_secs(),
        page_size = config.page_size,
        "starting sandbox aggregate shadow follower"
    );
    // The heartbeat runs beside the ticks, not between them: a tick that
    // waits on a row lock or prunes for minutes would otherwise let the
    // feed's consumer go stale and the trigger stop recording changes.
    // Both stop when leadership ends.
    tokio::join!(
        heartbeat_feed(&store, &shutdown_token),
        follow(&store, &config, &shutdown_token),
    );
    tracing::info!("sandbox aggregate shadow follower stopping");
}

/// Heartbeat the feed's consumer every [`FEED_HEARTBEAT`] until `stop`.
async fn heartbeat_feed(store: &PgDocumentStore, stop: &CancellationToken) {
    let mut heartbeat = tokio::time::interval(FEED_HEARTBEAT);
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = heartbeat.tick() => {
                let beat = heartbeat_feed_consumer(store.db());
                tokio::select! {
                    result = beat => {
                        if let Err(error) = result {
                            tracing::warn!(
                                error = %error,
                                "sandbox aggregate feed heartbeat failed"
                            );
                        }
                    }
                    _ = stop.cancelled() => return,
                }
            }
            _ = stop.cancelled() => return,
        }
    }
}

/// Run a tick every `config.tick` until `stop`.
async fn follow(store: &PgDocumentStore, config: &Config, stop: &CancellationToken) {
    let mut interval = tokio::time::interval(config.tick);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = interval.tick() => {
                let started = Instant::now();
                match tick(store, config.page_size, stop, OffsetDateTime::now_utc).await {
                    Ok(report) => report.log(started.elapsed()),
                    Err(error) => tracing::warn!(
                        error = %error,
                        "sandbox aggregate shadow tick failed"
                    ),
                }
            }
            _ = stop.cancelled() => return,
        }
    }
}

/// Mirror every `sandboxes` row into its document once, then prune up to a
/// page of documents whose row is gone. Stops between rows once `cancel`
/// fires, so a former leader stops writing promptly.
///
/// The scan stops at the highest id read when the tick starts. Ids are
/// time-ordered, so sandboxes created during the scan sort after it and
/// wait for the next tick; sustained creation can't keep a tick from
/// finishing.
pub(crate) async fn tick(
    store: &PgDocumentStore,
    page_size: u32,
    cancel: &CancellationToken,
    now: impl Fn() -> OffsetDateTime,
) -> Result<TickReport, DocumentStoreError> {
    let started = Instant::now();
    let mut report = TickReport::default();
    match scan(store, page_size, cancel, now, &mut report).await {
        Ok(()) => Ok(report),
        Err(error) => {
            // The feed's changes were deleted as they drained, before the
            // scan failed: report them, or they're gone.
            if report.feed_changes > 0 {
                report.log(started.elapsed());
            }
            Err(error)
        }
    }
}

async fn scan(
    store: &PgDocumentStore,
    page_size: u32,
    cancel: &CancellationToken,
    now: impl Fn() -> OffsetDateTime,
    report: &mut TickReport,
) -> Result<(), DocumentStoreError> {
    drain_feed(store, page_size, cancel, report).await?;
    let mut after = None;
    let high_water = shadow_source_high_water(store.db()).await?;
    while let Some(upper) = high_water {
        // Each page heartbeats the feed too, so a long scan keeps it on.
        if stopped(cancel, report) {
            return Ok(());
        }
        heartbeat_feed_consumer(store.db()).await?;
        let mut rows = shadow_source_page(store.db(), after, page_size).await?;
        let full = rows.len() >= usize::try_from(page_size).unwrap_or(usize::MAX);
        rows.retain(|row| row.id <= upper);
        let Some(last) = rows.last() else {
            break;
        };
        let reached = last.id >= upper;
        after = Some(last.id);
        if mirror_page(store, &rows, cancel, now(), report).await? {
            return Ok(());
        }
        if reached || !full {
            break;
        }
    }
    prune(store, page_size, cancel, report).await?;
    Ok(())
}

/// Mirror one page of rows. Reads the page's documents, then which of
/// those rows still exist: a row removed after the page read whose
/// document still matches would otherwise be counted without any write
/// re-reading it, and then pruned. Rows with no document are re-read by
/// the create path. Returns `true` when `cancel` stopped it.
pub(crate) async fn mirror_page(
    store: &PgDocumentStore,
    rows: &[ShadowSourceRow],
    cancel: &CancellationToken,
    now: OffsetDateTime,
    report: &mut TickReport,
) -> Result<bool, DocumentStoreError> {
    let ids: Vec<SandboxId> = rows.iter().map(|row| row.id).collect();
    let mut documents: HashMap<SandboxId, StoredDocument> = documents_by_ids(store.db(), &ids)
        .await?
        .into_iter()
        .collect();
    let mirrored: Vec<SandboxId> = documents.keys().copied().collect();
    let existing: HashSet<SandboxId> = existing_sandbox_ids(store.db(), &mirrored)
        .await?
        .into_iter()
        .collect();
    for row in rows {
        if cancel.is_cancelled() {
            report.cancelled = true;
            return Ok(true);
        }
        report.rows += 1;
        let stored = documents.remove(&row.id);
        if stored.is_some() && !existing.contains(&row.id) {
            // Gone since the page read; pruning removes the document.
            report.vanished += 1;
            continue;
        }
        mirror(store, row, stored, cancel, now, report).await?;
    }
    Ok(false)
}

/// Delete up to `limit` documents whose `sandboxes` row is gone (tombstone
/// retention removed it). Sandbox ids aren't reused, so a row found missing
/// stays missing and the delete can't race a new mirror of it. The walk
/// stops at the highest id with a document when it starts, so documents
/// mirrored while it runs can't keep it going.
async fn prune(
    store: &PgDocumentStore,
    limit: u32,
    cancel: &CancellationToken,
    report: &mut TickReport,
) -> Result<(), DocumentStoreError> {
    let Some(upper) = document_ids_high_water(store.db()).await? else {
        return Ok(());
    };
    let mut after = None;
    let budget = u64::from(limit);
    while report.pruned < budget {
        if cancel.is_cancelled() {
            report.cancelled = true;
            return Ok(());
        }
        let mut ids = document_ids_page(store.db(), after, limit).await?;
        let Some(&last) = ids.last() else {
            break;
        };
        let full_page = ids.len() == usize::try_from(limit).unwrap_or(usize::MAX);
        ids.retain(|id| *id <= upper);
        after = Some(last);
        let existing: HashSet<SandboxId> = existing_sandbox_ids(store.db(), &ids)
            .await?
            .into_iter()
            .collect();
        let gone: Vec<SandboxId> = ids
            .iter()
            .copied()
            .filter(|id| !existing.contains(id))
            .take(usize::try_from(budget - report.pruned).unwrap_or(usize::MAX))
            .collect();
        if !gone.is_empty() {
            // Leadership may have ended during the reads above.
            if cancel.is_cancelled() {
                report.cancelled = true;
                break;
            }
            report.pruned += delete_documents(store.db(), &gone).await?;
        }
        if !full_page || last >= upper {
            break;
        }
    }
    Ok(())
}

fn stored_lifecycle(stored: StoredSandboxLifecycle) -> StoredLifecycle {
    match stored {
        StoredSandboxLifecycle::Live(lifecycle) => StoredLifecycle::Live(lifecycle),
        StoredSandboxLifecycle::Deleted => StoredLifecycle::Deleted,
    }
}

fn observation(row: &ShadowSourceRow) -> Option<(StoredLifecycle, Command)> {
    let lifecycle = stored_lifecycle(*row.lifecycle.as_ref().ok()?);
    Some((
        lifecycle,
        Command::Observe {
            lifecycle,
            node: row.active_node_id,
            changed_at: row.lifecycle_changed_at,
        },
    ))
}

/// What one attempt to mirror a row into a read document came to.
enum Attempt {
    /// Settled: the document as it now stands, and the row lifecycle it was
    /// compared with.
    Done(SandboxDocument, StoredLifecycle),
    /// Lost the compare-and-set to another writer.
    Lost,
    /// The row vanished or stopped parsing after the page read; there's
    /// nothing to compare or classify.
    Skipped,
}

/// Mirror `row` into its document. `stored` is the document as read with
/// the row's page.
///
/// Writes are fenced by read order, not by the row's timestamps: every
/// write re-reads the row after the document it replaces was read, and
/// compare-and-sets on that document's version. A write at version N+1
/// therefore saw a row read after version N committed, which itself saw a
/// row read after N-1, so the document only moves forward through the
/// row's history, node-only changes included. The paged row only decides
/// whether anything needs writing.
///
/// `cancel` is checked again before every write and retry, since the
/// reads before them can outlast leadership.
pub(crate) async fn mirror(
    store: &PgDocumentStore,
    row: &ShadowSourceRow,
    stored: Option<StoredDocument>,
    cancel: &CancellationToken,
    now: OffsetDateTime,
    report: &mut TickReport,
) -> Result<(), DocumentStoreError> {
    let Some((lifecycle, observe)) = observation(row) else {
        report.unparsed += 1;
        return Ok(());
    };
    // `raced`: another follower created the document after this one's read
    // of the row, so the row is re-read after that document, as after a
    // lost compare-and-set, instead of trusting the page.
    let (current, raced) = match stored {
        Some(Ok(current)) => (current, false),
        Some(Err(error)) => {
            report.undecodable += 1;
            *report.census.entry(error.as_str()).or_default() += 1;
            return Ok(());
        }
        None => {
            // The first version has no earlier document to order after, but
            // the row may have gone since the page read (and its document
            // with it, pruned by another follower): re-read it so a vanished
            // sandbox isn't resurrected.
            report.rereads += 1;
            let Some(fresh) = shadow_source_row(store.db(), row.id).await? else {
                report.vanished += 1;
                return Ok(());
            };
            let Some((lifecycle, _)) = observation(&fresh) else {
                report.unparsed += 1;
                return Ok(());
            };
            let first = SandboxDocument::observed(
                lifecycle,
                fresh.active_node_id,
                fresh.lifecycle_changed_at,
            );
            if stopped(cancel, report) {
                return Ok(());
            }
            match held(store.create(row.id, &first).await, report)? {
                None => return Ok(()),
                Some(CreateOutcome::Created) => {
                    // The re-read and the insert are separate statements:
                    // the row can go between them, and another follower
                    // prune the document a racing create made, so this
                    // insert would resurrect it. A row present after the
                    // insert existed when the document did; a row absent
                    // never comes back, so the document goes.
                    if existing_sandbox_ids(store.db(), &[row.id])
                        .await?
                        .is_empty()
                    {
                        // Leadership can end during the read; the next
                        // leader prunes what this one leaves.
                        if stopped(cancel, report) {
                            return Ok(());
                        }
                        delete_documents(store.db(), &[row.id]).await?;
                        report.vanished += 1;
                        return Ok(());
                    }
                    report.created += 1;
                    count(report, &first, lifecycle, now);
                    return Ok(());
                }
                Some(CreateOutcome::Exists(current)) => (current, true),
            }
        }
    };
    let done = match apply(&current, &observe, now) {
        Ok(Outcome::Unchanged) if !raced => {
            report.unchanged += 1;
            Attempt::Done(current.document, lifecycle)
        }
        _ => attempt(store, row.id, current, cancel, now, report).await?,
    };
    match done {
        Attempt::Done(document, lifecycle) => count(report, &document, lifecycle, now),
        Attempt::Lost => retry(store, row.id, cancel, now, report).await?,
        Attempt::Skipped => {}
    }
    Ok(())
}

/// Re-read the row, now that `current` has been read, and write what it
/// says over `current`.
async fn attempt(
    store: &PgDocumentStore,
    id: SandboxId,
    current: Versioned,
    cancel: &CancellationToken,
    now: OffsetDateTime,
    report: &mut TickReport,
) -> Result<Attempt, DocumentStoreError> {
    report.rereads += 1;
    let Some(row) = shadow_source_row(store.db(), id).await? else {
        // The row is gone; pruning removes the document.
        report.vanished += 1;
        return Ok(Attempt::Skipped);
    };
    let Some((lifecycle, observe)) = observation(&row) else {
        report.unparsed += 1;
        return Ok(Attempt::Skipped);
    };
    match apply(&current, &observe, now) {
        Ok(Outcome::Unchanged) => {
            report.unchanged += 1;
            Ok(Attempt::Done(current.document, lifecycle))
        }
        Ok(Outcome::Write { document, edge }) => {
            if stopped(cancel, report) {
                return Ok(Attempt::Skipped);
            }
            match store
                .compare_and_set(id, current.version, &document)
                .await?
            {
                CasOutcome::Written(_) => {
                    report.mirrored += 1;
                    record_edge(report, id, edge.map(|e| (e.from, e.to, e.kind)));
                    Ok(Attempt::Done(document, lifecycle))
                }
                CasOutcome::Stale { .. } => {
                    report.conflicts += 1;
                    Ok(Attempt::Lost)
                }
            }
        }
        Err(refusal) => {
            tracing::warn!(sandbox_id = %id, %refusal, "shadow observation refused");
            Ok(Attempt::Done(current.document, lifecycle))
        }
    }
}

/// After a lost compare-and-set, re-read the document, then the row, and
/// try again.
async fn retry(
    store: &PgDocumentStore,
    id: SandboxId,
    cancel: &CancellationToken,
    now: OffsetDateTime,
    report: &mut TickReport,
) -> Result<(), DocumentStoreError> {
    for _ in 0..RETRIES {
        if stopped(cancel, report) {
            return Ok(());
        }
        let current = match held(store.load(id).await, report)? {
            Some(Some(current)) => current,
            // Pruned by another follower: its row is gone.
            Some(None) => {
                report.vanished += 1;
                return Ok(());
            }
            None => return Ok(()),
        };
        match attempt(store, id, current, cancel, now, report).await? {
            Attempt::Done(document, lifecycle) => {
                count(report, &document, lifecycle, now);
                return Ok(());
            }
            Attempt::Skipped => return Ok(()),
            Attempt::Lost => {}
        }
    }
    tracing::warn!(sandbox_id = %id, retries = RETRIES, "shadow mirror gave up for this tick");
    report.unresolved += 1;
    Ok(())
}

/// Whether `cancel` has fired; marks the report cancelled when it has.
fn stopped(cancel: &CancellationToken, report: &mut TickReport) -> bool {
    if cancel.is_cancelled() {
        report.cancelled = true;
    }
    report.cancelled
}

/// A document another writer stored in a schema this code can't read (a
/// newer follower's, during a mixed-version rollout) is held and counted,
/// as on the bulk read, rather than failing the tick. Database errors still
/// fail it.
fn held<T>(
    result: Result<T, DocumentStoreError>,
    report: &mut TickReport,
) -> Result<Option<T>, DocumentStoreError> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(DocumentStoreError::Decode { sandbox_id, source }) => {
            tracing::warn!(%sandbox_id, error = %source, "holding a sandbox document this code can't read");
            report.undecodable += 1;
            *report.census.entry(source.as_str()).or_default() += 1;
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

/// Heartbeat the feed, then drain up to [`FEED_PAGES`] pages of it into the
/// report. Heartbeating first keeps the trigger appending for the next
/// five minutes, so a change between two ticks isn't lost.
async fn drain_feed(
    store: &PgDocumentStore,
    page_size: u32,
    cancel: &CancellationToken,
    report: &mut TickReport,
) -> Result<(), DocumentStoreError> {
    // A former leader neither keeps the feed on nor deletes from it.
    if stopped(cancel, report) {
        return Ok(());
    }
    heartbeat_feed_consumer(store.db()).await?;
    let limit = i64::from(page_size);
    for _ in 0..FEED_PAGES {
        if stopped(cancel, report) {
            return Ok(());
        }
        let changes = drain_lifecycle_changes(store.db(), limit).await?;
        let drained = changes.len();
        for change in changes {
            record_change(report, &change);
        }
        if i64::try_from(drained).unwrap_or(i64::MAX) < limit {
            break;
        }
    }
    Ok(())
}

fn record_change(report: &mut TickReport, change: &LifecycleChange) {
    report.feed_changes += 1;
    if change.enforced {
        report.feed_enforced += 1;
    }
    let parse = |value: &str| {
        value
            .parse::<StoredSandboxLifecycle>()
            .ok()
            .map(stored_lifecycle)
    };
    let (Some(from), Some(to)) = (parse(&change.from), parse(&change.to)) else {
        report.unparsed += 1;
        return;
    };
    let kind = classify_edge(from, to);
    if !change.enforced && matches!(kind, EdgeKind::Repair | EdgeKind::Illegal) {
        tracing::info!(
            sandbox_id = %change.sandbox_id,
            from = %from,
            to = %to,
            edge = kind.as_str(),
            "fed lifecycle change the aggregate's graph doesn't explain"
        );
    }
    *report.feed_edges.entry((from, to, kind)).or_default() += 1;
}

fn record_edge(
    report: &mut TickReport,
    id: SandboxId,
    edge: Option<(StoredLifecycle, StoredLifecycle, EdgeKind)>,
) {
    let Some((from, to, kind)) = edge else {
        return;
    };
    if matches!(kind, EdgeKind::Repair | EdgeKind::Illegal) {
        tracing::info!(
            sandbox_id = %id,
            from = %from,
            to = %to,
            edge = kind.as_str(),
            "legacy lifecycle change the aggregate's operations don't explain"
        );
    }
    *report.edges.entry((from, to, kind)).or_default() += 1;
}

fn count(
    report: &mut TickReport,
    doc: &SandboxDocument,
    row: StoredLifecycle,
    now: OffsetDateTime,
) {
    if doc.lifecycle != row {
        report.mismatched += 1;
    }
    *report
        .census
        .entry(classify(doc, now).as_str())
        .or_default() += 1;
}

#[cfg(test)]
mod tests;
