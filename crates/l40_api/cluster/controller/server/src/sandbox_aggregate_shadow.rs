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
//! It runs on the elected leader only (`run_reconcilers`).

use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};

use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_aggregate_model::{
    CasOutcome, Command, CreateOutcome, DriveError, DriveOutcome, EdgeKind, Outcome,
    SandboxDocument, SandboxDocumentStore, StoredLifecycle, apply, classify, drive,
};
use pplx_space_sandbox_aggregate_store::{
    DocumentStoreError, PgDocumentStore, StoredDocument, documents_by_ids,
};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::StoredSandboxLifecycle;
use pplx_space_sandbox_store::aggregate_shadow_source::{ShadowSourceRow, shadow_source_page};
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
    /// Documents this code can't read (a newer schema, say); held as they
    /// are.
    pub(crate) undecodable: u64,
    /// Documents that still differ from their row after the tick.
    pub(crate) mismatched: u64,
    /// Lifecycle changes mirrored, by how the aggregate explains them.
    pub(crate) edges: BTreeMap<(StoredLifecycle, StoredLifecycle, EdgeKind), u64>,
    /// Documents by golden-state cell.
    pub(crate) census: BTreeMap<&'static str, u64>,
}

impl TickReport {
    fn edges_of(&self, kind: EdgeKind) -> u64 {
        self.edges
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
            undecodable = self.undecodable,
            mismatched = self.mismatched,
            edges_direct = self.edges_of(EdgeKind::Direct),
            edges_skipped = self.edges_of(EdgeKind::Skipped),
            edges_repair = self.edges_of(EdgeKind::Repair),
            edges_illegal = self.edges_of(EdgeKind::Illegal),
            unexplained = %unexplained,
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
    let mut interval = tokio::time::interval(config.tick);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = interval.tick() => {
                let started = Instant::now();
                match tick(&store, config.page_size, OffsetDateTime::now_utc).await {
                    Ok(report) => report.log(started.elapsed()),
                    Err(error) => tracing::warn!(
                        error = %error,
                        "sandbox aggregate shadow tick failed"
                    ),
                }
            }
            _ = shutdown_token.cancelled() => {
                tracing::info!("sandbox aggregate shadow follower stopping");
                return;
            }
        }
    }
}

/// Mirror every `sandboxes` row into its document once.
pub(crate) async fn tick(
    store: &PgDocumentStore,
    page_size: u32,
    now: impl Fn() -> OffsetDateTime,
) -> Result<TickReport, DocumentStoreError> {
    let mut report = TickReport::default();
    let mut after = None;
    loop {
        let rows = shadow_source_page(store.db(), after, page_size).await?;
        let Some(last) = rows.last() else {
            break;
        };
        after = Some(last.id);
        let ids: Vec<SandboxId> = rows.iter().map(|row| row.id).collect();
        let mut documents: HashMap<SandboxId, StoredDocument> = documents_by_ids(store.db(), &ids)
            .await?
            .into_iter()
            .collect();
        for row in &rows {
            report.rows += 1;
            mirror(store, row, documents.remove(&row.id), now(), &mut report).await?;
        }
        if rows.len() < usize::try_from(page_size).unwrap_or(usize::MAX) {
            break;
        }
    }
    Ok(report)
}

fn stored_lifecycle(stored: StoredSandboxLifecycle) -> StoredLifecycle {
    match stored {
        StoredSandboxLifecycle::Live(lifecycle) => StoredLifecycle::Live(lifecycle),
        StoredSandboxLifecycle::Deleted => StoredLifecycle::Deleted,
    }
}

async fn mirror(
    store: &PgDocumentStore,
    row: &ShadowSourceRow,
    stored: Option<StoredDocument>,
    now: OffsetDateTime,
    report: &mut TickReport,
) -> Result<(), DocumentStoreError> {
    let Ok(lifecycle) = row.lifecycle.as_ref().map(|l| stored_lifecycle(*l)) else {
        report.unparsed += 1;
        return Ok(());
    };
    let observe = Command::Observe {
        lifecycle,
        node: row.active_node_id,
        changed_at: row.lifecycle_changed_at,
    };
    let current = match stored {
        Some(Ok(current)) => current,
        Some(Err(error)) => {
            report.undecodable += 1;
            *report.census.entry(error.as_str()).or_default() += 1;
            return Ok(());
        }
        None => {
            let first =
                SandboxDocument::observed(lifecycle, row.active_node_id, row.lifecycle_changed_at);
            match store.create(row.id, &first).await? {
                CreateOutcome::Created => {
                    report.created += 1;
                    count(report, &first, lifecycle, now);
                    return Ok(());
                }
                CreateOutcome::Exists(current) => current,
            }
        }
    };
    let written = match apply(&current, &observe, now) {
        Ok(Outcome::Unchanged) => {
            report.unchanged += 1;
            Some(current.document)
        }
        Ok(Outcome::Write { document, edge }) => {
            match store
                .compare_and_set(row.id, current.version, &document)
                .await?
            {
                CasOutcome::Written(_) => {
                    report.mirrored += 1;
                    record_edge(report, row.id, edge.map(|e| (e.from, e.to, e.kind)));
                    Some(document)
                }
                CasOutcome::Stale { .. } => {
                    report.conflicts += 1;
                    retry(store, row.id, &observe, now, report).await?
                }
            }
        }
        Err(refusal) => {
            tracing::warn!(sandbox_id = %row.id, %refusal, "shadow observation refused");
            Some(current.document)
        }
    };
    if let Some(written) = written {
        count(report, &written, lifecycle, now);
    }
    Ok(())
}

/// After a lost compare-and-set, mirror through the model's loop, which
/// re-reads and re-applies. Returns the document as it stands, if any.
async fn retry(
    store: &PgDocumentStore,
    id: SandboxId,
    observe: &Command,
    now: OffsetDateTime,
    report: &mut TickReport,
) -> Result<Option<SandboxDocument>, DocumentStoreError> {
    match drive(store, id, observe, now, RETRIES).await {
        Ok(DriveOutcome::Written {
            document,
            edge,
            conflicts,
            ..
        }) => {
            report.mirrored += 1;
            report.conflicts += u64::from(conflicts);
            record_edge(report, id, edge.map(|e| (e.from, e.to, e.kind)));
            return Ok(Some(document));
        }
        Ok(DriveOutcome::Unchanged { conflicts, .. }) => {
            report.unchanged += 1;
            report.conflicts += u64::from(conflicts);
        }
        Ok(DriveOutcome::Refused {
            refusal, conflicts, ..
        }) => {
            report.conflicts += u64::from(conflicts);
            tracing::warn!(sandbox_id = %id, %refusal, "shadow observation refused");
        }
        Err(DriveError::Store(error)) => return Err(error),
        Err(error) => tracing::warn!(sandbox_id = %id, %error, "shadow mirror gave up"),
    }
    Ok(store.load(id).await?.map(|current| current.document))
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
