
// ---------------------------------------------------------------------------
// Perf-harness fix prototype, appended by scripts/prepare-trees.py; not on the
// C2 branch. The branch's tick reads every `sandboxes` row and walks every
// document each tick, so its cost grows with the fleet, and it drains at most
// FEED_PAGES pages of the feed, so a fleet that changes faster than that grows
// the feed without bound. This tick is driven by the feed instead: it drains
// all of it and mirrors only the sandboxes it names, then walks a bounded
// slice of the full scan and of the prune from where the last tick stopped.
// The slices still reach every row (node-only changes and anything the feed
// missed while it was off), one bounded piece per tick.
// ---------------------------------------------------------------------------

/// Where the incremental tick's scan and prune walks stand between ticks.
#[derive(Debug, Default)]
pub(crate) struct Cursors {
    pub(crate) sweep: Option<SandboxId>,
    pub(crate) prune: Option<SandboxId>,
}

/// Feed pages one incremental tick drains at most (500 rows each).
const INCREMENTAL_FEED_PAGES: u32 = 2000;

pub(crate) async fn tick_incremental(
    store: &PgDocumentStore,
    page_size: u32,
    sweep_pages: u32,
    cursors: &mut Cursors,
    cancel: &CancellationToken,
    now: impl Fn() -> OffsetDateTime,
) -> Result<TickReport, DocumentStoreError> {
    let mut report = TickReport::default();
    if stopped(cancel, &mut report) {
        return Ok(report);
    }
    heartbeat_feed_consumer(store.db()).await?;
    let limit = i64::from(page_size);
    let mut named = std::collections::BTreeSet::new();
    for _ in 0..INCREMENTAL_FEED_PAGES {
        if stopped(cancel, &mut report) {
            return Ok(report);
        }
        let changes = drain_lifecycle_changes(store.db(), limit).await?;
        let drained = changes.len();
        for change in &changes {
            record_change(&mut report, change);
            named.insert(change.sandbox_id);
        }
        if i64::try_from(drained).unwrap_or(i64::MAX) < limit {
            break;
        }
    }
    let named: Vec<SandboxId> = named.into_iter().collect();
    for chunk in named.chunks(usize::try_from(page_size).unwrap_or(500)) {
        let rows = perf_source_rows(store, chunk).await?;
        if mirror_page(store, &rows, cancel, now(), &mut report).await? {
            return Ok(report);
        }
    }
    for _ in 0..sweep_pages {
        if stopped(cancel, &mut report) {
            return Ok(report);
        }
        let rows = shadow_source_page(store.db(), cursors.sweep, page_size).await?;
        let full = rows.len() >= usize::try_from(page_size).unwrap_or(usize::MAX);
        cursors.sweep = if full { rows.last().map(|row| row.id) } else { None };
        if mirror_page(store, &rows, cancel, now(), &mut report).await? {
            return Ok(report);
        }
        if !full {
            break;
        }
    }
    let ids = document_ids_page(store.db(), cursors.prune, page_size).await?;
    let full = ids.len() >= usize::try_from(page_size).unwrap_or(usize::MAX);
    cursors.prune = if full { ids.last().copied() } else { None };
    let existing: HashSet<SandboxId> = existing_sandbox_ids(store.db(), &ids)
        .await?
        .into_iter()
        .collect();
    let gone: Vec<SandboxId> = ids
        .iter()
        .copied()
        .filter(|id| !existing.contains(id))
        .collect();
    if !gone.is_empty() && !stopped(cancel, &mut report) {
        report.pruned += delete_documents(store.db(), &gone).await?;
    }
    Ok(report)
}

/// The scan's row shape for the given sandboxes (those still there).
async fn perf_source_rows(
    store: &PgDocumentStore,
    ids: &[SandboxId],
) -> Result<Vec<ShadowSourceRow>, DocumentStoreError> {
    use pplx_space_postgres_pool::Executor as _;
    let ids: Vec<uuid::Uuid> = ids.iter().map(|id| id.as_uuid()).collect();
    let rows: Vec<(uuid::Uuid, String, Option<uuid::Uuid>, OffsetDateTime)> = sqlx::query_as(
        "SELECT id, lifecycle, active_node_id, lifecycle_changed_at
           FROM sandboxes
          WHERE id = ANY($1)
          ORDER BY id",
    )
    .bind(ids)
    .fetch_all(store.db().into_sqlx())
    .await
    .map_err(pplx_space_postgres_pool::DbError::from)?;
    Ok(rows
        .into_iter()
        .map(|(id, lifecycle, node, changed_at)| ShadowSourceRow {
            id: SandboxId::from_uuid(id),
            lifecycle: lifecycle.parse(),
            active_node_id: node.map(pplx_space_accounts::NodeId::from_uuid),
            lifecycle_changed_at: changed_at,
        })
        .collect())
}
