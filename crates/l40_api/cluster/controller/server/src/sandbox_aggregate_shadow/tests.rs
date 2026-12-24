use std::collections::HashMap;
use std::ffi::OsString;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::pg_test_db_with_max_connections;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_aggregate_model::{SandboxDocumentStore, StoredLifecycle};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle as L};
use pplx_space_sandbox_store::StoredSandboxLifecycle;
use pplx_space_sandbox_store::aggregate_shadow_source::shadow_source_row;
use pplx_space_sandbox_test_fixtures::{DbTime, Lifecycle, SandboxSeed, seed_sandbox};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use time::OffsetDateTime;

use super::*;

struct MapEnv(HashMap<&'static str, &'static str>);

impl pplx_space_env_vars::Environment for MapEnv {
    fn var_os(&self, name: &str) -> Option<OsString> {
        self.0.get(name).map(OsString::from)
    }
}

#[test]
fn the_follower_is_off_unless_its_flag_is_on() {
    let off = Config::from_environment(&MapEnv(HashMap::new()));
    assert!(!off.enabled);
    assert_eq!(off.tick, DEFAULT_TICK);
    let on = Config::from_environment(&MapEnv(HashMap::from([
        (ENABLED_ENV, "true"),
        (TICK_ENV, "2"),
    ])));
    assert!(on.enabled);
    assert_eq!(on.tick, Duration::from_secs(2));
}

async fn seed(pool: &PgPool, lifecycle: Lifecycle) -> TestResult<SandboxId> {
    Ok(seed_sandbox(
        pool,
        SandboxSeed {
            lifecycle,
            ..SandboxSeed::default()
        },
    )
    .await?)
}

async fn set_lifecycle(pool: &PgPool, id: SandboxId, lifecycle: &str) -> TestResult {
    sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
        .bind(id.as_uuid())
        .bind(lifecycle)
        .execute(pool)
        .await?;
    Ok(())
}

fn live_token() -> CancellationToken {
    CancellationToken::new()
}

fn census(report: &TickReport, cell: &str) -> u64 {
    report.census.get(cell).copied().unwrap_or(0)
}

#[tokio::test(flavor = "current_thread")]
async fn a_tick_mirrors_rows_and_classifies_the_documents() -> TestResult {
    let db = pg_test_db_with_max_connections(2).await?;
    let pool = &db.pool;
    let started = seed(pool, L::Started.into()).await?;
    let suspending = seed(pool, L::Suspending.into()).await?;
    let deleted = seed(pool, StoredSandboxLifecycle::Deleted.into()).await?;
    seed(pool, Lifecycle::Text("hibernated".into())).await?;
    let store = PgDocumentStore::new(Db::from(pool.clone()));

    let first = tick(&store, 2, &live_token(), OffsetDateTime::now_utc).await?;
    assert_eq!(first.rows, 4);
    assert_eq!(first.unparsed, 1);
    assert_eq!(first.created, 3);
    assert_eq!(first.mismatched, 0);
    assert_eq!(census(&first, "golden"), 2, "{first:?}");
    assert_eq!(census(&first, "converging"), 1, "{first:?}");

    let doc = store.load(suspending).await?.expect("mirrored");
    let op = doc.document.operation.expect("a shadow operation");
    assert_eq!(op.kind.transient(), L::Suspending);
    assert_eq!(op.epoch, doc.version);

    let again = tick(&store, 2, &live_token(), OffsetDateTime::now_utc).await?;
    assert_eq!((again.created, again.mirrored, again.unchanged), (0, 0, 3));

    // Legacy writers move the rows: one skips a transient the follower
    // never saw, one completes, one resurrects a tombstone.
    set_lifecycle(pool, started, "stopped").await?;
    set_lifecycle(pool, suspending, "suspended").await?;
    set_lifecycle(pool, deleted, "started").await?;
    let moved = tick(&store, 2, &live_token(), OffsetDateTime::now_utc).await?;
    assert_eq!(moved.mirrored, 3, "{moved:?}");
    assert_eq!(moved.mismatched, 0);
    let live = StoredLifecycle::Live;
    assert_eq!(
        moved
            .edges
            .get(&(live(L::Started), live(L::Stopped), EdgeKind::Skipped)),
        Some(&1)
    );
    assert_eq!(
        moved
            .edges
            .get(&(live(L::Suspending), live(L::Suspended), EdgeKind::Direct)),
        Some(&1)
    );
    assert_eq!(
        moved.edges.get(&(
            StoredLifecycle::Deleted,
            live(L::Started),
            EdgeKind::Illegal
        )),
        Some(&1)
    );
    let doc = store.load(suspending).await?.expect("mirrored");
    assert_eq!(doc.document.lifecycle, live(L::Suspended));
    assert_eq!(doc.document.operation, None);
    assert_eq!(census(&moved, "golden"), 3, "{moved:?}");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn the_feed_sees_transitions_that_finish_between_two_ticks() -> TestResult {
    let db = pg_test_db_with_max_connections(2).await?;
    let pool = &db.pool;
    let id = seed(pool, L::Started.into()).await?;
    let store = PgDocumentStore::new(Db::from(pool.clone()));
    let first = tick(&store, 500, &live_token(), OffsetDateTime::now_utc).await?;
    assert_eq!(first.feed_changes, 0, "{first:?}");

    // A suspend that starts and finishes between two ticks.
    set_lifecycle(pool, id, "suspending").await?;
    set_lifecycle(pool, id, "suspended").await?;
    let next = tick(&store, 500, &live_token(), OffsetDateTime::now_utc).await?;
    let live = StoredLifecycle::Live;
    // The scan sees one change, which skips the transient.
    assert_eq!(next.edges.len(), 1, "{next:?}");
    assert_eq!(
        next.edges
            .get(&(live(L::Started), live(L::Suspended), EdgeKind::Skipped)),
        Some(&1),
        "{next:?}"
    );
    // The feed sees both edges, each one the graph has.
    assert_eq!((next.feed_changes, next.feed_enforced), (2, 0));
    for (from, to) in [(L::Started, L::Suspending), (L::Suspending, L::Suspended)] {
        assert_eq!(
            next.feed_edges
                .get(&(live(from), live(to), EdgeKind::Direct)),
            Some(&1),
            "{next:?}"
        );
    }
    let again = tick(&store, 500, &live_token(), OffsetDateTime::now_utc).await?;
    assert_eq!(again.feed_changes, 0, "{again:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_followers_mirror_each_change_once() -> TestResult {
    const ROWS: usize = 24;
    let db = pg_test_db_with_max_connections(8).await?;
    let pool = &db.pool;
    let mut ids = Vec::new();
    for _ in 0..ROWS {
        ids.push(seed(pool, L::Started.into()).await?);
    }
    let store = PgDocumentStore::new(Db::from(pool.clone()));
    tick(&store, 500, &live_token(), OffsetDateTime::now_utc).await?;
    for id in &ids {
        set_lifecycle(pool, *id, "suspending").await?;
    }
    let token = live_token();
    let (a, b) = tokio::join!(
        tick(&store, 5, &token, OffsetDateTime::now_utc),
        tick(&store, 7, &token, OffsetDateTime::now_utc)
    );
    let (a, b) = (a?, b?);
    // The version fences the two followers: each change is written exactly
    // once, and the loser of each race re-reads and finds it mirrored.
    assert_eq!(a.mirrored + b.mirrored, u64::try_from(ROWS)?, "{a:?} {b:?}");
    assert_eq!(a.mismatched + b.mismatched, 0);
    for id in &ids {
        let doc = store.load(*id).await?.expect("mirrored");
        // Version 1 is the create. The legacy write's fence (the
        // `sandboxes_aggregate_change` trigger) bumps it once, and the
        // followers mirror it once.
        assert_eq!(
            doc.version.get(),
            3,
            "one fence and one mirror write per change"
        );
        assert_eq!(doc.document.lifecycle, StoredLifecycle::Live(L::Suspending));
    }
    Ok(())
}

/// Hand a follower `row`, read before a newer change another follower has
/// already mirrored, with the document as it now stands.
async fn mirror_stale(
    store: &PgDocumentStore,
    stale: &ShadowSourceRow,
) -> TestResult<(TickReport, Versioned)> {
    let current = store.load(stale.id).await?.expect("mirrored");
    let mut report = TickReport::default();
    mirror(
        store,
        stale,
        Some(Ok(current.clone())),
        &live_token(),
        OffsetDateTime::now_utc(),
        &mut report,
    )
    .await?;
    Ok((report, current))
}

#[tokio::test(flavor = "current_thread")]
async fn a_row_read_before_a_newer_mirror_is_not_applied() -> TestResult {
    let db = pg_test_db_with_max_connections(2).await?;
    let pool = &db.pool;
    let id = seed(pool, L::Started.into()).await?;
    let store = PgDocumentStore::new(Db::from(pool.clone()));
    tick(&store, 10, &live_token(), OffsetDateTime::now_utc).await?;
    // A follower reads the row as `started`...
    let stale = shadow_source_row(pool, id).await?.expect("the row");
    // ...a legacy writer stops it and another follower mirrors that...
    set_lifecycle(pool, id, "stopped").await?;
    tick(&store, 10, &live_token(), OffsetDateTime::now_utc).await?;
    // ...then the first follower applies what it read. It re-reads the row
    // before writing and finds nothing to change.
    let (report, mirrored) = mirror_stale(&store, &stale).await?;
    assert_eq!((report.rereads, report.mirrored), (1, 0), "{report:?}");
    assert_eq!(store.load(id).await?, Some(mirrored));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_stale_node_read_does_not_restore_the_old_node() -> TestResult {
    let db = pg_test_db_with_max_connections(2).await?;
    let pool = &db.pool;
    let node = NodeId::new();
    let id = seed_sandbox(
        pool,
        SandboxSeed {
            lifecycle: L::Suspended.into(),
            active_node_id: Some(node),
            ..SandboxSeed::default()
        },
    )
    .await?;
    let store = PgDocumentStore::new(Db::from(pool.clone()));
    tick(&store, 10, &live_token(), OffsetDateTime::now_utc).await?;
    let stale = shadow_source_row(pool, id).await?.expect("the row");
    // A legacy writer unplaces the suspended sandbox without changing its
    // lifecycle, so `lifecycle_changed_at` doesn't move.
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = NULL WHERE id = $1"
    ))
    .bind(id.as_uuid())
    .execute(pool)
    .await?;
    tick(&store, 10, &live_token(), OffsetDateTime::now_utc).await?;
    let (report, mirrored) = mirror_stale(&store, &stale).await?;
    assert_eq!(mirrored.document.node, None);
    assert_eq!(report.mirrored, 0, "{report:?}");
    assert_eq!(store.load(id).await?, Some(mirrored));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_row_removed_after_its_page_read_is_not_counted() -> TestResult {
    let db = pg_test_db_with_max_connections(2).await?;
    let pool = &db.pool;
    let id = seed(pool, L::Started.into()).await?;
    let store = PgDocumentStore::new(Db::from(pool.clone()));
    tick(&store, 10, &live_token(), OffsetDateTime::now_utc).await?;
    let mut stale = shadow_source_row(pool, id).await?.expect("the row");
    stale.active_node_id = Some(NodeId::new());
    sqlx::query(sql!("DELETE FROM sandboxes WHERE id = $1"))
        .bind(id.as_uuid())
        .execute(pool)
        .await?;
    let (report, _) = mirror_stale(&store, &stale).await?;
    assert_eq!((report.rereads, report.mirrored), (1, 0), "{report:?}");
    assert!(report.census.is_empty(), "{report:?}");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_change_stamped_earlier_than_the_mirror_is_still_followed() -> TestResult {
    let db = pg_test_db_with_max_connections(2).await?;
    let pool = &db.pool;
    let id = seed(pool, L::Started.into()).await?;
    let store = PgDocumentStore::new(Db::from(pool.clone()));
    tick(&store, 10, &live_token(), OffsetDateTime::now_utc).await?;
    // The trigger stamps a transaction's start, so a transaction that began
    // before the mirrored change can commit after it with an older stamp.
    set_lifecycle(pool, id, "stopped").await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle_changed_at = NOW() - INTERVAL '1 hour' WHERE id = $1"
    ))
    .bind(id.as_uuid())
    .execute(pool)
    .await?;
    let report = tick(&store, 10, &live_token(), OffsetDateTime::now_utc).await?;
    assert_eq!((report.mirrored, report.mismatched), (1, 0), "{report:?}");
    let doc = store.load(id).await?.expect("mirrored");
    assert_eq!(doc.document.lifecycle, StoredLifecycle::Live(L::Stopped));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn reentering_a_transient_lifecycle_restarts_its_deadline() -> TestResult {
    let db = pg_test_db_with_max_connections(2).await?;
    let pool = &db.pool;
    let id = seed_sandbox(
        pool,
        SandboxSeed {
            lifecycle: L::Checkpointing.into(),
            lifecycle_changed_at: DbTime::Ago(Duration::from_secs(3600)),
            ..SandboxSeed::default()
        },
    )
    .await?;
    let store = PgDocumentStore::new(Db::from(pool.clone()));
    let first = tick(&store, 10, &live_token(), OffsetDateTime::now_utc).await?;
    assert_eq!(census(&first, "operation_overdue"), 1, "{first:?}");
    // Between ticks the checkpoint finishes and a new one starts.
    set_lifecycle(pool, id, "started").await?;
    set_lifecycle(pool, id, "checkpointing").await?;
    let second = tick(&store, 10, &live_token(), OffsetDateTime::now_utc).await?;
    assert_eq!(second.mirrored, 1, "{second:?}");
    assert_eq!(census(&second, "converging"), 1, "{second:?}");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn documents_of_removed_rows_are_pruned() -> TestResult {
    let db = pg_test_db_with_max_connections(2).await?;
    let pool = &db.pool;
    let kept = seed(pool, L::Started.into()).await?;
    let removed = seed(pool, StoredSandboxLifecycle::Deleted.into()).await?;
    let store = PgDocumentStore::new(Db::from(pool.clone()));
    tick(&store, 10, &live_token(), OffsetDateTime::now_utc).await?;
    sqlx::query(sql!("DELETE FROM sandboxes WHERE id = $1"))
        .bind(removed.as_uuid())
        .execute(pool)
        .await?;
    let report = tick(&store, 10, &live_token(), OffsetDateTime::now_utc).await?;
    assert_eq!(report.pruned, 1, "{report:?}");
    assert_eq!(store.load(removed).await?, None);
    assert!(store.load(kept).await?.is_some());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_cancelled_tick_writes_nothing() -> TestResult {
    let db = pg_test_db_with_max_connections(2).await?;
    let pool = &db.pool;
    let id = seed(pool, L::Started.into()).await?;
    let store = PgDocumentStore::new(Db::from(pool.clone()));
    let token = CancellationToken::new();
    token.cancel();
    let report = tick(&store, 10, &token, OffsetDateTime::now_utc).await?;
    assert!(report.cancelled);
    assert_eq!((report.rows, report.created), (0, 0));
    assert_eq!(store.load(id).await?, None);
    let heartbeats: i64 =
        sqlx::query_scalar(sql!("SELECT count(*) FROM sandbox_lifecycle_feed_consumer"))
            .fetch_one(pool)
            .await?;
    assert_eq!(heartbeats, 0, "a former leader turned the feed on");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_row_removed_before_its_first_mirror_is_not_resurrected() -> TestResult {
    let db = pg_test_db_with_max_connections(2).await?;
    let pool = &db.pool;
    let id = seed(pool, L::Started.into()).await?;
    let store = PgDocumentStore::new(Db::from(pool.clone()));
    // A follower pages the row, then the row goes (and with it, after
    // another follower's prune, any document) before it creates one.
    let paged = shadow_source_row(pool, id).await?.expect("the row");
    sqlx::query(sql!("DELETE FROM sandboxes WHERE id = $1"))
        .bind(id.as_uuid())
        .execute(pool)
        .await?;
    let mut report = TickReport::default();
    mirror(
        &store,
        &paged,
        None,
        &live_token(),
        OffsetDateTime::now_utc(),
        &mut report,
    )
    .await?;
    assert_eq!((report.rereads, report.created), (1, 0), "{report:?}");
    assert!(report.census.is_empty(), "{report:?}");
    assert_eq!(store.load(id).await?, None);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_newer_schema_written_after_the_page_read_is_held() -> TestResult {
    let db = pg_test_db_with_max_connections(2).await?;
    let pool = &db.pool;
    let id = seed(pool, L::Started.into()).await?;
    let other = seed(pool, L::Started.into()).await?;
    let store = PgDocumentStore::new(Db::from(pool.clone()));
    // The page read found no document; a newer follower then created one
    // in a schema this code can't read.
    let paged = shadow_source_row(pool, id).await?.expect("the row");
    sqlx::query(sql!(
        "INSERT INTO sandbox_documents (sandbox_id, version, doc)
         VALUES ($1, 1, '{\"schema\": 2}')"
    ))
    .bind(id.as_uuid())
    .execute(pool)
    .await?;
    let mut report = TickReport::default();
    mirror(
        &store,
        &paged,
        None,
        &live_token(),
        OffsetDateTime::now_utc(),
        &mut report,
    )
    .await?;
    assert_eq!((report.undecodable, report.created), (1, 0), "{report:?}");
    // A whole tick holds it too, and still mirrors the other row.
    let ticked = tick(&store, 10, &live_token(), OffsetDateTime::now_utc).await?;
    assert_eq!((ticked.undecodable, ticked.created), (1, 1), "{ticked:?}");
    assert!(store.load(other).await?.is_some());
    let version: i64 = sqlx::query_scalar(sql!(
        "SELECT version FROM sandbox_documents WHERE sandbox_id = $1"
    ))
    .bind(id.as_uuid())
    .fetch_one(pool)
    .await?;
    assert_eq!(version, 1);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_unchanged_row_removed_after_its_page_read_is_not_counted() -> TestResult {
    let db = pg_test_db_with_max_connections(2).await?;
    let pool = &db.pool;
    let gone = seed(pool, L::Started.into()).await?;
    let kept = seed(pool, L::Started.into()).await?;
    let store = PgDocumentStore::new(Db::from(pool.clone()));
    tick(&store, 10, &live_token(), OffsetDateTime::now_utc).await?;
    // The page still matches both documents, so neither row needs a write
    // (and the re-read a write does); one row goes after the page read.
    let page = shadow_source_page(pool, None, 10).await?;
    sqlx::query(sql!("DELETE FROM sandboxes WHERE id = $1"))
        .bind(gone.as_uuid())
        .execute(pool)
        .await?;
    let mut report = TickReport::default();
    let stopped = mirror_page(
        &store,
        &page,
        &live_token(),
        OffsetDateTime::now_utc(),
        &mut report,
    )
    .await?;
    assert!(!stopped);
    assert_eq!(
        (report.rows, report.vanished, report.unchanged),
        (2, 1, 1),
        "{report:?}"
    );
    assert_eq!(census(&report, "golden"), 1, "{report:?}");
    assert!(store.load(kept).await?.is_some());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_cancelled_prune_deletes_nothing() -> TestResult {
    let db = pg_test_db_with_max_connections(2).await?;
    let pool = &db.pool;
    let id = seed(pool, L::Started.into()).await?;
    let store = PgDocumentStore::new(Db::from(pool.clone()));
    tick(&store, 10, &live_token(), OffsetDateTime::now_utc).await?;
    sqlx::query(sql!("DELETE FROM sandboxes WHERE id = $1"))
        .bind(id.as_uuid())
        .execute(pool)
        .await?;
    let token = CancellationToken::new();
    token.cancel();
    let mut report = TickReport::default();
    prune(&store, 10, &token, &mut report).await?;
    assert!(report.cancelled);
    assert_eq!(report.pruned, 0);
    assert!(store.load(id).await?.is_some());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn losing_the_create_race_rereads_the_row() -> TestResult {
    let db = pg_test_db_with_max_connections(2).await?;
    let pool = &db.pool;
    let id = seed(pool, L::Started.into()).await?;
    let store = PgDocumentStore::new(Db::from(pool.clone()));
    // Both followers page `started`; one creates the document...
    let paged = shadow_source_row(pool, id).await?.expect("the row");
    tick(&store, 10, &live_token(), OffsetDateTime::now_utc).await?;
    // ...and a legacy writer moves the row before the other's create loses.
    set_lifecycle(pool, id, "stopping").await?;
    let mut report = TickReport::default();
    mirror(
        &store,
        &paged,
        None,
        &live_token(),
        OffsetDateTime::now_utc(),
        &mut report,
    )
    .await?;
    assert_eq!((report.created, report.mirrored), (0, 1), "{report:?}");
    let doc = store.load(id).await?.expect("mirrored");
    assert_eq!(doc.document.lifecycle, StoredLifecycle::Live(L::Stopping));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_mirror_cancelled_after_its_reads_writes_nothing() -> TestResult {
    let db = pg_test_db_with_max_connections(2).await?;
    let pool = &db.pool;
    let id = seed(pool, L::Started.into()).await?;
    let fresh = seed(pool, L::Started.into()).await?;
    let store = PgDocumentStore::new(Db::from(pool.clone()));
    let paged = shadow_source_row(pool, fresh).await?.expect("the row");
    tick(&store, 10, &live_token(), OffsetDateTime::now_utc).await?;
    sqlx::query(sql!("DELETE FROM sandbox_documents WHERE sandbox_id = $1"))
        .bind(fresh.as_uuid())
        .execute(pool)
        .await?;
    set_lifecycle(pool, id, "stopping").await?;
    let changed = shadow_source_row(pool, id).await?.expect("the row");
    let before = store.load(id).await?.expect("mirrored");
    // Leadership ends while the follower is between its reads and writes.
    let token = CancellationToken::new();
    token.cancel();
    let mut report = TickReport::default();
    let now = OffsetDateTime::now_utc();
    mirror(
        &store,
        &changed,
        Some(Ok(before.clone())),
        &token,
        now,
        &mut report,
    )
    .await?;
    mirror(&store, &paged, None, &token, now, &mut report).await?;
    assert!(report.cancelled, "{report:?}");
    assert_eq!((report.mirrored, report.created), (0, 0), "{report:?}");
    assert_eq!(store.load(id).await?, Some(before));
    assert_eq!(store.load(fresh).await?, None);
    Ok(())
}
