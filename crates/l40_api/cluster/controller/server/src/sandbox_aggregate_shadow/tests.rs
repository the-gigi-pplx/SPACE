use std::collections::HashMap;
use std::ffi::OsString;

use pplx_space_db_test_fixtures::pg_test_db_with_max_connections;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_aggregate_model::{SandboxDocumentStore, StoredLifecycle};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle as L};
use pplx_space_sandbox_store::StoredSandboxLifecycle;
use pplx_space_sandbox_test_fixtures::{Lifecycle, SandboxSeed, seed_sandbox};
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

    let first = tick(&store, 2, OffsetDateTime::now_utc).await?;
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

    let again = tick(&store, 2, OffsetDateTime::now_utc).await?;
    assert_eq!((again.created, again.mirrored, again.unchanged), (0, 0, 3));

    // Legacy writers move the rows: one skips a transient the follower
    // never saw, one completes, one resurrects a tombstone.
    set_lifecycle(pool, started, "stopped").await?;
    set_lifecycle(pool, suspending, "suspended").await?;
    set_lifecycle(pool, deleted, "started").await?;
    let moved = tick(&store, 2, OffsetDateTime::now_utc).await?;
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
    tick(&store, 500, OffsetDateTime::now_utc).await?;
    for id in &ids {
        set_lifecycle(pool, *id, "suspending").await?;
    }
    let (a, b) = tokio::join!(
        tick(&store, 5, OffsetDateTime::now_utc),
        tick(&store, 7, OffsetDateTime::now_utc)
    );
    let (a, b) = (a?, b?);
    // The version fences the two followers: each change is written exactly
    // once, and the loser of each race re-reads and finds it mirrored.
    assert_eq!(a.mirrored + b.mirrored, u64::try_from(ROWS)?, "{a:?} {b:?}");
    assert_eq!(a.mismatched + b.mismatched, 0);
    for id in &ids {
        let doc = store.load(*id).await?.expect("mirrored");
        assert_eq!(doc.version.get(), 2, "one mirror write per change");
        assert_eq!(doc.document.lifecycle, StoredLifecycle::Live(L::Suspending));
    }
    Ok(())
}
