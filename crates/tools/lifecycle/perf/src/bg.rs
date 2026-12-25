//! Background loops that run beside the load: a janitor (all variants), the
//! C1 reconciler and the C2 follower (each in the modes that run them in
//! production), and the scan timing command.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::{delete, row_locks};
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::Pools;

const JANITOR_EVERY: Duration = Duration::from_secs(2);
const STUCK_AFTER_SECS: i64 = 10;

#[derive(Debug, Default)]
pub struct BgStats {
    pub janitor_repairs: u64,
    pub janitor_errors: u64,
    pub reconciler_ms: Vec<f64>,
    pub reconciler_errors: u64,
    pub reconciler_cells: std::collections::BTreeMap<String, u64>,
    pub reconciler_repairs: u64,
    pub follower_ms: Vec<f64>,
    pub follower_errors: u64,
    pub follower: std::collections::BTreeMap<&'static str, u64>,
}

pub fn c2_follower_enabled() -> bool {
    matches!(
        std::env::var("SPACE_SANDBOX_AGGREGATE_SHADOW_ENABLED")
            .unwrap_or_default()
            .trim(),
        "1" | "true" | "on" | "yes"
    )
}

pub struct Background {
    pub stats: Arc<Mutex<BgStats>>,
    stop: CancellationToken,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Background {
    pub fn start(pools: &Pools) -> Self {
        let stats = Arc::new(Mutex::new(BgStats::default()));
        let stop = CancellationToken::new();
        let mut tasks = Vec::new();
        tasks.push(tokio::spawn(janitor(
            pools.bg.clone(),
            pools.bg_raw.clone(),
            stats.clone(),
            stop.clone(),
        )));
        #[cfg(feature = "c1")]
        if crate::mode() != "off" {
            tasks.push(tokio::spawn(c1_reconciler(
                pools.bg.clone(),
                stats.clone(),
                stop.clone(),
            )));
        }
        #[cfg(feature = "c2")]
        if c2_follower_enabled() {
            tasks.push(tokio::spawn(c2_follower(
                pools.bg.clone(),
                stats.clone(),
                stop.clone(),
            )));
        }
        Self { stats, stop, tasks }
    }

    pub async fn stop(self) -> Value {
        self.stop.cancel();
        for task in self.tasks {
            let _ = task.await;
        }
        let s = self.stats.lock().expect("stats");
        json!({
            "janitor_repairs": s.janitor_repairs,
            "janitor_errors": s.janitor_errors,
            "reconciler_ticks": s.reconciler_ms.len(),
            "reconciler_ms": summary(&s.reconciler_ms),
            "reconciler_errors": s.reconciler_errors,
            "reconciler_cells": s.reconciler_cells,
            "reconciler_repairs": s.reconciler_repairs,
            "follower_ticks": s.follower_ms.len(),
            "follower_ms": summary(&s.follower_ms),
            "follower_errors": s.follower_errors,
            "follower": s.follower,
        })
    }
}

pub fn summary(xs: &[f64]) -> Value {
    if xs.is_empty() {
        return Value::Null;
    }
    let mut v = xs.to_vec();
    v.sort_by(f64::total_cmp);
    let q = |p: f64| v[((v.len() - 1) as f64 * p).round() as usize];
    json!({
        "n": v.len(), "min": v[0], "p50": q(0.5), "p90": q(0.9), "max": v[v.len() - 1],
        "mean": v.iter().sum::<f64>() / v.len() as f64,
    })
}

/// Deletes sandboxes left in a transient lifecycle by a lost race (an
/// operation that stopped after its claim), through the store's delete, so
/// the load run's slot recreates them. Production's sweepers repair these;
/// the harness only needs them out of the way.
async fn janitor(db: Db, raw: PgPool, stats: Arc<Mutex<BgStats>>, stop: CancellationToken) {
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(JANITOR_EVERY) => {}
        }
        let stuck: Result<Vec<Uuid>, _> = sqlx::query_scalar(
            "SELECT id FROM sandboxes
             WHERE lifecycle NOT IN ('started', 'paused', 'stopped', 'suspended', 'deleted')
               AND lifecycle_changed_at < NOW() - make_interval(secs => $1)
             LIMIT 500",
        )
        .bind(STUCK_AFTER_SECS as f64)
        .fetch_all(&raw)
        .await;
        let Ok(stuck) = stuck else {
            stats.lock().expect("stats").janitor_errors += 1;
            continue;
        };
        for id in stuck {
            let id = SandboxId::from_uuid(id);
            let repaired = async {
                let mut tx = db.begin().await?;
                if row_locks::lock_id(&mut tx, id).await?.is_some() {
                    delete::delete_with_dependents(&mut tx, id).await?;
                }
                tx.commit().await?;
                Ok::<_, pplx_space_postgres_pool::DbError>(())
            }
            .await;
            let mut s = stats.lock().expect("stats");
            match repaired {
                Ok(()) => s.janitor_repairs += 1,
                Err(_) => s.janitor_errors += 1,
            }
        }
    }
}

#[cfg(feature = "c1")]
async fn c1_reconciler(db: Db, stats: Arc<Mutex<BgStats>>, stop: CancellationToken) {
    let config = crate::golden_lifecycle::Config::from_env_or_off();
    let interval = config.reconcile_interval;
    loop {
        let started = Instant::now();
        let report =
            crate::golden_lifecycle::reconciler::tick(&db, &config, "reconciler/perf").await;
        let ms = started.elapsed().as_secs_f64() * 1e3;
        {
            let mut s = stats.lock().expect("stats");
            match report {
                Ok(report) => {
                    s.reconciler_ms.push(ms);
                    for (cell, n) in report.cells {
                        *s.reconciler_cells.entry(cell.to_owned()).or_default() += n as u64;
                    }
                    s.reconciler_repairs += report.repairs.values().sum::<usize>() as u64;
                }
                Err(_) => s.reconciler_errors += 1,
            }
        }
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(interval) => {}
        }
    }
}

#[cfg(feature = "c2")]
mod c2 {
    pub(crate) use crate::sandbox_aggregate_shadow::{Cursors, TickReport, tick, tick_incremental};
    pub use pplx_space_sandbox_aggregate_store::PgDocumentStore;
    pub use pplx_space_sandbox_aggregate_store::feed::heartbeat_feed_consumer;
    pub const PAGE_SIZE: u32 = 500;
    pub const TICK: std::time::Duration = std::time::Duration::from_secs(5);
    pub const HEARTBEAT: std::time::Duration = std::time::Duration::from_secs(60);

    /// Fix prototype: `PERF_C2_FOLLOWER=incremental` runs the feed-driven
    /// tick instead of the branch's full scan.
    pub fn incremental() -> bool {
        std::env::var("PERF_C2_FOLLOWER").as_deref() == Ok("incremental")
    }

    /// Scan pages the incremental tick walks per tick.
    pub fn sweep_pages() -> u32 {
        std::env::var("PERF_C2_SWEEP_PAGES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(4)
    }
}

#[cfg(feature = "c2")]
fn c2_fields(report: &c2::TickReport) -> [(&'static str, u64); 9] {
    [
        ("rows", report.rows),
        ("created", report.created),
        ("mirrored", report.mirrored),
        ("unchanged", report.unchanged),
        ("conflicts", report.conflicts),
        ("rereads", report.rereads),
        ("pruned", report.pruned),
        ("feed_changes", report.feed_changes),
        ("feed_enforced", report.feed_enforced),
    ]
}

#[cfg(feature = "c2")]
pub async fn c2_tick_once(db: &Db) -> anyhow::Result<String> {
    let store = c2::PgDocumentStore::new(db.clone());
    c2::heartbeat_feed_consumer(store.db()).await?;
    let cancel = CancellationToken::new();
    let started = Instant::now();
    let report = c2::tick(&store, c2::PAGE_SIZE, &cancel, time::OffsetDateTime::now_utc).await?;
    Ok(format!(
        "{:?} in {:.0}ms",
        c2_fields(&report),
        started.elapsed().as_secs_f64() * 1e3
    ))
}

#[cfg(feature = "c2")]
async fn c2_follower(db: Db, stats: Arc<Mutex<BgStats>>, stop: CancellationToken) {
    let store = c2::PgDocumentStore::new(db);
    let incremental = c2::incremental();
    let sweep_pages = c2::sweep_pages();
    let mut cursors = c2::Cursors::default();
    let mut last_beat: Option<Instant> = None;
    let mut interval = tokio::time::interval(c2::TICK);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            _ = interval.tick() => {}
        }
        if last_beat.is_none_or(|at| at.elapsed() >= c2::HEARTBEAT) {
            let _ = c2::heartbeat_feed_consumer(store.db()).await;
            last_beat = Some(Instant::now());
        }
        let started = Instant::now();
        let report = if incremental {
            c2::tick_incremental(
                &store,
                c2::PAGE_SIZE,
                sweep_pages,
                &mut cursors,
                &stop,
                time::OffsetDateTime::now_utc,
            )
            .await
        } else {
            c2::tick(&store, c2::PAGE_SIZE, &stop, time::OffsetDateTime::now_utc).await
        };
        let ms = started.elapsed().as_secs_f64() * 1e3;
        let mut s = stats.lock().expect("stats");
        match report {
            Ok(report) if !report.cancelled => {
                s.follower_ms.push(ms);
                for (k, v) in c2_fields(&report) {
                    *s.follower.entry(k).or_default() += v;
                }
            }
            Ok(_) => {}
            Err(_) => s.follower_errors += 1,
        }
    }
}

#[derive(clap::Args)]
pub struct ScanArgs {
    #[arg(long, default_value_t = 5)]
    pub reps: usize,
    #[arg(long)]
    pub out: std::path::PathBuf,
}

pub async fn scan(pools: &Pools, args: &ScanArgs) -> anyhow::Result<()> {
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM sandboxes")
        .fetch_one(&pools.admin)
        .await?;
    #[allow(unused_mut)]
    let mut out = serde_json::Map::new();
    out.insert("variant".into(), json!(crate::variant()));
    out.insert("rows".into(), json!(rows));
    #[cfg(feature = "c1")]
    {
        use pplx_space_sandbox_store::lifecycle_lease as lease;
        let config = crate::golden_lifecycle::Config::from_env_or_off();
        let (mut census, mut expired, mut tick) = (Vec::new(), Vec::new(), Vec::new());
        for _ in 0..args.reps {
            let t = Instant::now();
            let c = lease::census(&pools.bg, config.scan_limit).await?;
            census.push(t.elapsed().as_secs_f64() * 1e3);
            let _ = c.facts.len();
            let t = Instant::now();
            lease::expired(&pools.bg, config.scan_limit).await?;
            expired.push(t.elapsed().as_secs_f64() * 1e3);
            let t = Instant::now();
            crate::golden_lifecycle::reconciler::tick(&pools.bg, &config, "reconciler/perf")
                .await?;
            tick.push(t.elapsed().as_secs_f64() * 1e3);
        }
        out.insert("census_ms".into(), summary(&census));
        out.insert("expired_ms".into(), summary(&expired));
        out.insert("reconciler_tick_ms".into(), summary(&tick));
    }
    #[cfg(feature = "c2")]
    {
        let store = c2::PgDocumentStore::new(pools.bg.clone());
        c2::heartbeat_feed_consumer(store.db()).await?;
        let cancel = CancellationToken::new();
        let mut ticks = Vec::new();
        let mut last = None;
        for _ in 0..args.reps {
            let t = Instant::now();
            let report =
                c2::tick(&store, c2::PAGE_SIZE, &cancel, time::OffsetDateTime::now_utc).await?;
            ticks.push(t.elapsed().as_secs_f64() * 1e3);
            last = Some(format!("{:?}", c2_fields(&report)));
        }
        out.insert("follower_tick_ms".into(), summary(&ticks));
        out.insert("follower_last".into(), json!(last));
        // The fix prototype's tick over the same rows, the feed empty: what
        // it costs per tick whatever the fleet's size.
        let mut cursors = c2::Cursors::default();
        let mut inc = Vec::new();
        for _ in 0..args.reps * 4 {
            let t = Instant::now();
            c2::tick_incremental(
                &store,
                c2::PAGE_SIZE,
                c2::sweep_pages(),
                &mut cursors,
                &cancel,
                time::OffsetDateTime::now_utc,
            )
            .await?;
            inc.push(t.elapsed().as_secs_f64() * 1e3);
        }
        out.insert("follower_incremental_tick_ms".into(), summary(&inc));
        out.insert("follower_incremental_sweep_pages".into(), json!(c2::sweep_pages()));
    }
    let _ = args.reps;
    crate::write_json(&args.out, &Value::Object(out))?;
    Ok(())
}
