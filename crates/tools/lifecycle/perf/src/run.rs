//! The timed load run and the per-operation profile.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use pplx_space_sandbox_model::SandboxId;
use serde_json::{Value, json};

use crate::Pools;
use crate::controllers::{ControllerError, counters};
use crate::ops::{self, OpKind, Rng};
use crate::{pgstats, seed};

#[derive(clap::Args)]
pub struct RunArgs {
    #[arg(long, default_value_t = 16)]
    pub workers: usize,
    /// Seconds of load before measuring.
    #[arg(long, default_value_t = 10)]
    pub warmup: u64,
    /// Measured seconds.
    #[arg(long, default_value_t = 30)]
    pub duration: u64,
    /// Share of steps on the hot set (many actors on a few sandboxes).
    #[arg(long, default_value_t = 0.0)]
    pub hot_fraction: f64,
    #[arg(long, default_value_t = 16)]
    pub hot_count: usize,
    /// Share of steps on any sandbox (the rest stay in the worker's own
    /// partition).
    #[arg(long, default_value_t = 0.02)]
    pub global_fraction: f64,
    #[arg(long, default_value_t = 1)]
    pub seed: u64,
    /// Sample interval for lock waits, autovacuum and the feed backlog.
    #[arg(long, default_value_t = 2)]
    pub sample_secs: u64,
    /// Also measure bloat (pgstattuple) after the run.
    #[arg(long)]
    pub bloat: bool,
    #[arg(long)]
    pub label: String,
    #[arg(long)]
    pub out: PathBuf,
}

#[derive(Default)]
struct WorkerStats {
    /// Microseconds of each successful step, by operation.
    ok: BTreeMap<OpKind, Vec<u32>>,
    /// Outcome counts by operation and label.
    outcomes: BTreeMap<(OpKind, &'static str), u64>,
    errors: BTreeMap<String, u64>,
}

struct Slots {
    ids: Vec<Mutex<SandboxId>>,
    creating: Vec<AtomicBool>,
}

fn pct(sorted: &[u32], p: f64) -> f64 {
    if sorted.is_empty() {
        return f64::NAN;
    }
    let rank = ((sorted.len() as f64) * p).ceil() as usize;
    f64::from(sorted[rank.clamp(1, sorted.len()) - 1]) / 1000.0
}

fn error_key(kind: OpKind, error: &ControllerError) -> String {
    let detail = match error {
        ControllerError::Conflict(m) | ControllerError::Unavailable(m) | ControllerError::Failed(m) => {
            // Strip IDs so equal errors group.
            let m: String = m
                .split_whitespace()
                .map(|w| {
                    if w.len() >= 32 && w.chars().filter(|c| *c == '-').count() >= 4 {
                        "<id>"
                    } else {
                        w
                    }
                })
                .collect::<Vec<_>>()
                .join(" ");
            m.chars().take(160).collect()
        }
        ControllerError::Lost(w) => (*w).to_owned(),
    };
    format!("{}:{}:{detail}", kind.as_str(), error.label())
}

pub async fn run(pools: &Pools, args: &RunArgs) -> anyhow::Result<()> {
    let ctx = Arc::new(seed::ctx(pools.fg.clone(), &pools.fg_raw).await?);
    let ids = seed::sandbox_ids(&pools.fg_raw).await?;
    anyhow::ensure!(ids.len() > args.hot_count * 2, "too few sandboxes");
    let slots = Arc::new(Slots {
        creating: ids.iter().map(|_| AtomicBool::new(false)).collect(),
        ids: ids.into_iter().map(Mutex::new).collect(),
    });
    let n = slots.ids.len();
    let hot = args.hot_count;
    let chunk = ((n - hot) / args.workers).max(1);

    let background = crate::bg::Background::start(pools);
    let start = Instant::now();
    let measure_from = start + Duration::from_secs(args.warmup);
    let measure_to = measure_from + Duration::from_secs(args.duration);

    let mut tasks = Vec::new();
    for w in 0..args.workers {
        let (ctx, slots) = (ctx.clone(), slots.clone());
        let (hot_fraction, global_fraction, seed) =
            (args.hot_fraction, args.global_fraction, args.seed);
        tasks.push(tokio::spawn(async move {
            let mut rng = Rng::new(seed * 7_368_787 + w as u64 + 1);
            let mut stats = WorkerStats::default();
            let own = hot + (w * chunk) % (n - hot);
            loop {
                let now = Instant::now();
                if now >= measure_to {
                    return stats;
                }
                let r = rng.unit();
                let slot = if r < hot_fraction {
                    rng.below(hot)
                } else if r < hot_fraction + global_fraction {
                    rng.below(n)
                } else {
                    (own + rng.below(chunk)).min(n - 1)
                };
                let id = *slots.ids[slot].lock().expect("slot");
                let t0 = Instant::now();
                let (kind, result, created) = ops::step(&ctx, id, &mut rng, None).await;
                let elapsed = t0.elapsed();
                if kind == OpKind::Create {
                    // One creator per slot; a concurrent second create would
                    // leave an orphan, which is harmless.
                    if let Some(new_id) = created
                        && !slots.creating[slot].swap(true, Ordering::AcqRel)
                    {
                        *slots.ids[slot].lock().expect("slot") = new_id;
                        slots.creating[slot].store(false, Ordering::Release);
                    }
                }
                if t0 < measure_from {
                    continue;
                }
                let label = match &result {
                    Ok(()) => "ok",
                    Err(e) => e.label(),
                };
                *stats.outcomes.entry((kind, label)).or_default() += 1;
                match result {
                    Ok(()) => stats
                        .ok
                        .entry(kind)
                        .or_default()
                        .push(u32::try_from(elapsed.as_micros()).unwrap_or(u32::MAX)),
                    Err(error) => {
                        *stats.errors.entry(error_key(kind, &error)).or_default() += 1;
                        if matches!(error, ControllerError::Conflict(_)) {
                            // A refused operation retries later, as a client would.
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    }
                }
            }
        }));
    }

    // Statistics window.
    tokio::time::sleep_until(measure_from.into()).await;
    let c1_before = c1_counters();
    pgstats::reset_statements(&pools.admin).await?;
    let before = pgstats::snapshot(&pools.admin).await?;
    let feed = cfg!(feature = "c2");
    let mut samples = Vec::new();
    while Instant::now() + Duration::from_secs(args.sample_secs) <= measure_to {
        tokio::time::sleep(Duration::from_secs(args.sample_secs)).await;
        if let Ok(s) = pgstats::sample(&pools.admin, feed).await {
            samples.push(s);
        }
    }
    tokio::time::sleep_until(measure_to.into()).await;
    let after = pgstats::snapshot(&pools.admin).await?;
    let statements = pgstats::statements(&pools.admin, 60).await?;
    let c1_after = c1_counters();

    let mut all = WorkerStats::default();
    for task in tasks {
        let s = task.await?;
        for (k, mut v) in s.ok {
            all.ok.entry(k).or_default().append(&mut v);
        }
        for (k, v) in s.outcomes {
            *all.outcomes.entry(k).or_default() += v;
        }
        for (k, v) in s.errors {
            *all.errors.entry(k).or_default() += v;
        }
    }
    let bg = background.stop().await;
    let delta = pgstats::delta(&pools.admin, &before, &after).await?;
    let bloat = if args.bloat {
        Some(pgstats::bloat(&pools.admin).await?)
    } else {
        None
    };

    let secs = args.duration as f64;
    let mut per_op = serde_json::Map::new();
    let mut ok_total = 0u64;
    let mut attempted = 0u64;
    for kind in OpKind::ALL {
        let mut v = all.ok.remove(&kind).unwrap_or_default();
        v.sort_unstable();
        let outcomes: BTreeMap<&str, u64> = all
            .outcomes
            .iter()
            .filter(|((k, _), _)| *k == kind)
            .map(|((_, l), n)| (*l, *n))
            .collect();
        let tries: u64 = outcomes.values().sum();
        if tries == 0 {
            continue;
        }
        if kind != OpKind::Skip {
            ok_total += v.len() as u64;
            attempted += tries;
        }
        per_op.insert(
            kind.as_str().to_owned(),
            json!({
                "ok": v.len(),
                "outcomes": outcomes,
                "ok_per_s": v.len() as f64 / secs,
                "p50_ms": pct(&v, 0.50),
                "p99_ms": pct(&v, 0.99),
                "p999_ms": pct(&v, 0.999),
                "max_ms": pct(&v, 1.0),
                "mean_ms": if v.is_empty() { f64::NAN } else {
                    v.iter().map(|x| f64::from(*x)).sum::<f64>() / v.len() as f64 / 1000.0 },
            }),
        );
    }
    let fg_calls = statements["by_role"]["perf_fg"]["calls"].as_i64().unwrap_or(0);
    let fg_rows = statements["by_role"]["perf_fg"]["rows"].as_i64().unwrap_or(0);
    let fg_top = statements["by_role"]["perf_fg"]["top_calls"].as_i64().unwrap_or(0);
    let fg_wal = statements["by_role"]["perf_fg"]["wal_bytes"].as_i64().unwrap_or(0);
    let steps: u64 = all.outcomes.values().sum();
    let report = json!({
        "label": args.label,
        "variant": crate::variant(),
        "mode": crate::mode(),
        "workers": args.workers,
        "hot_fraction": args.hot_fraction,
        "hot_count": args.hot_count,
        "global_fraction": args.global_fraction,
        "sandboxes": n,
        "warmup_s": args.warmup,
        "duration_s": args.duration,
        "throughput": {
            "ok_ops_per_s": ok_total as f64 / secs,
            "attempted_ops_per_s": attempted as f64 / secs,
            "steps_per_s": steps as f64 / secs,
            "failure_rate": if attempted == 0 { 0.0 } else { 1.0 - ok_total as f64 / attempted as f64 },
        },
        "per_op": per_op,
        "errors": all.errors,
        "c1_counters": c1_after.iter().zip(c1_before.iter())
            .map(|((k, a), (_, b))| ((*k).to_owned(), json!(a - b)))
            .collect::<serde_json::Map<_, _>>(),
        "per_step": {
            "fg_statements": fg_calls as f64 / steps.max(1) as f64,
            "fg_round_trips": fg_top as f64 / steps.max(1) as f64,
            "fg_rows": fg_rows as f64 / steps.max(1) as f64,
            "fg_wal_bytes": fg_wal as f64 / steps.max(1) as f64,
            "wal_bytes_all": delta["wal_lsn_bytes"].as_i64().unwrap_or(0) as f64 / steps.max(1) as f64,
            "xacts": delta["database"]["xact_commit"].as_i64().unwrap_or(0) as f64 / steps.max(1) as f64,
        },
        "pg": delta,
        "statements": statements,
        "samples": samples,
        "background": bg,
        "bloat": bloat,
    });
    crate::write_json(&args.out, &report)?;
    eprintln!(
        "{} {}/{} w={} hot={}: {:.0} ok/s, {:.2}% failed",
        args.label,
        crate::variant(),
        crate::mode(),
        args.workers,
        args.hot_fraction,
        ok_total as f64 / secs,
        report["throughput"]["failure_rate"].as_f64().unwrap_or(0.0) * 100.0
    );
    Ok(())
}

fn c1_counters() -> [(&'static str, u64); 4] {
    let get = |c: &std::sync::atomic::AtomicU64| c.load(Ordering::Relaxed);
    [
        ("refused", get(&counters::C1_REFUSED)),
        ("joined", get(&counters::C1_JOINED)),
        ("contended_retries", get(&counters::C1_CONTENDED)),
        ("opened", get(&counters::C1_OPENED)),
    ]
}

#[derive(clap::Args)]
pub struct ProfileArgs {
    /// Operations of each kind.
    #[arg(long, default_value_t = 300)]
    pub per_op: usize,
    #[arg(long, default_value_t = 1)]
    pub seed: u64,
    #[arg(long)]
    pub out: PathBuf,
}

/// Each operation alone, sequentially, on sandboxes in its source
/// lifecycle: statements, rows, WAL and transactions per operation, and the
/// statement list behind them.
pub async fn profile(pools: &Pools, args: &ProfileArgs) -> anyhow::Result<()> {
    let ctx = seed::ctx(pools.fg.clone(), &pools.fg_raw).await?;
    let mut rng = Rng::new(args.seed);
    let background = crate::bg::Background::start(pools);
    let mut out = serde_json::Map::new();
    let order = [
        OpKind::Create,
        OpKind::Pause,
        OpKind::Resume,
        OpKind::Stop,
        OpKind::Start,
        OpKind::Suspend,
        OpKind::Restore,
        OpKind::Delete,
    ];
    for kind in order {
        let ids: Vec<uuid::Uuid> = match kind.from_lifecycle() {
            Some(lifecycle) => sqlx::query_scalar(
                "SELECT id FROM sandboxes WHERE lifecycle = $1 AND name LIKE 'perf-%'
                 ORDER BY md5(id::text) LIMIT $2",
            )
            .bind(lifecycle)
            .bind(args.per_op as i64)
            .fetch_all(&pools.admin)
            .await?,
            None if kind == OpKind::Delete => sqlx::query_scalar(
                "SELECT id FROM sandboxes WHERE name LIKE 'perf-%' AND lifecycle <> 'deleted'
                 ORDER BY md5(id::text) LIMIT $1",
            )
            .bind(args.per_op as i64)
            .fetch_all(&pools.admin)
            .await?,
            None => (0..args.per_op).map(|_| uuid::Uuid::now_v7()).collect(),
        };
        pgstats::reset_statements(&pools.admin).await?;
        let before = pgstats::snapshot(&pools.admin).await?;
        let mut lat = Vec::new();
        let mut failed = BTreeMap::<String, u64>::new();
        for id in &ids {
            let id = SandboxId::from_uuid(*id);
            let t0 = Instant::now();
            let result = ops::run(&ctx, id, kind, &mut rng).await;
            let us = u32::try_from(t0.elapsed().as_micros()).unwrap_or(u32::MAX);
            match result {
                Ok(()) => lat.push(us),
                Err(e) => *failed.entry(error_key(kind, &e)).or_default() += 1,
            }
        }
        let after = pgstats::snapshot(&pools.admin).await?;
        let statements = pgstats::statements(&pools.admin, 40).await?;
        let delta = pgstats::delta(&pools.admin, &before, &after).await?;
        lat.sort_unstable();
        let ops_n = ids.len().max(1) as f64;
        let fg = &statements["by_role"]["perf_fg"];
        let per_statement: Vec<Value> = statements["top"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .filter(|s| s["role"] == "perf_fg")
            .map(|s| {
                json!({
                    "calls_per_op": s["calls"].as_f64().unwrap_or(0.0) / ops_n,
                    "rows_per_op": s["rows"].as_f64().unwrap_or(0.0) / ops_n,
                    "mean_ms": s["mean_ms"],
                    "toplevel": s["toplevel"],
                    "wal_per_op": s["wal_bytes"].as_f64().unwrap_or(0.0) / ops_n,
                    "query": s["query"],
                })
            })
            .collect();
        out.insert(
            kind.as_str().to_owned(),
            json!({
                "ops": ids.len(),
                "ok": lat.len(),
                "failed": failed,
                "p50_ms": pct(&lat, 0.5),
                "p99_ms": pct(&lat, 0.99),
                "statements_per_op": fg["calls"].as_f64().unwrap_or(0.0) / ops_n,
                "round_trips_per_op": fg["top_calls"].as_f64().unwrap_or(0.0) / ops_n,
                "rows_per_op": fg["rows"].as_f64().unwrap_or(0.0) / ops_n,
                "wal_bytes_per_op_statements": fg["wal_bytes"].as_f64().unwrap_or(0.0) / ops_n,
                "wal_bytes_per_op": delta["wal_lsn_bytes"].as_f64().unwrap_or(0.0) / ops_n,
                "xacts_per_op": delta["database"]["xact_commit"].as_f64().unwrap_or(0.0) / ops_n,
                "statements": per_statement,
            }),
        );
        eprintln!("profile {}: {} ok of {}", kind.as_str(), lat.len(), ids.len());
    }
    let _ = background.stop().await;
    crate::write_json(
        &args.out,
        &json!({ "variant": crate::variant(), "mode": crate::mode(), "ops": out }),
    )?;
    Ok(())
}
