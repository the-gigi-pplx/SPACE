//! Seeding: nodes, then sandboxes created and moved to their resting
//! lifecycle through the same operations the load run uses.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use anyhow::Context;
use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxId;
use sqlx::PgPool;
use uuid::Uuid;

use crate::Pools;
use crate::ops::{self, Ctx, OpKind, Rng};

/// The org and user rows every migrated database seeds.
pub const SEED_ORG: Uuid = Uuid::from_u128(1);
pub const SEED_USER: Uuid = Uuid::from_u128(0x10);
pub const NODES: usize = 64;

#[derive(clap::Args)]
pub struct SeedArgs {
    #[arg(long, default_value_t = 50_000)]
    pub rows: usize,
    #[arg(long, default_value_t = 64)]
    pub concurrency: usize,
    #[arg(long, default_value_t = 1)]
    pub seed: u64,
    /// Resting mix, percent: started, paused, stopped (rest suspended).
    #[arg(long, default_value = "20,5,35")]
    pub mix: String,
}

#[derive(clap::Args)]
pub struct PrimeArgs {
    #[arg(long, default_value_t = 64)]
    pub concurrency: usize,
}

pub async fn ctx(db: Db, raw: &PgPool) -> anyhow::Result<Ctx> {
    let ids: Vec<Uuid> =
        sqlx::query_scalar("SELECT id FROM nodes WHERE address = '10.255.255.1' ORDER BY id")
            .fetch_all(raw)
            .await
            .context("read nodes")?;
    anyhow::ensure!(!ids.is_empty(), "no perf nodes: seed first");
    let nodes = ids
        .into_iter()
        .enumerate()
        .map(|(i, id)| (NodeId::from_uuid(id), format!("perf-node-{i:03}")))
        .collect();
    Ok(Ctx {
        db,
        org: OrgId::from_uuid(SEED_ORG),
        user: UserId::from_uuid(SEED_USER),
        nodes,
        #[cfg(feature = "c1")]
        gate: crate::golden_lifecycle::Gate::from_env(),
    })
}

pub async fn sandbox_ids(raw: &PgPool) -> anyhow::Result<Vec<SandboxId>> {
    let ids: Vec<Uuid> = sqlx::query_scalar(
        "SELECT id FROM sandboxes WHERE name LIKE 'perf-%' AND lifecycle <> 'deleted' ORDER BY id",
    )
    .fetch_all(raw)
    .await?;
    Ok(ids.into_iter().map(SandboxId::from_uuid).collect())
}

pub async fn seed(pools: &Pools, args: &SeedArgs) -> anyhow::Result<()> {
    for ext in ["pg_stat_statements", "pgstattuple"] {
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE EXTENSION IF NOT EXISTS {ext}")))
            .execute(&pools.admin)
            .await
            .with_context(|| format!("create extension {ext}"))?;
    }
    let existing: i64 = sqlx::query_scalar("SELECT count(*) FROM nodes WHERE address = '10.255.255.1'")
        .fetch_one(&pools.admin)
        .await?;
    for _ in existing as usize..NODES {
        sqlx::query(
            "INSERT INTO nodes (id, address, role, managed_by, state)
             VALUES (space_uuid_v7(), '10.255.255.1', 'worker', 'k8s', 'ready')",
        )
        .execute(&pools.admin)
        .await
        .context("insert node")?;
    }
    let mix: Vec<usize> = args
        .mix
        .split(',')
        .map(|s| s.trim().parse())
        .collect::<Result<_, _>>()
        .context("--mix")?;
    anyhow::ensure!(mix.len() == 3 && mix.iter().sum::<usize>() <= 100, "--mix");
    let ctx = Arc::new(ctx(pools.fg.clone(), &pools.fg_raw).await?);
    let next = Arc::new(AtomicUsize::new(0));
    let failed = Arc::new(AtomicUsize::new(0));
    let started = Instant::now();
    let mut tasks = Vec::new();
    for w in 0..args.concurrency {
        let (ctx, next, failed) = (ctx.clone(), next.clone(), failed.clone());
        let (rows, seed, mix) = (args.rows, args.seed, mix.clone());
        tasks.push(tokio::spawn(async move {
            let mut rng = Rng::new(seed * 1_000_003 + w as u64);
            loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                if i >= rows {
                    return;
                }
                if i % 10_000 == 0 && i > 0 {
                    eprintln!("seeded {i}/{rows}");
                }
                let id = SandboxId::new();
                if let Err(error) = ops::create_sandbox(&ctx, id, &mut rng).await {
                    eprintln!("create failed: {error:?}");
                    failed.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                // Resting state by slot index, so every variant seeds the same mix.
                let pct = (i * 7919) % 100;
                let target = if pct < mix[0] {
                    None
                } else if pct < mix[0] + mix[1] {
                    Some(OpKind::Pause)
                } else if pct < mix[0] + mix[1] + mix[2] {
                    Some(OpKind::Stop)
                } else {
                    Some(OpKind::Suspend)
                };
                if let Some(kind) = target
                    && let Err(error) = ops::run(&ctx, id, kind, &mut rng).await
                {
                    eprintln!("seed {kind:?} failed: {error:?}");
                    failed.fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }
    for task in tasks {
        task.await?;
    }
    eprintln!(
        "seeded {} rows in {:.1}s ({} failures)",
        args.rows,
        started.elapsed().as_secs_f64(),
        failed.load(Ordering::Relaxed)
    );
    let census: Vec<(String, i64)> = sqlx::query_as(
        "SELECT lifecycle, count(*) FROM sandboxes WHERE name LIKE 'perf-%' GROUP BY 1 ORDER BY 1",
    )
    .fetch_all(&pools.admin)
    .await?;
    eprintln!("lifecycles: {census:?}");
    Ok(())
}

pub async fn prime(pools: &Pools, args: &PrimeArgs) -> anyhow::Result<()> {
    let started = Instant::now();
    #[cfg(feature = "c1")]
    {
        let ctx = Arc::new(ctx(pools.fg.clone(), &pools.fg_raw).await?);
        anyhow::ensure!(
            crate::mode() != "off",
            "prime C1 with SPACE_GOLDEN_LIFECYCLE=shadow"
        );
        let ids = Arc::new(sandbox_ids(&pools.fg_raw).await?);
        let next = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for _ in 0..args.concurrency {
            let (ctx, ids, next) = (ctx.clone(), ids.clone(), next.clone());
            tasks.push(tokio::spawn(async move {
                use pplx_space_golden_lifecycle::graph::OperationKind;
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    let Some(&id) = ids.get(i) else { return };
                    let kind = Some(OperationKind::Stop);
                    let _ = ctx
                        .gate
                        .guard(&ctx.db, id, kind, async {
                            Ok::<(), crate::controllers::ControllerError>(())
                        })
                        .await;
                }
            }));
        }
        for task in tasks {
            task.await?;
        }
        let leases: i64 = sqlx::query_scalar("SELECT count(*) FROM sandbox_lifecycle_leases")
            .fetch_one(&pools.admin)
            .await?;
        eprintln!("primed {leases} leases");
    }
    #[cfg(feature = "c2")]
    {
        let _ = args;
        let report = crate::bg::c2_tick_once(&pools.bg).await?;
        let docs: i64 = sqlx::query_scalar("SELECT count(*) FROM sandbox_documents")
            .fetch_one(&pools.admin)
            .await?;
        eprintln!("primed {docs} documents: {report}");
    }
    #[cfg(not(any(feature = "c1", feature = "c2")))]
    {
        let _ = (pools, args);
        eprintln!("main has nothing to prime");
    }
    eprintln!("prime took {:.1}s", started.elapsed().as_secs_f64());
    Ok(())
}
