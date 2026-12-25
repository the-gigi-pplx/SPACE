//! `lifecycle-perf`: a database-level load harness for the sandbox lifecycle
//! store paths. See `README.md` beside this crate.

mod bg;
mod controllers;
mod ops;
mod pgstats;
mod run;
mod seed;

#[cfg(feature = "c1")]
mod golden_lifecycle;
#[cfg(feature = "c2")]
#[allow(dead_code, unused_imports)]
mod sandbox_aggregate_shadow;

use std::path::PathBuf;
use std::time::Duration;

use anyhow::Context;
use clap::{Parser, Subcommand};
use pplx_space_postgres_pool::Db;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{ConnectOptions, PgPool};

pub static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("../../../../db/postgres");

#[derive(Parser)]
#[command(about = "Load harness for the sandbox lifecycle store paths")]
struct Cli {
    /// Database URL the operations use (the foreground role).
    #[arg(long, env = "PERF_URL")]
    url: String,
    /// Database URL for background loops (janitor, reconciler, follower).
    #[arg(long, env = "PERF_BG_URL")]
    bg_url: Option<String>,
    /// Superuser URL for statistics and resets.
    #[arg(long, env = "PERF_ADMIN_URL")]
    admin_url: Option<String>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Apply this tree's migrations.
    Migrate,
    /// Seed sandboxes through the real create and transition paths.
    Seed(seed::SeedArgs),
    /// Bring a seeded database to the prototype's steady state: C1 opens and
    /// closes one lease per sandbox, C2 runs one follower tick so every row
    /// has a document.
    Prime(seed::PrimeArgs),
    /// A timed load run.
    Run(run::RunArgs),
    /// Per-operation statement, row and WAL profile, one operation at a time.
    Profile(run::ProfileArgs),
    /// Time the prototype's whole-table scans (C1 census/reconciler tick,
    /// C2 follower tick).
    Scan(bg::ScanArgs),
    /// Print which variant this binary was built for.
    Variant,
}

pub fn variant() -> &'static str {
    if cfg!(feature = "c1") {
        "c1"
    } else if cfg!(feature = "c2") {
        "c2"
    } else {
        "main"
    }
}

/// The mode the variant runs in, from the prototype's own flags.
pub fn mode() -> &'static str {
    #[cfg(feature = "c1")]
    {
        match crate::golden_lifecycle::Config::from_env_or_off().mode {
            crate::golden_lifecycle::Mode::Off => "off",
            crate::golden_lifecycle::Mode::Shadow => "shadow",
            crate::golden_lifecycle::Mode::Enforce => "enforce",
        }
    }
    #[cfg(feature = "c2")]
    {
        if ops::c2_enforced() {
            "enforce"
        } else if bg::c2_follower_enabled() {
            "shadow"
        } else {
            "off"
        }
    }
    #[cfg(not(any(feature = "c1", feature = "c2")))]
    {
        "off"
    }
}

pub async fn pool(url: &str, max: u32) -> anyhow::Result<PgPool> {
    pool_with(url, max, &[]).await
}

/// A pool whose sessions start with the given settings.
pub async fn pool_with(url: &str, max: u32, settings: &[(&str, &str)]) -> anyhow::Result<PgPool> {
    let options: PgConnectOptions = url.parse().context("database URL")?;
    let options = options
        .disable_statement_logging()
        .application_name("lifecycle-perf")
        .options(settings.iter().copied());
    PgPoolOptions::new()
        .max_connections(max)
        .min_connections(0)
        .acquire_timeout(Duration::from_secs(120))
        .connect_with(options)
        .await
        .context("connect")
}

pub struct Pools {
    pub fg: Db,
    pub fg_raw: PgPool,
    pub bg: Db,
    pub bg_raw: PgPool,
    pub admin: PgPool,
}

impl Pools {
    async fn connect(cli: &Cli, fg_max: u32) -> anyhow::Result<Self> {
        let fg_raw = pool(&cli.url, fg_max).await?;
        let bg_raw = pool(cli.bg_url.as_deref().unwrap_or(&cli.url), 8).await?;
        let admin = pool(cli.admin_url.as_deref().unwrap_or(&cli.url), 4).await?;
        if std::env::var("PERF_C1_LEASE_ASYNC_COMMIT").as_deref() == Ok("1") {
            let lease = pool_with(&cli.url, fg_max, &[("synchronous_commit", "off")]).await?;
            let _ = controllers::LEASE_DB.set(Db::from(lease));
        }
        Ok(Self {
            fg: Db::from(fg_raw.clone()),
            fg_raw,
            bg: Db::from(bg_raw.clone()),
            bg_raw,
            admin,
        })
    }
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()?;
    runtime.block_on(async move {
        match &cli.command {
            Command::Variant => {
                println!("{} {}", variant(), mode());
                Ok(())
            }
            Command::Migrate => {
                let admin = pool(cli.admin_url.as_deref().unwrap_or(&cli.url), 2).await?;
                MIGRATOR.run(&admin).await.context("migrate")?;
                Ok(())
            }
            Command::Seed(args) => {
                let pools = Pools::connect(&cli, args.concurrency as u32 + 4).await?;
                seed::seed(&pools, args).await
            }
            Command::Prime(args) => {
                let pools = Pools::connect(&cli, args.concurrency as u32 + 4).await?;
                seed::prime(&pools, args).await
            }
            Command::Run(args) => {
                let pools = Pools::connect(&cli, args.workers as u32 + 8).await?;
                run::run(&pools, args).await
            }
            Command::Profile(args) => {
                let pools = Pools::connect(&cli, 8).await?;
                run::profile(&pools, args).await
            }
            Command::Scan(args) => {
                let pools = Pools::connect(&cli, 8).await?;
                bg::scan(&pools, args).await
            }
        }
    })
}

pub fn write_json(path: &PathBuf, value: &serde_json::Value) -> anyhow::Result<()> {
    std::fs::write(path, serde_json::to_vec_pretty(value)?).with_context(|| format!("{path:?}"))
}
