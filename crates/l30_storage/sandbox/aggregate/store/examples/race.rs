//! Race lifecycle writers on one sandbox document in a live Postgres.
//!
//! ```text
//! DATABASE_URL=postgres://... cargo run -p pplx-space-sandbox-aggregate-store --example race [ACTORS]
//! ```
//!
//! Creates a synthetic document (no `sandboxes` row; `sandbox_documents` has
//! no foreign key), so run it against a database no shadow follower runs
//! against: the follower prunes documents without a row. A scratch database
//! with the baseline and `sandbox_documents` migrations applied is enough
//! (the insert takes a share lock on the `sandboxes` row, when there is
//! one). It races
//! ACTORS writers (default 16) that each try to open
//! a suspend or stop operation, then has a completer that read the winner's
//! epoch finish after a delete superseded it. Prints one line per step and
//! removes the document. Exits non-zero if any fencing property fails.

use std::process::ExitCode;
use std::sync::Arc;

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_aggregate_model::{
    Actor, CasOutcome, Command, CreateOutcome, DriveOutcome, OperationKind, Outcome, Refusal,
    SandboxDocument, SandboxDocumentStore, StoredLifecycle, apply, classify, drive,
};
use pplx_space_sandbox_aggregate_store::{PgDocumentStore, delete_documents};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use time::OffsetDateTime;
use tokio::sync::Barrier;

const ATTEMPTS: u32 = 64;

fn begin(kind: OperationKind) -> Command {
    Command::Begin {
        kind,
        actor: Actor::User,
        deadline: None,
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> Result<ExitCode, Box<dyn std::error::Error>> {
    let url = std::env::var("DATABASE_URL")?;
    let actors: usize = std::env::args().nth(1).map_or(Ok(16), |n| n.parse())?;
    if actors == 0 {
        return Err("ACTORS must be at least 1".into());
    }
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(u32::try_from(actors)?.saturating_add(2))
        .connect(&url)
        .await?;
    let store = Arc::new(PgDocumentStore::new(Db::from(pool)));
    let id = SandboxId::new();
    let now = OffsetDateTime::now_utc();
    let started = SandboxDocument::observed(
        StoredLifecycle::Live(SandboxLifecycle::Started),
        Some(NodeId::new()),
        now,
    );
    if store.create(id, &started).await? != CreateOutcome::Created {
        return Err("fresh sandbox id already had a document".into());
    }
    println!("created sandbox_id={id} version=1 lifecycle=started");
    // The synthetic document goes whatever the race comes to.
    let raced = race(&store, id, actors).await;
    let removed = delete_documents(store.db(), &[id]).await;
    let ok = raced?;
    removed?;
    println!("result={}", if ok { "pass" } else { "FAIL" });
    Ok(if ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

/// Run the race and the stale completion on `id`'s document. `Ok(false)`
/// when a fencing property fails.
async fn race(
    store: &Arc<PgDocumentStore>,
    id: SandboxId,
    actors: usize,
) -> Result<bool, Box<dyn std::error::Error>> {
    let mut ok = true;
    // Concurrent actors: each opens an operation from `started`.
    let barrier = Arc::new(Barrier::new(actors));
    let mut tasks = Vec::new();
    for actor in 0..actors {
        let (store, barrier) = (Arc::clone(store), Arc::clone(&barrier));
        let kind = if actor % 2 == 0 {
            OperationKind::Suspend
        } else {
            OperationKind::Stop
        };
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            (
                kind,
                drive(
                    &*store,
                    id,
                    &begin(kind),
                    OffsetDateTime::now_utc(),
                    ATTEMPTS,
                )
                .await,
            )
        }));
    }
    let (mut winners, mut busy, mut conflicts) = (Vec::new(), 0, 0);
    for task in tasks {
        let (kind, outcome) = task.await?;
        match outcome? {
            DriveOutcome::Written {
                version,
                conflicts: lost,
                ..
            } => {
                conflicts += lost;
                winners.push((kind, version));
            }
            DriveOutcome::Refused {
                refusal: Refusal::Busy { .. },
                conflicts: lost,
                ..
            } => {
                conflicts += lost;
                busy += 1;
            }
            other => {
                ok = false;
                println!("unexpected actor outcome kind={kind} outcome={other:?}");
            }
        }
    }
    println!(
        "race actors={actors} winners={} refused_busy={busy} lost_cas={conflicts}",
        winners.len()
    );
    ok &= winners.len() == 1 && busy == actors - 1;
    let Some(&(kind, epoch)) = winners.first() else {
        return Ok(false);
    };
    println!("winner kind={kind} epoch={epoch}");

    // Stale writer: a worker read the document at the winner's epoch...
    let read = store.load(id).await?.ok_or("document vanished")?;
    let complete = Command::Complete {
        epoch,
        node: None,
        execution: None,
    };
    let decided = match apply(&read, &complete, OffsetDateTime::now_utc()) {
        Ok(Outcome::Write { document, .. }) => document,
        other => return Err(format!("completion should apply to its own read: {other:?}").into()),
    };
    // ...and before it writes, a delete supersedes its operation.
    let deleted = drive(
        &**store,
        id,
        &begin(OperationKind::Delete),
        OffsetDateTime::now_utc(),
        ATTEMPTS,
    )
    .await?;
    println!("superseded by=delete outcome={deleted:?}");
    let raw = store.compare_and_set(id, read.version, &decided).await?;
    println!("stale_cas expected={} outcome={raw:?}", read.version);
    ok &= matches!(raw, CasOutcome::Stale { .. });
    let redriven = drive(&**store, id, &complete, OffsetDateTime::now_utc(), ATTEMPTS).await?;
    println!("stale_completion outcome={redriven:?}");
    ok &= matches!(
        redriven,
        DriveOutcome::Refused {
            refusal: Refusal::StaleEpoch { .. },
            ..
        }
    );

    let last = store.load(id).await?.ok_or("document vanished")?;
    let open = last.document.operation.as_ref().map(|op| op.kind);
    println!(
        "final version={} lifecycle={} open_operation={open:?} classification={:?}",
        last.version,
        last.document.lifecycle,
        classify(&last.document, OffsetDateTime::now_utc())
    );
    ok &= open == Some(OperationKind::Delete);
    Ok(ok)
}
