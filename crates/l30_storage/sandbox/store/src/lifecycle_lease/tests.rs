//! The lease's conditional writes against Postgres: one winner per epoch,
//! stale epochs refused, takeovers fencing the superseded actor, and the SQL
//! agreeing with the domain crate's reference model.

use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{self as fix, SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_golden_lifecycle::classify::{
    Bounds, Cell, Converging, ObservedFact, ProblemKind, Repair, StoredFact, classify,
};
use pplx_space_golden_lifecycle::graph::{GoldenState, OperationKind};
use pplx_space_golden_lifecycle::lease::{Epoch, LeaseModel, LeaseRefusal, LeaseView, Outcome};
use pplx_space_postgres_pool::{Db, DbError};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle as L};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::{
    Acquired, LeaseError, acquire, assert_fence, census, clear_hold, close, close_at,
    close_at_witnessed, expired, facts_of, facts_witnessed, fence_epoch, fenced, idle_write,
    is_fence_refusal, quarantine, read, take_over, write_lifecycle_fenced,
};
use crate::k8s_executions::{claim, unclaimed_generation};
use crate::{delete, lifecycle_lease, row_locks};

mod execution_split_tests;
mod retries_tests;
mod supersede_tests;
mod suspend_captured_tests;
mod unfinished_create_tests;

const MINUTE: Duration = Duration::from_secs(60);

async fn insert_sandbox(pool: &PgPool, lifecycle: &str) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, managed_by, lifecycle, placement, network_policy_generation
         )
         VALUES ($1, $2, $3, 'space', $4, 'on_node', 1)"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(lifecycle)
    .execute(pool)
    .await?;
    Ok(id)
}

async fn observe(pool: &PgPool, id: SandboxId, status: &str) -> TestResult<()> {
    let node = NodeId::new();
    fix::insert_ready_worker_node(pool, node).await?;
    place_on(pool, id, node).await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_observed_states (sandbox_id, node_id, status)
         VALUES ($1, $2, $3)"
    ))
    .bind(id)
    .bind(node)
    .bind(status)
    .execute(pool)
    .await?;
    Ok(())
}

/// Places the sandbox on `node`, so that node's report is current evidence.
async fn place_on(pool: &PgPool, id: SandboxId, node: NodeId) -> TestResult<()> {
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = $2 WHERE id = $1"
    ))
    .bind(id)
    .bind(node)
    .execute(pool)
    .await?;
    Ok(())
}

async fn lifecycle_of(pool: &PgPool, id: SandboxId) -> TestResult<String> {
    Ok(
        sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
            .bind(id)
            .fetch_one(pool)
            .await?,
    )
}

fn idle_at(epoch: i64) -> LeaseView {
    LeaseView {
        epoch: Epoch::new(epoch),
        open: None,
        hold: None,
    }
}

fn opened(acquired: &Acquired) -> Option<Epoch> {
    match acquired {
        Acquired::Opened { epoch, .. } => Some(*epoch),
        _ => None,
    }
}

/// Lets a zero deadline pass on the database clock.
async fn let_deadline_pass() {
    tokio::time::sleep(Duration::from_millis(20)).await;
}

#[tokio::test]
async fn acquire_opens_once_and_each_operation_bumps_the_epoch() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "started").await?;
    assert_eq!(
        read(pool, id).await?,
        Some(idle_at(0)),
        "the sandbox's insert gave it a lease, at epoch 0 with nothing open"
    );

    let first = acquire(pool, id, OperationKind::Suspend, "api", None, MINUTE).await?;
    assert_eq!(
        first,
        Acquired::Opened {
            epoch: Epoch::new(1),
            origin: L::Started,
            retry: false,
        }
    );
    assert_eq!(
        acquire(pool, id, OperationKind::Stop, "api", None, MINUTE).await?,
        Acquired::Busy {
            kind: OperationKind::Suspend,
            epoch: Epoch::new(1),
            join: None,
        }
    );
    assert!(close(pool, id, Epoch::new(1), Outcome::Completed).await?);
    assert!(
        !close(pool, id, Epoch::new(1), Outcome::Completed).await?,
        "a second close of the same epoch matches nothing"
    );
    let second = acquire(pool, id, OperationKind::Restore, "api", None, MINUTE).await?;
    assert_eq!(opened(&second), Some(Epoch::new(2)));
    Ok(())
}

#[tokio::test]
async fn concurrent_acquirers_have_exactly_one_winner_per_round() -> TestResult {
    let Some(db) = fix::try_pg_test_db_with_max_connections(8).await? else {
        return Ok(());
    };
    let pool = db.pool.clone();
    let id = insert_sandbox(&pool, "started").await?;
    for round in 1..=10i64 {
        let mut set = tokio::task::JoinSet::new();
        for actor in 0..8 {
            let pool = pool.clone();
            let kind = [OperationKind::Suspend, OperationKind::Stop][actor % 2];
            set.spawn(async move { acquire(&pool, id, kind, "racer", None, MINUTE).await });
        }
        let mut winners = Vec::new();
        // A loser that saw the lease open is Busy. One whose snapshot saw it
        // free waited on the winner's row lock once and is Contended.
        let mut refused = 0;
        while let Some(result) = set.join_next().await {
            match result?? {
                Acquired::Opened { epoch, .. } => winners.push(epoch),
                Acquired::Busy { epoch, .. } => {
                    assert_eq!(epoch, Epoch::new(round));
                    refused += 1;
                }
                Acquired::Contended => refused += 1,
                other => panic!("unexpected {other:?}"),
            }
        }
        assert_eq!(winners, vec![Epoch::new(round)], "round {round}");
        assert_eq!(refused, 7);
        assert!(close(&pool, id, Epoch::new(round), Outcome::Completed).await?);
    }
    Ok(())
}

#[tokio::test]
async fn a_takeover_fences_the_superseded_actor() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "started").await?;
    let api = opened(
        &acquire(
            pool,
            id,
            OperationKind::Suspend,
            "api",
            None,
            Duration::ZERO,
        )
        .await?,
    )
    .expect("opens");
    assert!(write_lifecycle_fenced(pool, id, api, L::Started, L::Suspending).await?);
    let_deadline_pass().await;

    assert_eq!(
        take_over(pool, id, Epoch::new(7), "reconciler", MINUTE).await?,
        None,
        "a takeover from an epoch the caller didn't read matches nothing"
    );
    let reconciler = take_over(pool, id, api, "reconciler", MINUTE)
        .await?
        .expect("expired");
    assert_eq!(reconciler, api.next());
    let key_epoch: Option<i64> =
        sqlx::query_scalar(sql!("SELECT op_key_epoch FROM sandboxes WHERE id = $1"))
            .bind(id)
            .fetch_one(pool)
            .await?;
    assert_eq!(
        key_epoch, None,
        "the takeover drops the epoch the superseded open bound its key to"
    );
    assert_eq!(
        take_over(pool, id, reconciler, "other", MINUTE).await?,
        None,
        "the new owner's deadline hasn't passed"
    );

    // The superseded API actor finishes late: every write it makes is stale.
    assert!(!write_lifecycle_fenced(pool, id, api, L::Suspending, L::Suspended).await?);
    assert!(!close(pool, id, api, Outcome::Completed).await?);
    assert_eq!(lifecycle_of(pool, id).await?, "suspending");

    assert!(write_lifecycle_fenced(pool, id, reconciler, L::Suspending, L::Suspended).await?);
    assert!(close(pool, id, reconciler, Outcome::Converged).await?);
    assert_eq!(lifecycle_of(pool, id).await?, "suspended");
    Ok(())
}

#[tokio::test]
async fn a_fenced_write_holds_off_a_concurrent_takeover() -> TestResult {
    let Some(db) = fix::try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let pool = db.pool.clone();
    let id = insert_sandbox(&pool, "started").await?;
    let api = opened(&acquire(&pool, id, OperationKind::Stop, "api", None, Duration::ZERO).await?)
        .expect("opens");
    let_deadline_pass().await;

    // The API's fenced write is in flight, its transaction open.
    let mut tx = pool.begin().await?;
    assert!(write_lifecycle_fenced(&mut *tx, id, api, L::Started, L::Stopping).await?);
    let takeover = tokio::spawn({
        let pool = pool.clone();
        async move { take_over(&pool, id, api, "reconciler", MINUTE).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!takeover.is_finished(), "the takeover waits on the fence");
    tx.commit().await?;
    let reconciler = takeover
        .await??
        .expect("takes over after the write commits");
    assert_eq!(reconciler, api.next());
    assert_eq!(lifecycle_of(&pool, id).await?, "stopping");

    // The other order: the takeover committed first, so the write is stale.
    assert!(!write_lifecycle_fenced(&pool, id, api, L::Stopping, L::Stopped).await?);
    assert_eq!(lifecycle_of(&pool, id).await?, "stopping");
    Ok(())
}

#[tokio::test]
async fn quarantine_holds_every_operation_until_cleared() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "started").await?;
    let epoch = opened(&acquire(pool, id, OperationKind::Pause, "api", None, MINUTE).await?)
        .expect("opens");
    assert!(
        !quarantine(pool, id, epoch.next(), "half way").await?,
        "stale"
    );
    assert!(quarantine(pool, id, epoch, "half way").await?);
    assert_eq!(
        acquire(pool, id, OperationKind::Resume, "api", None, MINUTE).await?,
        Acquired::Held {
            reason: "half way".into()
        }
    );
    assert!(clear_hold(pool, id).await?);
    assert!(!clear_hold(pool, id).await?);
    let next = acquire(pool, id, OperationKind::Resume, "api", None, MINUTE).await?;
    assert_eq!(opened(&next), Some(epoch.next()));
    Ok(())
}

#[tokio::test]
async fn missing_deleted_and_unknown_sandboxes_open_nothing_and_leases_cascade() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    assert_eq!(
        acquire(
            pool,
            SandboxId::new(),
            OperationKind::Start,
            "api",
            None,
            MINUTE
        )
        .await?,
        Acquired::NotFound
    );
    let tombstone = insert_sandbox(pool, "deleted").await?;
    assert_eq!(
        acquire(pool, tombstone, OperationKind::Start, "api", None, MINUTE).await?,
        Acquired::NotFound
    );
    // A newer release's lifecycle: no lease is committed whose origin this
    // release can't read back.
    let newer = insert_sandbox(pool, "hibernated").await?;
    assert!(
        matches!(
            acquire(pool, newer, OperationKind::Start, "api", None, MINUTE).await,
            Err(LeaseError::Unreadable {
                column: "lifecycle",
                ..
            })
        ),
        "refused, not passed through as missing"
    );
    assert_eq!(
        read(pool, newer).await?,
        Some(idle_at(0)),
        "nothing committed"
    );

    let id = insert_sandbox(pool, "stopped").await?;
    assert!(
        opened(&acquire(pool, id, OperationKind::Delete, "api", None, MINUTE).await?).is_some()
    );
    sqlx::query(sql!("DELETE FROM sandboxes WHERE id = $1"))
        .bind(id)
        .execute(pool)
        .await?;
    assert_eq!(
        read(pool, id).await?,
        None,
        "the lease went with its sandbox"
    );
    Ok(())
}

#[tokio::test]
async fn census_and_expired_scan_feed_the_classifier() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let golden = insert_sandbox(pool, "started").await?;
    observe(pool, golden, "started").await?;
    let converging = insert_sandbox(pool, "started").await?;
    assert!(
        opened(&acquire(pool, converging, OperationKind::Pause, "api", None, MINUTE).await?)
            .is_some()
    );
    // The owner wrote the target but never closed the lease.
    let finalized = insert_sandbox(pool, "started").await?;
    let finalized_epoch = opened(
        &acquire(
            pool,
            finalized,
            OperationKind::Suspend,
            "api",
            None,
            Duration::ZERO,
        )
        .await?,
    )
    .expect("opens");
    assert!(
        write_lifecycle_fenced(pool, finalized, finalized_epoch, L::Started, L::Suspending).await?
    );
    assert!(
        write_lifecycle_fenced(
            pool,
            finalized,
            finalized_epoch,
            L::Suspending,
            L::Suspended
        )
        .await?
    );
    // The owner stopped half way: the row still says suspending.
    let stuck = insert_sandbox(pool, "started").await?;
    let epoch = opened(
        &acquire(
            pool,
            stuck,
            OperationKind::Suspend,
            "api",
            None,
            Duration::ZERO,
        )
        .await?,
    )
    .expect("opens");
    assert!(write_lifecycle_fenced(pool, stuck, epoch, L::Started, L::Suspending).await?);
    // A newer release opened an operation this one doesn't know, and it's
    // the oldest expired lease.
    let foreign = insert_sandbox(pool, "started").await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle_epoch = 1, op_kind = 'hibernate', op_owner = 'api', op_origin = 'started',
                op_opened_at = now(), op_deadline = now() - interval '1 hour'
          WHERE id = $1"
    ))
    .bind(foreign)
    .execute(pool)
    .await?;
    let_deadline_pass().await;

    let seen = census(pool, 100).await?;
    let unreadable: Vec<_> = seen.unreadable.iter().map(|(id, _)| *id).collect();
    assert_eq!(unreadable, vec![foreign], "kept apart, not fatal");
    let cell_of = |id: SandboxId| {
        let (_, facts) = seen
            .facts
            .iter()
            .find(|(f, _)| *f == id)
            .expect("in census");
        classify(facts, seen.now, Bounds::default())
    };
    assert_eq!(cell_of(golden), Cell::Golden(GoldenState::Started));
    assert!(matches!(
        cell_of(converging),
        Cell::Converging(Converging::Operation {
            kind: OperationKind::Pause,
            ..
        })
    ));
    let repair_of = |id: SandboxId| match cell_of(id) {
        Cell::Problem(problem) => {
            assert!(matches!(problem.kind, ProblemKind::OperationExpired { .. }));
            problem.repair
        }
        other => panic!("expected a problem, got {other:?}"),
    };
    // The row and the node (none reports it) show the target: converge,
    // under the epoch a takeover bumps.
    assert_eq!(
        repair_of(finalized),
        Repair::Converge {
            epoch: finalized_epoch,
            to: GoldenState::Suspended
        }
    );
    // A transitional row isn't evidence that the snapshot committed.
    assert_eq!(repair_of(stuck), Repair::Quarantine { epoch });

    let late = expired(pool, 100, None).await?;
    let ids: Vec<_> = late.facts.iter().map(|(id, _)| *id).collect();
    assert_eq!(ids.len(), 2, "{ids:?}");
    assert!(ids.contains(&finalized) && ids.contains(&stuck), "{ids:?}");
    // The scan skips what this release can't read, so a page full of a
    // newer release's leases can't starve the repairs behind it; the census
    // still reports them.
    assert!(late.unreadable.is_empty(), "{:?}", late.unreadable);
    let first = expired(pool, 1, None).await?;
    assert_eq!(first.facts.len(), 1, "the page holds a readable row");

    let fresh = facts_of(pool, stuck).await?.expect("row");
    assert_eq!(fresh.stored, StoredFact::Live(L::Suspending));
    assert!(facts_of(pool, SandboxId::new()).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn close_at_finalizes_only_while_the_row_holds_the_state() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "started").await?;
    let epoch = opened(&acquire(pool, id, OperationKind::Suspend, "api", None, MINUTE).await?)
        .expect("opens");
    assert!(
        !close_at(pool, id, epoch, Outcome::RolledBack, L::Suspending).await?,
        "the row says started"
    );
    assert!(
        !close_at(pool, id, epoch.next(), Outcome::RolledBack, L::Started).await?,
        "stale epoch"
    );
    assert!(close_at(pool, id, epoch, Outcome::RolledBack, L::Started).await?);
    assert_eq!(read(pool, id).await?.expect("lease").open, None);
    Ok(())
}

/// A repair's close also needs the node evidence it decided on: a report or
/// a move that lands after the read refuses it.
#[tokio::test]
async fn a_witnessed_close_refuses_once_the_node_report_moved() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    observe(pool, id, "started").await?;
    let epoch = opened(&acquire(pool, id, OperationKind::Suspend, "api", None, MINUTE).await?)
        .expect("opens");
    let (_, witness) = facts_witnessed(pool, id, None).await?.expect("row");
    sqlx::query(sql!(
        "UPDATE sandbox_observed_states SET status = 'suspended' WHERE sandbox_id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    assert!(
        !close_at_witnessed(
            &handle,
            id,
            epoch,
            Outcome::RolledBack,
            L::Started,
            &witness
        )
        .await?,
        "the node report moved"
    );
    let (_, witness) = facts_witnessed(pool, id, None).await?.expect("row");
    let placed = NodeId::new();
    fix::insert_ready_worker_node(pool, placed).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = $2 WHERE id = $1"
    ))
    .bind(id)
    .bind(placed)
    .execute(pool)
    .await?;
    assert!(
        !close_at_witnessed(
            &handle,
            id,
            epoch,
            Outcome::RolledBack,
            L::Started,
            &witness
        )
        .await?,
        "the placement moved"
    );
    let (_, witness) = facts_witnessed(pool, id, None).await?.expect("row");
    assert!(
        close_at_witnessed(
            &handle,
            id,
            epoch,
            Outcome::RolledBack,
            L::Started,
            &witness
        )
        .await?
    );
    assert_eq!(read(pool, id).await?.expect("lease").open, None);
    Ok(())
}

/// A node report that lands while a repair closes waits for it, a first one
/// included: the close holds the publication lock, so it can't finalize on
/// an absence a report is already overturning.
#[tokio::test]
async fn a_witnessed_close_serializes_with_a_first_node_report() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let id = insert_sandbox(pool, "suspended").await?;
    let epoch = opened(&acquire(pool, id, OperationKind::Restore, "api", None, MINUTE).await?)
        .expect("opens");
    let (_, witness) = facts_witnessed(pool, id, None).await?.expect("row");
    let node = NodeId::new();
    fix::insert_ready_worker_node(pool, node).await?;
    let mut publication = pool.begin().await?;
    crate::orphan::lock_published_sandbox_observations(&mut *publication, &[id]).await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_observed_states (sandbox_id, node_id, status)
         VALUES ($1, $2, 'started')"
    ))
    .bind(id)
    .bind(node)
    .execute(&mut *publication)
    .await?;
    let close = tokio::spawn({
        let handle = handle.clone();
        let witness = witness.clone();
        async move {
            close_at_witnessed(
                &handle,
                id,
                epoch,
                Outcome::RolledBack,
                L::Suspended,
                &witness,
            )
            .await
        }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!close.is_finished(), "the close waits for the publication");
    publication.commit().await?;
    assert!(
        !close.await??,
        "the close reads the report that landed and refuses"
    );
    assert!(read(pool, id).await?.expect("lease").open.is_some());
    Ok(())
}

/// A node can publish a sandbox it holds without a status. That's evidence
/// of an unknown state, never the absence a suspended row agrees with.
#[tokio::test]
async fn a_report_without_a_status_isnt_an_absence() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "suspended").await?;
    assert_eq!(
        facts_of(pool, id).await?.expect("row").observed,
        ObservedFact::Absent
    );
    let node = NodeId::new();
    fix::insert_ready_worker_node(pool, node).await?;
    place_on(pool, id, node).await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_observed_states (sandbox_id, node_id, status)
         VALUES ($1, $2, NULL)"
    ))
    .bind(id)
    .bind(node)
    .execute(pool)
    .await?;
    assert!(
        matches!(
            facts_of(pool, id).await?.expect("row").observed,
            ObservedFact::Unknown(_)
        ),
        "a degraded report"
    );
    Ok(())
}

/// A small deterministic generator, so a failing schedule replays exactly.
struct XorShift(u64);

impl XorShift {
    fn below(&mut self, n: u64) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x % n
    }
}

#[tokio::test]
async fn the_sql_agrees_with_the_reference_model() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "started").await?;
    let mut model = LeaseModel::default();
    let far = time::OffsetDateTime::UNIX_EPOCH + time::Duration::days(365 * 100);
    let mut rng = XorShift(0x5DEE_CE66_D1CE_4E5B);
    // Epochs the actors have been handed, current or stale.
    let mut handed: Vec<Epoch> = Vec::new();
    let mut stale = 0;
    for step in 0..300 {
        match rng.below(4) {
            0 | 1 => {
                // A create opens only through its insert, never an acquire.
                let acquirable: Vec<OperationKind> = OperationKind::ALL
                    .iter()
                    .copied()
                    .filter(|kind| *kind != OperationKind::Create)
                    .collect();
                let pick = rng.below(u64::try_from(acquirable.len())?);
                let kind = acquirable[usize::try_from(pick)?];
                let sql = acquire(pool, id, kind, "model", None, MINUTE).await?;
                let want = model.acquire(kind, far);
                match (&sql, want) {
                    (Acquired::Opened { epoch, .. }, Ok(model_epoch)) => {
                        assert_eq!(*epoch, model_epoch, "step {step}");
                        handed.push(*epoch);
                    }
                    (Acquired::Busy { epoch, .. }, Err(refusal)) => {
                        assert!(
                            matches!(refusal, LeaseRefusal::Busy { epoch: e, .. } if e == *epoch),
                            "step {step}: {refusal:?}"
                        );
                    }
                    (Acquired::Held { .. }, Err(refusal)) => {
                        assert_eq!(refusal, LeaseRefusal::Held, "step {step}")
                    }
                    (sql, model) => panic!("step {step}: sql {sql:?}, model {model:?}"),
                }
            }
            2 => {
                let Some(epoch) = pick(&mut rng, &handed) else {
                    continue;
                };
                let sql = close(pool, id, epoch, Outcome::Completed).await?;
                assert_eq!(
                    sql,
                    model.close(epoch).is_ok(),
                    "step {step}: close {epoch}"
                );
                stale += u32::from(!sql);
            }
            _ => {
                if model.held {
                    assert!(clear_hold(pool, id).await?);
                    model.held = false;
                } else if let Some(epoch) = pick(&mut rng, &handed) {
                    let sql = quarantine(pool, id, epoch, "model").await?;
                    assert_eq!(sql, model.quarantine(epoch).is_ok(), "step {step}");
                }
            }
        }
        let lease = read(pool, id).await?;
        let sql_epoch = lease.as_ref().map_or(0, |l| l.epoch.get());
        assert_eq!(sql_epoch, model.epoch, "step {step}");
        assert_eq!(
            lease
                .as_ref()
                .and_then(|l| l.open.as_ref())
                .map(|o| o.epoch),
            model.open.map(|(_, epoch, _)| epoch),
            "step {step}"
        );
    }
    // The schedule exercised both sides of the fence.
    assert!(
        model.epoch >= 10,
        "the schedule opened {} operations",
        model.epoch
    );
    assert!(stale >= 10, "{stale} stale closes");
    Ok(())
}

fn pick(rng: &mut XorShift, handed: &[Epoch]) -> Option<Epoch> {
    if handed.is_empty() {
        return None;
    }
    let index = usize::try_from(rng.below(handed.len() as u64)).ok()?;
    handed.get(index).copied()
}

async fn epoch_of(pool: &PgPool, id: SandboxId) -> TestResult<i64> {
    Ok(
        sqlx::query_scalar(sql!("SELECT lifecycle_epoch FROM sandboxes WHERE id = $1"))
            .bind(id)
            .fetch_one(pool)
            .await?,
    )
}

#[tokio::test]
async fn fence_epoch_is_scoped_to_its_own_sandbox() {
    let (id, other) = (SandboxId::new(), SandboxId::new());
    assert_eq!(fence_epoch(id), None);
    fenced(id, Epoch::new(3), async {
        assert_eq!(fence_epoch(id), Some(3));
        assert_eq!(fence_epoch(other), None, "unfenced for another sandbox");
    })
    .await;
    assert_eq!(fence_epoch(id), None);
}

/// An in-operation write made under a superseded epoch matches nothing (or,
/// with no row count to refuse through, fails with the fence's SQLSTATE) and
/// leaves the row as the takeover left it; the current epoch writes. A write
/// from outside any operation lands only while none is open.
#[tokio::test]
async fn in_operation_writes_refuse_a_stale_epoch() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "paused").await?;
    let api = opened(&acquire(pool, id, OperationKind::Resume, "api", None, Duration::ZERO).await?)
        .expect("opens");
    let_deadline_pass().await;
    let reconciler = take_over(pool, id, api, "reconciler", MINUTE)
        .await?
        .expect("expired");

    fenced(id, api, async {
        assert!(!lifecycle_lease::settle_pooled_wake(pool, id, None).await?);
        let refused = assert_fence(pool, id).await.expect_err("stale");
        assert!(is_fence_refusal(&refused), "{refused}");
        let mut tx = pool.begin().await?;
        let refused = delete::mark_deleting(&mut *tx, id)
            .await
            .expect_err("stale");
        assert!(is_fence_refusal(&refused), "{refused}");
        drop(tx);
        let mut tx = pool.begin().await?;
        let refused = delete::delete_with_dependents(&mut *tx, id)
            .await
            .expect_err("stale");
        assert!(is_fence_refusal(&refused), "{refused}");
        drop(tx);
        TestResult::Ok(())
    })
    .await?;
    assert_eq!(
        lifecycle_of(pool, id).await?,
        "paused",
        "nothing the late actor wrote landed, and the row and its lease survive"
    );
    assert_eq!(
        read(pool, id).await?.map(|lease| lease.epoch),
        Some(reconciler)
    );

    fenced(id, reconciler, async {
        assert_fence(pool, id).await?;
        assert!(lifecycle_lease::settle_pooled_wake(pool, id, None).await?);
        TestResult::Ok(())
    })
    .await?;
    assert_eq!(lifecycle_of(pool, id).await?, "started");

    let idle = insert_sandbox(pool, "paused").await?;
    let open = opened(&acquire(pool, idle, OperationKind::Stop, "api", None, MINUTE).await?)
        .expect("opens");
    assert!(
        !lifecycle_lease::settle_pooled_wake(pool, idle, None).await?,
        "an idle write waits for the open operation"
    );
    let refused = assert_fence(pool, idle).await.expect_err("open");
    assert!(is_fence_refusal(&refused), "{refused}");
    assert!(close(pool, idle, open, Outcome::Completed).await?);
    assert!(lifecycle_lease::settle_pooled_wake(pool, idle, None).await?);
    Ok(())
}

/// A fenced write holds the lease row for share until its transaction ends,
/// so a takeover can't slip in between the fence and the commit.
#[tokio::test]
async fn a_passed_fence_holds_off_a_takeover_until_commit() -> TestResult {
    let Some(db) = fix::try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let pool = db.pool.clone();
    let id = insert_sandbox(&pool, "paused").await?;
    let api = opened(
        &acquire(
            &pool,
            id,
            OperationKind::Resume,
            "api",
            None,
            Duration::ZERO,
        )
        .await?,
    )
    .expect("opens");
    let_deadline_pass().await;

    let mut tx = pool.begin().await?;
    fenced(id, api, assert_fence(&mut *tx, id)).await?;
    let takeover = {
        let pool = pool.clone();
        tokio::spawn(async move { take_over(&pool, id, api, "reconciler", MINUTE).await })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !takeover.is_finished(),
        "the takeover waits for the fenced write"
    );
    tx.commit().await?;
    assert_eq!(takeover.await??, Some(api.next()));
    Ok(())
}

/// Every attempt bumps the epoch: a retry of the operation whose attempt
/// failed opens at a new one, and says it's a retry; another key, no key, a
/// retry after success, and a takeover's retry aren't retries.
#[tokio::test]
async fn every_attempt_bumps_the_epoch() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "started").await?;
    let open = |key: Option<&'static str>, deadline| async move {
        match acquire(pool, id, OperationKind::Suspend, "api", key, deadline).await? {
            Acquired::Opened { epoch, retry, .. } => TestResult::Ok((epoch, retry)),
            other => panic!("opens: {other:?}"),
        }
    };
    let (first, retry) = open(Some("op-1"), MINUTE).await?;
    assert_eq!((first, retry), (Epoch::new(1), false));
    assert!(close(pool, id, first, Outcome::Failed).await?);
    let (retried, retry) = open(Some("op-1"), MINUTE).await?;
    assert_eq!(
        (retried, retry),
        (Epoch::new(2), true),
        "the retry bumps, and is a retry"
    );
    assert!(close(pool, id, retried, Outcome::Completed).await?);
    let (second, retry) = open(Some("op-1"), MINUTE).await?;
    assert_eq!(
        (second, retry),
        (Epoch::new(3), false),
        "a retry after success bumps"
    );
    assert!(close(pool, id, second, Outcome::Failed).await?);
    assert_eq!(
        open(Some("op-2"), MINUTE).await?,
        (Epoch::new(4), false),
        "another key bumps"
    );
    assert!(close(pool, id, Epoch::new(4), Outcome::Failed).await?);
    assert_eq!(
        open(None, MINUTE).await?,
        (Epoch::new(5), false),
        "no key bumps"
    );
    assert!(close(pool, id, Epoch::new(5), Outcome::Failed).await?);
    assert_eq!(
        open(None, MINUTE).await?,
        (Epoch::new(6), false),
        "no key is never a retry"
    );
    assert!(close(pool, id, Epoch::new(6), Outcome::Completed).await?);

    // The operation is taken over and the taker fails: the original's retry
    // still bumps, past the taker's epoch.
    let (taken, _) = open(Some("op-3"), Duration::ZERO).await?;
    let_deadline_pass().await;
    let taker = take_over(pool, id, taken, "reconciler", MINUTE)
        .await?
        .expect("expired");
    assert!(close(pool, id, taker, Outcome::Failed).await?);
    assert_eq!(open(Some("op-3"), MINUTE).await?.0, taker.next());
    assert_eq!(epoch_of(pool, id).await?, taker.next().get());
    Ok(())
}

/// Mints and records `id`'s next Kubernetes execution the way a claim does
/// (the sandbox row locked, the insert next in the same transaction), then
/// retires it so the next claim mints again. Under [`fenced`], the mint
/// carries the epoch.
async fn claim_execution(pool: &PgPool, id: SandboxId) -> Result<i64, DbError> {
    let mut tx = pool.begin().await?;
    row_locks::lock_id(&mut *tx, id).await?;
    let generation = claim::mint_generation(&mut *tx, id).await?;
    let pod = format!("space-sbx-{}-g{generation}", id.as_uuid().simple());
    let row = claim::insert_creating_claim(&mut *tx, id, generation, &pod, "space").await?;
    assert!(row.is_some(), "generation {generation} inserts");
    sqlx::query(sql!(
        "UPDATE sandbox_execution
            SET execution_active = FALSE, execution_state = 'replaced', execution_terminated_at = now()
          WHERE execution_pod_name IS NOT NULL AND (execution_sandbox_id = $1 AND execution_generation = $2)"
    ))
    .bind(id)
    .bind(generation)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(generation)
}

/// Opens `kind` with the current release's `acquire` and returns its epoch.
async fn open(pool: &PgPool, id: SandboxId, kind: OperationKind) -> TestResult<Epoch> {
    let acquired = acquire(pool, id, kind, "api", None, MINUTE).await?;
    Ok(opened(&acquired).unwrap_or_else(|| panic!("{kind:?} opens: {acquired:?}")))
}

/// The generation of the sandbox's current execution; the row keeps no
/// other.
async fn current_generation(pool: &PgPool, id: SandboxId) -> TestResult<Option<i64>> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT execution_generation FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) sandboxes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

/// One clock: an execution's generation is the lease epoch that created it.
/// A second execution in the same epoch takes the next free generation, and
/// the next operation's epoch jumps past it, so its execution is its epoch
/// again. The lock-free hint agrees with the mint.
#[tokio::test]
async fn an_executions_generation_is_the_epoch_that_created_it() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "suspended").await?;
    // The create's execution, unfenced.
    assert_eq!(claim_execution(pool, id).await?, 1);

    let stop = open(pool, id, OperationKind::Stop).await?;
    assert_eq!(
        stop,
        Epoch::new(2),
        "the first epoch jumps past generation 1"
    );
    assert!(close(pool, id, stop, Outcome::Failed).await?);
    let restore = open(pool, id, OperationKind::Restore).await?;
    assert_eq!(restore, Epoch::new(3));
    let hint = fenced(id, restore, unclaimed_generation(pool, id)).await?;
    assert_eq!(hint, Some(3), "the hint mirrors the mint");
    assert_eq!(fenced(id, restore, claim_execution(pool, id)).await?, 3);
    // A replacement inside the same operation can't reuse 3.
    assert_eq!(fenced(id, restore, claim_execution(pool, id)).await?, 4);
    assert!(close(pool, id, restore, Outcome::Completed).await?);

    let next = open(pool, id, OperationKind::Restore).await?;
    assert_eq!(next, Epoch::new(5), "jumps past generation 4, not to 4");
    assert_eq!(fenced(id, next, claim_execution(pool, id)).await?, 5);
    assert!(close(pool, id, next, Outcome::Completed).await?);

    // An operation that mints nothing still moves the clock, and the gap
    // stays a gap.
    let suspend = open(pool, id, OperationKind::Suspend).await?;
    assert!(close(pool, id, suspend, Outcome::Completed).await?);
    let wake = open(pool, id, OperationKind::Restore).await?;
    assert_eq!(
        fenced(id, wake, claim_execution(pool, id)).await?,
        wake.get()
    );
    assert_eq!(current_generation(pool, id).await?, Some(7));

    // So does a Direct execution: the same row, with no pod.
    let direct = insert_sandbox(pool, "started").await?;
    sqlx::query(sql!(
        "UPDATE sandbox_execution
            SET execution_generation = 7, execution_active = TRUE, execution_state = 'running',
                execution_node_id = gen_random_uuid(), execution_route_activation_id = gen_random_uuid(),
                execution_created_at = NOW(), execution_updated_at = NOW()
          WHERE execution_sandbox_id = $1"
    ))
    .bind(direct)
    .execute(pool)
    .await?;
    assert_eq!(
        open(pool, direct, OperationKind::Stop).await?,
        Epoch::new(8)
    );
    Ok(())
}

/// Generations never go backwards across old → new → old flips. A release
/// without the lease (before the migration, or rolled back to) mints
/// `MAX + 1` and never touches the lease, so the next acquire's floor jumps
/// past whatever it minted; an existing sandbox whose generations are ahead
/// of its backfilled lease opens past them.
#[tokio::test]
async fn generations_stay_monotonic_across_old_new_old_flips() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "started").await?;

    // The old release: three executions, the lease untouched at 0.
    for expected in 1..=3 {
        assert_eq!(claim_execution(pool, id).await?, expected);
    }
    assert_eq!(epoch_of(pool, id).await?, 0);

    // The new release opens past generation 3, never below it.
    let new = open(pool, id, OperationKind::Restore).await?;
    assert_eq!(new, Epoch::new(4));
    assert_eq!(fenced(id, new, claim_execution(pool, id)).await?, 4);
    assert!(close(pool, id, new, Outcome::Completed).await?);

    // Rolled back: the old release mints past the new one's 4.
    assert_eq!(claim_execution(pool, id).await?, 5);
    assert_eq!(claim_execution(pool, id).await?, 6);

    // Forward again: the epoch jumps to 7, past the old release's 6.
    let new = open(pool, id, OperationKind::Restore).await?;
    assert_eq!(new, Epoch::new(7));
    assert_eq!(fenced(id, new, claim_execution(pool, id)).await?, 7);
    assert!(close(pool, id, new, Outcome::Completed).await?);
    assert_eq!(current_generation(pool, id).await?, Some(7));

    // An existing sandbox far ahead of its lease: generations up to 9 and a
    // lease at 4. The first new open jumps to 10 and mints 10.
    let ahead = insert_sandbox(pool, "started").await?;
    for _ in 0..9 {
        claim_execution(pool, ahead).await?;
    }
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle_epoch = 4 WHERE id = $1"
    ))
    .bind(ahead)
    .execute(pool)
    .await?;
    let first = open(pool, ahead, OperationKind::Restore).await?;
    assert_eq!(first, Epoch::new(10));
    assert_eq!(
        fenced(ahead, first, claim_execution(pool, ahead)).await?,
        10
    );
    Ok(())
}

/// A stale generation-epoch pair is refused: once a takeover moves the
/// lease, the superseded actor can't mint an execution under its epoch, and
/// nothing is recorded. The taker's mint is its own epoch.
#[tokio::test]
async fn a_late_actors_mint_under_a_stale_epoch_is_refused() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "suspended").await?;
    assert_eq!(claim_execution(pool, id).await?, 1);
    let Acquired::Opened { epoch: api, .. } = acquire(
        pool,
        id,
        OperationKind::Restore,
        "api",
        None,
        Duration::ZERO,
    )
    .await?
    else {
        panic!("opens");
    };
    let_deadline_pass().await;
    let reconciler = take_over(pool, id, api, "reconciler", MINUTE)
        .await?
        .expect("takes over the expired restore");
    assert_eq!(reconciler, api.next());

    let refused = fenced(id, api, claim_execution(pool, id))
        .await
        .expect_err("the superseded actor's mint is refused");
    assert!(is_fence_refusal(&refused), "{refused}");
    assert_eq!(current_generation(pool, id).await?, Some(1));

    assert_eq!(
        fenced(id, reconciler, claim_execution(pool, id)).await?,
        reconciler.get()
    );
    // A mint outside any operation (a create's) isn't a lifecycle write: it
    // still mints, past the taker's.
    assert_eq!(claim_execution(pool, id).await?, reconciler.get() + 1);
    Ok(())
}

/// A takeover that races a mint still in flight under the superseded epoch
/// waits for it (the mint holds the lease `FOR SHARE`), then reads the
/// generations afresh, so its epoch jumps past the generation that mint took
/// instead of reusing it.
#[tokio::test]
async fn a_takeover_jumps_past_a_mint_it_waited_out() -> TestResult {
    let Some(db) = fix::try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let pool = db.pool.clone();
    let id = insert_sandbox(&pool, "suspended").await?;
    let api = opened(
        &acquire(
            &pool,
            id,
            OperationKind::Restore,
            "api",
            None,
            Duration::ZERO,
        )
        .await?,
    )
    .expect("opens");
    assert_eq!(
        fenced(id, api, claim_execution(&pool, id)).await?,
        api.get()
    );
    let_deadline_pass().await;

    // A second execution in the same epoch, minted but not yet committed.
    let mut tx = pool.begin().await?;
    let minter = backend_pid(&mut tx).await?;
    row_locks::lock_id(&mut *tx, id).await?;
    let second = fenced(id, api, claim::mint_generation(&mut *tx, id)).await?;
    assert_eq!(second, api.get() + 1);
    let pod = format!("space-sbx-{}-g{second}", id.as_uuid().simple());
    let row = claim::insert_creating_claim(&mut *tx, id, second, &pod, "space").await?;
    assert!(row.is_some(), "generation {second} inserts");
    sqlx::query(sql!(
        "UPDATE sandbox_execution
            SET execution_active = FALSE, execution_state = 'replaced', execution_terminated_at = now()
          WHERE execution_pod_name IS NOT NULL AND (execution_sandbox_id = $1 AND execution_generation = $2)"
    ))
    .bind(id)
    .bind(second)
    .execute(&mut *tx)
    .await?;

    let takeover = {
        let pool = pool.clone();
        tokio::spawn(async move { take_over(&pool, id, api, "reconciler", MINUTE).await })
    };
    wait_until_blocked_by(&pool, minter).await?;
    assert!(!takeover.is_finished(), "the takeover waits for the mint");
    tx.commit().await?;
    let reconciler = takeover.await??.expect("takes over the expired restore");
    assert_eq!(
        reconciler.get(),
        second + 1,
        "the epoch jumps past the generation the superseded mint took"
    );
    assert_eq!(
        fenced(id, reconciler, claim_execution(&pool, id)).await?,
        reconciler.get()
    );
    Ok(())
}

async fn backend_pid(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>) -> TestResult<i32> {
    Ok(sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut **tx)
        .await?)
}

/// Waits until some other backend is waiting on a lock `holder` holds, so a
/// race test commits only once its racer is provably parked on that lock.
async fn wait_until_blocked_by(pool: &PgPool, holder: i32) -> TestResult {
    for _ in 0..500 {
        let blocked: bool = sqlx::query_scalar(sql!(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_stat_activity
                  WHERE $1 = ANY (pg_blocking_pids(pid))
             )"
        ))
        .bind(holder)
        .fetch_one(pool)
        .await?;
        if blocked {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("nothing blocked on backend {holder} within 5s");
}

/// A refusal matches no row, so it waits on no lock and writes nothing: an
/// acquire against an open operation whose owner is mid-write (holding the
/// sandbox row `FOR NO KEY UPDATE`) answers at once, and the row's version is
/// unchanged.
#[tokio::test]
async fn a_refusal_waits_on_no_lock_and_writes_nothing() -> TestResult {
    let Some(db) = fix::try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let pool = db.pool.clone();
    let id = insert_sandbox(&pool, "started").await?;
    let owner = opened(&acquire(&pool, id, OperationKind::Suspend, "api", None, MINUTE).await?)
        .expect("opens");
    let version = |pool: PgPool| async move {
        TestResult::Ok(
            sqlx::query_scalar::<_, String>(sql!("SELECT xmin::TEXT FROM sandboxes WHERE id = $1"))
                .bind(id)
                .fetch_one(&pool)
                .await?,
        )
    };
    let before = version(pool.clone()).await?;

    let mut tx = pool.begin().await?;
    fenced(id, owner, assert_fence(&mut *tx, id)).await?;
    let refused = tokio::time::timeout(
        Duration::from_secs(2),
        acquire(&pool, id, OperationKind::Stop, "api", None, MINUTE),
    )
    .await
    .expect("the refusal doesn't wait for the owner's transaction")?;
    assert_eq!(
        refused,
        Acquired::Busy {
            kind: OperationKind::Suspend,
            epoch: owner,
            join: None,
        }
    );
    tx.commit().await?;
    assert_eq!(version(pool.clone()).await?, before, "nothing written");
    Ok(())
}

/// A sandbox's first execution is generation 1 even when the lease epoch has
/// already moved (a stop, a failed start, a takeover): generation 1 is what
/// the pod create context, the shim's teardown and the orphaned restore pod
/// GC read as "first". The next one in that epoch takes the epoch again.
#[tokio::test]
async fn a_sandboxs_first_execution_is_generation_one_whatever_the_epoch() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "stopped").await?;
    let stop = open(pool, id, OperationKind::Stop).await?;
    assert!(close(pool, id, stop, Outcome::Failed).await?);
    let start = open(pool, id, OperationKind::Start).await?;
    assert_eq!(start, Epoch::new(2));

    let hint = fenced(id, start, unclaimed_generation(pool, id)).await?;
    assert_eq!(hint, Some(1), "the hint mirrors the mint");
    assert_eq!(fenced(id, start, claim_execution(pool, id)).await?, 1);
    assert_eq!(fenced(id, start, claim_execution(pool, id)).await?, 2);
    assert!(close(pool, id, start, Outcome::Completed).await?);

    let next = open(pool, id, OperationKind::Start).await?;
    assert_eq!(next, Epoch::new(3));
    assert_eq!(fenced(id, next, claim_execution(pool, id)).await?, 3);
    assert_eq!(current_generation(pool, id).await?, Some(3));
    Ok(())
}

#[test]
fn an_idle_write_keeps_the_filter_whole_and_bumps_in_its_own_set() {
    // Arrange.
    let statement = "/*here*/ WITH gone AS (UPDATE sandbox_execution SET execution_active = FALSE \
                     WHERE execution_sandbox_id = $1 RETURNING execution_sandbox_id) \
                     UPDATE sandboxes s SET lifecycle = 'failed' \
                     WHERE s.id = (SELECT execution_sandbox_id FROM gone WHERE TRUE) \
                     OR s.lifecycle = 'deleting' -- don't (care)\n\
                     RETURNING s.id";

    // Act.
    let rewritten = idle_write(statement, "s");

    // Assert.
    assert!(
        rewritten.starts_with(
            "/*here*/ WITH gone AS (UPDATE sandbox_execution SET execution_active = FALSE WHERE execution_sandbox_id = $1 "
        ),
        "{rewritten}"
    );
    assert_eq!(rewritten.matches("WITH").count(), 1, "{rewritten}");
    assert!(
        rewritten.contains(&format!(
            "UPDATE sandboxes s SET lifecycle_epoch = {}, lifecycle = 'failed' WHERE",
            crate::epoch_floor!("s")
        )),
        "{rewritten}"
    );
    assert!(
        rewritten.contains(
            "WHERE ( s.id = (SELECT execution_sandbox_id FROM gone WHERE TRUE) OR s.lifecycle = 'deleting' -- don't (care)\n\n) \
             AND s.op_kind IS NULL AND s.hold_reason IS NULL\n"
        ),
        "{rewritten}"
    );
    assert!(rewritten.ends_with("RETURNING s.id"), "{rewritten}");
}

/// The floor's macro (for statements built with `concat!`) and its function
/// (for statements built with `format!`) write the same expression.
#[test]
fn the_epoch_floor_macro_and_function_agree() {
    assert_eq!(super::epoch_floor("s"), crate::epoch_floor!("s"));
    assert_eq!(super::epoch_floor("sb"), crate::epoch_floor!("sb"));
}

/// [`super::SETTLES_FROM`] is the list [`settle_filter!`] lands a result
/// write on, and an operation that opens before its node call
/// ([`super::opens_from`]) never opens on a row its result can't land on.
#[test]
fn settles_from_is_the_settle_filters_list() {
    let filter = settle_filter!();
    let listed: Vec<&str> = filter
        .split_once("IN (")
        .and_then(|(_, rest)| rest.split_once(')'))
        .map(|(list, _)| list)
        .unwrap_or_default()
        .split(',')
        .map(|name| name.trim().trim_matches('\''))
        .collect();
    assert_eq!(listed, super::SETTLES_FROM);
    // The operations whose open before their node call is guarded open
    // only where their result lands, and never where a result that's an
    // operation's only write refuses to.
    for (kind, result) in [
        (OperationKind::Pause, super::Settle::Paused),
        (OperationKind::Resume, super::Settle::Started),
    ] {
        let opens = super::opens_from(kind);
        for lifecycle in &opens {
            assert!(
                super::SETTLES_FROM.contains(lifecycle),
                "{kind} opens from {lifecycle}"
            );
            assert!(
                !result.one_write_refuses().contains(lifecycle),
                "{kind} opens from {lifecycle}, which {result:?} refuses"
            );
        }
    }
}

/// A refused request that rereads a row with an operation open of a kind
/// this release can't read, as a newer release may leave during a rolling
/// deploy, still sees its lifecycle and hold: a `deleting` row reads as
/// gone and a held one as held, not as facts it can't read.
#[test]
fn an_unreadable_open_kind_reads_as_none_open() {
    use pplx_space_golden_lifecycle::admission::Facts;
    let facts = |lifecycle: &str, held| {
        lifecycle_lease::RefusalFacts {
            lifecycle: lifecycle.to_owned(),
            op_kind: Some("teleport".to_owned()),
            op_deadline: None,
            held,
            now: time::OffsetDateTime::UNIX_EPOCH,
        }
        .admission()
    };
    assert_eq!(
        facts("deleting", false),
        Some(Facts {
            lifecycle: Some(L::Deleting),
            open: None,
            held: false,
            settling: false,
        })
    );
    assert_eq!(
        facts("started", true),
        Some(Facts {
            lifecycle: Some(L::Started),
            open: None,
            held: true,
            settling: false,
        })
    );
    assert_eq!(facts("teleporting", false), None);
}
