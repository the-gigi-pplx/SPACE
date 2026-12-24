//! The lease's conditional writes against Postgres: one winner per epoch,
//! stale epochs refused, takeovers fencing the superseded actor, and the SQL
//! agreeing with the domain crate's reference model.

use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{self as fix, SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_golden_lifecycle::classify::{
    Bounds, Cell, Converging, ProblemKind, Repair, StoredFact, classify,
};
use pplx_space_golden_lifecycle::graph::{GoldenState, OperationKind};
use pplx_space_golden_lifecycle::lease::{Epoch, LeaseModel, LeaseRefusal, Outcome};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle as L};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::{
    Acquired, LeaseError, acquire, assert_fence, census, clear_hold, close, close_at, expired,
    facts_of, fence_epoch, fenced, is_fence_refusal, quarantine, read, take_over,
    write_lifecycle_fenced,
};
use crate::{action_stamp, delete};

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

async fn lifecycle_of(pool: &PgPool, id: SandboxId) -> TestResult<String> {
    Ok(
        sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
            .bind(id)
            .fetch_one(pool)
            .await?,
    )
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
        None,
        "no lease before the first operation"
    );

    let first = acquire(pool, id, OperationKind::Suspend, "api", None, MINUTE).await?;
    assert_eq!(
        first,
        Acquired::Opened {
            epoch: Epoch::new(1),
            origin: L::Started,
            reused: false,
        }
    );
    assert_eq!(
        acquire(pool, id, OperationKind::Stop, "api", None, MINUTE).await?,
        Acquired::Busy {
            kind: OperationKind::Suspend,
            epoch: Epoch::new(1)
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
        let mut busy = 0;
        while let Some(result) = set.join_next().await {
            match result?? {
                Acquired::Opened { epoch, .. } => winners.push(epoch),
                Acquired::Busy { epoch, .. } => {
                    assert_eq!(epoch, Epoch::new(round));
                    busy += 1;
                }
                other => panic!("unexpected {other:?}"),
            }
        }
        assert_eq!(winners, vec![Epoch::new(round)], "round {round}");
        assert_eq!(busy, 7);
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
    assert_eq!(read(pool, newer).await?, None, "nothing committed");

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
        "INSERT INTO sandbox_lifecycle_leases (
             sandbox_id, epoch, op_kind, op_owner, op_origin, op_opened_at, op_deadline
         )
         VALUES ($1, 1, 'hibernate', 'api', 'started', now(), now() - interval '1 hour')"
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

    let late = expired(pool, 100).await?;
    let ids: Vec<_> = late.facts.iter().map(|(id, _)| *id).collect();
    assert_eq!(ids.len(), 2, "{ids:?}");
    assert!(ids.contains(&finalized) && ids.contains(&stuck), "{ids:?}");
    // The scan skips what this release can't read, so a page full of a
    // newer release's leases can't starve the repairs behind it; the census
    // still reports them.
    assert!(late.unreadable.is_empty(), "{:?}", late.unreadable);
    let first = expired(pool, 1).await?;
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
                let kind = OperationKind::ALL[usize::try_from(rng.below(7))?];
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
    Ok(sqlx::query_scalar(sql!(
        "SELECT epoch FROM sandbox_lifecycle_leases WHERE sandbox_id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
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
/// leaves the row as the takeover left it; the current epoch and an unfenced
/// caller write as before.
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
        assert!(!action_stamp::stamp_pooled_post_wake(pool, id, None).await?);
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
        assert!(action_stamp::stamp_pooled_post_wake(pool, id, None).await?);
        TestResult::Ok(())
    })
    .await?;
    assert_eq!(lifecycle_of(pool, id).await?, "started");

    // Unfenced callers (off, shadow, background writers) are unchanged.
    let unfenced = insert_sandbox(pool, "paused").await?;
    assert!(action_stamp::stamp_pooled_post_wake(pool, unfenced, None).await?);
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

/// A retry of the operation whose attempt failed reopens at the same epoch;
/// another key, no key, a retry after success, and a takeover all bump it.
#[tokio::test]
async fn a_failed_operations_retry_reuses_its_epoch() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "started").await?;
    let open = |key: Option<&'static str>, deadline| async move {
        match acquire(pool, id, OperationKind::Suspend, "api", key, deadline).await? {
            Acquired::Opened { epoch, reused, .. } => TestResult::Ok((epoch, reused)),
            other => panic!("opens: {other:?}"),
        }
    };
    let (first, reused) = open(Some("op-1"), MINUTE).await?;
    assert_eq!((first, reused), (Epoch::new(1), false));
    assert!(close(pool, id, first, Outcome::Failed).await?);
    assert_eq!(
        open(Some("op-1"), MINUTE).await?,
        (first, true),
        "the retry reuses"
    );
    assert!(close(pool, id, first, Outcome::Completed).await?);
    let (second, reused) = open(Some("op-1"), MINUTE).await?;
    assert_eq!(
        (second, reused),
        (Epoch::new(2), false),
        "a retry after success bumps"
    );
    assert!(close(pool, id, second, Outcome::Failed).await?);
    assert_eq!(
        open(Some("op-2"), MINUTE).await?.0,
        Epoch::new(3),
        "another key bumps"
    );
    assert!(close(pool, id, Epoch::new(3), Outcome::Failed).await?);
    assert_eq!(open(None, MINUTE).await?.0, Epoch::new(4), "no key bumps");
    assert!(close(pool, id, Epoch::new(4), Outcome::Failed).await?);
    assert_eq!(
        open(None, MINUTE).await?.0,
        Epoch::new(5),
        "no key never reuses"
    );
    assert!(close(pool, id, Epoch::new(5), Outcome::Completed).await?);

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

/// The previous release's acquire, verbatim: it bumps the epoch and doesn't
/// know about `op_key`, so it leaves the last key behind during a rolling
/// deploy.
const PREVIOUS_RELEASE_ACQUIRE_SQL: &str = "INSERT INTO sandbox_lifecycle_leases AS l (
         sandbox_id, epoch, op_kind, op_owner, op_origin, op_opened_at, op_deadline,
         updated_at
     )
     SELECT s.id, 1, $2, $3, s.lifecycle, now(), now() + make_interval(secs => $4), now()
       FROM sandboxes s
      WHERE s.id = $1
        AND s.lifecycle <> 'deleted'
        AND s.lifecycle = ANY($5)
     ON CONFLICT (sandbox_id) DO UPDATE
         SET epoch = l.epoch + 1,
             op_kind = EXCLUDED.op_kind,
             op_owner = EXCLUDED.op_owner,
             op_origin = EXCLUDED.op_origin,
             op_opened_at = EXCLUDED.op_opened_at,
             op_deadline = EXCLUDED.op_deadline,
             updated_at = now()
       WHERE l.op_kind IS NULL
         AND l.hold_reason IS NULL
     RETURNING epoch, op_origin";

#[tokio::test]
async fn a_retry_never_reuses_an_epoch_an_older_release_opened() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "started").await?;
    let Acquired::Opened { epoch: first, .. } = acquire(
        pool,
        id,
        OperationKind::Suspend,
        "api",
        Some("op-a"),
        MINUTE,
    )
    .await?
    else {
        panic!("opens");
    };
    assert!(close(pool, id, first, Outcome::Failed).await?);

    // An older replica opens and fails operation B, leaving op-a's key.
    let (older, _): (i64, String) =
        sqlx::query_as(sqlx::AssertSqlSafe(sql!(PREVIOUS_RELEASE_ACQUIRE_SQL)))
            .bind(id)
            .bind(OperationKind::Suspend.as_str())
            .bind("older-api")
            .bind(60.0_f64)
            .bind(vec!["started".to_owned()])
            .fetch_one(pool)
            .await?;
    assert_eq!(older, first.next().get());
    assert!(close(pool, id, Epoch::new(older), Outcome::Failed).await?);

    // op-a's retry must not take over B's epoch.
    let Acquired::Opened { epoch, reused, .. } = acquire(
        pool,
        id,
        OperationKind::Suspend,
        "api",
        Some("op-a"),
        MINUTE,
    )
    .await?
    else {
        panic!("opens");
    };
    assert_eq!((epoch, reused), (Epoch::new(older).next(), false));
    Ok(())
}
