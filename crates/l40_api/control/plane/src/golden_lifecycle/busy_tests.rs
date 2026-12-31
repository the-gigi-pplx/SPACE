//! The lease refuses an operation's open as busy ([`lease::is_busy`]): one
//! case per kind of refusal and per kind of first write that raises it. Each
//! checks that the refusal is the client-side typed result rather than a
//! server error (the transaction it was refused in stays usable, so the
//! server raised nothing and logged no `LF001`), and that the row is byte
//! for byte what it was.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::{Duration, Instant};

use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_golden_lifecycle::graph::OperationKind;
use pplx_space_k8s_ids::PodUid;
use pplx_space_postgres_pool::{Db, DbError, Executor as _, Tx};
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId, SandboxLifecycle as L};
use pplx_space_sandbox_store::lifecycle_lease::{self as lease, Acquired};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use crate::controllers::{ControllerError, ControllerRetryAfterCause};

pub(super) const MINUTE: Duration = Duration::from_secs(60);

pub(super) async fn insert_sandbox(pool: &PgPool, lifecycle: &str) -> TestResult<SandboxId> {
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

/// Gives `id` a running execution at generation 1 with pod UID `uid-1`.
pub(super) async fn run_execution(pool: &PgPool, id: SandboxId) -> TestResult<()> {
    sqlx::query(sql!(
        "UPDATE sandbox_execution sx_w SET execution_generation = 1, execution_active = TRUE,
                execution_pod_name = 'pod-1', execution_pod_namespace = 'ns',
                execution_pod_uid = 'uid-1', execution_state = 'running',
                execution_created_at = now(), execution_updated_at = now()
          FROM (SELECT p.*, x.* FROM sandboxes p JOIN sandbox_execution x ON x.execution_sandbox_id = p.id WHERE p.id = $1 FOR NO KEY UPDATE OF p FOR SHARE OF x) sandboxes WHERE sx_w.execution_sandbox_id = sandboxes.id AND id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

/// The sandbox row and its execution row, each as Postgres renders it.
pub(super) async fn snapshot(
    pool: &PgPool,
    id: SandboxId,
) -> TestResult<(Option<String>, Option<String>)> {
    Ok(sqlx::query_as(sql!(
        "SELECT (SELECT s::text FROM sandboxes s WHERE s.id = $1),
                (SELECT x::text FROM sandbox_execution x WHERE x.execution_sandbox_id = $1)"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

fn pending(kind: OperationKind) -> lease::PendingOpen {
    lease::PendingOpen {
        kind,
        owner: "busy".into(),
        key: None,
        deadline: MINUTE,
        join: None,
        open_by: None,
        retry_bound: None,
        supersede: false,
    }
}

/// Opens another operation (a stop) on `id`, which every later open meets.
async fn open_other(db: &Db, id: SandboxId) -> TestResult<()> {
    let acquired = lease::acquire(db, id, OperationKind::Stop, "other", None, MINUTE).await?;
    assert!(matches!(acquired, Acquired::Opened { .. }), "{acquired:?}");
    Ok(())
}

/// `result` is the lease's typed busy refusal, raised on the client.
fn assert_busy<T: std::fmt::Debug>(result: &Result<T, DbError>) {
    let Err(error) = result else {
        panic!("expected a busy refusal: {result:?}");
    };
    assert!(lease::is_busy(error), "{error:?}");
    assert!(error.is_client_raised(), "{error:?}");
    assert!(lease::is_fence_refusal(error), "{error:?}");
}

/// `tx` still runs statements: nothing raised on the server in it.
async fn assert_live(tx: &mut Tx<'_>) -> TestResult<()> {
    let one: i32 = sqlx::query_scalar(sql!("SELECT 1"))
        .fetch_one((&mut *tx).into_sqlx())
        .await?;
    assert_eq!(one, 1);
    Ok(())
}

/// An open in the caller's transaction that meets another open operation
/// is busy, and so is every later open in the same refused scope; the
/// transaction stays usable and the row is untouched.
#[tokio::test]
async fn an_open_behind_another_operation_is_busy_in_a_live_transaction() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "stopped").await?;
    open_other(&db, id).await?;
    let before = snapshot(pool, id).await?;
    let (outcome, end) = lease::deferred(id, pending(OperationKind::Start), async {
        let mut tx = db.begin().await?;
        let first = lease::open_pending(&mut tx, id).await;
        assert_busy(&first);
        assert_live(&mut tx).await?;
        // The scope is refused: a later open is refused again, with no
        // statement of its own.
        let again = lease::open_pending(&mut tx, id).await;
        assert_busy(&again);
        assert_live(&mut tx).await?;
        tx.rollback().await?;
        TestResult::Ok(())
    })
    .await;
    outcome?;
    assert!(
        matches!(
            end,
            lease::DeferredEnd::Refused(Ok(Acquired::Busy {
                kind: OperationKind::Stop,
                ..
            }))
        ),
        "{end:?}"
    );
    assert_eq!(snapshot(pool, id).await?, before);
    Ok(())
}

/// A hold refuses an open as busy too.
#[tokio::test]
async fn an_open_on_a_held_sandbox_is_busy() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "stopped").await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET hold_reason = 'operator check' WHERE id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    let before = snapshot(pool, id).await?;
    let (opened, end) = lease::deferred(id, pending(OperationKind::Start), async {
        let mut tx = db.begin().await?;
        let opened = lease::open_pending(&mut tx, id).await;
        assert_live(&mut tx).await?;
        tx.rollback().await?;
        TestResult::Ok(opened)
    })
    .await;
    assert_busy(&opened?);
    assert!(
        matches!(end, lease::DeferredEnd::Refused(Ok(Acquired::Held { .. }))),
        "{end:?}"
    );
    assert_eq!(snapshot(pool, id).await?, before);
    Ok(())
}

/// An open that lands past the caller's deadline is refused as busy after
/// its update ran, and that update rolls back with the transaction.
#[tokio::test]
async fn a_late_open_is_busy_and_rolls_back() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "stopped").await?;
    let before = snapshot(pool, id).await?;
    let late = lease::PendingOpen {
        open_by: Some(Instant::now()),
        ..pending(OperationKind::Start)
    };
    let (opened, end) = lease::deferred(id, late, async {
        let mut tx = db.begin().await?;
        let opened = lease::open_pending(&mut tx, id).await;
        assert_live(&mut tx).await?;
        tx.rollback().await?;
        TestResult::Ok(opened)
    })
    .await;
    assert_busy(&opened?);
    assert!(matches!(end, lease::DeferredEnd::Late), "{end:?}");
    assert_eq!(snapshot(pool, id).await?, before);
    Ok(())
}

/// An open committed on its own that waits for a connection past the
/// caller's deadline is refused as late, and lands nothing: the deadline it
/// binds is read once it holds the connection.
#[tokio::test]
async fn a_lone_open_that_waits_for_a_connection_past_its_deadline_is_late() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let one = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&test_db.database_url)
        .await?;
    let db = Db::from(one.clone());
    let id = insert_sandbox(pool, "stopped").await?;
    let before = snapshot(pool, id).await?;
    let held = one.acquire().await?;
    let late = lease::PendingOpen {
        open_by: Some(Instant::now() + Duration::from_millis(300)),
        ..pending(OperationKind::Start)
    };
    let (opened, end) = lease::deferred(id, late, async {
        let release = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(600)).await;
            drop(held);
        });
        let opened = lease::open_pending_now(&db, id).await;
        release.await?;
        TestResult::Ok(opened)
    })
    .await;
    assert_busy(&opened?);
    assert!(matches!(end, lease::DeferredEnd::Late), "{end:?}");
    assert_eq!(snapshot(pool, id).await?, before);
    Ok(())
}

/// A lone open that waits on the sandbox row, locked and released
/// unchanged, past its caller's deadline is refused as late and lands
/// nothing: the deadline is checked once the row's lock is held.
#[tokio::test]
async fn a_lone_open_that_waits_on_the_row_lock_past_its_deadline_is_late() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "stopped").await?;
    let before = snapshot(pool, id).await?;
    let mut locker = pool.begin().await?;
    sqlx::query("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE")
        .bind(id.as_uuid())
        .execute(&mut *locker)
        .await?;
    let late = lease::PendingOpen {
        open_by: Some(Instant::now() + Duration::from_millis(300)),
        ..pending(OperationKind::Start)
    };
    let (opened, end) = lease::deferred(id, late, async {
        let release = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(600)).await;
            locker.rollback().await
        });
        let opened = lease::open_pending_now(&db, id).await;
        release.await??;
        TestResult::Ok(opened)
    })
    .await;
    assert_busy(&opened?);
    assert!(matches!(end, lease::DeferredEnd::Late), "{end:?}");
    assert_eq!(snapshot(pool, id).await?, before);
    Ok(())
}

/// A fused first write (an open that lands in the write itself) that waits
/// on the sandbox row, locked and released unchanged, past its caller's
/// deadline is refused as late and lands nothing, as a lone open is: the
/// statement's own deadline test passed before the wait, and Postgres
/// doesn't re-run it for a row the holder left unchanged, so the deadline
/// is checked again once the write returns. Both shapes: the suspend claim,
/// in a transaction of its own, and the delete intent, in its caller's.
#[tokio::test]
async fn a_fused_open_that_waits_on_the_row_lock_past_its_deadline_is_late() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let lock = |id: SandboxId| async move {
        let mut locker = pool.begin().await?;
        sqlx::query("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE")
            .bind(id.as_uuid())
            .execute(&mut *locker)
            .await?;
        TestResult::Ok(tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(600)).await;
            locker.rollback().await
        }))
    };
    let late = |kind| lease::PendingOpen {
        open_by: Some(Instant::now() + Duration::from_millis(300)),
        ..pending(kind)
    };

    let id = insert_sandbox(pool, "started").await?;
    run_execution(pool, id).await?;
    let before = snapshot(pool, id).await?;
    let release = lock(id).await?;
    let (claimed, end) = lease::deferred(id, late(OperationKind::Suspend), async {
        pplx_space_sandbox_store::suspend::claim_from(
            &db,
            id,
            ExecutionGeneration::new(1).expect("generation"),
            &PodUid::parse("uid-1").expect("pod uid"),
            &[L::Started, L::Paused],
        )
        .await
    })
    .await;
    release.await??;
    assert_busy(&claimed);
    assert!(matches!(end, lease::DeferredEnd::Late), "{end:?}");
    assert_eq!(snapshot(pool, id).await?, before);

    let id = insert_sandbox(pool, "started").await?;
    let before = snapshot(pool, id).await?;
    let release = lock(id).await?;
    let (marked, end) = lease::deferred(id, late(OperationKind::Delete), async {
        let mut tx = db.begin().await?;
        let marked = pplx_space_sandbox_store::delete::mark_deleting(&mut tx, id).await;
        tx.rollback().await?;
        TestResult::Ok(marked)
    })
    .await;
    release.await??;
    assert_busy(&marked?);
    assert!(matches!(end, lease::DeferredEnd::Late), "{end:?}");
    assert_eq!(snapshot(pool, id).await?, before);
    Ok(())
}

/// Work that outlives its gate (a cancelled request's detached work) is
/// refused as busy: nothing is left to close what it would open.
#[tokio::test]
async fn an_open_after_the_gate_is_gone_is_busy() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "stopped").await?;
    let before = snapshot(pool, id).await?;
    let (handle, end) = lease::deferred(id, pending(OperationKind::Start), async {
        pplx_space_fencing_token::handle()
    })
    .await;
    assert!(matches!(end, lease::DeferredEnd::Unopened), "{end:?}");
    let opened = pplx_space_fencing_token::enter(handle, async {
        let mut tx = db.begin().await?;
        let opened = lease::open_pending(&mut tx, id).await;
        assert_live(&mut tx).await?;
        tx.rollback().await?;
        TestResult::Ok(opened)
    })
    .await?;
    assert_busy(&opened);
    assert_eq!(snapshot(pool, id).await?, before);
    Ok(())
}

/// A first write that opens in its own update (the delete intent) and
/// misses on another open operation is busy in a live transaction.
#[tokio::test]
async fn a_delete_intent_behind_another_operation_is_busy() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    open_other(&db, id).await?;
    let before = snapshot(pool, id).await?;
    let (marked, end) = lease::deferred(id, pending(OperationKind::Delete), async {
        let mut tx = db.begin().await?;
        let marked = pplx_space_sandbox_store::delete::mark_deleting(&mut tx, id).await;
        assert_live(&mut tx).await?;
        tx.rollback().await?;
        TestResult::Ok(marked)
    })
    .await;
    assert_busy(&marked?);
    assert!(
        matches!(end, lease::DeferredEnd::Refused(Ok(Acquired::Busy { .. }))),
        "{end:?}"
    );
    assert_eq!(snapshot(pool, id).await?, before);
    Ok(())
}

/// A first write that runs in a transaction of its own (the suspend claim)
/// and misses on another open operation is busy, and claims nothing.
#[tokio::test]
async fn a_suspend_claim_behind_another_operation_is_busy() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    run_execution(pool, id).await?;
    open_other(&db, id).await?;
    let before = snapshot(pool, id).await?;
    let (claimed, end) = lease::deferred(id, pending(OperationKind::Suspend), async {
        pplx_space_sandbox_store::suspend::claim_from(
            &db,
            id,
            ExecutionGeneration::new(1).expect("generation"),
            &PodUid::parse("uid-1").expect("pod uid"),
            &[L::Started, L::Paused],
        )
        .await
    })
    .await;
    assert_busy(&claimed);
    assert!(
        matches!(end, lease::DeferredEnd::Refused(Ok(Acquired::Busy { .. }))),
        "{end:?}"
    );
    assert_eq!(snapshot(pool, id).await?, before);
    Ok(())
}

/// A wake that finds a suspend open before the suspend recorded its capture
/// doesn't run, and the row is untouched: it's the typed busy `409` and its
/// `Retry-After`, like any operation that finds another one open.
#[tokio::test]
async fn a_wake_behind_an_uncaptured_suspend_is_refused() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    run_execution(pool, id).await?;
    let acquired = lease::acquire(&db, id, OperationKind::Suspend, "other", None, MINUTE).await?;
    assert!(matches!(acquired, Acquired::Opened { .. }), "{acquired:?}");
    let before = snapshot(pool, id).await?;
    // A resume reads nothing first, so the refusal reaches it at its own
    // open before the node call (tests.rs pins that); a start and a
    // restore read the row first.
    for kind in [OperationKind::Start, OperationKind::Restore] {
        let ran = Arc::new(AtomicBool::new(false));
        let flag = ran.clone();
        let error = super::supersede_tests::gate()
            .guard(&db, id, Some(kind), async move {
                flag.store(true, Ordering::SeqCst);
                Ok(())
            })
            .await
            .expect_err("refused");
        let case = format!("{kind:?}");
        assert!(!ran.load(Ordering::SeqCst), "{case} ran");
        assert_eq!(error.status(), axum::http::StatusCode::CONFLICT, "{case}");
        assert_eq!(
            error.retry_after_cause(),
            Some(ControllerRetryAfterCause::LifecycleOperationOpen),
            "{case}"
        );
        assert_eq!(
            error.retry_after_header(),
            Some(super::BUSY_RETRY_AFTER),
            "{case}"
        );
        assert_eq!(snapshot(pool, id).await?, before, "{case}");
    }
    Ok(())
}

/// A wake that ran, met a matching wake at its first write and joined it,
/// then found that wake failed, can't run again in the same request: it
/// answers the typed busy `409`, since its write landed nothing, and its
/// caller retries.
#[tokio::test]
async fn a_wake_that_joined_a_failed_wake_after_running_is_busy() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "stopped").await?;
    let epoch_of = || async {
        sqlx::query_as::<_, (i64, Option<String>, String)>(sql!(
            "SELECT lifecycle_epoch, op_kind, lifecycle FROM sandboxes WHERE id = $1"
        ))
        .bind(id)
        .fetch_one(pool)
        .await
    };
    let ran = Arc::new(AtomicBool::new(false));
    let winner_epoch = Arc::new(AtomicI64::new(0));
    let (flag, opened, op_db) = (ran.clone(), winner_epoch.clone(), db.clone());
    let operation = move |_| async move {
        flag.store(true, Ordering::SeqCst);
        // A matching start opens first, in a task of its own so this
        // operation's pending open stays out of it, and fails shortly after.
        let winner_db = op_db.clone();
        let winner = tokio::spawn(async move {
            let acquired = lease::acquire_joinable(
                &winner_db,
                id,
                OperationKind::Start,
                "winner",
                None,
                MINUTE,
                Some("wake"),
            )
            .await
            .expect("winner opens");
            let Acquired::Opened { epoch, .. } = acquired else {
                panic!("the winner didn't open: {acquired:?}");
            };
            let closer = winner_db.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(200)).await;
                lease::close(
                    &closer,
                    id,
                    epoch,
                    pplx_space_golden_lifecycle::lease::Outcome::Failed,
                )
                .await
                .expect("winner closes")
            });
            epoch.get()
        });
        opened.store(winner.await.expect("winner task"), Ordering::SeqCst);
        // This start's first write meets it and is refused.
        lease::open_pending_now(&op_db, id)
            .await
            .map_err(|error| ControllerError::conflict(error.to_string()))
    };
    let started = Instant::now();
    let error = super::Gate::new(super::Config::default())
        .guard_joining(
            &db,
            id,
            Some(OperationKind::Start),
            "wake",
            operation,
            Duration::from_secs(30),
            || (),
        )
        .await
        .expect_err("busy");
    assert!(ran.load(Ordering::SeqCst), "the wake ran once");
    assert!(
        started.elapsed() >= Duration::from_millis(200),
        "it waited for the winner"
    );
    assert_eq!(error.status(), axum::http::StatusCode::CONFLICT, "{error}");
    assert_eq!(
        error.retry_after_header(),
        Some(super::BUSY_RETRY_AFTER),
        "{error}"
    );
    assert_eq!(
        error.retry_after_cause(),
        Some(ControllerRetryAfterCause::LifecycleOperationOpen),
        "{error}"
    );
    // Only the winner opened, and it closed failed: the refused wake
    // opened no epoch of its own.
    let (epoch, open, lifecycle) = epoch_of().await?;
    assert_eq!(epoch, winner_epoch.load(Ordering::SeqCst));
    assert_eq!((open, lifecycle.as_str()), (None, "stopped"));
    Ok(())
}

mod lease_invariants;
