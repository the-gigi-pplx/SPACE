//! The lease refuses an operation's open as busy ([`lease::is_busy`]): one
//! case per kind of refusal and per kind of first write that raises it. Each
//! checks that the refusal is the client-side typed result rather than a
//! server error (the transaction it was refused in stays usable, so the
//! server raised nothing and logged no `LF001`), and that the row is byte
//! for byte what it was.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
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

use crate::controllers::ControllerRetryAfterCause;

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

/// Gives `id` a running execution at generation 1 with pod UID `uid-1`.
async fn run_execution(pool: &PgPool, id: SandboxId) -> TestResult<()> {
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
async fn snapshot(pool: &PgPool, id: SandboxId) -> TestResult<(Option<String>, Option<String>)> {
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

/// A first write that runs as a statement of its own (the suspend claim)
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

/// A wake the gate refuses for an open suspend keeps the `503` a wake that
/// found the suspend finalizing has always answered, marked as the lease's
/// refusal so a queued wake waits for it as busy. It doesn't run, and the
/// row is untouched.
#[tokio::test]
async fn a_wake_behind_an_open_suspend_is_the_lease_refusal() -> TestResult {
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
    // A resume reads nothing before its one result write, so the refusal
    // reaches it there; a start and a restore read the row first.
    for kind in [OperationKind::Start, OperationKind::Restore] {
        let ran = Arc::new(AtomicBool::new(false));
        let flag = ran.clone();
        let error = super::Gate::new(super::Config::default())
            .guard(&db, id, Some(kind), async move {
                flag.store(true, Ordering::SeqCst);
                Ok(())
            })
            .await
            .expect_err("refused");
        assert!(!ran.load(Ordering::SeqCst), "{kind:?} ran");
        assert_eq!(
            error.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "{kind:?}"
        );
        assert_eq!(
            error.retry_after_cause(),
            Some(ControllerRetryAfterCause::RestoreInFlight),
            "{kind:?}"
        );
        assert!(error.is_refused_by_open_suspend(), "{kind:?}");
        assert_eq!(snapshot(pool, id).await?, before, "{kind:?}");
    }
    Ok(())
}
