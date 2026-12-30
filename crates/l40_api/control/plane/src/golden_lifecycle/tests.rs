use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::http::StatusCode;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_golden_lifecycle::graph::OperationKind;
use pplx_space_golden_lifecycle::lease::Epoch;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_lifecycle::action::SandboxAction;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle as L};
use pplx_space_sandbox_store::lifecycle_lease::{self as lease, Acquired, Settle, settle};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::reconciler::tick;
use super::{Config, ConfigError, Gate, OP_DEADLINE_ENV, operation_for};
use crate::controllers::ControllerError;

pub(super) fn env(
    pairs: &'static [(&'static str, &'static str)],
) -> impl Fn(&str) -> Option<String> {
    move |name| {
        pairs
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).to_owned())
    }
}

#[test]
fn the_gate_reads_its_deadline_from_the_environment() {
    assert_eq!(Config::from_lookup(env(&[])), Ok(Config::default()));
    let config = Config::from_lookup(env(&[(OP_DEADLINE_ENV, "7")])).expect("valid");
    assert_eq!(config.op_deadline, Duration::from_secs(7));
    assert_eq!(
        Config::from_lookup(env(&[(OP_DEADLINE_ENV, "0")])),
        Err(ConfigError::Seconds(OP_DEADLINE_ENV, "0".into()))
    );
}

#[test]
fn every_lifecycle_action_maps_to_one_operation() {
    use SandboxAction as A;
    assert_eq!(
        operation_for(A::Suspend, None),
        Some(OperationKind::Suspend)
    );
    assert_eq!(
        operation_for(A::Restore, None),
        Some(OperationKind::Restore)
    );
    assert_eq!(operation_for(A::Resume, None), Some(OperationKind::Resume));
    assert_eq!(operation_for(A::Pause, None), Some(OperationKind::Pause));
    assert_eq!(operation_for(A::Stop, None), Some(OperationKind::Stop));
    assert_eq!(operation_for(A::Kill, None), Some(OperationKind::Stop));
    assert_eq!(
        operation_for(A::Wake, Some(L::Suspended)),
        Some(OperationKind::Restore)
    );
    assert_eq!(
        operation_for(A::Resume, Some(L::Paused)),
        Some(OperationKind::Resume)
    );
    for action in [
        A::Wake,
        A::Start,
        A::ImplicitWake(pplx_space_substrate::ExecutionActivityKind::Access),
    ] {
        assert_eq!(
            operation_for(action, Some(L::Suspending)),
            Some(OperationKind::Restore),
            "a wake of a suspending row resumes its capture as a restore: {action:?}"
        );
    }
    for action in [A::Wake, A::Start] {
        assert_eq!(
            operation_for(action, Some(L::Paused)),
            Some(OperationKind::Start),
            "a wake or start of a paused row runs the start path, fenced: {action:?}"
        );
    }
    assert_eq!(
        operation_for(A::Start, Some(L::Stopped)),
        Some(OperationKind::Start)
    );
    for action in [
        A::Wake,
        A::Start,
        A::ImplicitWake(pplx_space_substrate::ExecutionActivityKind::Access),
    ] {
        assert_eq!(
            operation_for(action, Some(L::Started)),
            Some(OperationKind::Start),
            "a wake of a started sandbox can redispatch it: {action:?}"
        );
    }
    for action in [A::Stats, A::OpenPort, A::Checkpoint, A::Update, A::Spaced] {
        assert_eq!(operation_for(action, Some(L::Started)), None, "{action:?}");
    }
}

/// A wake never runs ungated: whatever lifecycle it meets, a transitional
/// one, or one it didn't load, it opens an operation, so an open operation
/// or a hold refuses it.
#[test]
fn a_wake_opens_an_operation_from_every_lifecycle() {
    use SandboxAction as A;
    for action in [
        A::Wake,
        A::Start,
        A::ImplicitWake(pplx_space_substrate::ExecutionActivityKind::Access),
    ] {
        for lifecycle in L::all() {
            assert!(
                operation_for(action, Some(*lifecycle)).is_some(),
                "{action:?} on {lifecycle:?}"
            );
        }
        assert_eq!(operation_for(action, None), Some(OperationKind::Start));
    }
}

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

pub(super) async fn observe(pool: &PgPool, id: SandboxId, status: &str) -> TestResult<()> {
    let node = pplx_space_accounts::NodeId::new();
    pplx_space_db_test_fixtures::insert_ready_worker_node(pool, node).await?;
    // The report is the placed node's and newer than any deadline a test
    // lets pass, so a repair reads it as fresh evidence.
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = $2 WHERE id = $1"
    ))
    .bind(id)
    .bind(node)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_observed_states (sandbox_id, node_id, status, observed_at)
         VALUES ($1, $2, $3, now() + interval '1 hour')"
    ))
    .bind(id)
    .bind(node)
    .bind(status)
    .execute(pool)
    .await?;
    Ok(())
}

pub(super) async fn lease_row(
    pool: &PgPool,
    id: SandboxId,
) -> TestResult<(i64, Option<String>, Option<String>)> {
    Ok(sqlx::query_as(sql!(
        "SELECT lifecycle_epoch, last_outcome, hold_reason FROM sandboxes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

/// A delete retry for tests that expect none.
pub(super) fn no_delete_retry() -> super::reconciler::DeleteRetry {
    super::reconciler::DeleteRetry::new(
        None,
        std::sync::Arc::new(|id| {
            Box::pin(async move { Err(format!("no delete retry expected for {id}")) })
        }),
    )
}

pub(super) fn gate(op_deadline: Duration) -> Gate {
    Gate::new(Config {
        op_deadline,
        ..Config::default()
    })
}

/// An operation's first write, which opens its deferred lease.
pub(super) async fn opens(db: &Db, id: SandboxId) -> Result<(), ControllerError> {
    lease::open_pending_now(db, id)
        .await
        .map_err(|error| ControllerError::internal(error.to_string()))
}

/// An operation that opens and stays in flight until `release` fires.
pub(super) async fn held_open(
    db: Db,
    id: SandboxId,
    ran: Arc<AtomicBool>,
    release: tokio::sync::oneshot::Receiver<()>,
) -> Result<(), ControllerError> {
    opens(&db, id).await?;
    ran.store(true, Ordering::SeqCst);
    let _ = release.await;
    Ok(())
}

fn internal(error: impl std::fmt::Display) -> ControllerError {
    ControllerError::internal(error.to_string())
}

/// A pause or a resume opens the lease on its own before its node call, as
/// the controller runs it (`lifecycle_lease::open_pending_now_from`), and its
/// result write closes it at that epoch: each one advances the epoch once
/// and records itself completed.
#[tokio::test]
async fn a_pause_or_a_resume_opens_before_its_node_call_and_closes_in_its_result() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    let gate = gate(Duration::from_secs(60));
    for (before, kind, result, lifecycle) in [
        (0, OperationKind::Pause, Settle::Paused, "paused"),
        (1, OperationKind::Resume, Settle::Started, "started"),
    ] {
        let (db_op, pool_op) = (db.clone(), pool.clone());
        gate.guard(&db, id, Some(kind), async move {
            lease::open_pending_now_from(&db_op, id, &lease::opens_from(kind))
                .await
                .map_err(internal)?;
            // The node call would run here, with the operation open.
            let (epoch, _, _) = lease_row(&pool_op, id).await.map_err(internal)?;
            assert_eq!(epoch, before + 1, "the open committed before the node call");
            let open = lease::read(&db_op, id).await.map_err(internal)?;
            assert_eq!(
                open.and_then(|lease| lease.open).map(|open| open.kind),
                Some(kind),
                "{kind:?} is open"
            );
            assert!(settle(&db_op, id, result).await.map_err(internal)?);
            Ok(())
        })
        .await?;
        assert_eq!(lifecycle_of(pool, id).await?, lifecycle);
    }
    assert_eq!(
        lease_row(pool, id).await?,
        (2, Some("completed".into()), None)
    );
    assert!(
        lease::read(&db, id)
            .await?
            .is_some_and(|lease| lease.open.is_none())
    );
    Ok(())
}

/// The admission gate and the guarded writes agree: on a row resting in
/// each lifecycle, a pause's or a resume's open before its node call lands
/// exactly where admission allows it or finds it done, and where it lands
/// nothing, the refusal answers as admission's mapping does.
#[tokio::test]
async fn a_guarded_open_lands_exactly_where_admission_lets_it_run() -> TestResult {
    use pplx_space_golden_lifecycle::admission::{Admission, Facts, Request, admit};
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let gate = gate(Duration::from_secs(60));
    for lifecycle in L::all() {
        for (kind, action) in [
            (OperationKind::Pause, SandboxAction::Pause),
            (OperationKind::Resume, SandboxAction::Resume),
        ] {
            let case = format!("{kind} on {lifecycle:?}");
            let id = insert_sandbox(pool, lifecycle.as_str()).await?;
            let admitted = admit(Request::Op(kind), &Facts::resting(*lifecycle));
            let db_op = db.clone();
            let outcome = gate
                .guard(&db, id, Some(kind), async move {
                    lease::open_pending_now_from(&db_op, id, &lease::opens_from(kind))
                        .await
                        .map_err(internal)?;
                    if lease::open_must_run(id) {
                        return Err(
                            super::admission::refused_open(&db_op, id, action, kind, None).await,
                        );
                    }
                    Ok(())
                })
                .await;
            let (epoch, _, _) = lease_row(pool, id).await?;
            let runs = matches!(admitted, Admission::Allowed | Admission::Done);
            assert_eq!(epoch == 1, runs, "{case}: {admitted:?} opened at {epoch}");
            if runs {
                outcome.map_err(|error| format!("{case}: {error}"))?;
            } else {
                let status = outcome.err().map(|error| error.status());
                let want = super::admission::refusal(id, action, admitted, Some(*lifecycle))
                    .map(|error| error.status());
                assert_eq!(status, want, "{case}: {admitted:?}");
            }
        }
    }
    Ok(())
}

/// A pause or a resume reads nothing first: its open before the node call
/// is refused while another operation is open or a hold is set, which
/// answers as a refused open does, and the node call never runs.
#[tokio::test]
async fn a_pause_or_a_resume_open_is_refused_while_an_operation_is_open_or_held() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let open = insert_sandbox(pool, "started").await?;
    assert!(matches!(
        lease::acquire(
            &db,
            open,
            OperationKind::Suspend,
            "other",
            None,
            Duration::from_secs(60)
        )
        .await?,
        Acquired::Opened { .. }
    ));
    let held = insert_sandbox(pool, "started").await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET hold_reason = 'operator' WHERE id = $1"
    ))
    .bind(held)
    .execute(pool)
    .await?;
    for (id, supersede) in [(open, false), (open, true), (held, false), (held, true)] {
        let gate = super::supersede_tests::gate(supersede);
        let before = lease_row(pool, id).await?;
        for kind in [OperationKind::Pause, OperationKind::Resume] {
            let ran = Arc::new(AtomicBool::new(false));
            let (db_op, flag) = (db.clone(), ran.clone());
            let refused = gate
                .guard(&db, id, Some(kind), async move {
                    lease::open_pending_now_from(&db_op, id, &lease::opens_from(kind))
                        .await
                        .map_err(internal)?;
                    flag.store(true, Ordering::SeqCst);
                    Ok(())
                })
                .await
                .expect_err("refused");
            assert!(!ran.load(Ordering::SeqCst), "{kind:?}: the node call ran");
            // A wake refused by an open suspend answers retry-shortly with
            // the supersede off, as before it, and gets the typed busy
            // answer with it on.
            if (id, kind, supersede) == (open, OperationKind::Resume, false) {
                assert_eq!(
                    refused.status(),
                    StatusCode::SERVICE_UNAVAILABLE,
                    "{kind:?}"
                );
                assert!(refused.is_refused_behind_lifecycle_operation(), "{kind:?}");
            } else {
                assert_eq!(refused.status(), StatusCode::CONFLICT, "{kind:?}");
            }
            if (id, kind, supersede) == (open, OperationKind::Resume, true) {
                assert!(refused.retry_after_header().is_some(), "{kind:?}");
            }
        }
        assert_eq!(lifecycle_of(pool, id).await?, "started", "nothing landed");
        assert_eq!(lease_row(pool, id).await?, before, "nothing committed");
    }
    Ok(())
}

/// An operation that opened between the gate's read and an operation's
/// first write refuses it there: the write raises, nothing in its
/// transaction lands, and the call answers as a refused open does.
#[tokio::test]
async fn an_open_that_lands_after_the_read_refuses_the_first_write() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    let gate = gate(Duration::from_secs(60));
    let (db_op, pool_op) = (db.clone(), pool.clone());
    let refused = gate
        .guard(&db, id, Some(OperationKind::Stop), async move {
            // Another operation opens after the gate's read.
            let other = lease::acquire(
                &pool_op,
                id,
                OperationKind::Suspend,
                "other",
                None,
                Duration::from_secs(60),
            )
            .await
            .map_err(internal)?;
            assert!(matches!(other, Acquired::Opened { .. }), "{other:?}");
            let mut tx = db_op.begin().await.map_err(internal)?;
            sqlx::query(sql!(
                "UPDATE sandboxes SET lifecycle = 'stopping' WHERE id = $1"
            ))
            .bind(id)
            .execute(pplx_space_postgres_pool::Executor::into_sqlx(&mut tx))
            .await
            .map_err(internal)?;
            let opened = lease::open_pending(&mut tx, id).await;
            assert!(
                opened.as_ref().is_err_and(lease::is_fence_refusal),
                "{opened:?}"
            );
            Err::<(), _>(ControllerError::internal("the first write was refused"))
        })
        .await
        .expect_err("refused");
    assert_eq!(refused.status(), StatusCode::CONFLICT);
    assert_eq!(lifecycle_of(pool, id).await?, "started", "nothing landed");
    let (epoch, outcome, _) = lease_row(pool, id).await?;
    assert_eq!(
        (epoch, outcome),
        (1, None),
        "only the other operation opened"
    );
    Ok(())
}

/// A transaction that opened and then rolled back opened nothing: a later
/// opening write in the same operation opens again, and an operation that
/// fails after such a rollback closes nothing at the epoch, which a later
/// opener may hold.
#[tokio::test]
async fn an_open_whose_transaction_rolled_back_opens_nothing() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    let gate = gate(Duration::from_secs(60));
    let db_op = db.clone();
    gate.guard(&db, id, Some(OperationKind::Suspend), async move {
        let mut tx = db_op.begin().await.map_err(internal)?;
        lease::open_pending(&mut tx, id).await.map_err(internal)?;
        assert_eq!(lease::fence_epoch(id), Some(1));
        tx.rollback().await.map_err(internal)?;
        // The retried write opens again, at the epoch the rollback freed.
        let mut tx = db_op.begin().await.map_err(internal)?;
        lease::open_pending(&mut tx, id).await.map_err(internal)?;
        tx.commit().await.map_err(internal)?;
        assert_eq!(lease::fence_epoch(id), Some(1));
        Ok(())
    })
    .await?;
    assert_eq!(
        lease_row(pool, id).await?,
        (1, Some("completed".into()), None)
    );

    let (db_op, pool_op) = (db.clone(), pool.clone());
    gate.guard(&db, id, Some(OperationKind::Suspend), async move {
        let mut tx = db_op.begin().await.map_err(internal)?;
        lease::open_pending(&mut tx, id).await.map_err(internal)?;
        tx.rollback().await.map_err(internal)?;
        let other = lease::acquire(
            &pool_op,
            id,
            OperationKind::Stop,
            "other",
            None,
            Duration::from_secs(60),
        )
        .await
        .map_err(internal)?;
        assert!(matches!(other, Acquired::Opened { .. }), "{other:?}");
        Err::<(), _>(ControllerError::internal("failed after the rollback"))
    })
    .await
    .expect_err("failed");
    assert!(
        lease::read(&db, id)
            .await?
            .is_some_and(|lease| lease.open.is_some() && lease.epoch == Epoch::new(2)),
        "the gate didn't close the other opener's operation"
    );
    Ok(())
}

/// A result write fenced at an open whose transaction rolled back doesn't
/// land on, or close, a later opener's operation at the recycled epoch.
#[tokio::test]
async fn a_result_write_after_a_rolled_back_open_spares_the_epochs_new_owner() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    let gate = gate(Duration::from_secs(60));
    let (db_op, pool_op) = (db.clone(), pool.clone());
    gate.guard(&db, id, Some(OperationKind::Suspend), async move {
        let mut tx = db_op.begin().await.map_err(internal)?;
        lease::open_pending(&mut tx, id).await.map_err(internal)?;
        let epoch = lease::fence_epoch(id);
        tx.rollback().await.map_err(internal)?;
        let other = lease::acquire(
            &pool_op,
            id,
            OperationKind::Stop,
            "other",
            None,
            Duration::from_secs(60),
        )
        .await
        .map_err(internal)?;
        assert!(
            matches!(other, Acquired::Opened { epoch: opened, .. } if Some(opened.get()) == epoch),
            "{other:?}"
        );
        let written = settle(&pool_op, id, Settle::Suspended)
            .await
            .map_err(internal)?;
        assert!(!written, "the result landed at another operation's epoch");
        Ok(())
    })
    .await?;
    assert_eq!(
        lifecycle_of(pool, id).await?,
        "started",
        "the refused result left the row alone"
    );
    assert!(
        lease::read(&db, id)
            .await?
            .is_some_and(|lease| lease.open.is_some()),
        "the other opener's operation is still open"
    );
    Ok(())
}

/// Work that outlives its gate (a cancelled request's detached wake) can't
/// open after the gate is gone, even to replay an open whose transaction
/// rolled back, and still sees that the open didn't land.
#[tokio::test]
async fn detached_work_after_the_gate_cannot_reopen_a_rolled_back_open() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    let gate = gate(Duration::from_secs(60));
    let db_op = db.clone();
    let scope = gate
        .guard(&db, id, Some(OperationKind::Suspend), async move {
            let mut tx = db_op.begin().await.map_err(internal)?;
            lease::open_pending(&mut tx, id).await.map_err(internal)?;
            tx.rollback().await.map_err(internal)?;
            Ok(pplx_space_fencing_token::handle())
        })
        .await?;
    let db_late = db.clone();
    let (reopened, status, xact) = pplx_space_fencing_token::enter(scope, async move {
        let status = lease::scope_open_status(&db_late, id).await;
        let mut tx = db_late.begin().await?;
        let reopened = lease::open_pending(&mut tx, id).await;
        tx.rollback().await?;
        Ok::<_, pplx_space_postgres_pool::DbError>((reopened, status, lease::fence_xact(id)))
    })
    .await?;
    assert!(
        reopened.as_ref().is_err_and(lease::is_fence_refusal),
        "{reopened:?}"
    );
    assert_eq!(status?, lease::ScopeOpen::NotLanded);
    assert!(xact.is_some(), "the opening transaction is still checked");
    assert!(
        lease::read(&db, id)
            .await?
            .is_none_or(|lease| lease.open.is_none()),
        "nothing opened"
    );
    Ok(())
}

/// A gate dropped mid-operation (the request was cancelled) ends its scope
/// too: its detached work can't replay an open whose transaction rolled
/// back, and a write that would otherwise skip the open raises the refusal.
#[tokio::test]
async fn detached_work_after_a_cancelled_gate_cannot_open() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    let gate = gate(Duration::from_secs(60));
    let db_op = db.clone();
    let slot = Arc::new(std::sync::Mutex::new(None));
    let kept = slot.clone();
    let cancelled = tokio::time::timeout(
        Duration::from_secs(2),
        gate.guard(&db, id, Some(OperationKind::Suspend), async move {
            let mut tx = db_op.begin().await.map_err(internal)?;
            lease::open_pending(&mut tx, id).await.map_err(internal)?;
            tx.rollback().await.map_err(internal)?;
            *kept.lock().expect("slot") = Some(pplx_space_fencing_token::handle());
            std::future::pending::<Result<(), ControllerError>>().await
        }),
    )
    .await;
    assert!(cancelled.is_err(), "the gate was dropped mid-operation");
    let scope = slot.lock().expect("slot").take().flatten();
    let db_late = db.clone();
    let reopened = pplx_space_fencing_token::enter(scope, async move {
        let mut tx = db_late.begin().await?;
        let reopened = lease::open_pending(&mut tx, id).await;
        tx.rollback().await?;
        Ok::<_, pplx_space_postgres_pool::DbError>(reopened)
    })
    .await?;
    assert!(
        reopened.as_ref().is_err_and(lease::is_fence_refusal),
        "{reopened:?}"
    );
    assert!(
        lease::read(&db, id)
            .await?
            .is_none_or(|lease| lease.open.is_none()),
        "nothing opened"
    );

    // Cancelled before anything opened: the claim path raises the refusal
    // instead of landing unfenced.
    let slot = Arc::new(std::sync::Mutex::new(None));
    let kept = slot.clone();
    let _ = tokio::time::timeout(
        Duration::from_secs(2),
        gate.guard(&db, id, Some(OperationKind::Suspend), async move {
            *kept.lock().expect("slot") = Some(pplx_space_fencing_token::handle());
            std::future::pending::<Result<(), ControllerError>>().await
        }),
    )
    .await;
    let scope = slot.lock().expect("slot").take().flatten();
    assert!(
        pplx_space_fencing_token::enter(scope, async move { lease::open_must_run(id) }).await,
        "a cancelled scope's write runs the open, which refuses"
    );
    Ok(())
}

/// An open that lands past the caller's own deadline (a wake's ready
/// timeout) is refused, so the operation doesn't dispatch late work, and
/// nothing opens.
#[tokio::test]
async fn an_open_past_the_callers_deadline_is_refused() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    let open = lease::PendingOpen {
        kind: OperationKind::Start,
        owner: "late".into(),
        key: None,
        deadline: Duration::from_secs(60),
        join: None,
        open_by: Some(std::time::Instant::now()),
        retry_bound: None,
        supersede: false,
    };
    let db_op = db.clone();
    let (opened, end) = lease::deferred(id, open, async move {
        let mut tx = db_op.begin().await?;
        let opened = lease::open_pending(&mut tx, id).await;
        tx.rollback().await?;
        Ok::<_, pplx_space_postgres_pool::DbError>(opened)
    })
    .await;
    let opened = opened?;
    assert!(
        opened.as_ref().is_err_and(lease::is_fence_refusal),
        "{opened:?}"
    );
    assert!(matches!(end, lease::DeferredEnd::Late), "{end:?}");
    assert!(
        lease::read(&db, id)
            .await?
            .is_none_or(|lease| lease.open.is_none()),
        "nothing opened"
    );
    Ok(())
}

/// A claim's open ([`lease::open_pending_from`]) on a row in a lifecycle the
/// claim doesn't take opens nothing and doesn't wait for the row's lock,
/// like the claim itself: a restore that finds the row already `started`
/// mustn't queue behind a concurrent delete holding the row.
#[tokio::test]
async fn a_claim_open_skips_a_row_the_claim_would_not_take() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    let before = lease_row(pool, id).await?;
    let mut holder = pool.begin().await?;
    sqlx::query(sql!("SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(id)
        .execute(&mut *holder)
        .await?;
    let gate = gate(Duration::from_secs(60));
    let db_op = db.clone();
    gate.guard(&db, id, Some(OperationKind::Restore), async move {
        let mut tx = db_op.begin().await.map_err(internal)?;
        let open = lease::open_pending_from(&mut tx, id, &["suspended", "restoring"]);
        tokio::time::timeout(Duration::from_secs(5), open)
            .await
            .map_err(|_| ControllerError::internal("the open waited for the row lock"))?
            .map_err(internal)?;
        // Nothing opened; the claim that follows is fenced off instead.
        assert_eq!(lease::fence_epoch(id), Some(i64::MAX));
        tx.commit().await.map_err(internal)?;
        Ok(())
    })
    .await?;
    holder.rollback().await?;
    assert_eq!(lease_row(pool, id).await?, before);
    Ok(())
}

/// An open that isn't under the caller's row lock waits for the sandbox row
/// in its own update and lands after the holder lets go. The lease is the
/// sandbox row, so the open takes one row lock and issues no lock statement
/// of its own: there's no second row it could hold while it waits.
#[tokio::test]
async fn an_open_waits_for_the_sandbox_row_in_its_own_update() -> TestResult {
    // The holder, the operation and the probe each hold a connection.
    let Some(test_db) = pplx_space_db_test_fixtures::try_pg_test_db_with_max_connections(5).await?
    else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "suspended").await?;
    let mut holder = pool.begin().await?;
    sqlx::query(sql!("SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(id)
        .execute(&mut *holder)
        .await?;
    let gate = gate(Duration::from_secs(60));
    let db_op = db.clone();
    let operation = gate.guard(&db, id, Some(OperationKind::Restore), async move {
        let mut tx = db_op.begin().await.map_err(internal)?;
        lease::open_pending_from(&mut tx, id, &["suspended", "restoring"])
            .await
            .map_err(internal)?;
        tx.commit().await.map_err(internal)?;
        Ok(())
    });
    let check = async {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                // `pg_stat_activity` keeps only the statement's first
                // kilobyte, so the probe matches its opening.
                let waiting = sqlx::query_scalar::<_, bool>(sql!(
                    "SELECT EXISTS (
                         SELECT 1 FROM pg_stat_activity
                          WHERE datname = current_database()
                            AND wait_event_type = 'Lock'
                            AND query LIKE '%lifecycle_lease:%WITH prior AS (%'
                     )"
                ))
                .fetch_one(pool)
                .await?;
                if waiting {
                    return Ok::<_, sqlx::Error>(());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .map_err(|_| "the open never waited for the sandbox row")??;
        holder.rollback().await?;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    };
    let (result, waited) = tokio::join!(operation, check);
    result?;
    waited?;
    assert_eq!(
        lease_row(pool, id).await?.0,
        1,
        "the open landed after the wait"
    );
    Ok(())
}

/// A pause or a resume whose node call overlapped another operation that
/// finished (a stop, here) doesn't overwrite that operation's result, by the
/// rule main's stamps keep; like main's refused stamp, the call still
/// answers for its node call.
#[tokio::test]
async fn a_one_write_result_doesnt_overwrite_an_operation_that_finished_meanwhile() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let gate = gate(Duration::from_secs(60));
    for (from, kind, result) in [
        ("stopped", OperationKind::Pause, Settle::Paused),
        ("suspended", OperationKind::Resume, Settle::Started),
        ("suspended", OperationKind::Stop, Settle::Stopped),
    ] {
        let id = insert_sandbox(pool, from).await?;
        let db_op = db.clone();
        gate.guard(&db, id, Some(kind), async move {
            let written = settle(&db_op, id, result).await.map_err(internal)?;
            assert!(!written, "{kind:?} from {from}: refused");
            Ok(())
        })
        .await?;
        assert_eq!(lifecycle_of(pool, id).await?, from, "nothing landed");
        assert!(
            lease::read(&db, id)
                .await?
                .is_some_and(|lease| lease.open.is_none()),
            "{kind:?} from {from}: nothing left open"
        );
    }
    Ok(())
}

/// A claim's open that misses its lifecycles fences the claim that follows
/// at an epoch no lease holds, so a row that moved into one of them in
/// between isn't claimed outside an operation.
#[tokio::test]
async fn a_claim_open_that_misses_fences_the_claim_that_follows() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    let gate = gate(Duration::from_secs(60));
    let db_op = db.clone();
    gate.guard(&db, id, Some(OperationKind::Restore), async move {
        let mut tx = db_op.begin().await.map_err(internal)?;
        lease::open_pending_from(&mut tx, id, &["suspended", "restoring"])
            .await
            .map_err(internal)?;
        tx.commit().await.map_err(internal)?;
        assert_eq!(lease::fence_epoch(id), Some(i64::MAX));
        // A later opening write still opens.
        lease::open_pending_now(&db_op, id)
            .await
            .map_err(internal)?;
        assert_eq!(lease::fence_epoch(id), Some(1));
        Ok(())
    })
    .await?;
    assert_eq!(
        lease_row(pool, id).await?,
        (1, Some("completed".into()), None)
    );
    Ok(())
}

#[tokio::test]
async fn the_gate_refuses_a_concurrent_operation_before_it_runs() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let db = Db::from(test_db.pool.clone());
    let id = insert_sandbox(&test_db.pool, "started").await?;
    let gate = gate(Duration::from_secs(60));

    let (release, hold) = tokio::sync::oneshot::channel();
    let first_ran = Arc::new(AtomicBool::new(false));
    let first = {
        let (gate, db, ran) = (gate.clone(), db.clone(), first_ran.clone());
        tokio::spawn(async move {
            gate.guard(
                &db,
                id,
                Some(OperationKind::Suspend),
                held_open(db.clone(), id, ran, hold),
            )
            .await
        })
    };
    while !first_ran.load(Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let second_ran = Arc::new(AtomicBool::new(false));
    let ran = second_ran.clone();
    let refused = gate
        .guard(&db, id, Some(OperationKind::Stop), async move {
            ran.store(true, Ordering::SeqCst);
            Ok(())
        })
        .await;
    let error = refused.expect_err("a second operation is refused");
    assert_eq!(error.status(), StatusCode::CONFLICT);
    assert!(
        !second_ran.load(Ordering::SeqCst),
        "the refused operation never ran"
    );

    let _ = release.send(());
    first.await??;
    assert_eq!(
        lease_row(&test_db.pool, id).await?,
        (1, Some("completed".into()), None)
    );
    Ok(())
}

/// A lifecycle a newer release wrote isn't "not found": the gate refuses
/// the operation before it runs, and nothing is committed.
#[tokio::test]
async fn the_gate_refuses_a_lifecycle_it_cant_read() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let db = Db::from(test_db.pool.clone());
    let id = insert_sandbox(&test_db.pool, "hibernated").await?;
    let gate = gate(Duration::from_secs(60));
    let ran = Arc::new(AtomicBool::new(false));
    let flag = ran.clone();
    let refused = gate
        .guard(&db, id, Some(OperationKind::Start), async move {
            flag.store(true, Ordering::SeqCst);
            Ok(())
        })
        .await;
    let error = refused.expect_err("refused");
    assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(!ran.load(Ordering::SeqCst), "the operation never ran");
    assert_eq!(
        lease_row(&test_db.pool, id).await?,
        (0, None, None),
        "nothing committed"
    );
    Ok(())
}

async fn set_lifecycle(
    pool: &PgPool,
    id: SandboxId,
    lifecycle: &str,
) -> Result<(), ControllerError> {
    sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
        .bind(id)
        .bind(lifecycle)
        .execute(pool)
        .await
        .map(drop)
        .map_err(|error| ControllerError::internal(error.to_string()))
}

const WAIT: Duration = Duration::from_secs(10);

async fn within<T>(what: &str, future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(WAIT, future)
        .await
        .unwrap_or_else(|_| panic!("{what} took over {WAIT:?}"))
}

/// The join key the tests' wakes open and join with, unless a test says
/// otherwise.
const WAKE: &str = "wake";

/// A wake of `kind` held open by the gate until `release`, which then lands
/// (`started`) or fails. Resolves once it's running under its lease.
async fn open_wake(
    gate: &Gate,
    pool: &PgPool,
    id: SandboxId,
    kind: OperationKind,
    lands: bool,
) -> (
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<(), ControllerError>>,
) {
    open_wake_as(gate, pool, id, kind, WAKE, lands).await
}

/// [`open_wake`] opened with join key `key`.
async fn open_wake_as(
    gate: &Gate,
    pool: &PgPool,
    id: SandboxId,
    kind: OperationKind,
    key: &'static str,
    lands: bool,
) -> (
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<(), ControllerError>>,
) {
    let (release, hold) = tokio::sync::oneshot::channel();
    let ran = Arc::new(AtomicBool::new(false));
    let (gate, pool, flag) = (gate.clone(), pool.clone(), ran.clone());
    let first = tokio::spawn(async move {
        let db = Db::from(pool.clone());
        let operation = async move {
            held_open(Db::from(pool.clone()), id, flag, hold).await?;
            if lands {
                set_lifecycle(&pool, id, "started").await
            } else {
                Err(ControllerError::internal("the wake failed"))
            }
        };
        gate.guard_joining(
            &db,
            id,
            Some(kind),
            key,
            move |_| operation,
            Duration::from_secs(60),
            || (),
        )
        .await
    });
    within("the first wake opening", async {
        while !ran.load(Ordering::SeqCst) {
            assert!(!first.is_finished(), "the first wake ended before it ran");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    (release, first)
}

/// A gated wake of `kind` that records that it ran, spawned. Joining a
/// landed wake, it answers without running.
fn joiner(
    gate: &Gate,
    db: &Db,
    id: SandboxId,
    kind: OperationKind,
) -> (
    Arc<AtomicBool>,
    tokio::task::JoinHandle<Result<(), ControllerError>>,
) {
    joiner_as(gate, db, id, kind, WAKE)
}

/// [`joiner`] with join key `key`.
fn joiner_as(
    gate: &Gate,
    db: &Db,
    id: SandboxId,
    kind: OperationKind,
    key: &'static str,
) -> (
    Arc<AtomicBool>,
    tokio::task::JoinHandle<Result<(), ControllerError>>,
) {
    let ran = Arc::new(AtomicBool::new(false));
    let (gate, db, flag) = (gate.clone(), db.clone(), ran.clone());
    let db_op = db.clone();
    let task = tokio::spawn(async move {
        gate.guard_joining(
            &db,
            id,
            Some(kind),
            key,
            move |_| async move {
                flag.store(true, Ordering::SeqCst);
                opens(&db_op, id).await
            },
            Duration::from_secs(60),
            || (),
        )
        .await
    });
    (ran, task)
}

/// Waits until a wake on `id` is in [`super::join`], so the test knows it
/// saw the open lease rather than arriving after it closed.
async fn until_joining(id: SandboxId) {
    within("the joiner reaching the lease", async {
        while !super::JOINING.lock().expect("joining").contains(&id) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

/// Waits for `count` joiners of `id` to reach the lease.
async fn until_joining_count(id: SandboxId, count: usize) {
    within("the joiners reaching the lease", async {
        let joined = || {
            let joining = super::JOINING.lock().expect("joining");
            joining.iter().filter(|joining| **joining == id).count()
        };
        while joined() < count {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

/// Concurrent connects converge on one wake with every caller answered: a
/// second wake under the same key waits for the open one instead of failing
/// with `409`, answers once it lands without running the wake again, and
/// opens no epoch of its own. For each wake kind, from its origin, and for
/// a joiner whose own read of the row resolved its wake to another kind (it
/// read the row before or after another wake landed).
#[tokio::test]
async fn a_wake_joins_the_same_wake_open_and_answers_when_it_lands() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let db = Db::from(test_db.pool.clone());
    let gate = gate(Duration::from_secs(60));
    for (kind, joining, origin) in [
        (OperationKind::Start, OperationKind::Start, "stopped"),
        (OperationKind::Restore, OperationKind::Restore, "suspended"),
        (OperationKind::Restore, OperationKind::Start, "suspended"),
        (OperationKind::Start, OperationKind::Restore, "stopped"),
    ] {
        let id = insert_sandbox(&test_db.pool, origin).await?;
        let (release, first) = open_wake(&gate, &test_db.pool, id, kind, true).await;
        let (second_ran, second) = joiner(&gate, &db, id, joining);
        until_joining(id).await;
        assert!(!second.is_finished(), "{kind:?}: the second wake waits");
        assert!(!second_ran.load(Ordering::SeqCst), "{kind:?}");

        let _ = release.send(());
        within("the first wake", first).await??;
        within("the joiner", second).await??;
        assert!(
            !second_ran.load(Ordering::SeqCst),
            "{kind:?}: the joiner answered without running the wake again"
        );
        assert_eq!(
            lease_row(&test_db.pool, id).await?,
            (1, Some("completed".into()), None),
            "{kind:?}: the joiner opened no epoch of its own"
        );
    }
    Ok(())
}

/// A joined wake that fails leaves the sandbox where it was, so the joiner
/// takes the lease at the next epoch and runs the wake itself.
#[tokio::test]
async fn a_joined_wake_that_fails_hands_the_lease_to_the_joiner() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let db = Db::from(test_db.pool.clone());
    let id = insert_sandbox(&test_db.pool, "stopped").await?;
    let gate = gate(Duration::from_secs(60));
    let (release, first) = open_wake(&gate, &test_db.pool, id, OperationKind::Start, false).await;
    let (second_ran, second) = joiner(&gate, &db, id, OperationKind::Start);
    until_joining(id).await;
    assert_eq!(lease_row(&test_db.pool, id).await?.0, 1);

    let _ = release.send(());
    assert!(within("the first wake", first).await?.is_err());
    within("the joiner", second).await??;
    assert!(second_ran.load(Ordering::SeqCst));
    assert_eq!(
        lease_row(&test_db.pool, id).await?,
        (2, Some("completed".into()), None),
        "the joiner ran under its own lease"
    );
    Ok(())
}

/// A wake that opened on a sandbox already `started` (a recovery of a missing
/// pod or an unreachable runtime) and failed leaves the row `started`, so the
/// row alone doesn't say the runtime is back. The joiner checks how the
/// joined operation ended, and runs its own recovery under the next epoch.
#[tokio::test]
async fn a_joiner_of_a_failed_recovery_runs_its_own() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let db = Db::from(test_db.pool.clone());
    let id = insert_sandbox(&test_db.pool, "started").await?;
    let gate = gate(Duration::from_secs(60));
    let (release, first) = open_wake(&gate, &test_db.pool, id, OperationKind::Start, false).await;
    let (second_ran, second) = joiner(&gate, &db, id, OperationKind::Start);
    until_joining(id).await;

    let _ = release.send(());
    assert!(within("the first wake", first).await?.is_err());
    within("the joiner", second).await??;
    assert!(
        second_ran.load(Ordering::SeqCst),
        "the joiner didn't take the failed recovery's `started` row as its answer"
    );
    assert_eq!(
        lease_row(&test_db.pool, id).await?,
        (2, Some("completed".into()), None),
        "the joiner ran under its own lease"
    );
    Ok(())
}

/// Two wakes of one kind only join when they do the same thing: a restore
/// that finds a start open on the same suspended sandbox (on Direct a boot
/// without a snapshot) is refused at once instead of answering with the
/// start's result.
#[tokio::test]
async fn a_wake_doesnt_join_one_that_opened_with_another_key() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let db = Db::from(test_db.pool.clone());
    let id = insert_sandbox(&test_db.pool, "suspended").await?;
    let gate = gate(Duration::from_secs(60));
    let (release, first) = open_wake_as(
        &gate,
        &test_db.pool,
        id,
        OperationKind::Restore,
        "start",
        true,
    )
    .await;
    let (ran, second) = joiner_as(&gate, &db, id, OperationKind::Restore, "restore");
    let refused = within("the other wake", second)
        .await?
        .expect_err("a restore doesn't join a start");
    assert_eq!(refused.status(), StatusCode::CONFLICT);
    assert!(!ran.load(Ordering::SeqCst));
    assert!(!super::JOINING.lock().expect("joining").contains(&id));

    let _ = release.send(());
    within("the first wake", first).await??;
    Ok(())
}

/// A wake that already ran and lost its open to a racing opener is
/// answered by that opener only by the rule a waiting caller joins by: a
/// wake opened with the same key, landing, whichever kind the caller's own
/// read of the row resolved to. Once it has closed,
/// the key it opened with still answers, and only while it's the last
/// operation that opened and started the sandbox; a different key, an open
/// since, or a winner that failed, answers nothing, and a background write's
/// bump since doesn't change that.
#[tokio::test]
async fn a_raced_wake_is_answered_only_by_the_same_wake_that_won() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let db = Db::from(test_db.pool.clone());
    let id = insert_sandbox(&test_db.pool, "suspended").await?;
    let gate = gate(Duration::from_secs(60));
    let until = || tokio::time::Instant::now() + Duration::from_secs(30);
    let (release, first) = open_wake_as(
        &gate,
        &test_db.pool,
        id,
        OperationKind::Restore,
        "restore",
        true,
    )
    .await;
    for (kind, key) in [
        (OperationKind::Restore, "start"),
        (OperationKind::Start, "start"),
        (OperationKind::Stop, "restore"),
    ] {
        assert!(
            !within(
                "a different wake",
                super::answered_by_winner(&db, id, kind, Some(key), until()),
            )
            .await,
            "{kind:?} with key {key} isn't answered by the open restore"
        );
    }
    let answered = tokio::spawn({
        let db = db.clone();
        async move {
            super::answered_by_winner(&db, id, OperationKind::Restore, Some("restore"), until())
                .await
        }
    });
    // A caller that read the row after another restore landed resolves its
    // wake to a start: the key it asked under still joins the open restore.
    let stale_kind = tokio::spawn({
        let db = db.clone();
        async move {
            super::answered_by_winner(&db, id, OperationKind::Start, Some("restore"), until()).await
        }
    });
    until_joining_count(id, 2).await;
    let _ = release.send(());
    within("the first wake", first).await??;
    assert!(
        within("the same wake", answered).await?,
        "the same restore is answered once it lands"
    );
    assert!(
        within("a wake read under another kind", stale_kind).await?,
        "a start asked under the restore's key is answered once it lands"
    );
    assert!(
        within(
            "a closed winner",
            super::answered_by_winner(&db, id, OperationKind::Restore, Some("restore"), until()),
        )
        .await,
        "the same restore answers once it has closed"
    );
    assert!(
        !within(
            "a closed winner with another key",
            super::answered_by_winner(&db, id, OperationKind::Restore, Some("start"), until()),
        )
        .await,
        "a closed winner with another key answers nothing"
    );

    // A background write's bump since the close opens nothing (the node's
    // activation receipt lands right after a restore closes): the closed
    // winner still answers.
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle_epoch = lifecycle_epoch + 1 WHERE id = $1"
    ))
    .bind(id)
    .execute(&test_db.pool)
    .await?;
    assert!(
        within(
            "a winner bumped since",
            super::answered_by_winner(&db, id, OperationKind::Restore, Some("restore"), until()),
        )
        .await,
        "a bump that opens nothing leaves the closed winner's answer"
    );

    // An operation that opens since, with another key, takes the answer
    // away, though the row ends `started` again.
    set_lifecycle(&test_db.pool, id, "suspended").await?;
    let (release, other) = open_wake_as(
        &gate,
        &test_db.pool,
        id,
        OperationKind::Restore,
        "start",
        true,
    )
    .await;
    let _ = release.send(());
    within("the other wake", other).await??;
    assert!(
        !within(
            "a winner opened over",
            super::answered_by_winner(&db, id, OperationKind::Restore, Some("restore"), until()),
        )
        .await,
        "an operation opened since answers nothing for the earlier key"
    );

    // A winner that fails answers nothing once it has closed.
    set_lifecycle(&test_db.pool, id, "suspended").await?;
    let (release, failing) = open_wake_as(
        &gate,
        &test_db.pool,
        id,
        OperationKind::Restore,
        "restore",
        false,
    )
    .await;
    let _ = release.send(());
    assert!(
        within("the failing wake", failing).await?.is_err(),
        "the wake fails"
    );
    assert!(
        !within(
            "a failed winner",
            super::answered_by_winner(&db, id, OperationKind::Restore, Some("restore"), until()),
        )
        .await,
        "a winner that failed answers nothing"
    );
    Ok(())
}

/// An operation the reconciler takes over before it completes doesn't
/// report success: its writes matched nothing (a refused stamp doesn't fail
/// its call), so the gate answers `409` and leaves the lease to the repair.
#[tokio::test]
async fn an_operation_taken_over_before_it_completes_is_a_conflict() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let db = Db::from(test_db.pool.clone());
    let id = insert_sandbox(&test_db.pool, "started").await?;
    let gate = gate(Duration::from_secs(60));
    let pool = test_db.pool.clone();
    let db_op = db.clone();
    let refused = gate
        .guard(&db, id, Some(OperationKind::Stop), async move {
            opens(&db_op, id).await?;
            sqlx::query(sql!(
                "UPDATE sandboxes
                    SET lifecycle_epoch = lifecycle_epoch + 1, op_owner = 'reconciler'
                  WHERE id = $1"
            ))
            .bind(id)
            .execute(&pool)
            .await
            .map_err(|error| ControllerError::internal(error.to_string()))?;
            Ok(())
        })
        .await
        .expect_err("a taken-over stop doesn't report success");
    assert_eq!(refused.status(), StatusCode::CONFLICT);
    let (epoch, outcome, _) = lease_row(&test_db.pool, id).await?;
    assert_eq!(epoch, 2);
    assert_eq!(outcome, None, "the repair still owns the open operation");
    Ok(())
}

/// An operation whose result write failed leaves the lease open for the
/// reconciler, even though it fails: the gate's close, which would succeed
/// once the database answers again, doesn't run.
#[tokio::test]
async fn an_operation_left_for_the_reconciler_stays_open_when_it_fails() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let db = Db::from(test_db.pool.clone());
    let id = insert_sandbox(&test_db.pool, "started").await?;
    let gate = gate(Duration::from_secs(60));
    gate.guard(&db, id, Some(OperationKind::Stop), async {
        opens(&db, id).await?;
        lease::leave_open_for_reconciler();
        Err::<(), _>(ControllerError::internal("the result write failed"))
    })
    .await
    .expect_err("the call reports the failed result write");
    let (epoch, outcome, _) = lease_row(&test_db.pool, id).await?;
    assert_eq!((epoch, outcome), (1, None), "nothing closed the operation");
    assert!(
        lease::read(&db, id)
            .await?
            .is_some_and(|lease| lease.open.is_some()),
        "the reconciler finds it open at its deadline"
    );
    Ok(())
}

/// A joiner never runs past a newer operation: if the joined wake lands and
/// another operation opens before the joiner looks again, the joiner goes
/// back to the lease, which refuses it.
#[tokio::test]
async fn a_joiner_doesnt_run_past_a_newer_operation() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let db = Db::from(test_db.pool.clone());
    let id = insert_sandbox(&test_db.pool, "stopped").await?;
    assert!(matches!(
        lease::acquire_joinable(
            &db,
            id,
            OperationKind::Start,
            "other",
            None,
            Duration::from_secs(60),
            Some(WAKE),
        )
        .await?,
        Acquired::Opened { .. }
    ));
    let gate = gate(Duration::from_secs(60));
    let (ran, joining) = joiner(&gate, &db, id, OperationKind::Start);
    until_joining(id).await;

    // The start lands and a stop opens in one commit, so the joiner can't
    // see the gap between them.
    let mut tx = test_db.pool.begin().await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'started' WHERE id = $1"
    ))
    .bind(id)
    .execute(&mut *tx)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle_epoch = lifecycle_epoch + 1, op_kind = 'stop', op_owner = 'other',
                op_origin = 'started', op_opened_at = now(),
                op_deadline = now() + interval '60 seconds'
          WHERE id = $1"
    ))
    .bind(id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;

    let refused = within("the joiner", joining)
        .await?
        .expect_err("the joiner is refused");
    assert_eq!(refused.status(), StatusCode::CONFLICT);
    assert!(!ran.load(Ordering::SeqCst), "the joiner never ran");
    Ok(())
}

/// The join is bounded by the operation deadline: a wake still open past it
/// refuses the joiner with `409`, as before. A caller's blocking budget
/// shorter than that bounds it too, and runs out as a `503`. Other kinds
/// never join, so they're refused without waiting.
#[tokio::test]
async fn a_join_gives_up_at_the_deadline_and_other_kinds_never_join() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let db = Db::from(test_db.pool.clone());
    let id = insert_sandbox(&test_db.pool, "stopped").await?;
    let deadline = Duration::from_secs(3);
    let gate = gate(deadline);
    let (release, first) = open_wake(&gate, &test_db.pool, id, OperationKind::Start, true).await;

    let started = tokio::time::Instant::now();
    let refused = gate
        .guard(&db, id, Some(OperationKind::Stop), async { Ok(()) })
        .await
        .expect_err("a stop doesn't join a start");
    assert_eq!(refused.status(), StatusCode::CONFLICT);
    assert!(started.elapsed() < deadline / 2, "refused without waiting");
    assert!(!super::JOINING.lock().expect("joining").contains(&id));

    let started = tokio::time::Instant::now();
    let refused = gate
        .guard_joining(
            &db,
            id,
            Some(OperationKind::Start),
            WAKE,
            |_| async { Ok(()) },
            Duration::from_secs(60),
            || (),
        )
        .await
        .expect_err("the join gives up");
    assert_eq!(refused.status(), StatusCode::CONFLICT);
    let waited = started.elapsed();
    assert!(
        waited >= deadline - Duration::from_millis(300),
        "waited {waited:?}"
    );
    assert!(waited < deadline * 2, "waited {waited:?}");

    let budget = Duration::from_millis(500);
    let started = tokio::time::Instant::now();
    let elapsed = gate
        .guard_joining(
            &db,
            id,
            Some(OperationKind::Start),
            WAKE,
            |_| async { Ok(()) },
            budget,
            || (),
        )
        .await
        .expect_err("the caller's budget runs out");
    assert_eq!(elapsed.status(), StatusCode::SERVICE_UNAVAILABLE);
    let waited = started.elapsed();
    assert!(waited < deadline - budget, "waited {waited:?}");

    let _ = release.send(());
    within("the first wake", first).await??;
    Ok(())
}

/// The stale-writer case end to end: the API's suspend outlives its
/// deadline, the reconciler takes it over and rolls it back, and the API's
/// late completion carries the superseded epoch and is rejected.
#[tokio::test]
async fn the_reconciler_fences_a_late_api_completion() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    observe(pool, id, "started").await?;
    let gate = gate(Duration::ZERO);

    let (release, hold) = tokio::sync::oneshot::channel();
    let ran = Arc::new(AtomicBool::new(false));
    let api = {
        let (gate, db, ran) = (gate.clone(), db.clone(), ran.clone());
        tokio::spawn(async move {
            gate.guard(
                &db,
                id,
                Some(OperationKind::Suspend),
                held_open(db.clone(), id, ran, hold),
            )
            .await
        })
    };
    while !ran.load(Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(20)).await;

    let config = Config {
        op_deadline: Duration::from_secs(60),
        ..gate.config().clone()
    };
    let report = tick(&db, &config, "reconciler", &no_delete_retry()).await?;
    // The node still runs it and the row says started: nothing
    // irreversible happened, so the suspend rolls back.
    assert_eq!(report.repairs.get("roll_back"), Some(&1), "{report:?}");
    assert_eq!(
        lease_row(pool, id).await?,
        (2, Some("rolled_back".into()), None)
    );

    let _ = release.send(());
    let late = api
        .await?
        .expect_err("a taken-over operation doesn't report success");
    assert_eq!(late.status(), StatusCode::CONFLICT);
    assert_eq!(
        lease_row(pool, id).await?,
        (2, Some("rolled_back".into()), None),
        "the late completion at epoch 1 changed nothing"
    );
    assert_eq!(
        lease::acquire(
            &db,
            id,
            OperationKind::Suspend,
            "api",
            None,
            Duration::from_secs(60)
        )
        .await?,
        Acquired::Opened {
            epoch: Epoch::new(3),
            origin: L::Started,
            retry: false,
        }
    );
    Ok(())
}

/// A report from the node a sandbox moved off is no evidence about its
/// current runtime: the reconciler doesn't repair the expired operation on
/// it, and repairs once the current placement reports.
#[tokio::test]
async fn a_report_from_a_previous_placement_doesnt_repair() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    observe(pool, id, "started").await?;
    let placed = pplx_space_accounts::NodeId::new();
    pplx_space_db_test_fixtures::insert_ready_worker_node(pool, placed).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = $2 WHERE id = $1"
    ))
    .bind(id)
    .bind(placed)
    .execute(pool)
    .await?;
    let gate = gate(Duration::ZERO);

    let (release, hold) = tokio::sync::oneshot::channel();
    let ran = Arc::new(AtomicBool::new(false));
    let api = {
        let (gate, db, ran) = (gate.clone(), db.clone(), ran.clone());
        tokio::spawn(async move {
            gate.guard(
                &db,
                id,
                Some(OperationKind::Suspend),
                held_open(db.clone(), id, ran, hold),
            )
            .await
        })
    };
    while !ran.load(Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(20)).await;

    let config = Config {
        op_deadline: Duration::from_secs(60),
        ..gate.config().clone()
    };
    let report = tick(&db, &config, "reconciler", &no_delete_retry()).await?;
    assert_eq!(
        report.repairs.get("awaiting_report"),
        Some(&1),
        "{report:?}"
    );
    assert_eq!(
        lease_row(pool, id).await?,
        (1, None, None),
        "nothing repaired"
    );

    sqlx::query(sql!(
        "UPDATE sandbox_observed_states SET node_id = $2 WHERE sandbox_id = $1"
    ))
    .bind(id)
    .bind(placed)
    .execute(pool)
    .await?;
    let report = tick(&db, &config, "reconciler", &no_delete_retry()).await?;
    assert_eq!(report.repairs.get("roll_back"), Some(&1), "{report:?}");
    assert_eq!(
        lease_row(pool, id).await?,
        (2, Some("rolled_back".into()), None)
    );
    let _ = release.send(());
    let _ = api.await?;
    Ok(())
}

#[tokio::test]
async fn the_reconciler_converges_or_quarantines_by_the_facts() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let landed = insert_sandbox(pool, "started").await?;
    let half_way = insert_sandbox(pool, "started").await?;
    observe(pool, half_way, "suspending").await?;
    for id in [landed, half_way] {
        let Acquired::Opened { epoch, .. } =
            lease::acquire(&db, id, OperationKind::Suspend, "api", None, Duration::ZERO).await?
        else {
            panic!("opens");
        };
        assert!(lease::write_lifecycle_fenced(&db, id, epoch, L::Started, L::Suspending).await?);
        if id == landed {
            // The owner finalized the row, then died before closing.
            assert!(
                lease::write_lifecycle_fenced(&db, id, epoch, L::Suspending, L::Suspended).await?
            );
        }
    }
    tokio::time::sleep(Duration::from_millis(20)).await;

    let config = Config::default();
    let report = tick(&db, &config, "reconciler", &no_delete_retry()).await?;
    assert_eq!(report.repairs.get("converge"), Some(&1), "{report:?}");
    assert_eq!(report.repairs.get("quarantine"), Some(&1), "{report:?}");

    let lifecycle: String =
        sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
            .bind(landed)
            .fetch_one(pool)
            .await?;
    assert_eq!(lifecycle, "suspended");
    assert_eq!(
        lease_row(pool, landed).await?.1.as_deref(),
        Some("converged")
    );
    let (_, outcome, hold) = lease_row(pool, half_way).await?;
    assert_eq!(outcome.as_deref(), Some("quarantined"));
    assert!(hold.is_some_and(|reason| reason.contains("expired suspend")));
    assert_eq!(
        lease::acquire(
            &db,
            half_way,
            OperationKind::Restore,
            "api",
            None,
            Duration::from_secs(60)
        )
        .await?,
        Acquired::Held {
            reason: "expired suspend: facts show neither target nor origin".into()
        }
    );
    Ok(())
}

/// The repair re-reads the facts after its takeover: a scan that saw the
/// origin, followed by the old owner moving the row on, must not roll back
/// (or close) on the stale picture.
#[tokio::test]
async fn a_repair_decides_from_facts_read_after_its_takeover() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    observe(pool, id, "started").await?;
    assert!(matches!(
        lease::acquire(&db, id, OperationKind::Suspend, "api", None, Duration::ZERO).await?,
        Acquired::Opened { .. }
    ));
    tokio::time::sleep(Duration::from_millis(20)).await;
    let scan = lease::expired(&db, 10, None).await?;
    let (_, facts) = scan
        .facts
        .into_iter()
        .find(|(f, _)| *f == id)
        .expect("expired");
    let open = facts.lease.and_then(|l| l.open).expect("open");

    // The old owner, still at the scan's epoch, moves on after the scan, and
    // the node follows.
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'suspending' WHERE id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_observed_states SET status = 'suspending' WHERE sandbox_id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;

    let applied = super::reconciler::repair_expired(
        &db,
        super::reconciler::Repairs {
            deadline: Duration::from_secs(60),
            delete_retry_window: Config::default().delete_retry_window,
            retry_delete: &no_delete_retry(),
            discard_expired_claims: false,
        },
        "reconciler",
        time::OffsetDateTime::now_utc(),
        id,
        open,
    )
    .await?;
    assert_eq!(
        applied,
        Some("quarantine"),
        "decided on the fresh, half-way facts"
    );
    let (epoch, outcome, hold) = lease_row(pool, id).await?;
    assert_eq!((epoch, outcome.as_deref()), (2, Some("quarantined")));
    assert!(hold.is_some());
    Ok(())
}

/// `held_open`, then the start's own completion stamp, as the API's start
/// writes it once the node answers. Returns whether the stamp wrote.
async fn held_then_stamped(
    db: Db,
    id: SandboxId,
    ran: Arc<AtomicBool>,
    release: tokio::sync::oneshot::Receiver<()>,
) -> Result<bool, ControllerError> {
    held_open(db.clone(), id, ran, release).await?;
    stamp_start(&db, id).await
}

async fn stamp_start(db: &Db, id: SandboxId) -> Result<bool, ControllerError> {
    settle(db, id, Settle::Started)
        .await
        .map_err(|error| ControllerError::internal(error.to_string()))
}

pub(super) async fn lifecycle_of(pool: &PgPool, id: SandboxId) -> TestResult<String> {
    Ok(
        sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
            .bind(id)
            .fetch_one(pool)
            .await?,
    )
}

/// After the reconciler takes a start over and rolls it back, the
/// superseded start's own lifecycle write (not just its close) is refused,
/// and the rollback stands.
#[tokio::test]
async fn the_gate_refuses_a_late_actors_in_operation_write() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "stopped").await?;
    observe(pool, id, "stopped").await?;
    let gate = gate(Duration::ZERO);

    let (release, hold) = tokio::sync::oneshot::channel();
    let ran = Arc::new(AtomicBool::new(false));
    let api = {
        let (gate, db, ran) = (gate.clone(), db.clone(), ran.clone());
        tokio::spawn(async move {
            let op = held_then_stamped(db.clone(), id, ran, hold);
            gate.guard(&db, id, Some(OperationKind::Start), op).await
        })
    };
    while !ran.load(Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    let config = Config {
        op_deadline: Duration::from_secs(60),
        ..gate.config().clone()
    };
    let report = tick(&db, &config, "reconciler", &no_delete_retry()).await?;
    assert_eq!(report.repairs.get("roll_back"), Some(&1), "{report:?}");

    let _ = release.send(());
    // Its write matched nothing, and the gate doesn't report a success the
    // takeover superseded.
    let late = api.await?;
    assert!(
        late.as_ref()
            .is_err_and(|error| error.status() == StatusCode::CONFLICT),
        "{late:?}"
    );
    assert_eq!(
        lifecycle_of(pool, id).await?,
        "stopped",
        "the rollback stands"
    );
    assert_eq!(
        lease_row(pool, id).await?,
        (2, Some("rolled_back".into()), None)
    );
    Ok(())
}

/// The operation's own final write lands under its epoch and closes the
/// lease in the same statement; a write from outside an operation waits for
/// the open one to close.
#[tokio::test]
async fn the_owner_writes_and_an_idle_write_waits_for_the_close() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());

    let owned = insert_sandbox(pool, "stopped").await?;
    let stamped = gate(Duration::from_secs(60))
        .guard(&db, owned, Some(OperationKind::Start), async {
            opens(&db, owned).await?;
            stamp_start(&db, owned).await
        })
        .await?;
    assert!(stamped, "the lease holder's write lands");
    assert_eq!(lifecycle_of(pool, owned).await?, "started");
    assert_eq!(
        lease_row(pool, owned).await?,
        (1, Some("completed".into()), None),
        "the stamp closed the operation"
    );

    let idle = insert_sandbox(pool, "stopped").await?;
    let Acquired::Opened { epoch, .. } = lease::acquire(
        &db,
        idle,
        OperationKind::Stop,
        "other",
        None,
        Duration::from_secs(60),
    )
    .await?
    else {
        panic!("opens");
    };
    assert!(
        !stamp_start(&db, idle).await?,
        "refused while an operation is open"
    );
    assert_eq!(lifecycle_of(pool, idle).await?, "stopped");
    assert!(
        lease::close(
            &db,
            idle,
            epoch,
            pplx_space_golden_lifecycle::lease::Outcome::Completed
        )
        .await?
    );
    assert!(stamp_start(&db, idle).await?, "lands once it closed");
    assert_eq!(lifecycle_of(pool, idle).await?, "started");
    Ok(())
}

/// Every attempt opens the lease at a new epoch: an engine retry of the same
/// public operation after a failed attempt, a retry after success, and
/// another operation alike.
#[tokio::test]
async fn every_attempt_of_an_operation_bumps_its_epoch() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    let gate = gate(Duration::from_secs(60));
    let attempt = |key: &'static str, ok: bool| {
        let (gate, db) = (gate.clone(), db.clone());
        pplx_space_fencing_token::claimant_scope(Some(key.to_owned()), async move {
            let db_op = db.clone();
            gate.guard(&db, id, Some(OperationKind::Suspend), async move {
                opens(&db_op, id).await?;
                if ok {
                    Ok(())
                } else {
                    Err(ControllerError::service_unavailable("node busy"))
                }
            })
            .await
        })
    };
    assert!(attempt("op-1", false).await.is_err());
    assert!(attempt("op-1", false).await.is_err());
    assert_eq!(lease_row(pool, id).await?.0, 2, "two attempts, two epochs");
    attempt("op-1", true).await?;
    assert_eq!(
        lease_row(pool, id).await?,
        (3, Some("completed".into()), None)
    );
    attempt("op-1", true).await?;
    assert_eq!(
        lease_row(pool, id).await?.0,
        4,
        "a retry after success bumps"
    );
    assert!(attempt("op-1", false).await.is_err());
    assert!(attempt("op-2", false).await.is_err());
    assert_eq!(lease_row(pool, id).await?.0, 6, "another operation bumps");
    Ok(())
}
