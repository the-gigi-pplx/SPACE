//! The delete contract at the gate and in the reconciler: an accepted delete
//! makes the sandbox not-found to every operation, a delete refused by an
//! open operation answers `409` with a `Retry-After` until its deadline, a
//! delete that fails after its mark is never reverted, and the reconciler
//! retries it until the row is gone or its retry window passes.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use axum::http::StatusCode;
use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_golden_lifecycle::graph::OperationKind;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle as L};
use pplx_space_sandbox_store::lifecycle_lease::{self as lease, Acquired};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use time::OffsetDateTime;

use super::reconciler::{DeleteRetry, DeleteRun, tick};
use super::tests::{gate, held_open, insert_sandbox, lease_row, lifecycle_of, opens};
use super::{Config, DELETE_RETRY_WINDOW_ENV, delete_retry_after};
use crate::controllers::ControllerError;

fn env(pairs: &'static [(&'static str, &'static str)]) -> impl Fn(&str) -> Option<String> {
    move |name| {
        pairs
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).to_owned())
    }
}

#[test]
fn the_delete_retry_window_reads_from_the_environment() {
    assert_eq!(
        Config::default().delete_retry_window,
        Duration::from_secs(1200)
    );
    let config = Config::from_lookup(env(&[(DELETE_RETRY_WINDOW_ENV, "90")])).expect("valid");
    assert_eq!(config.delete_retry_window, Duration::from_secs(90));
}

#[test]
fn a_refused_deletes_retry_after_rounds_up_to_the_deadline() {
    let now = OffsetDateTime::UNIX_EPOCH + time::Duration::days(20_000);
    let after = |left: time::Duration| delete_retry_after(Some(now + left), now);
    assert_eq!(after(time::Duration::seconds(30)), Duration::from_secs(30));
    assert_eq!(
        after(time::Duration::milliseconds(59_200)),
        Duration::from_secs(60)
    );
    assert_eq!(
        after(time::Duration::milliseconds(10)),
        Duration::from_secs(1)
    );
    assert_eq!(after(time::Duration::seconds(-5)), Duration::from_secs(1));
    assert_eq!(delete_retry_after(None, now), Duration::from_secs(1));
}

async fn set_hold(pool: &PgPool, id: SandboxId, reason: &str) -> TestResult<()> {
    sqlx::query(sql!("UPDATE sandboxes SET hold_reason = $2 WHERE id = $1"))
        .bind(id)
        .bind(reason)
        .execute(pool)
        .await?;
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

/// Runs `kind` through the gate with an operation that only records that
/// it ran.
async fn try_kind(
    gate: &super::Gate,
    db: &Db,
    id: SandboxId,
    kind: OperationKind,
) -> (Result<(), ControllerError>, bool) {
    let ran = Arc::new(AtomicBool::new(false));
    let flag = ran.clone();
    let result = gate
        .guard(db, id, Some(kind), async move {
            flag.store(true, Ordering::SeqCst);
            Ok(())
        })
        .await;
    (result, ran.load(Ordering::SeqCst))
}

/// While an accepted delete is open, every operation on the sandbox finds
/// it not found, a second delete included, and none of them runs.
#[tokio::test]
async fn an_accepted_delete_answers_every_operation_not_found() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let db = Db::from(test_db.pool.clone());
    let id = insert_sandbox(&test_db.pool, "started").await?;
    let gate = gate(Duration::from_secs(60));

    let (release, hold) = tokio::sync::oneshot::channel();
    let delete_ran = Arc::new(AtomicBool::new(false));
    let delete = {
        let (gate, db, ran) = (gate.clone(), db.clone(), delete_ran.clone());
        tokio::spawn(async move {
            gate.guard(
                &db,
                id,
                Some(OperationKind::Delete),
                held_open(db.clone(), id, ran, hold),
            )
            .await
        })
    };
    while !delete_ran.load(Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    for kind in [
        OperationKind::Delete,
        OperationKind::Stop,
        OperationKind::Start,
        OperationKind::Suspend,
        OperationKind::Restore,
    ] {
        let (result, ran) = try_kind(&gate, &db, id, kind).await;
        let error = result.expect_err("refused");
        assert_eq!(error.status(), StatusCode::NOT_FOUND, "{kind:?}");
        assert!(!ran, "{kind:?} never ran");
    }

    let _ = release.send(());
    delete.await??;
    Ok(())
}

/// A delete refused by another open operation answers `409` with a
/// `Retry-After` until that operation's deadline, so a durable delete
/// waits it out; any other refused kind answers a plain `409`.
#[tokio::test]
async fn a_delete_refused_by_an_open_operation_retries_after_its_deadline() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let db = Db::from(test_db.pool.clone());
    let id = insert_sandbox(&test_db.pool, "started").await?;
    let gate = gate(Duration::from_secs(60));

    let (release, hold) = tokio::sync::oneshot::channel();
    let suspend_ran = Arc::new(AtomicBool::new(false));
    let suspend = {
        let (gate, db, ran) = (gate.clone(), db.clone(), suspend_ran.clone());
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
    while !suspend_ran.load(Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let (result, ran) = try_kind(&gate, &db, id, OperationKind::Delete).await;
    let error = result.expect_err("refused");
    assert_eq!(error.status(), StatusCode::CONFLICT);
    assert!(!ran, "the refused delete never ran");
    // A suspend's deadline is twice the gate's operation deadline.
    let retry_after = error.retry_after_header().expect("a Retry-After");
    assert!(
        (Duration::from_secs(110)..=Duration::from_secs(120)).contains(&retry_after),
        "{retry_after:?}"
    );
    assert_eq!(
        error.retry_after_cause(),
        Some(crate::controllers::ControllerRetryAfterCause::LifecycleOperationOpen)
    );

    // Any other operation is told to come back soon: open operations on
    // one sandbox close in milliseconds to seconds.
    let (result, _) = try_kind(&gate, &db, id, OperationKind::Stop).await;
    let error = result.expect_err("refused");
    assert_eq!(error.status(), StatusCode::CONFLICT);
    assert_eq!(error.retry_after_header(), Some(super::BUSY_RETRY_AFTER));
    assert_eq!(
        error.retry_after_cause(),
        Some(crate::controllers::ControllerRetryAfterCause::LifecycleOperationOpen)
    );

    let _ = release.send(());
    suspend.await??;
    Ok(())
}

/// A hold answers a delete `409` without a `Retry-After`: only an operator
/// clears it. A held sandbox whose delete was accepted is not found.
#[tokio::test]
async fn a_held_sandbox_refuses_a_delete_and_a_held_deleting_one_is_not_found() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let gate = gate(Duration::from_secs(60));

    let started = insert_sandbox(pool, "started").await?;
    set_hold(pool, started, "operator check").await?;
    let (result, ran) = try_kind(&gate, &db, started, OperationKind::Delete).await;
    let error = result.expect_err("held");
    assert_eq!(error.status(), StatusCode::CONFLICT);
    assert_eq!(error.retry_after_header(), None);
    assert!(!ran);

    let deleting = insert_sandbox(pool, "deleting").await?;
    set_hold(pool, deleting, "expired delete: still failing").await?;
    for kind in [
        OperationKind::Delete,
        OperationKind::Stop,
        OperationKind::Start,
    ] {
        let (result, ran) = try_kind(&gate, &db, deleting, kind).await;
        let error = result.expect_err("held");
        assert_eq!(error.status(), StatusCode::NOT_FOUND, "{kind:?}");
        assert!(!ran, "{kind:?}");
    }
    Ok(())
}

/// A delete that fails after its mark isn't reverted: the row stays
/// `deleting` and the operation stays open for the reconciler, so the
/// sandbox stays not found. One that fails before its mark closes failed
/// and leaves the row where it was.
#[tokio::test]
async fn a_delete_that_fails_after_its_mark_stays_open_for_the_reconciler() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let gate = gate(Duration::from_secs(60));

    let marked = insert_sandbox(pool, "started").await?;
    let error = {
        let (db, pool) = (db.clone(), pool.clone());
        gate.guard(
            &db.clone(),
            marked,
            Some(OperationKind::Delete),
            async move {
                opens(&db, marked).await?;
                set_lifecycle(&pool, marked, "deleting").await?;
                Err::<(), _>(ControllerError::internal("the teardown failed"))
            },
        )
        .await
        .expect_err("the call reports the failed teardown")
    };
    assert_eq!(error.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(lifecycle_of(pool, marked).await?, "deleting", "no revert");
    let (epoch, outcome, _) = lease_row(pool, marked).await?;
    assert_eq!((epoch, outcome), (1, None), "nothing closed the delete");
    assert!(
        lease::read(&db, marked)
            .await?
            .and_then(|lease| lease.open)
            .is_some_and(|open| open.kind == OperationKind::Delete),
        "the reconciler finds it open at its deadline"
    );
    let (result, ran) = try_kind(&gate, &db, marked, OperationKind::Start).await;
    assert_eq!(
        result.expect_err("not found").status(),
        StatusCode::NOT_FOUND
    );
    assert!(!ran);

    let unmarked = insert_sandbox(pool, "started").await?;
    gate.guard(&db, unmarked, Some(OperationKind::Delete), async {
        opens(&db, unmarked).await?;
        Err::<(), _>(ControllerError::internal("failed before the mark"))
    })
    .await
    .expect_err("fails");
    assert_eq!(lifecycle_of(pool, unmarked).await?, "started");
    assert_eq!(
        lease_row(pool, unmarked).await?,
        (1, Some("failed".into()), None)
    );
    Ok(())
}

/// A `started` sandbox whose delete marked it `deleting` and expired.
async fn expired_delete(pool: &PgPool, db: &Db) -> TestResult<SandboxId> {
    let id = insert_sandbox(pool, "started").await?;
    let Acquired::Opened { epoch, .. } =
        lease::acquire(db, id, OperationKind::Delete, "api", None, Duration::ZERO).await?
    else {
        panic!("opens");
    };
    assert!(lease::write_lifecycle_fenced(db, id, epoch, L::Started, L::Deleting).await?);
    Ok(id)
}

fn counting_retry(calls: Arc<AtomicUsize>, pool: PgPool, succeed: bool) -> DeleteRetry {
    counting_retry_for(None, calls, pool, succeed)
}

fn counting_retry_for(
    managed_by: Option<&'static str>,
    calls: Arc<AtomicUsize>,
    pool: PgPool,
    succeed: bool,
) -> DeleteRetry {
    DeleteRetry::new(managed_by, counting_teardown(calls, pool, succeed))
        .with_unplaced_teardown(true)
}

/// A teardown that counts its calls and, when it succeeds, deletes the row.
fn counting_teardown(calls: Arc<AtomicUsize>, pool: PgPool, succeed: bool) -> DeleteRun {
    Arc::new(move |id| {
        let (calls, pool) = (calls.clone(), pool.clone());
        Box::pin(async move {
            calls.fetch_add(1, Ordering::SeqCst);
            if !succeed {
                return Err("the teardown failed again".to_owned());
            }
            sqlx::query(sql!("DELETE FROM sandboxes WHERE id = $1"))
                .bind(id)
                .execute(&pool)
                .await
                .map(drop)
                .map_err(|error| error.to_string())
        })
    })
}

async fn row_exists(pool: &PgPool, id: SandboxId) -> TestResult<bool> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT EXISTS (SELECT 1 FROM sandboxes WHERE id = $1)"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

/// The reconciler retries an expired, marked delete: one that succeeds
/// leaves no row, one that fails stays open under the takeover's deadline,
/// and one past its retry window is quarantined without another try.
#[tokio::test]
async fn the_reconciler_retries_a_marked_delete_until_its_window_passes() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let config = Config::default();

    let retried = expired_delete(pool, &db).await?;
    tokio::time::sleep(Duration::from_millis(20)).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let report = tick(
        &db,
        &config,
        "reconciler",
        &counting_retry(calls.clone(), pool.clone(), true),
    )
    .await?;
    assert_eq!(report.repairs.get("retry_delete"), Some(&1), "{report:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(
        !row_exists(pool, retried).await?,
        "the retry removed the row"
    );

    let failing = expired_delete(pool, &db).await?;
    tokio::time::sleep(Duration::from_millis(20)).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let report = tick(
        &db,
        &config,
        "reconciler",
        &counting_retry(calls.clone(), pool.clone(), false),
    )
    .await?;
    assert_eq!(
        report.repairs.get("retry_delete_failed"),
        Some(&1),
        "{report:?}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(lifecycle_of(pool, failing).await?, "deleting");
    let (epoch, outcome, hold) = lease_row(pool, failing).await?;
    assert_eq!(
        (epoch, outcome, hold),
        (2, None, None),
        "still open, taken over"
    );

    let window = Config {
        delete_retry_window: Duration::ZERO,
        ..Config::default()
    };
    let calls = Arc::new(AtomicUsize::new(0));
    // The failing delete's takeover deadline hasn't passed yet; let the
    // one past its window expire on its own.
    let past = expired_delete(pool, &db).await?;
    tokio::time::sleep(Duration::from_millis(20)).await;
    let report = tick(
        &db,
        &window,
        "reconciler",
        &counting_retry(calls.clone(), pool.clone(), true),
    )
    .await?;
    assert_eq!(report.repairs.get("quarantine"), Some(&1), "{report:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 0, "no retry past the window");
    assert_eq!(lifecycle_of(pool, past).await?, "deleting");
    let (_, outcome, hold) = lease_row(pool, past).await?;
    assert_eq!(outcome.as_deref(), Some("quarantined"));
    assert!(hold.is_some_and(|reason| reason.contains("retry window")));

    // The quarantined delete stays not found.
    let (result, ran) = try_kind(
        &gate(Duration::from_secs(60)),
        &db,
        past,
        OperationKind::Start,
    )
    .await;
    assert_eq!(
        result.expect_err("not found").status(),
        StatusCode::NOT_FOUND
    );
    assert!(!ran);
    Ok(())
}

/// A reconciler retries only its own substrate's deletes: another
/// substrate's expired delete isn't even scanned, so it's left untaken for
/// that substrate's reconciler, which then retries it.
#[tokio::test]
async fn the_reconciler_leaves_another_substrates_delete_alone() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let config = Config::default();
    let id = expired_delete(pool, &db).await?;
    tokio::time::sleep(Duration::from_millis(20)).await;

    let calls = Arc::new(AtomicUsize::new(0));
    let foreign = counting_retry_for(Some("k8s"), calls.clone(), pool.clone(), true);
    let report = tick(&db, &config, "reconciler", &foreign).await?;
    assert!(report.repairs.is_empty(), "{report:?}");
    assert_eq!(report.lost_takeovers, 0, "{report:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let (epoch, outcome, hold) = lease_row(pool, id).await?;
    assert_eq!((epoch, outcome, hold), (1, None, None), "not taken over");

    let own = counting_retry_for(Some("space"), calls.clone(), pool.clone(), true);
    let report = tick(&db, &config, "reconciler", &own).await?;
    assert_eq!(report.repairs.get("retry_delete"), Some(&1), "{report:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(
        !row_exists(pool, id).await?,
        "its own reconciler removed it"
    );
    Ok(())
}

/// With the legacy-created switch on, a pass adopts `created` rows only into
/// the teardown slots its expired deletes leave free, and the next pass
/// discards what it adopted. A pass whose deletes fill every slot adopts
/// nothing, so the cleanup never queues ahead of a customer's delete.
#[tokio::test]
async fn the_legacy_created_cleanup_takes_only_free_teardown_slots() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let config = Config {
        discard_legacy_created: true,
        ..Config::default()
    };
    let mut deletes = Vec::new();
    for _ in 0..4 {
        deletes.push(expired_delete(pool, &db).await?);
    }
    let legacy = [
        insert_sandbox(pool, "created").await?,
        insert_sandbox(pool, "created").await?,
    ];
    tokio::time::sleep(Duration::from_millis(20)).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let discards = Arc::new(AtomicUsize::new(0));
    let retry = counting_retry(calls.clone(), pool.clone(), true).with_discard(counting_teardown(
        discards.clone(),
        pool.clone(),
        true,
    ));

    let report = tick(&db, &config, "reconciler", &retry).await?;
    assert_eq!(report.repairs.get("retry_delete"), Some(&4), "{report:?}");
    assert_eq!(
        report.repairs.get("discard_legacy_created"),
        None,
        "{report:?}"
    );
    for id in &deletes {
        assert!(!row_exists(pool, *id).await?, "the delete ran first");
    }
    for id in legacy {
        assert_eq!(lifecycle_of(pool, id).await?, "created", "not adopted yet");
    }

    let report = tick(&db, &config, "reconciler", &retry).await?;
    assert_eq!(
        report.repairs.get("discard_legacy_created"),
        Some(&2),
        "{report:?}"
    );
    for id in legacy {
        assert_eq!(
            lifecycle_of(pool, id).await?,
            "created",
            "adopted, still refused"
        );
    }

    tokio::time::sleep(Duration::from_millis(20)).await;
    tick(&db, &config, "reconciler", &retry).await?;
    for id in legacy {
        assert!(!row_exists(pool, id).await?, "the next pass discarded it");
    }
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    assert_eq!(discards.load(Ordering::SeqCst), 2);
    Ok(())
}

/// Adopted legacy rows not yet discarded hold the cleanup's teardown slots,
/// so it never adopts past them, and a customer's expired delete takes a
/// slot ahead of them when the pass is full.
#[tokio::test]
async fn outstanding_legacy_discards_hold_their_slots_behind_the_customers() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let config = Config {
        discard_legacy_created: true,
        ..Config::default()
    };
    let mut legacy = Vec::new();
    for _ in 0..5 {
        legacy.push(insert_sandbox(pool, "created").await?);
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let discards = Arc::new(AtomicUsize::new(0));
    let retry = counting_retry(calls.clone(), pool.clone(), true).with_discard(counting_teardown(
        discards.clone(),
        pool.clone(),
        true,
    ));

    let report = tick(&db, &config, "reconciler", &retry).await?;
    assert_eq!(
        report.repairs.get("discard_legacy_created"),
        Some(&4),
        "{report:?}"
    );

    let customer = expired_delete(pool, &db).await?;
    tokio::time::sleep(Duration::from_millis(20)).await;
    let report = tick(&db, &config, "reconciler", &retry).await?;
    assert!(
        !row_exists(pool, customer).await?,
        "the customer went first"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        discards.load(Ordering::SeqCst),
        3,
        "the customer's slot leaves three: {report:?}"
    );
    // Adoption runs after the retries, so the three just discarded no longer
    // count: the fourth, still outstanding, and the fifth fit what the
    // customer left.
    assert_eq!(
        report.repairs.get("discard_legacy_created"),
        Some(&1),
        "{report:?}"
    );
    for id in &legacy {
        if row_exists(pool, *id).await? {
            assert_eq!(lifecycle_of(pool, *id).await?, "created", "{id}");
        }
    }

    let report = tick(&db, &config, "reconciler", &retry).await?;
    assert_eq!(discards.load(Ordering::SeqCst), 5, "{report:?}");
    assert_eq!(
        report.repairs.get("discard_legacy_created"),
        None,
        "{report:?}"
    );
    for id in &legacy {
        assert!(!row_exists(pool, *id).await?, "{id}");
    }
    Ok(())
}
