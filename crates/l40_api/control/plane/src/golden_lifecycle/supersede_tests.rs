//! A wake that finds a suspend open after the suspend recorded its capture
//! supersedes it ([`lease::supersede`]): it runs as a restore at a new epoch,
//! and every later write of the suspend is stale.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_golden_lifecycle::graph::OperationKind;
use pplx_space_golden_lifecycle::lease::{Epoch, Outcome};
use pplx_space_k8s_ids::PodUid;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId, SandboxLifecycle as L};
use pplx_space_sandbox_store::lifecycle_lease::{self as lease, Acquired, CapturedStep};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::busy_tests::{MINUTE, insert_sandbox, run_execution};
use crate::controllers::ControllerError;

/// Opens a suspend on a started sandbox, moves it to `suspending` and, when
/// `captured`, records its capture, all under the suspend's epoch.
pub(super) async fn suspending(
    db: &Db,
    pool: &PgPool,
    captured: bool,
) -> TestResult<(SandboxId, Epoch)> {
    let id = insert_sandbox(pool, "started").await?;
    run_execution(pool, id).await?;
    let Acquired::Opened { epoch, .. } =
        lease::acquire(db, id, OperationKind::Suspend, "suspender", None, MINUTE).await?
    else {
        return Err("the suspend didn't open".into());
    };
    assert!(lease::write_lifecycle_fenced(db, id, epoch, L::Started, L::Suspending).await?);
    if captured {
        let step = lease::fenced(id, epoch, lease::record_captured(db, id, None)).await?;
        assert_eq!(step, CapturedStep::Recorded);
    }
    Ok((id, epoch))
}

#[derive(Debug, PartialEq, Eq, sqlx::FromRow)]
pub(super) struct Row {
    pub(super) lifecycle: String,
    pub(super) lifecycle_epoch: i64,
    pub(super) op_kind: Option<String>,
    pub(super) hold_reason: Option<String>,
    pub(super) last_outcome: Option<String>,
}

pub(super) async fn row(pool: &PgPool, id: SandboxId) -> TestResult<Row> {
    Ok(sqlx::query_as(sql!(
        "SELECT lifecycle, lifecycle_epoch, op_kind, hold_reason, last_outcome
           FROM sandboxes
          WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

/// A gate with its configuration at the defaults.
pub(super) fn gate() -> super::Gate {
    super::Gate::new(super::Config::default())
}

/// Runs `wake` as a wake that may supersede a captured suspend
/// ([`super::Gate::guard_waking_seen`]), as a restore of a `suspending` row.
async fn waking<F>(db: &Db, id: SandboxId, wake: F) -> Result<(), ControllerError>
where
    F: std::future::Future<Output = Result<(), ControllerError>>,
{
    gate()
        .guard_waking_seen(
            db,
            id,
            None,
            Some(OperationKind::Restore),
            "wake",
            move |_| wake,
            MINUTE,
            || (),
        )
        .await
}

/// The wake's first write: the open of its supersede, once the substrate
/// admitted the restore.
pub(super) async fn first_write(db: &Db, id: SandboxId) -> Result<(), ControllerError> {
    lease::admit_supersede(id);
    lease::open_pending_now(db, id)
        .await
        .map_err(|error| ControllerError::internal(error.to_string()))
}

/// The wake runs fenced at a restore's new epoch, past the suspend's, and
/// closes it. The suspend's own writes, its result write and its
/// quarantine, are stale from then on.
#[tokio::test]
async fn a_wake_after_the_capture_supersedes_the_suspend() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let (id, suspend_epoch) = suspending(&db, pool, true).await?;
    let fenced_at = Arc::new(AtomicI64::new(0));
    let seen = fenced_at.clone();
    let probe = db.clone();
    let opener = db.clone();
    waking(&db, id, async move {
        first_write(&opener, id).await?;
        seen.store(lease::fence_epoch(id).unwrap_or_default(), Ordering::SeqCst);
        // While it runs, the open operation is the restore, carrying the
        // captured step at its own epoch.
        let epoch = Epoch::new(lease::fence_epoch(id).unwrap_or_default());
        assert!(
            lease::supersede::is_superseding_restore(&probe, id, epoch)
                .await
                .map_err(|error| ControllerError::internal(error.to_string()))?
        );
        Ok(())
    })
    .await?;
    let restore_epoch = fenced_at.load(Ordering::SeqCst);
    assert!(restore_epoch > suspend_epoch.get(), "{restore_epoch}");
    let after = row(pool, id).await?;
    assert_eq!(
        after,
        Row {
            lifecycle: "suspending".into(),
            lifecycle_epoch: restore_epoch,
            op_kind: None,
            hold_reason: None,
            last_outcome: Some("completed".into()),
        }
    );
    // The superseded suspend can neither land `suspended` nor quarantine.
    assert!(
        !lease::write_lifecycle_fenced(&db, id, suspend_epoch, L::Suspending, L::Suspended).await?
    );
    assert!(!lease::quarantine_captured(&db, id, suspend_epoch).await?);
    assert_eq!(row(pool, id).await?, after);
    Ok(())
}

/// A superseding restore that fails doesn't roll the row back or close for
/// a retry: the capture it resumed may be the only copy, so it's
/// quarantined with the row where it was.
#[tokio::test]
async fn a_failed_superseding_restore_is_quarantined() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let (id, suspend_epoch) = suspending(&db, pool, true).await?;
    let error = waking(&db, id, async {
        first_write(&db, id).await?;
        Err(ControllerError::service_unavailable(
            "node refused the wake",
        ))
    })
    .await
    .expect_err("the restore failed");
    assert_eq!(
        error.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "the restore's own error"
    );
    let after = row(pool, id).await?;
    assert!(after.lifecycle_epoch > suspend_epoch.get(), "{after:?}");
    assert_eq!(after.lifecycle, "suspending");
    assert_eq!(after.op_kind, None);
    assert_eq!(after.last_outcome.as_deref(), Some("quarantined"));
    assert_eq!(
        after.hold_reason.as_deref(),
        Some(lease::supersede::SUPERSEDED_RESTORE_FAILED_HOLD)
    );
    Ok(())
}

/// The supersede opens only over a suspend that recorded its capture at
/// its current epoch: an uncaptured one, or one with nothing open, opens
/// nothing and changes nothing.
#[tokio::test]
async fn only_a_captured_suspend_is_superseded() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let (id, _) = suspending(&db, pool, false).await?;
    let before = row(pool, id).await?;
    let opened =
        lease::supersede::supersede_captured_suspend(&db, id, "waker", None, MINUTE, None).await?;
    assert_eq!(opened, None);
    assert_eq!(row(pool, id).await?, before);

    let idle = insert_sandbox(pool, "suspending").await?;
    let before = row(pool, idle).await?;
    let opened =
        lease::supersede::supersede_captured_suspend(&db, idle, "waker", None, MINUTE, None)
            .await?;
    assert_eq!(opened, None);
    assert_eq!(row(pool, idle).await?, before);
    Ok(())
}

/// A wake's restore that superseded the captured suspend shows on the row
/// under the wake's key alone, which the ECW waiter reads as past the fence;
/// before the supersede, or under another key, it doesn't.
#[tokio::test]
async fn the_row_shows_whose_restore_superseded_the_suspend() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let (id, _) = suspending(&db, pool, true).await?;
    assert!(!lease::supersede::restoring_under(&db, id, "op_wake").await?);
    let opened = lease::supersede::supersede_captured_suspend(
        &db,
        id,
        "waker",
        Some("op_wake"),
        MINUTE,
        None,
    )
    .await?;
    assert!(opened.is_some());
    assert!(lease::supersede::restoring_under(&db, id, "op_wake").await?);
    assert!(!lease::supersede::restoring_under(&db, id, "other").await?);
    Ok(())
}

/// A wake refused before its first write (a drain, an admission limit)
/// opens nothing: the suspend stays open at its epoch with its capture, and
/// the wake answers with its own error.
#[tokio::test]
async fn a_wake_refused_before_it_opens_leaves_the_suspend() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let (id, _) = suspending(&db, pool, true).await?;
    let before = row(pool, id).await?;
    let error = waking(&db, id, async {
        Err(ControllerError::rate_limited("admission refused"))
    })
    .await
    .expect_err("the wake was refused");
    assert_eq!(error.status(), axum::http::StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(row(pool, id).await?, before);
    assert_eq!(before.op_kind.as_deref(), Some("suspend"));
    Ok(())
}

/// A wake of a suspend that hasn't recorded its capture is refused by its
/// first write's open: the typed busy answer, and the suspend as it was.
/// So is a start or an explicit restore of a captured one, which doesn't
/// supersede.
#[tokio::test]
async fn a_wake_before_the_capture_is_busy() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let (id, _) = suspending(&db, pool, false).await?;
    let before = row(pool, id).await?;
    let error = waking(&db, id, first_write(&db, id))
        .await
        .expect_err("the wake was refused");
    assert_eq!(error.status(), axum::http::StatusCode::CONFLICT);
    assert!(error.retry_after_header().is_some(), "{error}");
    assert!(error.is_refused_behind_lifecycle_operation(), "{error}");
    assert_eq!(row(pool, id).await?, before);

    let (captured, _) = suspending(&db, pool, true).await?;
    let before = row(pool, captured).await?;
    let error = gate()
        .guard_joining_seen(
            &db,
            captured,
            None,
            Some(OperationKind::Restore),
            "restore",
            |_| first_write(&db, captured),
            MINUTE,
            || (),
        )
        .await
        .expect_err("the restore was refused");
    assert_eq!(error.status(), axum::http::StatusCode::CONFLICT);
    assert!(error.retry_after_header().is_some(), "{error}");
    assert_eq!(row(pool, captured).await?, before);
    Ok(())
}

/// A supersede the substrate didn't admit opens nothing: the wake is busy,
/// as before the capture, and the captured suspend stays open.
#[tokio::test]
async fn an_unadmitted_supersede_is_busy() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let (id, _) = suspending(&db, pool, true).await?;
    let before = row(pool, id).await?;
    let opener = db.clone();
    let error = waking(&db, id, async move {
        lease::open_pending_now(&opener, id)
            .await
            .map_err(|error| ControllerError::internal(error.to_string()))
    })
    .await
    .expect_err("the wake was refused");
    assert_eq!(error.status(), axum::http::StatusCode::CONFLICT);
    assert!(error.retry_after_header().is_some(), "{error}");
    assert_eq!(row(pool, id).await?, before);
    Ok(())
}

/// A suspend that fails once a wake superseded it fails for good: a `409`
/// without a `Retry-After`, so a public suspend doesn't retry it over the
/// woken sandbox.
#[tokio::test]
async fn a_superseded_suspend_fails_for_good() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    run_execution(pool, id).await?;
    let probe = db.clone();
    let error = super::Gate::new(super::Config::default())
        .guard(&db, id, Some(OperationKind::Suspend), async {
            let internal = |error: String| ControllerError::internal(error);
            first_write(&db, id).await?;
            let epoch = Epoch::new(lease::fence_epoch(id).unwrap_or_default());
            lease::write_lifecycle_fenced(&db, id, epoch, L::Started, L::Suspending)
                .await
                .map_err(|error| internal(error.to_string()))?;
            lease::record_captured(&db, id, None)
                .await
                .map_err(|error| internal(error.to_string()))?;
            lease::supersede::supersede_captured_suspend(&probe, id, "waker", None, MINUTE, None)
                .await
                .map_err(|error| internal(error.to_string()))?
                .ok_or_else(|| internal("the supersede didn't open".into()))?;
            Err::<(), _>(ControllerError::service_unavailable("the upload stopped"))
        })
        .await
        .expect_err("the suspend failed");
    assert_eq!(error.status(), axum::http::StatusCode::CONFLICT, "{error}");
    assert!(error.retry_after_header().is_none(), "{error}");
    let after = row(pool, id).await?;
    assert_eq!(after.op_kind.as_deref(), Some("restore"));
    assert_eq!(after.hold_reason, None);
    Ok(())
}

/// A suspend that fails after its capture ends held with its local copy
/// pinned, and fails for good: a `409` without a `Retry-After`, whether it
/// quarantined itself or the reconciler took it over at the deadline and
/// held it first, so a public suspend
/// doesn't retry it once an operator clears the hold.
#[tokio::test]
async fn a_held_suspend_fails_for_good() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    for reconciler_first in [false, true] {
        let id = insert_sandbox(pool, "started").await?;
        run_execution(pool, id).await?;
        let error = super::Gate::new(super::Config::default())
            .guard(&db, id, Some(OperationKind::Suspend), async {
                let internal = |error: String| ControllerError::internal(error);
                first_write(&db, id).await?;
                let epoch = Epoch::new(lease::fence_epoch(id).unwrap_or_default());
                lease::write_lifecycle_fenced(&db, id, epoch, L::Started, L::Suspending)
                    .await
                    .map_err(|error| internal(error.to_string()))?;
                lease::record_captured(&db, id, None)
                    .await
                    .map_err(|error| internal(error.to_string()))?;
                if reconciler_first {
                    // The reconciler takes the expired suspend over, at a
                    // later epoch, and quarantines it there.
                    sqlx::query(sql!(
                        "UPDATE sandboxes SET op_deadline = now() - interval '1 second'
                          WHERE id = $1"
                    ))
                    .bind(id)
                    .execute(pool)
                    .await
                    .map_err(|error| internal(error.to_string()))?;
                    let taken = lease::take_over(&db, id, epoch, "reconciler", MINUTE)
                        .await
                        .map_err(|error| internal(error.to_string()))?
                        .ok_or_else(|| internal("the reconciler took nothing over".into()))?;
                    assert!(taken > epoch);
                    assert!(
                        lease::quarantine(&db, id, taken, "expired suspend")
                            .await
                            .map_err(|error| internal(error.to_string()))?
                    );
                }
                Err::<(), _>(ControllerError::service_unavailable("the upload stopped"))
            })
            .await
            .expect_err("the suspend failed");
        assert_eq!(error.status(), axum::http::StatusCode::CONFLICT, "{error}");
        assert!(error.retry_after_header().is_none(), "{error}");
        let after = row(pool, id).await?;
        assert_eq!(after.lifecycle, "suspending");
        assert_eq!(after.op_kind, None);
        assert!(after.hold_reason.is_some(), "{after:?}");
        assert_eq!(after.last_outcome.as_deref(), Some("quarantined"));
    }
    Ok(())
}

/// A suspend that fails over a capture it couldn't record, after the
/// reconciler took it over but before that hold landed, fails for good too:
/// nothing records the capture for the stale close to see, so the gate
/// answers it final and leaves the row `suspending` to the reconciler.
#[tokio::test]
async fn an_unrecorded_capture_taken_over_fails_for_good() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    run_execution(pool, id).await?;
    let error = super::Gate::new(super::Config::default())
        .guard(&db, id, Some(OperationKind::Suspend), async {
            let internal = |error: String| ControllerError::internal(error);
            first_write(&db, id).await?;
            let epoch = Epoch::new(lease::fence_epoch(id).unwrap_or_default());
            lease::write_lifecycle_fenced(&db, id, epoch, L::Started, L::Suspending)
                .await
                .map_err(|error| internal(error.to_string()))?;
            sqlx::query(sql!(
                "UPDATE sandboxes SET op_deadline = now() - interval '1 second'
                  WHERE id = $1"
            ))
            .bind(id)
            .execute(pool)
            .await
            .map_err(|error| internal(error.to_string()))?;
            let taken = lease::take_over(&db, id, epoch, "reconciler", MINUTE)
                .await
                .map_err(|error| internal(error.to_string()))?
                .ok_or_else(|| internal("the reconciler took nothing over".into()))?;
            assert!(taken > epoch);
            Err::<(), _>(
                ControllerError::internal("the upload stopped before its handoff")
                    .suspend_capture_unrecorded(),
            )
        })
        .await
        .expect_err("the suspend failed");
    assert_eq!(error.status(), axum::http::StatusCode::CONFLICT, "{error}");
    assert!(error.retry_after_header().is_none(), "{error}");
    let after = row(pool, id).await?;
    assert_eq!(after.lifecycle, "suspending");
    assert_eq!(after.op_kind.as_deref(), Some("suspend"), "{after:?}");
    Ok(())
}

/// A redelivery of a suspend's durable operation after a wake superseded
/// it and the wake's restore closed finds the lease free, but its key is
/// the superseded suspend's: its first write, the suspend claim that opens
/// the lease or an open committed on its own, is refused, and the suspend
/// fails for good (a `409` without a `Retry-After`) instead of suspending
/// the woken sandbox. A suspend with another key still opens.
#[tokio::test]
async fn a_superseded_suspends_redelivery_never_runs_again() -> TestResult {
    const SUSPEND_KEY: &str = "suspend-operation";
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    // The suspend's first write is the claim, or, as Direct's suspend opens
    // before its node call, an open committed on its own.
    for standalone in [false, true] {
        let id = insert_sandbox(pool, "started").await?;
        run_execution(pool, id).await?;
        let Acquired::Opened { epoch: suspend, .. } = lease::acquire(
            &db,
            id,
            OperationKind::Suspend,
            "suspender",
            Some(SUSPEND_KEY),
            MINUTE,
        )
        .await?
        else {
            return Err("the suspend didn't open".into());
        };
        assert!(lease::write_lifecycle_fenced(&db, id, suspend, L::Started, L::Suspending).await?);
        let step = lease::fenced(id, suspend, lease::record_captured(&db, id, None)).await?;
        assert_eq!(step, CapturedStep::Recorded);
        let restore = lease::supersede::supersede_captured_suspend(
            &db,
            id,
            "waker",
            Some("wake-operation"),
            MINUTE,
            None,
        )
        .await?
        .ok_or("the supersede didn't open")?;
        assert!(lease::write_lifecycle_fenced(&db, id, restore, L::Suspending, L::Started).await?);
        assert!(lease::close(&db, id, restore, Outcome::Completed).await?);

        let claimed = Arc::new(AtomicBool::new(false));
        let seen = claimed.clone();
        let claimer = db.clone();
        let error = pplx_space_fencing_token::claimant_scope(
            Some(SUSPEND_KEY.to_owned()),
            super::Gate::new(super::Config::default()).guard(
                &db,
                id,
                Some(OperationKind::Suspend),
                async move {
                    if standalone {
                        lease::open_pending_now(&claimer, id)
                            .await
                            .map_err(|error| ControllerError::internal(error.to_string()))?;
                        seen.store(true, Ordering::SeqCst);
                        return Ok::<(), ControllerError>(());
                    }
                    let flipped = pplx_space_sandbox_store::suspend::claim_from(
                        &claimer,
                        id,
                        ExecutionGeneration::new(1)
                            .map_err(|error| ControllerError::internal(error.to_string()))?,
                        &PodUid::parse("uid-1")
                            .map_err(|error| ControllerError::internal(error.to_string()))?,
                        &[L::Started, L::Paused],
                    )
                    .await
                    .map_err(|error| ControllerError::internal(error.to_string()))?;
                    seen.store(flipped, Ordering::SeqCst);
                    Ok::<(), ControllerError>(())
                },
            ),
        )
        .await
        .expect_err("the redelivered suspend is refused");
        assert_eq!(
            error.status(),
            axum::http::StatusCode::CONFLICT,
            "{error} standalone: {standalone}"
        );
        assert!(error.retry_after_header().is_none(), "{error}");
        assert!(
            !claimed.load(Ordering::SeqCst),
            "the first write didn't land, standalone: {standalone}"
        );
        assert_eq!(
            row(pool, id).await?,
            Row {
                lifecycle: "started".into(),
                lifecycle_epoch: restore.get(),
                op_kind: None,
                hold_reason: None,
                last_outcome: Some("completed".into()),
            }
        );
        assert!(matches!(
            lease::acquire(
                &db,
                id,
                OperationKind::Suspend,
                "suspender",
                Some("another"),
                MINUTE
            )
            .await?,
            Acquired::Opened { .. }
        ));
    }
    Ok(())
}
