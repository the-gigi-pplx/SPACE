//! The supersede switch ([`super::Config::supersede_captured_suspends`]):
//! off, a wake meets an open suspend as it did before the supersede; on, it
//! supersedes a captured one; and either way, what a supersede already wrote
//! is honored.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_golden_lifecycle::graph::OperationKind;
use pplx_space_golden_lifecycle::lease::{Epoch, Outcome};
use pplx_space_k8s_ids::PodUid;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_lifecycle::action::SandboxAction as A;
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId, SandboxLifecycle as L};
use pplx_space_sandbox_store::lifecycle_lease::{self as lease, Acquired, CapturedStep};
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::busy_tests::{MINUTE, insert_sandbox, run_execution};
use super::supersede_tests::{Row, first_write, gate, row, suspending};
use crate::controllers::ControllerError;

const SUSPEND_KEY: &str = "suspend-operation";

fn switch_from(raw: Option<&str>) -> Result<bool, super::ConfigError> {
    super::Config::from_lookup(|name| {
        raw.filter(|_| name == super::SUPERSEDE_CAPTURED_SUSPENDS_ENV)
            .map(str::to_owned)
    })
    .map(|config| config.supersede_captured_suspends)
}

/// The switch is off unless it's set to true, and a value that's neither
/// on nor off leaves it off without resetting the other settings.
#[test]
fn the_switch_is_off_unless_set_true() -> TestResult {
    assert!(!super::Config::default().supersede_captured_suspends);
    for raw in [
        None,
        Some(""),
        Some("false"),
        Some("0"),
        Some(" FALSE "),
        Some("yes"),
        Some("on"),
    ] {
        assert!(!switch_from(raw)?, "{raw:?}");
    }
    for raw in [Some("true"), Some("TRUE"), Some(" true "), Some("1")] {
        assert!(switch_from(raw)?, "{raw:?}");
    }
    let config = super::Config::from_lookup(|name| match name {
        super::SUPERSEDE_CAPTURED_SUSPENDS_ENV => Some("yes".to_owned()),
        super::OP_DEADLINE_ENV => Some("42".to_owned()),
        super::RETRY_HOLD_ENV => Some("true".to_owned()),
        _ => None,
    })?;
    assert!(!config.supersede_captured_suspends);
    assert_eq!(config.op_deadline, std::time::Duration::from_secs(42));
    assert!(config.retry_hold);
    Ok(())
}

/// Off, a wake of a `suspending` row opens a start, as it did before the
/// supersede, and no action supersedes; on, a wake or an implicit wake
/// opens the restore that supersedes. No other mapping depends on it.
#[test]
fn the_switch_decides_only_a_wake_of_a_suspending_row() {
    let implicit = A::ImplicitWake(pplx_space_substrate::ExecutionActivityKind::Access);
    for on in [false, true] {
        let switched = gate(on);
        assert_eq!(switched.supersedes_captured_suspends(), on);
        assert_eq!(switched.supersedes(A::Wake), on);
        assert_eq!(switched.supersedes(implicit), on);
        for action in [
            A::Start,
            A::Restore,
            A::Suspend,
            A::Resume,
            A::Pause,
            A::Stop,
        ] {
            assert!(!switched.supersedes(action), "{action:?}");
        }
        let wake = if on {
            OperationKind::Restore
        } else {
            OperationKind::Start
        };
        for action in [A::Wake, A::Start, implicit] {
            assert_eq!(
                switched.operation_for(action, Some(L::Suspending)),
                Some(wake),
                "{action:?}, on: {on}"
            );
        }
        for action in [A::Wake, A::Start, implicit, A::Restore, A::Suspend, A::Stop] {
            for lifecycle in [
                None,
                Some(L::Started),
                Some(L::Suspended),
                Some(L::Restoring),
                Some(L::Paused),
                Some(L::Stopped),
            ] {
                assert_eq!(
                    switched.operation_for(action, lifecycle),
                    super::operation_for(action, lifecycle),
                    "{action:?} on {lifecycle:?}, on: {on}"
                );
            }
        }
    }
}

/// Off, a wake behind a suspend that recorded its capture answers as it did
/// before the supersede, the `503` marked as the open suspend's refusal, and
/// leaves the suspend as it was: through the start the wake opens with the
/// switch off, and even through the waking guard with a restore.
#[tokio::test]
async fn off_a_wake_behind_a_captured_suspend_is_refused_as_before() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let (id, _) = suspending(&db, pool, true).await?;
    let before = row(pool, id).await?;
    assert_eq!(before.op_kind.as_deref(), Some("suspend"));
    let off = gate(false);
    let start = off.operation_for(A::Wake, Some(L::Suspending));
    assert_eq!(start, Some(OperationKind::Start));
    for kind in [start, Some(OperationKind::Restore)] {
        let error = off
            .guard_waking_seen(
                &db,
                id,
                None,
                kind,
                "wake",
                |_| first_write(&db, id),
                MINUTE,
                || (),
            )
            .await
            .expect_err("the wake was refused");
        assert_refused_as_before(&error);
        assert_eq!(row(pool, id).await?, before, "{kind:?}");
    }
    Ok(())
}

/// The answer a wake behind an open suspend got before the supersede: a
/// `503` marked as the open suspend's refusal.
fn assert_refused_as_before(error: &ControllerError) {
    assert_eq!(
        error.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "{error}"
    );
    assert!(error.is_refused_behind_lifecycle_operation(), "{error}");
}

/// Opens a keyed suspend on a started sandbox, moves it to `suspending` and
/// records its capture, as the suspend's executor does whatever the switch
/// says.
async fn keyed_captured_suspend(db: &Db, pool: &PgPool) -> TestResult<(SandboxId, Epoch)> {
    let id = insert_sandbox(pool, "started").await?;
    run_execution(pool, id).await?;
    let Acquired::Opened { epoch, .. } = lease::acquire(
        db,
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
    assert!(lease::write_lifecycle_fenced(db, id, epoch, L::Started, L::Suspending).await?);
    let step = lease::fenced(id, epoch, lease::record_captured(db, id, None)).await?;
    assert_eq!(step, CapturedStep::Recorded);
    Ok((id, epoch))
}

/// The redelivery of the suspend's durable operation (its key), through
/// `gate`: the error it answers with, and whether its claim ran.
async fn redeliver(
    gate: &super::Gate,
    db: &Db,
    id: SandboxId,
) -> TestResult<(ControllerError, bool)> {
    let claimed = Arc::new(AtomicBool::new(false));
    let seen = claimed.clone();
    let claimer = db.clone();
    let error = pplx_space_fencing_token::claimant_scope(
        Some(SUSPEND_KEY.to_owned()),
        gate.guard(db, id, Some(OperationKind::Suspend), async move {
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
        }),
    )
    .await
    .expect_err("the redelivered suspend is refused");
    Ok((error, claimed.load(Ordering::SeqCst)))
}

/// On to off with a supersede in flight: a replica with the switch on
/// superseded a captured suspend, and its restore is still open, when a
/// replica with the switch off meets the row. The off replica's wake is
/// busy behind the restore and changes nothing; the superseded suspend's
/// own writes stay stale; and once the restore closes, the off replica
/// still refuses the suspend's redelivery for good (a `409` without a
/// `Retry-After`), without running its claim.
#[tokio::test]
async fn turning_the_switch_off_honors_a_supersede_in_flight() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let (id, suspend) = keyed_captured_suspend(&db, pool).await?;
    // The on replica's wake: the supersede its first write opens.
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
    assert!(restore.get() > suspend.get());

    let off = gate(false);
    let in_flight = row(pool, id).await?;
    assert_eq!(in_flight.op_kind.as_deref(), Some("restore"));
    let kind = off.operation_for(A::Wake, Some(L::Suspending));
    let error = off
        .guard_joining_seen(
            &db,
            id,
            None,
            kind,
            "another-wake",
            |_| first_write(&db, id),
            MINUTE,
            || (),
        )
        .await
        .expect_err("the wake was refused");
    assert_eq!(error.status(), axum::http::StatusCode::CONFLICT, "{error}");
    assert!(error.retry_after_header().is_some(), "{error}");
    assert_eq!(row(pool, id).await?, in_flight);
    // The superseded suspend can neither land `suspended` nor quarantine.
    assert!(!lease::write_lifecycle_fenced(&db, id, suspend, L::Suspending, L::Suspended).await?);
    assert!(!lease::quarantine_captured(&db, id, suspend).await?);
    assert_eq!(row(pool, id).await?, in_flight);

    // The restore lands on the on replica.
    assert!(lease::write_lifecycle_fenced(&db, id, restore, L::Suspending, L::Started).await?);
    assert!(lease::close(&db, id, restore, Outcome::Completed).await?);
    let (error, claimed) = redeliver(&off, &db, id).await?;
    assert_eq!(error.status(), axum::http::StatusCode::CONFLICT, "{error}");
    assert!(error.retry_after_header().is_none(), "{error}");
    assert!(!claimed, "the claim didn't run");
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
    Ok(())
}

/// Off to on with a captured suspend in flight: the suspend recorded its
/// capture while the switch was off, which refused an off replica's wake
/// and left the suspend as it was. A replica with the switch on then
/// supersedes the same suspend, and the suspend's own writes are stale.
#[tokio::test]
async fn turning_the_switch_on_supersedes_a_captured_suspend_in_flight() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let (id, suspend) = keyed_captured_suspend(&db, pool).await?;
    let before = row(pool, id).await?;
    let off = gate(false);
    let error = off
        .guard_joining_seen(
            &db,
            id,
            None,
            off.operation_for(A::Wake, Some(L::Suspending)),
            "wake",
            |_| first_write(&db, id),
            MINUTE,
            || (),
        )
        .await
        .expect_err("the off wake was refused");
    assert_refused_as_before(&error);
    assert_eq!(row(pool, id).await?, before);

    let on = gate(true);
    let fenced_at = Arc::new(AtomicI64::new(0));
    let seen = fenced_at.clone();
    let opener = db.clone();
    let probe = db.clone();
    on.guard_waking_seen(
        &db,
        id,
        None,
        on.operation_for(A::Wake, Some(L::Suspending)),
        "wake",
        move |_| async move {
            first_write(&opener, id).await?;
            let epoch = lease::fence_epoch(id).unwrap_or_default();
            seen.store(epoch, Ordering::SeqCst);
            assert!(
                lease::supersede::is_superseding_restore(&probe, id, Epoch::new(epoch))
                    .await
                    .map_err(|error| ControllerError::internal(error.to_string()))?
            );
            Ok(())
        },
        MINUTE,
        || (),
    )
    .await?;
    let restore = fenced_at.load(Ordering::SeqCst);
    assert!(restore > suspend.get(), "{restore}");
    assert_eq!(
        row(pool, id).await?,
        Row {
            lifecycle: "suspending".into(),
            lifecycle_epoch: restore,
            op_kind: None,
            hold_reason: None,
            last_outcome: Some("completed".into()),
        }
    );
    assert!(!lease::write_lifecycle_fenced(&db, id, suspend, L::Suspending, L::Suspended).await?);
    Ok(())
}
