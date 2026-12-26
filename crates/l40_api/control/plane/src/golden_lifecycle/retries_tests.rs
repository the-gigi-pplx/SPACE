//! Bounded retries end to end: with the switch on, a client that keeps
//! retrying a start that fails gets one deadline for all of its attempts,
//! after which the open refuses the next attempt before it does any work
//! and the gate holds the sandbox. With it off, nothing is held.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_golden_lifecycle::graph::OperationKind;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle as L};
use pplx_space_sandbox_store::lifecycle_lease::retries::RETRIES_EXHAUSTED;
use pplx_space_sandbox_store::lifecycle_lease::{self as lease, Acquired};
use pplx_space_sql_locator::sql;
use pplx_space_substrate::ActivationRejectionKind;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::reconciler::tick;
use super::tests::{env, insert_sandbox, lease_row, no_delete_retry, observe, opens};
use super::{Config, ConfigError, Gate, RETRY_HOLD_ENV};
use crate::controllers::ControllerError;

/// One client attempt at a start that opens its lease and then fails.
async fn failing_start(gate: &Gate, db: &Db, id: SandboxId) -> Result<(), ControllerError> {
    gate.guard(db, id, Some(OperationKind::Start), async {
        opens(db, id).await?;
        Err(ControllerError::internal("the start failed"))
    })
    .await
}

/// One client attempt at a start that opens its lease and then is refused
/// admission (a rate limit).
async fn refused_start(gate: &Gate, db: &Db, id: SandboxId) -> Result<(), ControllerError> {
    gate.guard(db, id, Some(OperationKind::Start), async {
        opens(db, id).await?;
        Err(ActivationRejectionKind::RateLimited.controller_error("rate limited".into(), None))
    })
    .await
}

/// Whether an attempt at a start that would land got past its open and ran.
async fn start_runs(gate: &Gate, db: &Db, id: SandboxId) -> TestResult<bool> {
    let ran = Arc::new(AtomicBool::new(false));
    let started = gate
        .guard(db, id, Some(OperationKind::Start), {
            let ran = ran.clone();
            async move {
                opens(db, id).await?;
                ran.store(true, Ordering::SeqCst);
                Ok(())
            }
        })
        .await;
    let ran = ran.load(Ordering::SeqCst);
    if ran != started.is_ok() {
        return Err(format!("ran {ran} but answered {started:?}").into());
    }
    Ok(ran)
}

fn gate(retry_hold: bool) -> Gate {
    Gate::new(Config {
        op_deadline: Duration::from_secs(60),
        retry_hold,
        ..Config::default()
    })
}

/// Moves the start of the sandbox's run of failures two deadlines back, as
/// if the client had been retrying since then.
async fn retrying_for_two_deadlines(pool: &PgPool, id: SandboxId) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET failing_run = tstzrange(now() - interval '2 minutes', upper(failing_run), '[]')
          WHERE id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

#[test]
fn the_retry_bound_is_off_unless_switched_on() {
    assert!(!Config::default().retry_hold);
    let on = Config::from_lookup(env(&[(RETRY_HOLD_ENV, "true")])).expect("valid");
    assert!(on.retry_hold);
    assert_eq!(
        Config::from_lookup(env(&[(RETRY_HOLD_ENV, "yes")])),
        Err(ConfigError::Switch(RETRY_HOLD_ENV, "yes".into()))
    );
}

#[tokio::test]
async fn retried_failing_starts_are_held_past_their_bound() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "stopped").await?;
    let gate = gate(true);
    for attempt in 1..=3 {
        if failing_start(&gate, &db, id).await.is_ok() {
            return Err(format!("attempt {attempt} failed").into());
        }
        let (_, outcome, hold) = lease_row(pool, id).await?;
        assert_eq!(outcome.as_deref(), Some("failed"), "attempt {attempt}");
        assert_eq!(hold, None, "retries within the bound stand: {attempt}");
    }

    retrying_for_two_deadlines(pool, id).await?;
    assert!(
        !start_runs(&gate, &db, id).await?,
        "the attempt past the bound is refused before it runs"
    );
    let (_, outcome, hold) = lease_row(pool, id).await?;
    assert_eq!(outcome.as_deref(), Some("quarantined"));
    assert_eq!(hold.as_deref(), Some(RETRIES_EXHAUSTED));
    assert!(
        !start_runs(&gate, &db, id).await?,
        "and so is every attempt after it"
    );
    Ok(())
}

#[tokio::test]
async fn the_bound_holds_nothing_when_off_or_after_a_landed_retry() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());

    let off = insert_sandbox(pool, "stopped").await?;
    if failing_start(&gate(false), &db, off).await.is_ok() {
        return Err("the start failed".into());
    }
    retrying_for_two_deadlines(pool, off).await?;
    assert!(
        start_runs(&gate(false), &db, off).await?,
        "off: the retry runs"
    );

    let landed = insert_sandbox(pool, "stopped").await?;
    let on = gate(true);
    for _ in 0..2 {
        if failing_start(&on, &db, landed).await.is_ok() {
            return Err("the start failed".into());
        }
    }
    assert!(start_runs(&on, &db, landed).await?);
    retrying_for_two_deadlines(pool, landed).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'stopped' WHERE id = $1"
    ))
    .bind(landed)
    .execute(pool)
    .await?;
    assert!(
        start_runs(&on, &db, landed).await?,
        "a landed start ended the run"
    );
    let (_, outcome, hold) = lease_row(pool, landed).await?;
    assert_eq!(outcome.as_deref(), Some("completed"));
    assert_eq!(hold, None);
    Ok(())
}

#[tokio::test]
async fn a_refused_admission_ends_the_run_it_would_extend() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "stopped").await?;
    let gate = gate(true);
    for _ in 0..2 {
        if failing_start(&gate, &db, id).await.is_ok() {
            return Err("the start failed".into());
        }
    }
    let refused = refused_start(&gate, &db, id).await;
    if refused.is_ok() {
        return Err("the start was refused".into());
    }
    let (_, outcome, hold) = lease_row(pool, id).await?;
    assert_eq!(outcome.as_deref(), Some("failed"));
    assert_eq!(hold, None);
    retrying_for_two_deadlines(pool, id).await?;
    assert!(
        start_runs(&gate, &db, id).await?,
        "a rate-limited attempt doesn't count, so the retry runs"
    );
    Ok(())
}

/// A restore attempt that keeps retrying inside its operation (sandbox-manager
/// restarts mid-download and the same attempt pulls into a fresh scope each
/// time) can't keep the sandbox restoring past the operation's
/// deadline: the reconciler takes the expired restore over and, with the row
/// and the node still `restoring`, quarantines it. The attempt's late
/// completion, at the epoch it opened, lands nothing, and the next operation
/// is refused until an operator clears the hold. Sandbox-manager's side of
/// the chain is `the_same_attempt_pulls_into_a_fresh_scope_each_time_its_scope_is_cancelled`.
#[tokio::test]
async fn an_expired_restore_that_keeps_retrying_is_quarantined() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "suspended").await?;
    let Acquired::Opened { epoch, .. } =
        lease::acquire(&db, id, OperationKind::Restore, "api", None, Duration::ZERO).await?
    else {
        panic!("the restore opens");
    };
    assert!(lease::write_lifecycle_fenced(&db, id, epoch, L::Suspended, L::Restoring).await?);
    // The node is still downloading into the attempt's latest scope.
    observe(pool, id, "restoring").await?;
    tokio::time::sleep(Duration::from_millis(20)).await;

    let report = tick(&db, &Config::default(), "reconciler", &no_delete_retry()).await?;
    assert_eq!(report.repairs.get("quarantine"), Some(&1), "{report:?}");
    let (taken_over, outcome, hold) = lease_row(pool, id).await?;
    assert!(
        taken_over > epoch.get(),
        "the takeover fences the attempt's epoch"
    );
    assert_eq!(outcome.as_deref(), Some("quarantined"));
    assert!(hold.is_some_and(|reason| reason.contains("expired restore")));

    assert!(
        !lease::write_lifecycle_fenced(&db, id, epoch, L::Restoring, L::Started).await?,
        "the attempt's late completion lands nothing"
    );
    assert!(matches!(
        lease::acquire(
            &db,
            id,
            OperationKind::Restore,
            "api",
            None,
            Duration::from_secs(60)
        )
        .await?,
        Acquired::Held { .. }
    ));
    let lifecycle: String =
        sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
            .bind(id)
            .fetch_one(pool)
            .await?;
    assert_eq!(lifecycle, "restoring");
    Ok(())
}
