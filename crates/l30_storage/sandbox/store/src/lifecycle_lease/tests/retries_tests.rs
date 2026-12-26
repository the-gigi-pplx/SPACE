//! Bounded retries against Postgres: the closes keep `failing_run` across a
//! run of failed starts, the opens (standalone and fused) drop it after an
//! idle gap, any other close ends it, a bounded open refuses a run past its
//! bound only while it's still going, and the hold is recorded once.

use std::time::Duration;

use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_golden_lifecycle::graph::OperationKind;
use pplx_space_golden_lifecycle::lease::{Epoch, Outcome};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use time::OffsetDateTime;

use super::super::retries::{RETRIES_EXHAUSTED, hold_exhausted_retries};
use super::super::{
    Acquired, LeaseError, Open, acquire, acquire_with, close, close_refused, read, take_over,
};
use super::{MINUTE, insert_sandbox};

/// Opens `kind` and returns its epoch.
async fn open(pool: &PgPool, id: SandboxId, kind: OperationKind) -> TestResult<Epoch> {
    let Acquired::Opened { epoch, .. } = acquire(pool, id, kind, "api", None, MINUTE).await? else {
        return Err(format!("{kind:?} opens on {id}").into());
    };
    Ok(epoch)
}

/// Opens `kind`, fails it, and returns when it closed.
async fn fail(pool: &PgPool, id: SandboxId, kind: OperationKind) -> TestResult<OffsetDateTime> {
    let epoch = open(pool, id, kind).await?;
    if !close(pool, id, epoch, Outcome::Failed).await? {
        return Err(format!("{kind:?} closes on {id}").into());
    }
    last_outcome_at(pool, id).await
}

async fn last_outcome_at(pool: &PgPool, id: SandboxId) -> TestResult<OffsetDateTime> {
    Ok(
        sqlx::query_scalar(sql!("SELECT last_outcome_at FROM sandboxes WHERE id = $1"))
            .bind(id)
            .fetch_one(pool)
            .await?,
    )
}

/// When the sandbox's current run began, while it has one.
async fn failing_since(pool: &PgPool, id: SandboxId) -> TestResult<Option<OffsetDateTime>> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT CASE WHEN upper(failing_run) = last_outcome_at THEN lower(failing_run) END
           FROM sandboxes
          WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

/// Moves the start of the sandbox's run `run` into the past, and its last
/// close `last`.
async fn backdate(pool: &PgPool, id: SandboxId, run: &str, last: &str) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET failing_run = tstzrange(now() - $2::INTERVAL, now() - $3::INTERVAL, '[]'),
                last_outcome_at = now() - $3::INTERVAL
          WHERE id = $1"
    ))
    .bind(id)
    .bind(run)
    .bind(last)
    .execute(pool)
    .await?;
    Ok(())
}

/// Opens `kind` as the gate does with its retry bound `bound` on.
async fn open_bounded(
    pool: &PgPool,
    id: SandboxId,
    kind: OperationKind,
    bound: Duration,
) -> Result<Acquired, LeaseError> {
    acquire_with(
        pool,
        crate::lease_sql!(acquire_sql!()),
        Open {
            sandbox_id: id,
            kind,
            owner: "api",
            key: None,
            deadline: MINUTE,
            join: None,
            only_from: None,
            retry_bound: Some(bound),
        },
    )
    .await
}

/// Failed starts in a row share the first one's close; a success ends the
/// run, and the next failure starts a new one.
#[tokio::test]
async fn failed_starts_keep_the_run_until_one_lands() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "stopped").await?;
    assert_eq!(failing_since(pool, id).await?, None);

    let first = fail(pool, id, OperationKind::Start).await?;
    assert_eq!(failing_since(pool, id).await?, Some(first));
    let epoch = open(pool, id, OperationKind::Start).await?;
    assert!(close(pool, id, epoch, Outcome::Failed).await?);
    assert_eq!(
        failing_since(pool, id).await?,
        Some(first),
        "a second failure continues the run from the first"
    );

    let epoch = open(pool, id, OperationKind::Restore).await?;
    assert!(close(pool, id, epoch, Outcome::Completed).await?);
    assert_eq!(
        failing_since(pool, id).await?,
        None,
        "a landed restore ends the run"
    );

    let epoch = open(pool, id, OperationKind::Start).await?;
    assert!(close(pool, id, epoch, Outcome::RolledBack).await?);
    let again = last_outcome_at(pool, id).await?;
    assert_eq!(
        failing_since(pool, id).await?,
        Some(again),
        "the next failure starts a new run"
    );
    Ok(())
}

/// A failure long after the last one starts a new run, and a failure of
/// another kind ends it, so a run never spans an idle gap or another kind.
#[tokio::test]
async fn a_stale_failure_or_another_kind_breaks_the_run() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "stopped").await?;
    let first = fail(pool, id, OperationKind::Start).await?;
    assert_eq!(failing_since(pool, id).await?, Some(first));

    // The failure closed an hour ago: more than one minute-long deadline
    // before the next open.
    backdate(pool, id, "1 hour", "1 hour").await?;
    let later = fail(pool, id, OperationKind::Start).await?;
    assert_eq!(failing_since(pool, id).await?, Some(later));
    assert!(later > first);

    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'started' WHERE id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    fail(pool, id, OperationKind::Suspend).await?;
    assert_eq!(
        failing_since(pool, id).await?,
        None,
        "a failed suspend ends the run"
    );
    Ok(())
}

/// One failure alone never exhausts a run, a run that stopped isn't held,
/// and an open retry isn't either: only a run still going past its bound.
#[tokio::test]
async fn only_a_run_still_going_past_its_bound_is_held() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "stopped").await?;
    assert_eq!(
        hold_exhausted_retries(pool, id, OperationKind::Start, Duration::ZERO).await?,
        None
    );
    fail(pool, id, OperationKind::Start).await?;
    assert_eq!(
        hold_exhausted_retries(pool, id, OperationKind::Start, MINUTE).await?,
        None,
        "one failure is a run of no length"
    );

    backdate(pool, id, "2 minutes", "2 minutes").await?;
    assert_eq!(
        hold_exhausted_retries(pool, id, OperationKind::Start, MINUTE).await?,
        None,
        "a run whose last failure is a deadline old is over"
    );

    backdate(pool, id, "2 minutes", "10 seconds").await?;
    let retry = open(pool, id, OperationKind::Start).await?;
    assert_eq!(
        hold_exhausted_retries(pool, id, OperationKind::Start, MINUTE).await?,
        None,
        "an open retry runs out its own deadline"
    );
    assert!(close(pool, id, retry, Outcome::Failed).await?);
    let run = failing_since(pool, id).await?.ok_or("the run continues")?;
    assert!(
        run < last_outcome_at(pool, id).await? - time::Duration::seconds(90),
        "the failure continued the backdated run"
    );
    Ok(())
}

/// A run still going past its bound is held once, and the next attempt is
/// refused; the hold is a quarantine, not a failure.
#[tokio::test]
async fn an_exhausted_run_is_held_once() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "stopped").await?;
    fail(pool, id, OperationKind::Restore).await?;
    backdate(pool, id, "2 minutes", "10 seconds").await?;
    let failed = read(pool, id).await?.ok_or("the lease reads")?.epoch;
    assert_eq!(
        hold_exhausted_retries(pool, id, OperationKind::Start, MINUTE)
            .await?
            .as_deref(),
        Some(RETRIES_EXHAUSTED)
    );
    // The failed restore's detached work, at its epoch, loses to the hold.
    let landed: i64 = sqlx::query_scalar(crate::lease_sql!(crate::closing_write!(
        "sandboxes",
        "$2",
        "$3",
        "lifecycle = 'started'",
        "id = $1"
    )))
    .bind(id)
    .bind(Some(failed.get()))
    .bind(None::<&str>)
    .fetch_one(pool)
    .await?;
    assert_eq!(landed, 0, "a write at the failed operation's epoch loses");
    assert_eq!(
        hold_exhausted_retries(pool, id, OperationKind::Start, MINUTE).await?,
        None,
        "held once"
    );
    let held = read(pool, id).await?.ok_or("the lease reads")?;
    assert_eq!(held.hold.as_deref(), Some(RETRIES_EXHAUSTED));
    assert_eq!(
        failing_since(pool, id).await?,
        None,
        "a quarantine isn't a failure"
    );
    assert!(
        matches!(
            acquire(pool, id, OperationKind::Start, "api", None, MINUTE).await?,
            Acquired::Held { .. }
        ),
        "a held sandbox refuses the next attempt"
    );
    Ok(())
}

/// Opens a start as an older release does: it neither drops an ended run
/// nor marks the run vetted. `expired`: its deadline has already passed, so
/// the reconciler may take it over.
async fn legacy_open(pool: &PgPool, id: SandboxId, expired: bool) -> TestResult<Epoch> {
    let epoch: i64 = sqlx::query_scalar(sql!(
        "UPDATE sandboxes
            SET lifecycle_epoch = lifecycle_epoch + 1, op_kind = 'start', op_owner = 'api',
                op_origin = lifecycle, op_opened_at = now(),
                op_deadline = now() + CASE WHEN $2 THEN interval '-1 second' ELSE interval '1 minute' END
          WHERE id = $1 AND op_kind IS NULL
         RETURNING lifecycle_epoch"
    ))
    .bind(id)
    .bind(expired)
    .fetch_one(pool)
    .await?;
    Ok(Epoch::new(epoch))
}

/// An older release's open doesn't drop a run after an idle gap. When this
/// release closes that operation, directly or after taking it over (a
/// reconciler's roll back), the close starts a new run instead of extending
/// the stale one, however the takeover moved the deadline, so one recent
/// failure can't exhaust it.
#[tokio::test]
async fn a_close_after_a_legacy_open_starts_a_new_run() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for taken_over in [false, true] {
        let id = insert_sandbox(pool, "stopped").await?;
        fail(pool, id, OperationKind::Start).await?;
        // The run stopped: its last failure closed well over a deadline ago.
        backdate(pool, id, "5 minutes", "4 minutes").await?;
        let mut epoch = legacy_open(pool, id, taken_over).await?;
        let outcome = if taken_over {
            epoch = take_over(pool, id, epoch, "reconciler", MINUTE)
                .await?
                .ok_or("the reconciler takes the expired start over")?;
            Outcome::RolledBack
        } else {
            Outcome::Failed
        };
        assert!(close(pool, id, epoch, outcome).await?);
        let closed = last_outcome_at(pool, id).await?;
        assert_eq!(
            failing_since(pool, id).await?,
            Some(closed),
            "the close after the gap starts its own run (taken over: {taken_over})"
        );
        assert!(
            matches!(
                open_bounded(pool, id, OperationKind::Start, MINUTE).await?,
                Acquired::Opened { .. }
            ),
            "one recent failure doesn't exhaust it (taken over: {taken_over})"
        );
    }
    Ok(())
}

/// The vetting this release's open does survives a takeover: the
/// reconciler's roll back of an expired start continues the run its open
/// kept.
#[tokio::test]
async fn a_taken_over_roll_back_continues_the_run() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "stopped").await?;
    let first = fail(pool, id, OperationKind::Start).await?;
    let opened = open(pool, id, OperationKind::Start).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET op_deadline = now() - interval '1 second' WHERE id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    let taken = take_over(pool, id, opened, "reconciler", MINUTE)
        .await?
        .ok_or("the reconciler takes the expired start over")?;
    assert!(close(pool, id, taken, Outcome::RolledBack).await?);
    assert_eq!(failing_since(pool, id).await?, Some(first));
    Ok(())
}

/// A writer that doesn't keep the column (an older release) closes without
/// touching it; the run it leaves behind no longer counts, so it can't hold.
#[tokio::test]
async fn a_close_that_doesnt_keep_the_run_ends_it() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "stopped").await?;
    fail(pool, id, OperationKind::Start).await?;
    backdate(pool, id, "2 minutes", "10 seconds").await?;
    // An older writer's landed start, then its failed suspend: both move the
    // last close and leave the column.
    for outcome in ["completed", "failed"] {
        sqlx::query(sql!(
            "UPDATE sandboxes SET last_outcome = $2, last_outcome_at = now() WHERE id = $1"
        ))
        .bind(id)
        .bind(outcome)
        .execute(pool)
        .await?;
    }
    assert_eq!(failing_since(pool, id).await?, None);
    assert_eq!(
        hold_exhausted_retries(pool, id, OperationKind::Start, MINUTE).await?,
        None
    );
    let restarted = fail(pool, id, OperationKind::Start).await?;
    assert_eq!(
        failing_since(pool, id).await?,
        Some(restarted),
        "the next failure starts its own run"
    );
    Ok(())
}

/// A refusal to admit an attempt (a rate limit) closes it without counting:
/// the run it would have extended ends, so a rate-limited sandbox isn't held,
/// and the next failure starts its own run.
#[tokio::test]
async fn a_refused_admission_ends_the_run() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "stopped").await?;
    fail(pool, id, OperationKind::Restore).await?;
    backdate(pool, id, "2 minutes", "10 seconds").await?;
    let epoch = open(pool, id, OperationKind::Restore).await?;
    assert!(close_refused(pool, id, epoch).await?);
    assert_eq!(failing_since(pool, id).await?, None);
    assert_eq!(
        hold_exhausted_retries(pool, id, OperationKind::Restore, MINUTE).await?,
        None,
        "a refusal never exhausts a run"
    );
    let restarted = fail(pool, id, OperationKind::Restore).await?;
    assert_eq!(
        failing_since(pool, id).await?,
        Some(restarted),
        "the next failure starts its own run"
    );
    assert!(
        !close_refused(pool, id, epoch).await?,
        "a stale epoch closes nothing"
    );
    Ok(())
}

/// A write that lands the sandbox outside any operation (a wake's
/// completion, here) closes nothing but ends the run: once the sandbox stops
/// again, the failures before the landing can't hold it.
#[tokio::test]
async fn a_landing_outside_an_operation_ends_the_run() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "stopped").await?;
    fail(pool, id, OperationKind::Start).await?;
    backdate(pool, id, "2 minutes", "10 seconds").await?;
    let landed: i64 = sqlx::query_scalar(crate::lease_sql!(crate::closing_write!(
        "sandboxes",
        "$2",
        "$3",
        "lifecycle = 'started'",
        "id = $1"
    )))
    .bind(id)
    .bind(None::<i64>)
    .bind(None::<&str>)
    .fetch_one(pool)
    .await?;
    assert_eq!(landed, 1, "the landing lands with nothing open");
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'stopped' WHERE id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    assert_eq!(failing_since(pool, id).await?, None);
    assert_eq!(
        hold_exhausted_retries(pool, id, OperationKind::Start, MINUTE).await?,
        None
    );
    let restarted = fail(pool, id, OperationKind::Start).await?;
    assert_eq!(
        failing_since(pool, id).await?,
        Some(restarted),
        "the next failure starts its own run"
    );
    Ok(())
}

/// With the bound on, the open itself refuses an attempt that would continue
/// an exhausted run, as the hold it doesn't set yet, and opens one that
/// wouldn't: a run under its bound, or another kind.
#[tokio::test]
async fn a_bounded_open_refuses_an_exhausted_run() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "stopped").await?;
    let Acquired::Opened { epoch, .. } =
        open_bounded(pool, id, OperationKind::Start, MINUTE).await?
    else {
        return Err("a sandbox that never failed opens".into());
    };
    assert!(close(pool, id, epoch, Outcome::Failed).await?);
    let Acquired::Opened { epoch, .. } =
        open_bounded(pool, id, OperationKind::Start, MINUTE).await?
    else {
        return Err("a run of one failure is under its bound".into());
    };
    assert!(close(pool, id, epoch, Outcome::Failed).await?);

    backdate(pool, id, "2 minutes", "10 seconds").await?;
    match open_bounded(pool, id, OperationKind::Restore, MINUTE).await? {
        Acquired::Exhausted => {}
        other => return Err(format!("an exhausted run refuses the restore: {other:?}").into()),
    }
    let lease = read(pool, id).await?.ok_or("the lease reads")?;
    assert!(lease.open.is_none(), "nothing opened");
    assert_eq!(
        lease.hold, None,
        "the open refuses; the gate records the hold"
    );
    assert_eq!(
        hold_exhausted_retries(pool, id, OperationKind::Restore, MINUTE)
            .await?
            .as_deref(),
        Some(RETRIES_EXHAUSTED)
    );
    Ok(())
}

/// An open fused into a first write drops a run that ended, as a standalone
/// open does, so a later failure through it starts its own run.
#[tokio::test]
async fn a_fused_open_drops_an_ended_run() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "stopped").await?;
    fail(pool, id, OperationKind::Start).await?;
    backdate(pool, id, "2 minutes", "2 minutes").await?;
    let epoch: i64 = sqlx::query_scalar(crate::lease_sql!(
        "UPDATE sandboxes s SET ",
        crate::open_set!("s"),
        " WHERE s.id = $6 RETURNING s.lifecycle_epoch"
    ))
    .bind(OperationKind::Start.as_str())
    .bind("first-write")
    .bind(MINUTE.as_secs_f64())
    .bind(None::<&str>)
    .bind(None::<&str>)
    .bind(id)
    .fetch_one(pool)
    .await?;
    assert!(close(pool, id, Epoch::new(epoch), Outcome::Failed).await?);
    let closed = last_outcome_at(pool, id).await?;
    assert_eq!(
        failing_since(pool, id).await?,
        Some(closed),
        "the failure after the gap starts its own run"
    );
    Ok(())
}
