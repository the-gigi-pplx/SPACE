//! The suspend's captured step against Postgres (G12): recorded only under
//! the open suspend's own epoch, by its fenced writer or by the pin write
//! that lands its capture, and a failure after it quarantines the row
//! instead of closing it for a retry over the only copy.

use pplx_space_golden_lifecycle::graph::OperationKind;
use pplx_space_golden_lifecycle::lease::{Epoch, Outcome};
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use pplx_space_db_test_fixtures::try_pg_test_db;

use super::super::{
    CapturedStep, SUSPEND_NOT_DURABLE_HOLD, acquire, close, fenced, held_at, quarantine_captured,
    read, record_captured, take_over,
};
use super::{MINUTE, insert_sandbox, let_deadline_pass, opened};
use crate::artifact_marker::set_current_local_artifact;
use crate::suspend_reads::suspend_capture_durable;

/// The row's current local artifact marker: id, kind and origin.
async fn marker(
    pool: &PgPool,
    id: pplx_space_sandbox_model::SandboxId,
) -> TestResult<(Option<uuid::Uuid>, Option<String>, Option<String>)> {
    Ok(sqlx::query_as(sql!(
        "SELECT current_local_artifact_id, current_local_artifact_kind,
                current_local_artifact_origin
           FROM sandboxes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

/// The row's captured epoch, if any.
async fn captured_epoch(
    pool: &PgPool,
    id: pplx_space_sandbox_model::SandboxId,
) -> TestResult<Option<i64>> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT op_captured_epoch FROM sandboxes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

/// The fenced writer records the capture only under its own open suspend's
/// epoch: not at a stale epoch, not for another operation. An unfenced
/// writer (a node drain's suspend) has nothing to record and carries on.
/// Recording it again changes nothing.
#[tokio::test]
async fn a_capture_is_recorded_only_under_its_own_suspends_epoch() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "started").await?;
    let suspend = opened(&acquire(pool, id, OperationKind::Suspend, "api", None, MINUTE).await?)
        .ok_or("the suspend opens")?;

    assert_eq!(
        record_captured(pool, id, None).await?,
        CapturedStep::Unfenced,
        "no fence, no record"
    );
    assert_eq!(
        fenced(
            id,
            Epoch::new(suspend.get() + 1),
            record_captured(pool, id, None)
        )
        .await?,
        CapturedStep::Superseded,
        "a later epoch is no suspend's"
    );
    assert_eq!(captured_epoch(pool, id).await?, None);
    for _ in 0..2 {
        assert_eq!(
            fenced(id, suspend, record_captured(pool, id, None)).await?,
            CapturedStep::Recorded
        );
    }
    assert_eq!(captured_epoch(pool, id).await?, Some(suspend.get()));

    // Closed and reopened as a stop, the old record is stale: it's another
    // epoch, and the stop isn't a suspend.
    assert!(close(pool, id, suspend, Outcome::Completed).await?);
    let stop = opened(&acquire(pool, id, OperationKind::Stop, "api", None, MINUTE).await?)
        .ok_or("the stop opens")?;
    assert_eq!(
        fenced(id, stop, record_captured(pool, id, None)).await?,
        CapturedStep::Superseded
    );
    assert_eq!(captured_epoch(pool, id).await?, Some(suspend.get()));
    Ok(())
}

/// A capture recorded with its artifact pins it as the row's current local
/// artifact in the same write, before it's durable; one recorded without
/// keeps the marker as it was. A refused record pins nothing.
#[tokio::test]
async fn a_recorded_capture_pins_its_artifact() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "started").await?;
    let suspend = opened(&acquire(pool, id, OperationKind::Suspend, "api", None, MINUTE).await?)
        .ok_or("the suspend opens")?;
    let capture = LocalArtifactId::new();

    assert_eq!(
        fenced(
            id,
            Epoch::new(suspend.get() + 1),
            record_captured(pool, id, Some((capture, ArtifactKind::Full)))
        )
        .await?,
        CapturedStep::Superseded
    );
    assert_eq!(marker(pool, id).await?, (None, None, None));
    assert_eq!(
        fenced(
            id,
            suspend,
            record_captured(pool, id, Some((capture, ArtifactKind::Full)))
        )
        .await?,
        CapturedStep::Recorded
    );
    let pinned = (
        Some(capture.as_uuid()),
        Some("full".to_owned()),
        Some("suspend".to_owned()),
    );
    assert_eq!(marker(pool, id).await?, pinned);
    assert_eq!(
        fenced(id, suspend, record_captured(pool, id, None)).await?,
        CapturedStep::Recorded
    );
    assert_eq!(marker(pool, id).await?, pinned, "no artifact, no change");
    Ok(())
}

/// A suspend's pin under an open suspend records its capture in the same
/// write; a pin of another origin, a cleared pin, or a pin with no suspend
/// open records nothing.
#[tokio::test]
async fn a_suspends_pin_records_its_capture() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let pin = |id, origin| async move {
        let mut tx = pool.begin().await?;
        set_current_local_artifact(
            &mut *tx,
            id,
            Some((LocalArtifactId::new(), ArtifactKind::Full)),
            origin,
        )
        .await?;
        tx.commit().await?;
        TestResult::Ok(())
    };

    let idle = insert_sandbox(pool, "started").await?;
    pin(idle, ArtifactOrigin::Suspend).await?;
    assert_eq!(captured_epoch(pool, idle).await?, None, "nothing open");

    let id = insert_sandbox(pool, "started").await?;
    let suspend = opened(&acquire(pool, id, OperationKind::Suspend, "api", None, MINUTE).await?)
        .ok_or("the suspend opens")?;
    pin(id, ArtifactOrigin::Stop).await?;
    assert_eq!(captured_epoch(pool, id).await?, None, "a stop's pin");
    let mut tx = pool.begin().await?;
    set_current_local_artifact(&mut *tx, id, None, ArtifactOrigin::Suspend).await?;
    tx.commit().await?;
    assert_eq!(captured_epoch(pool, id).await?, None, "a cleared pin");
    pin(id, ArtifactOrigin::Suspend).await?;
    assert_eq!(captured_epoch(pool, id).await?, Some(suspend.get()));
    Ok(())
}

/// A suspend that failed after its capture is quarantined with the
/// not-durable hold, only under its epoch; one that failed before it isn't,
/// and closes as any failure does.
#[tokio::test]
async fn only_a_suspend_past_its_capture_is_quarantined() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;

    let uncaptured = insert_sandbox(pool, "started").await?;
    let early = opened(
        &acquire(
            pool,
            uncaptured,
            OperationKind::Suspend,
            "api",
            None,
            MINUTE,
        )
        .await?,
    )
    .ok_or("the suspend opens")?;
    assert!(!quarantine_captured(pool, uncaptured, early).await?);
    assert!(close(pool, uncaptured, early, Outcome::Failed).await?);
    assert_eq!(
        read(pool, uncaptured).await?.and_then(|lease| lease.hold),
        None
    );

    let id = insert_sandbox(pool, "started").await?;
    let suspend = opened(&acquire(pool, id, OperationKind::Suspend, "api", None, MINUTE).await?)
        .ok_or("the suspend opens")?;
    assert_eq!(
        fenced(id, suspend, record_captured(pool, id, None)).await?,
        CapturedStep::Recorded
    );
    assert!(!quarantine_captured(pool, id, Epoch::new(suspend.get() + 1)).await?);
    assert!(!held_at(pool, id, suspend).await?, "open, not held");
    assert!(quarantine_captured(pool, id, suspend).await?);
    let lease = read(pool, id).await?.ok_or("the lease")?;
    assert_eq!(lease.open, None);
    assert_eq!(lease.hold.as_deref(), Some(SUSPEND_NOT_DURABLE_HOLD));
    assert!(held_at(pool, id, suspend).await?);
    assert!(!held_at(pool, id, Epoch::new(suspend.get() + 1)).await?);
    assert!(!quarantine_captured(pool, id, suspend).await?, "once");
    Ok(())
}

/// A capture is durable only once a `ready` suspend snapshot of exactly
/// its bytes has a live storage location.
#[tokio::test]
async fn a_capture_is_durable_only_once_registered_ready_with_a_location() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "suspending").await?;
    let artifact = LocalArtifactId::new();
    assert!(!suspend_capture_durable(pool, id, artifact, ArtifactKind::Full).await?);
    pplx_space_snapshot_test_fixtures::upload_worker::register_durable_suspend(
        pool, id, artifact, "full",
    )
    .await?;
    assert!(suspend_capture_durable(pool, id, artifact, ArtifactKind::Full).await?);
    assert!(
        !suspend_capture_durable(pool, id, LocalArtifactId::new(), ArtifactKind::Full).await?,
        "another capture's bytes"
    );
    sqlx::query(sql!(
        "UPDATE snapshot_storage_locations l
            SET orphaned_at = now()
           FROM snapshots sn
          WHERE sn.id = l.snapshot_id AND sn.local_artifact_id = $1"
    ))
    .bind(artifact)
    .execute(pool)
    .await?;
    assert!(!suspend_capture_durable(pool, id, artifact, ArtifactKind::Full).await?);
    Ok(())
}

/// A suspend that failed after its capture became durable (its pod
/// deletion failed, say) isn't quarantined: a copy is in storage, and it
/// closes as any failure does.
#[tokio::test]
async fn a_durable_capture_is_never_quarantined() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "started").await?;
    let suspend = opened(&acquire(pool, id, OperationKind::Suspend, "api", None, MINUTE).await?)
        .ok_or("the suspend opens")?;
    let capture = LocalArtifactId::new();
    assert_eq!(
        fenced(
            id,
            suspend,
            record_captured(pool, id, Some((capture, ArtifactKind::Full)))
        )
        .await?,
        CapturedStep::Recorded
    );
    pplx_space_snapshot_test_fixtures::upload_worker::register_durable_suspend(
        pool, id, capture, "full",
    )
    .await?;
    assert!(!quarantine_captured(pool, id, suspend).await?);
    let lease = read(pool, id).await?.ok_or("the lease")?;
    assert_eq!(lease.hold, None);
    assert!(lease.open.is_some(), "still open for the caller to close");
    Ok(())
}

/// A reconciler's takeover of an expired suspend carries its recorded
/// capture to the new epoch: a reconciler that takes it over again after a
/// crash still reads it as captured, so it never rolls it back.
#[tokio::test]
async fn a_takeover_carries_the_suspends_capture_to_its_epoch() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "started").await?;
    let suspend = opened(
        &acquire(
            pool,
            id,
            OperationKind::Suspend,
            "api",
            None,
            std::time::Duration::ZERO,
        )
        .await?,
    )
    .ok_or("the suspend opens")?;
    assert_eq!(
        fenced(id, suspend, record_captured(pool, id, None)).await?,
        CapturedStep::Recorded
    );
    let_deadline_pass().await;

    let reconciler = take_over(pool, id, suspend, "reconciler", MINUTE)
        .await?
        .ok_or("expired")?;
    assert_eq!(captured_epoch(pool, id).await?, Some(reconciler.get()));
    let lease = read(pool, id).await?.ok_or("the row")?;
    assert!(lease.open.is_some_and(|open| open.captured));
    Ok(())
}

/// A takeover of an expired suspend that never recorded its capture
/// carries nothing: the takeover's epoch reads as uncaptured.
#[tokio::test]
async fn a_takeover_of_an_uncaptured_suspend_carries_no_capture() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "started").await?;
    let suspend = opened(
        &acquire(
            pool,
            id,
            OperationKind::Suspend,
            "api",
            None,
            std::time::Duration::ZERO,
        )
        .await?,
    )
    .ok_or("the suspend opens")?;
    let_deadline_pass().await;

    take_over(pool, id, suspend, "reconciler", MINUTE)
        .await?
        .ok_or("expired")?;
    assert_eq!(captured_epoch(pool, id).await?, None);
    let lease = read(pool, id).await?.ok_or("the row")?;
    assert!(lease.open.is_some_and(|open| !open.captured));
    Ok(())
}
