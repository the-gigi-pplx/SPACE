//! A wake's supersede of a captured suspend against Postgres (G12): the
//! superseded capture's backups can't project the row to `suspended`, and
//! neither a restore claim's revert nor a reclaiming sweep rolls the
//! superseding restore back to it.

use pplx_space_golden_lifecycle::graph::OperationKind;
use pplx_space_golden_lifecycle::lease::{Epoch, Outcome};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle as L};
use pplx_space_snapshot_model::{ArtifactKind, LocalArtifactId};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use pplx_space_db_test_fixtures::try_pg_test_db;

use super::super::supersede::{
    SUPERSEDED_KEYS_KEPT, fenced_by_superseding_restore, open_suspend, supersede_captured_suspend,
};
use super::super::{
    Acquired, CapturedStep, acquire, close, fence_epoch, fenced, idle_write_reclaiming,
    record_captured, take_over, write_lifecycle_fenced,
};
use super::{MINUTE, insert_sandbox, let_deadline_pass, lifecycle_of, opened};
use crate::restore_lease::{RevertPlacement, revert_restore_claim};

/// A started sandbox whose suspend moved it to `suspending`, recorded the
/// capture `artifact` and had its first backup registered, as the node's
/// upload handoff does before it answers the suspend.
async fn captured_suspend(
    pool: &PgPool,
    artifact: LocalArtifactId,
) -> TestResult<(SandboxId, Epoch)> {
    let id = insert_sandbox(pool, "started").await?;
    let suspend = opened(&acquire(pool, id, OperationKind::Suspend, "api", None, MINUTE).await?)
        .ok_or("the suspend opens")?;
    assert!(write_lifecycle_fenced(pool, id, suspend, L::Started, L::Suspending).await?);
    pplx_space_snapshot_test_fixtures::upload_worker::register_durable_suspend(
        pool, id, artifact, "full",
    )
    .await?;
    assert_eq!(
        fenced(
            id,
            suspend,
            record_captured(pool, id, Some((artifact, ArtifactKind::Full)))
        )
        .await?,
        CapturedStep::Recorded
    );
    Ok((id, suspend))
}

/// Whether every backup of `artifact` passes the suspended projections'
/// capture-order fence: first registered no earlier than the row's last
/// lifecycle change.
async fn projection_admits(
    pool: &PgPool,
    id: SandboxId,
    artifact: LocalArtifactId,
) -> TestResult<bool> {
    let captured = pplx_space_sandbox_portability::capture_registered_at("sn");
    let query = format!(
        "SELECT bool_and({captured} >= s.lifecycle_changed_at)
           FROM snapshots sn
           JOIN sandboxes s ON s.id = sn.sandbox_id
          WHERE s.id = $1 AND sn.local_artifact_id = $2"
    );
    let admits: Option<bool> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(query)))
        .bind(id)
        .bind(artifact.as_uuid())
        .fetch_one(pool)
        .await?;
    admits.ok_or_else(|| "no backup".into())
}

/// The supersede stamps the row's lifecycle clock, so no backup of the
/// superseded capture, its in-flight upload's re-registration included,
/// passes the projections' capture-order fence any more.
#[tokio::test]
async fn a_supersede_fences_the_superseded_captures_backups() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let artifact = LocalArtifactId::new();
    let (id, suspend) = captured_suspend(pool, artifact).await?;
    assert!(
        projection_admits(pool, id, artifact).await?,
        "before the wake"
    );
    assert_eq!(open_suspend(pool, id).await?, Some(true));
    let restore = supersede_captured_suspend(pool, id, "waker", None, MINUTE, None)
        .await?
        .ok_or("the restore opens")?;
    assert!(restore.get() > suspend.get());
    assert_eq!(open_suspend(pool, id).await?, None, "superseded already");
    assert!(!projection_admits(pool, id, artifact).await?);
    pplx_space_snapshot_test_fixtures::upload_worker::register_durable_suspend(
        pool, id, artifact, "full",
    )
    .await?;
    assert!(
        !projection_admits(pool, id, artifact).await?,
        "a late re-registration"
    );
    assert_eq!(lifecycle_of(pool, id).await?, "suspending");
    Ok(())
}

/// A restore claim's revert under the superseding restore keeps the row's
/// lifecycle instead of writing `suspended`.
#[tokio::test]
async fn a_superseding_restores_revert_never_writes_suspended() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (id, _) = captured_suspend(pool, LocalArtifactId::new()).await?;
    let restore = supersede_captured_suspend(pool, id, "waker", None, MINUTE, None)
        .await?
        .ok_or("the restore opens")?;
    fenced(id, restore, async {
        assert!(fenced_by_superseding_restore(pool, id).await?);
        assert_eq!(fence_epoch(id), Some(restore.get()));
        let mut tx = pool.begin().await?;
        revert_restore_claim(&mut *tx, id, RevertPlacement::Keep, false).await?;
        tx.commit().await?;
        TestResult::Ok(())
    })
    .await?;
    assert_eq!(lifecycle_of(pool, id).await?, "suspending");
    Ok(())
}

/// A reclaiming sweep never takes an expired superseding restore, nor an
/// expired suspend past its capture; it takes an expired restore that
/// superseded nothing.
#[tokio::test]
async fn a_reclaiming_sweep_never_rolls_back_past_a_capture() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sweep = idle_write_reclaiming(
        sql!("UPDATE sandboxes s SET lifecycle = 'suspended' WHERE s.id = $1"),
        "s",
        "NOW() + make_interval(days => 1)",
    );
    let swept = |id: SandboxId| {
        let sweep = sweep.clone();
        async move {
            TestResult::Ok(
                sqlx::query(sqlx::AssertSqlSafe(sweep))
                    .bind(id)
                    .execute(pool)
                    .await?
                    .rows_affected(),
            )
        }
    };

    let (captured, _) = captured_suspend(pool, LocalArtifactId::new()).await?;
    assert_eq!(swept(captured).await?, 0, "a suspend past its capture");
    supersede_captured_suspend(pool, captured, "waker", None, MINUTE, None)
        .await?
        .ok_or("the restore opens")?;
    assert_eq!(swept(captured).await?, 0, "the superseding restore");
    assert_eq!(lifecycle_of(pool, captured).await?, "suspending");

    let plain = insert_sandbox(pool, "suspended").await?;
    opened(&acquire(pool, plain, OperationKind::Restore, "api", None, MINUTE).await?)
        .ok_or("the restore opens")?;
    assert_eq!(swept(plain).await?, 1, "a restore that superseded nothing");
    Ok(())
}

/// A takeover of an expired superseding restore carries the captured step
/// to its own epoch, so it's still the superseding restore and still never
/// rolls back.
#[tokio::test]
async fn a_takeover_keeps_the_restore_superseding() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (id, _) = captured_suspend(pool, LocalArtifactId::new()).await?;
    let restore =
        supersede_captured_suspend(pool, id, "waker", None, std::time::Duration::ZERO, None)
            .await?
            .ok_or("the restore opens")?;
    let_deadline_pass().await;
    let taken = take_over(pool, id, restore, "reconciler", MINUTE)
        .await?
        .ok_or("the takeover lands")?;
    assert!(taken.get() > restore.get());
    assert!(super::super::supersede::is_superseding_restore(pool, id, taken).await?);
    Ok(())
}

/// A wake may supersede only a `suspending` row's suspend that recorded its
/// capture: one still capturing reads as open and uncaptured, and a row
/// with no suspend open reads as none.
#[tokio::test]
async fn only_a_captured_suspend_is_supersedable() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "started").await?;
    assert_eq!(open_suspend(pool, id).await?, None, "nothing open");
    let suspend = opened(&acquire(pool, id, OperationKind::Suspend, "api", None, MINUTE).await?)
        .ok_or("the suspend opens")?;
    assert!(write_lifecycle_fenced(pool, id, suspend, L::Started, L::Suspending).await?);
    assert_eq!(
        open_suspend(pool, id).await?,
        Some(false),
        "still capturing"
    );
    let (captured, _) = captured_suspend(pool, LocalArtifactId::new()).await?;
    assert_eq!(open_suspend(pool, captured).await?, Some(true));
    Ok(())
}

/// A superseding wake's stored-policy check covers a `suspending` row, which
/// it restores: with no wake source the check denies it, and with access
/// waking it allows it. A restore claim's check leaves `suspending` alone.
#[tokio::test]
async fn the_wake_policy_judges_a_supersedable_suspend() -> TestResult {
    use crate::restore_lease::{
        ImplicitWakePolicyCheck, RestoreClaimError, check_implicit_wake_policy_in,
        check_superseding_wake_policy_in,
    };
    use pplx_space_auto_lifecycle::{
        AutoLifecyclePolicy, AutoLifecycleWakePolicy, AutoLifecycleWakeSource,
    };
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (id, _) = captured_suspend(pool, LocalArtifactId::new()).await?;
    let quiet = AutoLifecyclePolicy::default();
    assert!(crate::set_auto_lifecycle_policy(pool, id, &quiet).await?);
    let unjudged = check_implicit_wake_policy_in(pool, id, ImplicitWakePolicyCheck::Access).await;
    assert!(matches!(unjudged, Ok(())), "{unjudged:?}");
    let denied = check_superseding_wake_policy_in(pool, id, ImplicitWakePolicyCheck::Access).await;
    assert!(
        matches!(
            denied,
            Err(RestoreClaimError::ImplicitWakePolicyDenied { .. })
        ),
        "{denied:?}"
    );
    let waking = AutoLifecyclePolicy {
        wake: AutoLifecycleWakePolicy {
            on: vec![AutoLifecycleWakeSource::Access],
        },
        ..AutoLifecyclePolicy::default()
    };
    assert!(crate::set_auto_lifecycle_policy(pool, id, &waking).await?);
    let allowed = check_superseding_wake_policy_in(pool, id, ImplicitWakePolicyCheck::Access).await;
    assert!(matches!(allowed, Ok(())), "{allowed:?}");
    Ok(())
}

/// Runs one suspend of the started sandbox `id` under `key` through its
/// capture and a wake's supersede, the reconciler taking the expired
/// suspend over first when `taken_over`, and closes the wake's restore with
/// the sandbox started again. Returns the restore's epoch.
async fn superseded_suspend(
    pool: &PgPool,
    id: SandboxId,
    key: &str,
    taken_over: bool,
) -> TestResult<Epoch> {
    let deadline = if taken_over {
        std::time::Duration::ZERO
    } else {
        MINUTE
    };
    let suspend =
        opened(&acquire(pool, id, OperationKind::Suspend, "api", Some(key), deadline).await?)
            .ok_or("the suspend opens")?;
    assert!(write_lifecycle_fenced(pool, id, suspend, L::Started, L::Suspending).await?);
    assert_eq!(
        fenced(id, suspend, record_captured(pool, id, None)).await?,
        CapturedStep::Recorded
    );
    if taken_over {
        let_deadline_pass().await;
        take_over(pool, id, suspend, "reconciler", MINUTE)
            .await?
            .ok_or("the takeover lands")?;
    }
    let restore = supersede_captured_suspend(pool, id, "waker", Some("wake"), MINUTE, None)
        .await?
        .ok_or("the restore opens")?;
    assert!(write_lifecycle_fenced(pool, id, restore, L::Suspending, L::Started).await?);
    assert!(close(pool, id, restore, Outcome::Completed).await?);
    Ok(restore)
}

/// The supersede keeps the suspend's key, the reconciler's takeover of the
/// captured suspend included: once the wake's restore closed, an open with
/// that key, a redelivery of the superseded suspend, is refused as
/// [`Acquired::Superseded`] and lands nothing, while the lease is free for
/// any other key.
#[tokio::test]
async fn a_superseded_suspends_key_never_opens_again() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for taken_over in [false, true] {
        let id = insert_sandbox(pool, "started").await?;
        let restore = superseded_suspend(pool, id, "suspend-operation", taken_over).await?;
        assert_eq!(
            acquire(
                pool,
                id,
                OperationKind::Suspend,
                "api",
                Some("suspend-operation"),
                MINUTE
            )
            .await?,
            Acquired::Superseded,
            "taken over: {taken_over}"
        );
        let (epoch, op_kind): (i64, Option<String>) = sqlx::query_as(sql!(
            "SELECT lifecycle_epoch, op_kind FROM sandboxes WHERE id = $1"
        ))
        .bind(id)
        .fetch_one(pool)
        .await?;
        assert_eq!((epoch, op_kind), (restore.get(), None));
        assert_eq!(lifecycle_of(pool, id).await?, "started");
        assert!(
            opened(
                &acquire(
                    pool,
                    id,
                    OperationKind::Suspend,
                    "api",
                    Some("another"),
                    MINUTE
                )
                .await?
            )
            .is_some()
        );
    }
    Ok(())
}

/// A row keeps the last [`SUPERSEDED_KEYS_KEPT`] superseded suspends' keys:
/// each of them is refused, and the one before them opens again.
#[tokio::test]
async fn a_row_keeps_the_last_superseded_suspends_keys() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "started").await?;
    let keys: Vec<String> = (0..=SUPERSEDED_KEYS_KEPT)
        .map(|n| format!("suspend-{n}"))
        .collect();
    for key in &keys {
        superseded_suspend(pool, id, key, false).await?;
    }
    let kept: Option<Vec<String>> = sqlx::query_scalar(sql!(
        "SELECT op_superseded_keys FROM sandboxes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?;
    assert_eq!(kept.as_deref(), keys.get(1..));
    for key in keys.iter().skip(1) {
        assert_eq!(
            acquire(pool, id, OperationKind::Suspend, "api", Some(key), MINUTE).await?,
            Acquired::Superseded,
            "{key}"
        );
    }
    let first = keys.first().ok_or("a first key")?;
    assert!(
        opened(&acquire(pool, id, OperationKind::Suspend, "api", Some(first), MINUTE).await?)
            .is_some()
    );
    Ok(())
}
