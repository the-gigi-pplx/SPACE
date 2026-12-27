//! A Kubernetes suspend's capture pin ([`K8sStore::record_suspend_captured`])
//! against Postgres: a node can report an artifact it already had, so the
//! pin refuses one whose snapshot is claimed for deletion, as every other pin
//! of a current local artifact does, and records nothing.

use pplx_space_db_test_fixtures::SEED_ORG_ID;
use pplx_space_sandbox_store::lifecycle_lease::CapturedStep;
use pplx_space_snapshot_model::ArtifactKind;
use uuid::Uuid;

use super::*;

/// The row's pinned artifact and captured epoch.
async fn pin(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<(Option<Uuid>, Option<i64>)> {
    Ok(sqlx::query_as(sql!(
        "SELECT current_local_artifact_id, op_captured_epoch
           FROM sandboxes WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?)
}

#[tokio::test]
async fn a_suspend_capture_never_pins_an_artifact_claimed_for_deletion() -> TestResult {
    let fixture = postgres_store().await?;
    let pool = &fixture.pool;
    let sandbox_id = SandboxId::new();
    insert_sandbox(pool, sandbox_id, "started").await?;
    let epoch = lifecycle_operation::open_suspend(pool, sandbox_id, Duration::from_secs(60))
        .await?
        .ok_or("the suspend opens")?;
    let claimed = LocalArtifactId::from_uuid(Uuid::now_v7());
    sqlx::query(sql!(
        "INSERT INTO snapshots
            (id, sandbox_id, type, state, timestamp, local_artifact_id,
             artifact_kind, artifact_origin, org_id)
         VALUES ($1, $2, 'full', 'deleting', NOW(), $3, 'full', 'suspend', $4::UUID)"
    ))
    .bind(SnapshotId::from_uuid(Uuid::now_v7()))
    .bind(sandbox_id)
    .bind(claimed)
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;
    let artifact = |id| pplx_space_substrate::PublishedLocalArtifact {
        id,
        kind: ArtifactKind::Full,
    };

    let refused = lifecycle_operation::as_owner(
        sandbox_id,
        epoch.get(),
        fixture
            .store
            .record_suspend_captured(sandbox_id, artifact(claimed)),
    )
    .await;
    assert!(
        matches!(refused, Err(SubstrateError::Unavailable { .. })),
        "{refused:?}"
    );
    assert_eq!(
        pin(pool, sandbox_id).await?,
        (None, None),
        "nothing recorded"
    );

    let fresh = LocalArtifactId::from_uuid(Uuid::now_v7());
    let recorded = lifecycle_operation::as_owner(
        sandbox_id,
        epoch.get(),
        fixture
            .store
            .record_suspend_captured(sandbox_id, artifact(fresh)),
    )
    .await;
    assert!(
        matches!(recorded, Ok(CapturedStep::Recorded)),
        "{recorded:?}"
    );
    assert_eq!(
        pin(pool, sandbox_id).await?,
        (Some(fresh.as_uuid()), Some(epoch.get()))
    );
    Ok(())
}

/// A wake that superseded a captured suspend hands the `suspending` row to
/// its restore only under the restore's own epoch and only for the
/// suspended execution: the row goes `restoring` and unplaced with that
/// execution retired, and the superseded suspend's epoch hands off nothing.
#[tokio::test]
async fn a_superseded_suspend_is_handed_to_its_restore_only_under_the_restores_epoch() -> TestResult
{
    let fixture = postgres_store().await?;
    let pool = &fixture.pool;
    let store = &fixture.store;
    let sandbox_id = SandboxId::new();
    insert_sandbox(pool, sandbox_id, "started").await?;
    let claim = store.ensure_active_execution_row(sandbox_id).await?;
    let pod_uid = Uuid::now_v7().to_string();
    store
        .persist_pod_metadata(
            sandbox_id,
            claim.generation,
            Some(&pod_uid),
            Some("10.90.0.41"),
            None,
        )
        .await?;
    let generation = ExecutionGeneration::new(claim.generation)?;
    let pod_uid = PodUid::parse(&pod_uid)?;
    let suspend = lifecycle_operation::open_suspend(pool, sandbox_id, Duration::from_secs(60))
        .await?
        .ok_or("the suspend opens")?;
    let claimed = lifecycle_operation::as_owner(
        sandbox_id,
        suspend.get(),
        store.claim_suspend_execution(sandbox_id, generation, &pod_uid),
    )
    .await?;
    assert!(
        matches!(claimed, SuspendExecutionClaim::Claimed),
        "{claimed:?}"
    );
    let capture = pplx_space_substrate::PublishedLocalArtifact {
        id: LocalArtifactId::from_uuid(Uuid::now_v7()),
        kind: ArtifactKind::Full,
    };
    let recorded = lifecycle_operation::as_owner(
        sandbox_id,
        suspend.get(),
        store.record_suspend_captured(sandbox_id, capture),
    )
    .await;
    assert!(
        matches!(recorded, Ok(CapturedStep::Recorded)),
        "{recorded:?}"
    );
    assert_eq!(stored_lifecycle(pool, sandbox_id).await?, "suspending");

    let restore = pplx_space_sandbox_store::lifecycle_lease::supersede::supersede_captured_suspend(
        pool,
        sandbox_id,
        "test-waker",
        None,
        Duration::from_secs(60),
        None,
    )
    .await?
    .ok_or("the wake supersedes the suspend")?;

    let stale = lifecycle_operation::as_owner(
        sandbox_id,
        suspend.get(),
        store.hand_off_superseded_suspend(sandbox_id, generation, &pod_uid),
    )
    .await?;
    assert!(!stale, "the superseded suspend's epoch hands off nothing");
    assert!(
        !lifecycle_operation::as_owner(
            sandbox_id,
            suspend.get(),
            store.fenced_by_superseding_restore(sandbox_id),
        )
        .await?
    );
    assert!(
        lifecycle_operation::as_owner(
            sandbox_id,
            restore.get(),
            store.fenced_by_superseding_restore(sandbox_id),
        )
        .await?
    );
    let other = PodUid::parse(Uuid::now_v7().to_string())?;
    assert!(
        !lifecycle_operation::as_owner(
            sandbox_id,
            restore.get(),
            store.hand_off_superseded_suspend(sandbox_id, generation, &other),
        )
        .await?,
        "another pod's execution isn't handed off"
    );
    assert_eq!(stored_lifecycle(pool, sandbox_id).await?, "suspending");

    assert!(
        lifecycle_operation::as_owner(
            sandbox_id,
            restore.get(),
            store.hand_off_superseded_suspend(sandbox_id, generation, &pod_uid),
        )
        .await?
    );
    assert_eq!(stored_lifecycle(pool, sandbox_id).await?, "restoring");
    assert_eq!(stored_active_execution_count(pool, sandbox_id).await?, 0);
    let (placement, active_node): (String, Option<Uuid>) = sqlx::query_as(sql!(
        "SELECT placement, active_node_id FROM sandboxes WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?;
    assert_eq!((placement.as_str(), active_node), ("unplaced", None));
    assert_eq!(
        pin(pool, sandbox_id).await?,
        (Some(capture.id.as_uuid()), Some(restore.get())),
        "the capture stays pinned, captured at the restore's epoch"
    );
    Ok(())
}
