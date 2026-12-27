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
