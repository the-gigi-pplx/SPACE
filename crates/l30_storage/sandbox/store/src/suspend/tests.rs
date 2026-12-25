//! Each suspend step's CAS against the row it takes and the rows its guard
//! refuses, which it leaves unchanged.

use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_k8s_ids::PodUid;
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId};
use pplx_space_snapshot_model::{ArtifactKind, LocalArtifactId};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::{claim, commit_artifact, finalize};
use crate::lifecycle_epoch::{self, LifecycleEpoch};

async fn insert_sandbox(pool: &PgPool, lifecycle: &str) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes
            (id, user_id, org_id, managed_by, lifecycle, network_policy_generation)
         VALUES ($1, $2::UUID, $3::UUID, $4, $5, 1)"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Kubernetes)
    .bind(lifecycle)
    .execute(pool)
    .await?;
    Ok(id)
}

/// An execution at generation 1 tracking pod `uid-1`.
async fn insert_execution(
    pool: &PgPool,
    sandbox_id: SandboxId,
    state: &str,
    active: bool,
) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
            (sandbox_id, generation, pod_name, pod_namespace, pod_uid, state, active)
         VALUES ($1, 1, $2, 'sandboxes', 'uid-1', $3, $4)"
    ))
    .bind(sandbox_id)
    .bind(format!("sbx-suspend-{}", Uuid::now_v7()))
    .bind(state)
    .bind(active)
    .execute(pool)
    .await?;
    Ok(())
}

/// `(lifecycle, placement, artifact id)` of the row and `(state, active)`
/// of its generation-1 execution.
type Observed = (String, String, Option<Uuid>, String, bool);

async fn observe(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<Observed> {
    Ok(sqlx::query_as(sql!(
        "SELECT s.lifecycle, s.placement, s.current_local_artifact_id, e.state, e.active
           FROM sandboxes s
           JOIN sandbox_k8s_executions e ON e.sandbox_id = s.id AND e.generation = 1
          WHERE s.id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?)
}

fn generation() -> TestResult<ExecutionGeneration> {
    Ok(ExecutionGeneration::new(1)?)
}

fn pod(uid: &str) -> TestResult<PodUid> {
    Ok(PodUid::parse(uid)?)
}

#[tokio::test(flavor = "current_thread")]
async fn claim_takes_a_started_or_paused_row_with_its_running_execution() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for lifecycle in ["started", "paused"] {
        let id = insert_sandbox(pool, lifecycle).await?;
        insert_execution(pool, id, "running", true).await?;
        assert_eq!(claim(pool, id, generation()?, &pod("uid-2")?).await?, None);
        // The flip bumps the create's epoch, and the claim returns the new one.
        let epoch = claim(pool, id, generation()?, &pod("uid-1")?).await?;
        assert_eq!(epoch.map(LifecycleEpoch::get), Some(2));
        assert_eq!(lifecycle_epoch::read(pool, id).await?, epoch);
        assert_eq!(observe(pool, id).await?.0, "suspending");
        // A second claim finds it already `suspending`.
        assert_eq!(claim(pool, id, generation()?, &pod("uid-1")?).await?, None);
    }
    for (lifecycle, state) in [("stopped", "running"), ("started", "creating")] {
        let id = insert_sandbox(pool, lifecycle).await?;
        insert_execution(pool, id, state, true).await?;
        assert_eq!(claim(pool, id, generation()?, &pod("uid-1")?).await?, None);
        assert_eq!(observe(pool, id).await?.0, lifecycle);
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn commit_then_finalize_leaves_the_row_suspended_and_the_execution_retired() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "suspending").await?;
    insert_execution(pool, id, "running", true).await?;
    let artifact = LocalArtifactId::from_uuid(Uuid::now_v7());

    // Another pod's commit writes nothing.
    let mut tx = pool.begin().await?;
    let missed = commit_artifact(
        &mut *tx,
        id,
        LifecycleEpoch::CREATE,
        generation()?,
        &pod("uid-2")?,
        artifact,
        ArtifactKind::Full,
        "suspended",
        "running",
    )
    .await?;
    assert!(!missed.sandbox && !missed.execution);
    tx.rollback().await?;

    // A commit naming another epoch writes nothing either.
    let mut tx = pool.begin().await?;
    let stale = commit_artifact(
        &mut *tx,
        id,
        LifecycleEpoch::from_stored(2),
        generation()?,
        &pod("uid-1")?,
        artifact,
        ArtifactKind::Full,
        "suspended",
        "running",
    )
    .await?;
    assert!(!stale.sandbox && !stale.execution);
    tx.rollback().await?;

    // The commit, then its replay.
    for _ in 0..2 {
        let mut tx = pool.begin().await?;
        let committed = commit_artifact(
            &mut *tx,
            id,
            LifecycleEpoch::CREATE,
            generation()?,
            &pod("uid-1")?,
            artifact,
            ArtifactKind::Full,
            "suspended",
            "running",
        )
        .await?;
        assert!(committed.committed());
        tx.commit().await?;
        assert_eq!(
            observe(pool, id).await?,
            (
                "suspending".to_string(),
                "unplaced".to_string(),
                Some(artifact.as_uuid()),
                "suspended".to_string(),
                true
            )
        );
    }

    // Finalize refuses another artifact and another epoch, then takes the
    // committed one once, and the flip bumps the epoch.
    let other = LocalArtifactId::from_uuid(Uuid::now_v7());
    let mut tx = pool.begin().await?;
    assert!(
        !finalize(
            &mut *tx,
            id,
            LifecycleEpoch::from_stored(2),
            generation()?,
            &pod("uid-1")?,
            artifact,
            ArtifactKind::Full,
            "suspended"
        )
        .await?
    );
    assert!(
        !finalize(
            &mut *tx,
            id,
            LifecycleEpoch::CREATE,
            generation()?,
            &pod("uid-1")?,
            other,
            ArtifactKind::Full,
            "suspended"
        )
        .await?
    );
    assert!(
        finalize(
            &mut *tx,
            id,
            LifecycleEpoch::CREATE,
            generation()?,
            &pod("uid-1")?,
            artifact,
            ArtifactKind::Full,
            "suspended"
        )
        .await?
    );
    tx.commit().await?;
    assert_eq!(
        lifecycle_epoch::read(pool, id)
            .await?
            .map(LifecycleEpoch::get),
        Some(2)
    );
    let (lifecycle, _, marker, state, active) = observe(pool, id).await?;
    assert_eq!(
        (lifecycle.as_str(), marker, state.as_str(), active),
        ("suspended", Some(artifact.as_uuid()), "suspended", false)
    );
    let mut tx = pool.begin().await?;
    assert!(
        !finalize(
            &mut *tx,
            id,
            LifecycleEpoch::CREATE,
            generation()?,
            &pod("uid-1")?,
            artifact,
            ArtifactKind::Full,
            "suspended"
        )
        .await?
    );
    tx.rollback().await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn commit_refuses_a_row_that_left_suspending() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "started").await?;
    insert_execution(pool, id, "running", true).await?;
    let mut tx = pool.begin().await?;
    let missed = commit_artifact(
        &mut *tx,
        id,
        LifecycleEpoch::CREATE,
        generation()?,
        &pod("uid-1")?,
        LocalArtifactId::from_uuid(Uuid::now_v7()),
        ArtifactKind::Full,
        "suspended",
        "running",
    )
    .await?;
    assert!(!missed.sandbox && !missed.execution);
    tx.commit().await?;
    assert_eq!(
        observe(pool, id).await?,
        (
            "started".to_string(),
            "unplaced".to_string(),
            None,
            "running".to_string(),
            true
        )
    );
    Ok(())
}
