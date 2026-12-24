use std::collections::BTreeMap;

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, TestDb, try_pg_test_db_with_max_connections,
};
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_k8s_ids::PodUid;
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_postgres_pool::{Db, Executor};
use pplx_space_sandbox_aggregate_model::{
    Command, DocumentVersion, OperationKind, Refusal, SandboxDocument, StoredLifecycle, Versioned,
};
use pplx_space_sandbox_aggregate_store::feed::{drain_lifecycle_changes, heartbeat_feed_consumer};
use pplx_space_sandbox_aggregate_store::{document_by_id, insert_document};
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId, SandboxLifecycle as L};
use pplx_space_snapshot_model::{ArtifactKind, LocalArtifactId};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use time::OffsetDateTime;
use uuid::Uuid;

use super::{EnforceError, WRITER_SETTING, commit, plan, project_lifecycle};
use crate::ingest::{
    SuspendedCaptureFinalizationCandidate, converge_published_restoring_to_started,
    finalize_suspended_with_captures, release_completed_activations,
};
use crate::{
    SandboxCreate, SandboxMetadata, ingest_enforce, insert_unplaced, restore_lease, suspend,
};

pub(super) async fn test_db() -> TestResult<Option<TestDb>> {
    try_pg_test_db_with_max_connections(4).await
}

pub(super) async fn create(pool: &PgPool, lifecycle: &str) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    insert_unplaced(
        pool,
        &SandboxCreate {
            id,
            name: None,
            user_id: UserId::from_uuid(SEED_USER_ID),
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            managed_by: "k8s",
            template: "tmpl-aggregate-enforce",
            content_hash: "sha256:synthetic",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: DiskIoLimits::default(),
            env: &BTreeMap::new(),
            metadata: &SandboxMetadata::new(),
            auto_lifecycle: &AutoLifecyclePolicy::default(),
            network_policy_override_json: None,
            egress_profiles: &[],
            activating_client_id: None,
        },
        false,
        None,
        0,
    )
    .await?;
    set_lifecycle(pool, id, lifecycle).await?;
    Ok(id)
}

/// A legacy writer's lifecycle change: no enforce mark on the transaction.
pub(super) async fn set_lifecycle(pool: &PgPool, id: SandboxId, lifecycle: &str) -> TestResult {
    sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
        .bind(id.as_uuid())
        .bind(lifecycle)
        .execute(pool)
        .await?;
    Ok(())
}

pub(super) async fn row_lifecycle(pool: &PgPool, id: SandboxId) -> TestResult<String> {
    Ok(
        sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
            .bind(id.as_uuid())
            .fetch_one(pool)
            .await?,
    )
}

async fn running_execution(pool: &PgPool, id: SandboxId, pod_uid: &PodUid) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
            (sandbox_id, generation, pod_name, pod_namespace, pod_uid, pod_ip, state, active)
         VALUES ($1, 1, $2, 'space-sandboxes', $3, '10.0.0.7', 'running', TRUE)"
    ))
    .bind(id.as_uuid())
    .bind(format!("sbx-{id}"))
    .bind(pod_uid.as_str())
    .execute(pool)
    .await?;
    Ok(())
}

pub(super) async fn document(pool: &PgPool, id: SandboxId) -> TestResult<Versioned> {
    let mut conn = pool.acquire().await?;
    let read = document_by_id(&mut *conn, id).await?.expect("a document");
    Ok(read)
}

fn generation() -> ExecutionGeneration {
    ExecutionGeneration::new(1).expect("a generation")
}

fn pod() -> PodUid {
    PodUid::parse(Uuid::now_v7().to_string()).expect("a pod uid")
}

pub(super) fn live(lifecycle: L) -> StoredLifecycle {
    StoredLifecycle::Live(lifecycle)
}

#[tokio::test(flavor = "current_thread")]
async fn an_enforced_suspend_claims_and_finalizes_through_the_document() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let id = create(pool, "started").await?;
    let pod_uid = pod();
    running_execution(pool, id, &pod_uid).await?;

    assert!(suspend::claim_enforced(&handle, id, generation(), &pod_uid).await?);
    assert_eq!(row_lifecycle(pool, id).await?, "suspending");
    let claimed = document(pool, id).await?;
    assert_eq!(claimed.document.lifecycle, live(L::Suspending));
    let op = claimed.document.operation.clone().expect("an open suspend");
    assert_eq!(op.kind, OperationKind::Suspend);
    // The document is busy now: a second claim writes nothing.
    assert!(!suspend::claim_enforced(&handle, id, generation(), &pod_uid).await?);
    assert_eq!(document(pool, id).await?.version, claimed.version);

    let artifact = LocalArtifactId::new();
    let mut tx = handle.begin().await?;
    let settle = suspend::settle_plan(&mut tx, id).await?;
    assert!(settle.decided());
    suspend::finalize_enforced(&mut tx, settle, artifact, ArtifactKind::Full).await?;
    tx.commit().await?;
    assert_eq!(row_lifecycle(pool, id).await?, "suspended");
    let settled = document(pool, id).await?;
    assert_eq!(settled.document.lifecycle, live(L::Suspended));
    assert_eq!(settled.document.operation, None);
    assert_eq!(settled.document.node, None);

    // A retried settle finds it done.
    let mut tx = handle.begin().await?;
    let retry = suspend::settle_plan(&mut tx, id).await?;
    assert!(!retry.decided());
    assert!(
        suspend::lock_committed_artifact(&mut tx, id, artifact, ArtifactKind::Full)
            .await?
            .is_some()
    );
    tx.rollback().await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_restore_claim_is_owned_released_taken_over_and_completed() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let id = create(pool, "suspended").await?;
    let (first, second) = (Uuid::now_v7(), Uuid::now_v7());

    let claim =
        |owner| restore_lease::claim_user_restore_enforced(&handle, id, 60, owner, 30, None);
    let claimed = claim(first).await?.expect("the first claim");
    assert_eq!(claimed.lifecycle, "suspended");
    assert_eq!(claimed.restore_lease_token, Some(first));
    assert_eq!(row_lifecycle(pool, id).await?, "restoring");
    let doc = document(pool, id).await?;
    let op = doc.document.operation.clone().expect("an open restore");
    assert_eq!((op.kind, op.owner), (OperationKind::Restore, Some(first)));

    // A live lease refuses another owner.
    assert!(claim(second).await?.is_none());

    // Released, the next claim takes it over from `restoring`.
    restore_lease::release_user_restore_lease_enforced(&handle, id, first).await?;
    let taken = claim(second).await?.expect("the takeover");
    assert_eq!(taken.lifecycle, "restoring");
    let doc = document(pool, id).await?;
    assert_eq!(doc.document.operation.expect("open").owner, Some(second));

    // The fenced owner can't complete; the new one does once a routable
    // execution is behind the row.
    running_execution(pool, id, &pod()).await?;
    assert!(!restore_lease::complete_owned_user_restore_enforced(&handle, id, first, None).await?);
    assert!(restore_lease::complete_owned_user_restore_enforced(&handle, id, second, None).await?);
    assert_eq!(row_lifecycle(pool, id).await?, "started");
    let doc = document(pool, id).await?;
    assert_eq!(doc.document.lifecycle, live(L::Started));
    assert_eq!(doc.document.operation, None);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_restore_completion_that_loses_to_a_document_write_decides_again() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let id = create(pool, "suspended").await?;
    let owner = Uuid::now_v7();
    restore_lease::claim_user_restore_enforced(&handle, id, 60, owner, 30, None)
        .await?
        .expect("claimed");
    running_execution(pool, id, &pod()).await?;
    let claimed = document(pool, id).await?;

    // A document write between the completion's plan and its commit, as a
    // shadow follower's would land: once, from the completion's own row
    // write (a sequence, so the rollback doesn't re-arm it).
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE SEQUENCE c2_race_once;
         CREATE FUNCTION c2_race() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
           IF nextval('c2_race_once') = 1 THEN
             UPDATE sandbox_documents SET version = version + 1
              WHERE sandbox_id = NEW.id;
           END IF;
           RETURN NEW;
         END $$;
         CREATE TRIGGER c2_race AFTER UPDATE OF lifecycle ON sandboxes
           FOR EACH ROW WHEN (NEW.id = '{}' AND NEW.lifecycle = 'started')
           EXECUTE FUNCTION c2_race();",
        id.as_uuid()
    )))
    .execute(pool)
    .await?;

    assert!(restore_lease::complete_owned_user_restore_enforced(&handle, id, owner, None).await?);
    assert_eq!(row_lifecycle(pool, id).await?, "started");
    let done = document(pool, id).await?;
    assert_eq!(done.document.lifecycle, live(L::Started));
    assert_eq!(done.document.operation, None);
    assert_eq!(
        done.version,
        claimed.version.next(),
        "the lost attempt rolled back"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_legacy_write_fences_the_document() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let id = create(pool, "suspended").await?;
    let owner = Uuid::now_v7();
    restore_lease::claim_user_restore_enforced(&handle, id, 60, owner, 30, None)
        .await?
        .expect("claimed");
    let before = document(pool, id).await?;

    // A legacy takeover replaces the lease token and leaves the lifecycle.
    let legacy = Uuid::now_v7();
    sqlx::query(sql!(
        "UPDATE sandboxes SET restore_lease_token = $2 WHERE id = $1"
    ))
    .bind(id.as_uuid())
    .bind(legacy)
    .execute(pool)
    .await?;
    let fenced = document(pool, id).await?;
    assert_eq!(fenced.version, before.version.next());
    assert_eq!(fenced.document.operation.expect("still open").owner, None);

    // The replaced owner can't complete. The legacy claim's holder, whom
    // the document doesn't know, completes under the row's token guard.
    running_execution(pool, id, &pod()).await?;
    assert!(!restore_lease::complete_owned_user_restore_enforced(&handle, id, owner, None).await?);
    assert_eq!(row_lifecycle(pool, id).await?, "restoring");
    assert!(restore_lease::complete_owned_user_restore_enforced(&handle, id, legacy, None).await?);
    assert_eq!(row_lifecycle(pool, id).await?, "started");
    let done = document(pool, id).await?;
    assert_eq!(done.document.lifecycle, live(L::Started));
    assert_eq!(done.document.operation, None);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_step_planned_before_another_commits_loses() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let id = create(pool, "started").await?;
    let pod_uid = pod();
    running_execution(pool, id, &pod_uid).await?;
    // With a document, a plan reads without a row lock (a plan without one
    // holds the row: `a_plan_without_a_document_holds_the_row_until_it_commits`).
    let first = SandboxDocument::observed(live(L::Started), None, OffsetDateTime::now_utc());
    assert!(insert_document(pool, id, &first).await?);

    let mut slow = handle.begin().await?;
    let begin = Command::Begin {
        kind: OperationKind::Suspend,
        actor: pplx_space_sandbox_aggregate_model::Actor::Reconciler,
        deadline: None,
    };
    let planned = plan(&mut slow, id, &begin).await?;
    assert!(suspend::claim_enforced(&handle, id, generation(), &pod_uid).await?);
    assert!(project_lifecycle(&mut slow, &planned).await?);
    let lost = commit(&mut slow, planned).await.unwrap_err();
    assert!(
        matches!(lost, EnforceError::Raced(lost) if lost == id),
        "{lost:?}"
    );
    slow.rollback().await?;

    // And the busy document refuses a fresh plan outright.
    let mut tx = handle.begin().await?;
    let refused = plan(&mut tx, id, &begin).await.unwrap_err();
    assert!(
        matches!(refused, EnforceError::Refused(Refusal::Busy { .. })),
        "{refused:?}"
    );
    tx.rollback().await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn the_feed_records_changes_only_while_its_consumer_heartbeats() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let id = create(pool, "started").await?;
    assert!(drain_lifecycle_changes(pool, 100).await?.is_empty());

    heartbeat_feed_consumer(pool).await?;
    let pod_uid = pod();
    running_execution(pool, id, &pod_uid).await?;
    // A legacy round trip inside one follower tick, then an enforced claim.
    set_lifecycle(pool, id, "paused").await?;
    set_lifecycle(pool, id, "started").await?;
    assert!(suspend::claim_enforced(&handle, id, generation(), &pod_uid).await?);
    let changes = drain_lifecycle_changes(pool, 100).await?;
    let edges: Vec<_> = changes
        .iter()
        .map(|c| (c.from.as_str(), c.to.as_str(), c.enforced))
        .collect();
    assert_eq!(
        edges,
        [
            ("started", "paused", false),
            ("paused", "started", false),
            ("started", "suspending", true),
        ]
    );
    assert!(changes.iter().all(|c| c.sandbox_id == id));
    assert!(drain_lifecycle_changes(pool, 100).await?.is_empty());

    // A consumer gone quiet stops the feed.
    sqlx::query(sql!(
        "UPDATE sandbox_lifecycle_feed_consumer
            SET heartbeat_at = now() - INTERVAL '10 minutes'"
    ))
    .execute(pool)
    .await?;
    set_lifecycle(pool, id, "failed").await?;
    assert!(drain_lifecycle_changes(pool, 100).await?.is_empty());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_release_expires_a_lease_renewed_past_the_document_deadline() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let id = create(pool, "suspended").await?;
    let owner = Uuid::now_v7();
    restore_lease::claim_user_restore_enforced(&handle, id, 1, owner, 30, None)
        .await?
        .expect("claimed");
    // A legacy renewal extends the row's lease alone; the trigger doesn't
    // see it, and the document's deadline passes.
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET restore_lease_expires_at = now() + INTERVAL '10 minutes'
          WHERE id = $1"
    ))
    .bind(id.as_uuid())
    .execute(pool)
    .await?;
    tokio::time::sleep(std::time::Duration::from_millis(1_100)).await;

    restore_lease::release_user_restore_lease_enforced(&handle, id, owner).await?;
    let live_lease: bool = sqlx::query_scalar(sql!(
        "SELECT restore_lease_expires_at > now() FROM sandboxes WHERE id = $1"
    ))
    .bind(id.as_uuid())
    .fetch_one(pool)
    .await?;
    assert!(!live_lease, "the row's lease outlived its release");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_plan_without_a_document_holds_the_row_until_it_commits() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let id = create(pool, "started").await?;
    let begin = Command::Begin {
        kind: OperationKind::Suspend,
        actor: pplx_space_sandbox_aggregate_model::Actor::Reconciler,
        deadline: None,
    };
    let mut tx = handle.begin().await?;
    let planned = plan(&mut tx, id, &begin).await?;
    assert!(planned.decided());

    // No document means nothing for the trigger to fence, so a legacy
    // writer waits for the first document instead.
    let mut legacy = pool.begin().await?;
    sqlx::query(sql!("SET LOCAL lock_timeout = '200ms'"))
        .execute(&mut *legacy)
        .await?;
    let blocked = sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'paused' WHERE id = $1"
    ))
    .bind(id.as_uuid())
    .execute(&mut *legacy)
    .await
    .unwrap_err();
    assert!(blocked.to_string().contains("lock timeout"), "{blocked}");
    legacy.rollback().await?;

    assert!(project_lifecycle(&mut tx, &planned).await?);
    commit(&mut tx, planned).await?;
    tx.commit().await?;
    assert_eq!(
        document(pool, id).await?.document.lifecycle,
        live(L::Suspending)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_first_document_waits_for_a_legacy_writer_it_cannot_fence() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let id = create(pool, "started").await?;
    // A legacy writer changes the row before the sandbox has a document, so
    // the trigger has nothing to bump.
    let mut legacy = pool.begin().await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'paused' WHERE id = $1"
    ))
    .bind(id.as_uuid())
    .execute(&mut *legacy)
    .await?;

    // The shadow follower's first document, built from the committed row.
    let first = SandboxDocument::observed(live(L::Started), None, OffsetDateTime::now_utc());
    let mut follower = pool.begin().await?;
    sqlx::query(sql!("SET LOCAL lock_timeout = '200ms'"))
        .execute(&mut *follower)
        .await?;
    let blocked = insert_document(&mut *follower, id, &first)
        .await
        .unwrap_err();
    assert!(blocked.to_string().contains("lock timeout"), "{blocked}");
    follower.rollback().await?;

    legacy.commit().await?;
    assert!(insert_document(pool, id, &first).await?);
    // A plan now reads the stale document and the legacy writer's row, and
    // catches up before it decides.
    let mut tx = handle.begin().await?;
    let begin = Command::Begin {
        kind: OperationKind::Resume,
        actor: pplx_space_sandbox_aggregate_model::Actor::User,
        deadline: None,
    };
    let planned = plan(&mut tx, id, &begin).await?;
    assert_eq!(planned.from, live(L::Paused));
    assert_eq!(planned.to, live(L::Resuming));
    tx.rollback().await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_catch_up_alone_is_not_a_decided_settle() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let id = create(pool, "started").await?;
    let pod_uid = pod();
    running_execution(pool, id, &pod_uid).await?;
    assert!(suspend::claim_enforced(&handle, id, generation(), &pod_uid).await?);
    // A legacy finalizer settles the suspend without the document.
    set_lifecycle(pool, id, "suspended").await?;

    let mut tx = handle.begin().await?;
    let retry = suspend::settle_plan(&mut tx, id).await?;
    assert!(retry.writes(), "the document catches up");
    assert!(!retry.decided(), "and the settle has nothing left to do");
    tx.rollback().await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_enforced_restore_refuses_a_disk_pin_in_any_case() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let id = create(pool, "suspended").await?;
    // The lifecycle parses through whitespace and case, so the projection
    // has to match the disk pin the same way the legacy claim does.
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle = ' SUSPENDED',
                current_local_artifact_id = gen_random_uuid(),
                current_local_artifact_kind = 'disk',
                current_local_artifact_origin = 'suspend'
          WHERE id = $1"
    ))
    .bind(id.as_uuid())
    .execute(pool)
    .await?;
    let claimed =
        restore_lease::claim_user_restore_enforced(&handle, id, 60, Uuid::now_v7(), 30, None)
            .await?;
    assert!(claimed.is_none(), "a disk-pinned sandbox restored");
    assert_eq!(row_lifecycle(pool, id).await?, " SUSPENDED");

    // A tab, which Rust's `trim` strips and SQL's `TRIM` doesn't: the
    // guard keys on the plan's reading, so it can't skip the pin.
    let tabbed = create(pool, "\tsuspended").await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET current_local_artifact_id = gen_random_uuid(),
                current_local_artifact_kind = 'disk',
                current_local_artifact_origin = 'suspend'
          WHERE id = $1"
    ))
    .bind(tabbed.as_uuid())
    .execute(pool)
    .await?;
    let claimed =
        restore_lease::claim_user_restore_enforced(&handle, tabbed, 60, Uuid::now_v7(), 30, None)
            .await?;
    assert!(
        claimed.is_none(),
        "a tab-padded disk-pinned sandbox restored"
    );
    assert_eq!(row_lifecycle(pool, tabbed).await?, "\tsuspended");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_legacy_write_keeps_a_newer_schema_s_fields() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = create(pool, "started").await?;
    let newer = serde_json::json!({
        "schema": 2,
        "lifecycle": "started",
        "operation": { "owner": Uuid::now_v7(), "kind": "suspend" },
    });
    sqlx::query(sql!(
        "INSERT INTO sandbox_documents (sandbox_id, version, doc) VALUES ($1, 4, $2)"
    ))
    .bind(id.as_uuid())
    .bind(sqlx::types::Json(&newer))
    .execute(pool)
    .await?;
    set_lifecycle(pool, id, "suspending").await?;

    let (version, doc): (i64, sqlx::types::Json<serde_json::Value>) = sqlx::query_as(sql!(
        "SELECT version, doc FROM sandbox_documents WHERE sandbox_id = $1"
    ))
    .bind(id.as_uuid())
    .fetch_one(pool)
    .await?;
    assert_eq!(version, 5, "the fence still bumps the version");
    assert_eq!(doc.0, newer, "and leaves a newer release's document alone");
    Ok(())
}

/// The document and its version, read raw.
async fn raw_document(pool: &PgPool, id: SandboxId) -> TestResult<(i64, serde_json::Value)> {
    let (version, doc): (i64, sqlx::types::Json<serde_json::Value>) = sqlx::query_as(sql!(
        "SELECT version, doc FROM sandbox_documents WHERE sandbox_id = $1"
    ))
    .bind(id.as_uuid())
    .fetch_one(pool)
    .await?;
    Ok((version, doc.0))
}

/// Insert `doc` raw at version 4 for `id`.
async fn insert_raw_document(pool: &PgPool, id: SandboxId, doc: &serde_json::Value) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO sandbox_documents (sandbox_id, version, doc) VALUES ($1, 4, $2)"
    ))
    .bind(id.as_uuid())
    .bind(sqlx::types::Json(doc))
    .execute(pool)
    .await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_legacy_write_keeps_a_document_the_reader_does_not_hold_as_schema_1() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    // `1.0` equals `1` under JSONB equality, but the reader holds it as an
    // unknown schema: its owner stays.
    let id = create(pool, "started").await?;
    let decimal = serde_json::json!({
        "schema": 1.0,
        "lifecycle": "started",
        "operation": { "owner": Uuid::now_v7(), "kind": "suspend" },
    });
    insert_raw_document(pool, id, &decimal).await?;
    set_lifecycle(pool, id, "suspending").await?;
    let (version, doc) = raw_document(pool, id).await?;
    assert_eq!(version, 5, "the fence still bumps the version");
    assert_eq!(doc, decimal, "and leaves the document's owner alone");

    // A malformed schema-1 document with an array operation: stripping the
    // owner would fail the legacy write, so the fence only bumps it.
    let id = create(pool, "started").await?;
    let malformed = serde_json::json!({
        "schema": 1,
        "lifecycle": "started",
        "operation": [{ "owner": Uuid::now_v7() }],
    });
    insert_raw_document(pool, id, &malformed).await?;
    set_lifecycle(pool, id, "suspending").await?;
    assert_eq!(row_lifecycle(pool, id).await?, "suspending");
    let (version, doc) = raw_document(pool, id).await?;
    assert_eq!(version, 5);
    assert_eq!(doc, malformed);
    Ok(())
}

/// A restore claimed through the document on `node`, with the routable
/// execution the converge needs behind it, as the node reports it started.
async fn claimed_restore_on_node(
    pool: &PgPool,
    handle: &Db,
    owner: Uuid,
) -> TestResult<(SandboxId, NodeId, Versioned)> {
    let node = NodeId::new();
    insert_ready_worker_node(pool, node).await?;
    let id = create(pool, "suspended").await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET active_node_id = $2, target_node_id = $2, placement = 'on_node'
          WHERE id = $1"
    ))
    .bind(id.as_uuid())
    .bind(node.as_uuid())
    .execute(pool)
    .await?;
    restore_lease::claim_user_restore_enforced(handle, id, 60, owner, 30, None)
        .await?
        .expect("claimed");
    running_execution(pool, id, &pod()).await?;
    let claimed = document(pool, id).await?;
    Ok((id, node, claimed))
}

/// The internal API's node-state ingest of a `started` report for a
/// `restoring` row, enforced or not.
async fn ingest_restored(
    handle: &Db,
    id: SandboxId,
    node: NodeId,
    enforce: bool,
) -> TestResult<bool> {
    let rows = serde_json::json!([{
        "sandbox_id": id.as_uuid(),
        "published_lifecycle": "started",
        "transition_receipt_kind": null,
    }]);
    let mut tx = handle.begin().await?;
    let converged = if enforce {
        let converged =
            ingest_enforce::converge_published_restoring_to_started_enforced(&mut tx, node, rows)
                .await?;
        let mark: String = sqlx::query_scalar(sql!("SELECT current_setting($1, TRUE)"))
            .bind(WRITER_SETTING)
            .fetch_one(Executor::into_sqlx(&mut tx))
            .await?;
        assert_eq!(mark, "", "the ingest left its transaction marked enforced");
        converged
    } else {
        converge_published_restoring_to_started(&mut tx, node, rows).await?
    };
    tx.commit().await?;
    Ok(converged.contains(&id))
}

#[tokio::test(flavor = "current_thread")]
async fn an_ingest_restore_converge_before_the_controller_s_settles_the_document() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let owner = Uuid::now_v7();
    let (id, node, claimed) = claimed_restore_on_node(pool, &handle, owner).await?;

    // The node reports the sandbox started before the controller completes
    // its own claim.
    assert!(ingest_restored(&handle, id, node, true).await?);
    assert_eq!(row_lifecycle(pool, id).await?, "started");
    let settled = document(pool, id).await?;
    assert_eq!(settled.document.lifecycle, live(L::Started));
    assert_eq!(settled.document.operation, None);
    assert_eq!(
        settled.version,
        claimed.version.next(),
        "one settle, no fence"
    );

    // The controller's completion then finds nothing to do.
    assert!(!restore_lease::complete_owned_user_restore_enforced(&handle, id, owner, None).await?);
    assert_eq!(document(pool, id).await?.version, settled.version);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_legacy_ingest_restore_converge_leaves_the_document_restoring() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let (id, node, claimed) = claimed_restore_on_node(pool, &handle, Uuid::now_v7()).await?;

    assert!(ingest_restored(&handle, id, node, false).await?);
    assert_eq!(row_lifecycle(pool, id).await?, "started");
    let fenced = document(pool, id).await?;
    assert_eq!(fenced.version, claimed.version.next(), "the trigger fences");
    assert_eq!(fenced.document.lifecycle, live(L::Restoring));
    assert_eq!(
        fenced.document.operation.expect("still open").owner,
        None,
        "the fence drops the owner"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_ingest_restore_converge_of_a_legacy_claim_settles_its_restore() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let (id, node, claimed) = claimed_restore_on_node(pool, &handle, Uuid::now_v7()).await?;
    // A legacy takeover: the document's restore loses its owner.
    sqlx::query(sql!(
        "UPDATE sandboxes SET restore_lease_token = $2 WHERE id = $1"
    ))
    .bind(id.as_uuid())
    .bind(Uuid::now_v7())
    .execute(pool)
    .await?;
    let fenced = document(pool, id).await?;
    assert_eq!(fenced.version, claimed.version.next());

    assert!(ingest_restored(&handle, id, node, true).await?);
    let settled = document(pool, id).await?;
    assert_eq!(settled.document.lifecycle, live(L::Started));
    assert_eq!(settled.document.operation, None);
    assert_eq!(settled.version, fenced.version.next());
    Ok(())
}

/// The internal API's ingest of the activation-completed receipt the node
/// publishes for the restore's activation attempt, enforced or not.
async fn ingest_receipt(
    pool: &PgPool,
    handle: &Db,
    id: SandboxId,
    node: NodeId,
    enforce: bool,
) -> TestResult<bool> {
    let attempt = Uuid::now_v7();
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_id = $2,
                activation_attempt_expires_at = NOW() + INTERVAL '5 minutes',
                activation_attempt_target_state = 'started',
                route_activation_id = gen_random_uuid()
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(id.as_uuid())
    .bind(attempt)
    .execute(pool)
    .await?;
    let rows = serde_json::json!([{
        "sandbox_id": id.as_uuid(),
        "published_lifecycle": "started",
        "transition_receipt_kind": "activation_completed",
        "transition_receipt_target_state": "started",
        "transition_receipt_execution_generation": 1,
        "transition_receipt_activation_attempt_id": attempt,
    }]);
    let mut tx = handle.begin().await?;
    let projected = if enforce {
        let projected =
            ingest_enforce::release_completed_activations_enforced(&mut tx, node, rows).await?;
        let mark: String = sqlx::query_scalar(sql!("SELECT current_setting($1, TRUE)"))
            .bind(WRITER_SETTING)
            .fetch_one(Executor::into_sqlx(&mut tx))
            .await?;
        assert_eq!(mark, "", "the ingest left its transaction marked enforced");
        projected
    } else {
        release_completed_activations(&mut tx, node, rows).await?
    };
    tx.commit().await?;
    Ok(projected.contains(&id))
}

#[tokio::test(flavor = "current_thread")]
async fn a_receipt_release_before_the_controller_s_settles_the_document() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let owner = Uuid::now_v7();
    let (id, node, claimed) = claimed_restore_on_node(pool, &handle, owner).await?;

    assert!(ingest_receipt(pool, &handle, id, node, true).await?);
    assert_eq!(row_lifecycle(pool, id).await?, "started");
    let settled = document(pool, id).await?;
    assert_eq!(settled.document.lifecycle, live(L::Started));
    assert_eq!(settled.document.operation, None);
    assert_eq!(
        settled.version,
        claimed.version.next(),
        "one settle, no fence"
    );

    assert!(!restore_lease::complete_owned_user_restore_enforced(&handle, id, owner, None).await?);
    assert_eq!(document(pool, id).await?.version, settled.version);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_legacy_receipt_release_leaves_the_document_restoring() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let (id, node, claimed) = claimed_restore_on_node(pool, &handle, Uuid::now_v7()).await?;

    assert!(ingest_receipt(pool, &handle, id, node, false).await?);
    assert_eq!(row_lifecycle(pool, id).await?, "started");
    let fenced = document(pool, id).await?;
    assert_eq!(fenced.version, claimed.version.next(), "the trigger fences");
    assert_eq!(fenced.document.lifecycle, live(L::Restoring));
    Ok(())
}

/// The internal API's node-state ingest of a suspended report: lock the
/// candidate row as its selection does, then finalize it, enforced or not.
async fn ingest_suspended(handle: &Db, id: SandboxId, enforce: bool) -> TestResult<bool> {
    let mut tx = handle.begin().await?;
    sqlx::query(sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(id.as_uuid())
        .execute(Executor::into_sqlx(&mut tx))
        .await?;
    let candidates = [SuspendedCaptureFinalizationCandidate {
        sandbox_id: id,
        clear_marker: false,
        published_artifact: None,
        published_execution_identity: None,
        captured_artifact: None,
    }];
    let finalized = if enforce {
        let finalized = suspend::finalize_observed_enforced(&mut tx, &candidates).await?;
        let mark: String = sqlx::query_scalar(sql!("SELECT current_setting($1, TRUE)"))
            .bind(WRITER_SETTING)
            .fetch_one(Executor::into_sqlx(&mut tx))
            .await?;
        assert_eq!(mark, "", "the ingest left its transaction marked enforced");
        finalized
    } else {
        finalize_suspended_with_captures(&mut tx, &candidates).await?
    };
    tx.commit().await?;
    Ok(finalized.iter().any(|(finalized, _)| *finalized == id))
}

#[tokio::test(flavor = "current_thread")]
async fn an_ingest_finalize_before_the_controller_s_settles_the_document() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let id = create(pool, "started").await?;
    let pod_uid = pod();
    running_execution(pool, id, &pod_uid).await?;
    assert!(suspend::claim_enforced(&handle, id, generation(), &pod_uid).await?);
    let claimed = document(pool, id).await?;

    // The node reports the sandbox suspended before the controller
    // finalizes its own claim.
    assert!(ingest_suspended(&handle, id, true).await?);
    assert_eq!(row_lifecycle(pool, id).await?, "suspended");
    let settled = document(pool, id).await?;
    assert_eq!(settled.document.lifecycle, live(L::Suspended));
    assert_eq!(settled.document.operation, None);
    assert_eq!(
        settled.version,
        claimed.version.next(),
        "one settle, no fence"
    );

    // The controller's finalize then finds it done.
    let mut tx = handle.begin().await?;
    let late = suspend::settle_plan(&mut tx, id).await?;
    assert!(!late.writes(), "the controller's settle had work left");
    tx.rollback().await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_legacy_ingest_finalize_leaves_the_document_to_the_follower() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let id = create(pool, "started").await?;
    let pod_uid = pod();
    running_execution(pool, id, &pod_uid).await?;
    assert!(suspend::claim_enforced(&handle, id, generation(), &pod_uid).await?);
    let claimed = document(pool, id).await?;

    assert!(ingest_suspended(&handle, id, false).await?);
    assert_eq!(row_lifecycle(pool, id).await?, "suspended");
    let fenced = document(pool, id).await?;
    assert_eq!(fenced.version, claimed.version.next(), "the trigger fences");
    assert_eq!(fenced.document.lifecycle, live(L::Suspending));

    let mut tx = handle.begin().await?;
    let late = suspend::settle_plan(&mut tx, id).await?;
    assert!(late.writes(), "only a catch-up settles the document");
    assert!(!late.decided());
    tx.rollback().await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_ingest_finalize_without_an_open_suspend_mirrors_the_report() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    // A legacy quarantine, before the sandbox had a document.
    let id = create(pool, "quarantined").await?;

    assert!(ingest_suspended(&handle, id, true).await?);
    assert_eq!(row_lifecycle(pool, id).await?, "suspended");
    let mirrored = document(pool, id).await?;
    assert_eq!(mirrored.document.lifecycle, live(L::Suspended));
    assert_eq!(mirrored.document.operation, None);
    assert_eq!(mirrored.version, DocumentVersion::FIRST.next());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_ingest_finalize_of_a_newer_schema_falls_back_to_the_legacy_write() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let id = create(pool, "suspending").await?;
    let newer = serde_json::json!({ "schema": 2, "lifecycle": "suspending" });
    sqlx::query(sql!(
        "INSERT INTO sandbox_documents (sandbox_id, version, doc) VALUES ($1, 4, $2)"
    ))
    .bind(id.as_uuid())
    .bind(sqlx::types::Json(&newer))
    .execute(pool)
    .await?;

    assert!(ingest_suspended(&handle, id, true).await?);
    assert_eq!(row_lifecycle(pool, id).await?, "suspended");
    let version: i64 = sqlx::query_scalar(sql!(
        "SELECT version FROM sandbox_documents WHERE sandbox_id = $1"
    ))
    .bind(id.as_uuid())
    .fetch_one(pool)
    .await?;
    assert_eq!(version, 5, "the legacy write is fenced");
    Ok(())
}
