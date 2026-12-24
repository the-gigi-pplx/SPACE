use std::collections::BTreeMap;

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::{
    existing_sandbox_ids, shadow_source_high_water, shadow_source_page, shadow_source_row,
};
use crate::{SandboxCreate, SandboxMetadata, StoredSandboxLifecycle, insert_unplaced};

async fn create(pool: &PgPool) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    insert_unplaced(
        pool,
        &SandboxCreate {
            id,
            name: None,
            user_id: UserId::from_uuid(SEED_USER_ID),
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            managed_by: "k8s",
            template: "tmpl-aggregate-shadow-source",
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
    Ok(id)
}

#[tokio::test(flavor = "current_thread")]
async fn pages_every_row_in_id_order_with_its_stored_lifecycle() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    assert_eq!(shadow_source_high_water(pool).await?, None);
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(create(pool).await?);
    }
    ids.sort();
    assert_eq!(shadow_source_high_water(pool).await?, Some(ids[2]));
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'deleted' WHERE id = $1"
    ))
    .bind(ids[1].as_uuid())
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'hibernated' WHERE id = $1"
    ))
    .bind(ids[2].as_uuid())
    .execute(pool)
    .await?;

    let first = shadow_source_page(pool, None, 2).await?;
    assert_eq!(
        first.iter().map(|row| row.id).collect::<Vec<_>>(),
        ids[..2].to_vec()
    );
    assert_eq!(
        first[0].lifecycle,
        Ok(StoredSandboxLifecycle::Live(SandboxLifecycle::Creating))
    );
    assert_eq!(first[1].lifecycle, Ok(StoredSandboxLifecycle::Deleted));
    assert_eq!(first[0].active_node_id, None);

    let rest = shadow_source_page(pool, Some(first[1].id), 2).await?;
    assert_eq!(rest.len(), 1);
    assert_eq!(rest[0].id, ids[2]);
    rest[0].lifecycle.as_ref().unwrap_err();
    assert!(shadow_source_page(pool, Some(ids[2]), 2).await?.is_empty());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn rereads_one_row_and_reports_which_ids_remain() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let kept = create(pool).await?;
    let removed = create(pool).await?;
    let row = shadow_source_row(pool, kept).await?.expect("the row");
    assert_eq!(row.id, kept);
    assert_eq!(
        row.lifecycle,
        Ok(StoredSandboxLifecycle::Live(SandboxLifecycle::Creating))
    );
    sqlx::query(sql!("DELETE FROM sandboxes WHERE id = $1"))
        .bind(removed.as_uuid())
        .execute(pool)
        .await?;
    assert_eq!(shadow_source_row(pool, removed).await?, None);
    assert_eq!(
        existing_sandbox_ids(pool, &[removed, kept, SandboxId::new()]).await?,
        vec![kept]
    );
    Ok(())
}
