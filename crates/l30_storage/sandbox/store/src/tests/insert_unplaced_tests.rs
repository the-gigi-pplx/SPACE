//! Characterization of [`insert_unplaced`], the create path's write of a new
//! Postgres `sandboxes` row: every column it writes, including the lifecycle
//! it starts in and the restore-lease columns that move with it, for each
//! combination of restore token and volume encryption. No lifecycle guards
//! the insert; an existing row is refused by the primary key alone, whatever
//! its lifecycle.

use std::collections::BTreeMap;

use crate::StoredSandboxLifecycle;
use pplx_space_accounts::ClientId;
use pplx_space_auto_lifecycle::{
    AutoLifecyclePolicy, AutoLifecycleWakePolicy, AutoLifecycleWakeSource,
};
use pplx_space_execution_spec::DiskIoLimits;
use sqlx::types::JsonValue;

use super::*;
use crate::{SandboxCreate, insert_unplaced};

const LEASE_SECONDS: i32 = 120;

/// Every Postgres `sandboxes` column the insert writes, as stored.
#[derive(Debug, PartialEq, sqlx::FromRow)]
struct Row {
    id: SandboxId,
    name: Option<String>,
    user_id: Uuid,
    org_id: Uuid,
    managed_by: String,
    lifecycle: String,
    placement: String,
    template_id: Option<String>,
    content_hash: Option<String>,
    vcpu: Option<i32>,
    memory_mib: Option<i32>,
    disk_mib: Option<i32>,
    disk_io_max_operations_per_sec: i64,
    disk_io_max_bandwidth_mib_per_sec: i64,
    env: JsonValue,
    metadata: JsonValue,
    auto_lifecycle_json: JsonValue,
    network_policy_override_json: Option<JsonValue>,
    network_policy_generation: i64,
    volume_encryption: Option<bool>,
    /// The open restore operation's owner, from the lifecycle lease.
    restore_owner: Option<String>,
    /// Seconds from now until the open operation's deadline, on the database
    /// clock.
    lease_remaining_secs: Option<f64>,
    preserve_local_artifact_on_restore_failure: bool,
    egress_profiles: Vec<String>,
    activating_client_id: Option<String>,
}

async fn row(pool: &PgPool, id: SandboxId) -> TestResult<Row> {
    Ok(sqlx::query_as::<_, Row>(sql!(
        "SELECT s.id, s.name, s.user_id, s.org_id, s.managed_by, s.lifecycle, s.placement,
                s.template_id, s.content_hash, s.vcpu, s.memory_mib, s.disk_mib,
                s.disk_io_max_operations_per_sec, s.disk_io_max_bandwidth_mib_per_sec, s.env,
                s.metadata, s.auto_lifecycle_json, s.network_policy_override_json,
                s.network_policy_generation, s.volume_encryption,
                s.op_owner AS restore_owner,
                EXTRACT(EPOCH FROM (s.op_deadline - NOW()))::float8
                    AS lease_remaining_secs,
                s.preserve_local_artifact_on_restore_failure, s.egress_profiles,
                s.activating_client_id
           FROM sandboxes s
          WHERE s.id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

/// Create inputs that differ from the column defaults and, by `variant`,
/// from every other set of inputs here, so a value bound to the wrong column
/// or taken from another insert shows.
struct Inputs {
    name: String,
    managed_by: &'static str,
    template: String,
    content_hash: String,
    vcpu: i32,
    memory_mib: i32,
    disk_mib: i32,
    disk_io_limits: DiskIoLimits,
    env: BTreeMap<String, String>,
    metadata: SandboxMetadata,
    auto_lifecycle: AutoLifecyclePolicy,
    network_policy_override_json: JsonValue,
    egress_profiles: Vec<String>,
    activating_client_id: ClientId,
}

impl Inputs {
    fn new(variant: u8) -> TestResult<Self> {
        let n = i32::from(variant);
        Ok(Self {
            name: format!("store-insert-{variant}"),
            managed_by: if variant.is_multiple_of(2) {
                "k8s"
            } else {
                "space"
            },
            template: format!("tmpl-store-insert-{variant}"),
            content_hash: format!("sha256:synthetic-{variant}"),
            vcpu: 2 + n,
            memory_mib: 1024 + 256 * n,
            disk_mib: 8192 + n,
            disk_io_limits: DiskIoLimits::try_new(
                300 + u64::from(variant),
                40 + u64::from(variant),
            )?,
            env: BTreeMap::from([(format!("SYNTHETIC_{variant}"), format!("value-{variant}"))]),
            metadata: SandboxMetadata::from([
                (
                    "label".to_owned(),
                    SandboxMetadataValue::String(format!("synthetic-{variant}")),
                ),
                (
                    "ordinal".to_owned(),
                    SandboxMetadataValue::Number(i64::from(n)),
                ),
            ]),
            auto_lifecycle: AutoLifecyclePolicy {
                wake: AutoLifecycleWakePolicy {
                    on: vec![AutoLifecycleWakeSource::Command],
                },
                ..AutoLifecyclePolicy::default()
            },
            network_policy_override_json: serde_json::json!({ "synthetic_policy": variant }),
            egress_profiles: vec!["profile-a".to_owned(), format!("profile-{variant}")],
            activating_client_id: if variant.is_multiple_of(2) {
                ClientId::from_header(Some(&format!("client-{variant}")))
            } else {
                ClientId::native()
            },
        })
    }

    fn create<'a>(&'a self, id: SandboxId, egress_profiles: &'a [&'a str]) -> SandboxCreate<'a> {
        SandboxCreate {
            id,
            name: Some(&self.name),
            user_id: UserId::from_uuid(SEED_USER),
            org_id: OrgId::from_uuid(SEED_ORG),
            managed_by: self.managed_by,
            template: &self.template,
            content_hash: &self.content_hash,
            vcpu: Some(self.vcpu),
            memory_mib: Some(self.memory_mib),
            disk_mib: Some(self.disk_mib),
            disk_io_limits: self.disk_io_limits,
            env: &self.env,
            metadata: &self.metadata,
            auto_lifecycle: &self.auto_lifecycle,
            network_policy_override_json: Some(&self.network_policy_override_json),
            egress_profiles,
            activating_client_id: Some(&self.activating_client_id),
        }
    }

    fn egress_profiles(&self) -> Vec<&str> {
        self.egress_profiles.iter().map(String::as_str).collect()
    }
}

/// Every combination of restore token and volume encryption. Without a
/// token the row starts `creating` with no restore lease; with one it starts
/// `restoring`, holding that token's lease for the given seconds on the
/// database clock and asking a failed restore to preserve the local artifact.
/// Either way the row is unplaced at network-policy generation 1, with every
/// create input stored as given.
#[tokio::test(flavor = "current_thread")]
async fn insert_unplaced_stores_every_input_and_starts_by_restore_token() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };

    let combinations = [
        (None, false),
        (None, true),
        (Some(Uuid::now_v7()), false),
        (Some(Uuid::now_v7()), true),
    ];
    for ((token, volume_encryption), variant) in combinations.into_iter().zip(0_u8..) {
        let inputs = Inputs::new(variant)?;
        let egress_profiles = inputs.egress_profiles();
        let id = SandboxId::new();
        insert_unplaced(
            &db.pool,
            &inputs.create(id, &egress_profiles),
            volume_encryption,
            token,
            i64::from(LEASE_SECONDS),
        )
        .await?;

        let mut actual = row(&db.pool, id).await?;
        let remaining = actual.lease_remaining_secs.take();
        let env = std::mem::take(&mut actual.env);
        let metadata = std::mem::take(&mut actual.metadata);
        let auto_lifecycle = std::mem::take(&mut actual.auto_lifecycle_json);
        let case = format!("token {token:?}, volume encryption {volume_encryption}");
        let restores = token.is_some();
        assert_eq!(
            actual,
            Row {
                id,
                name: Some(inputs.name.clone()),
                user_id: SEED_USER,
                org_id: SEED_ORG,
                managed_by: inputs.managed_by.to_owned(),
                lifecycle: if restores { "restoring" } else { "creating" }.to_owned(),
                placement: "unplaced".to_owned(),
                template_id: Some(inputs.template.clone()),
                content_hash: Some(inputs.content_hash.clone()),
                vcpu: Some(inputs.vcpu),
                memory_mib: Some(inputs.memory_mib),
                disk_mib: Some(inputs.disk_mib),
                disk_io_max_operations_per_sec: i64::try_from(
                    inputs.disk_io_limits.max_operations_per_sec(),
                )?,
                disk_io_max_bandwidth_mib_per_sec: i64::try_from(
                    inputs.disk_io_limits.max_bandwidth_mib_per_sec(),
                )?,
                env: JsonValue::Null,
                metadata: JsonValue::Null,
                auto_lifecycle_json: JsonValue::Null,
                network_policy_override_json: Some(inputs.network_policy_override_json.clone()),
                network_policy_generation: 1,
                volume_encryption: Some(volume_encryption),
                restore_owner: token.map(|token| format!("create:{token}")),
                lease_remaining_secs: None,
                preserve_local_artifact_on_restore_failure: restores,
                egress_profiles: inputs.egress_profiles.clone(),
                activating_client_id: Some(inputs.activating_client_id.as_str().to_owned()),
            },
            "{case}"
        );
        assert_eq!(
            serde_json::from_value::<BTreeMap<String, String>>(env)?,
            inputs.env,
            "{case}"
        );
        assert_eq!(
            serde_json::from_value::<SandboxMetadata>(metadata)?,
            inputs.metadata,
            "{case}"
        );
        assert_eq!(
            serde_json::from_value::<AutoLifecyclePolicy>(auto_lifecycle)?,
            inputs.auto_lifecycle,
            "{case}"
        );
        match remaining {
            None => assert!(
                !restores,
                "{case}: a restore token must set the lease expiry"
            ),
            Some(secs) => {
                assert!(
                    restores,
                    "{case}: no restore token, but a lease expiry was set"
                );
                let lease = f64::from(LEASE_SECONDS);
                assert!(
                    secs > lease - 30.0 && secs <= lease,
                    "{case}: lease expires {secs}s from now, not about {LEASE_SECONDS}s"
                );
            }
        }
    }
    Ok(())
}

/// An insert over an existing id, in every stored lifecycle, fails on the
/// primary key and leaves that row as it was.
#[tokio::test(flavor = "current_thread")]
async fn insert_unplaced_refuses_an_existing_id_in_every_lifecycle() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let inputs = Inputs::new(0)?;
    let egress_profiles = inputs.egress_profiles();
    for lifecycle in StoredSandboxLifecycle::all_as_str() {
        let id = SandboxId::from_uuid(insert_sandbox(&db.pool, None, lifecycle).await?);
        let before = row(&db.pool, id).await?;

        let error = insert_unplaced(
            &db.pool,
            &inputs.create(id, &egress_profiles),
            false,
            Some(Uuid::now_v7()),
            i64::from(LEASE_SECONDS),
        )
        .await
        .expect_err("a duplicate id must be refused");
        let error = sqlx::Error::from(error);

        let sqlx::Error::Database(database) = &error else {
            return Err(format!("{lifecycle}: not a database error: {error:?}").into());
        };
        assert!(database.is_unique_violation(), "{lifecycle}: {error:?}");
        assert_eq!(database.constraint(), Some("sandboxes_pkey"), "{lifecycle}");
        assert_eq!(row(&db.pool, id).await?, before, "{lifecycle}");
    }
    Ok(())
}

/// A warm-pool adoption records its adopter as the sandbox's activating
/// client, the same as a cold create.
#[tokio::test(flavor = "current_thread")]
async fn insert_pooled_records_the_adopting_client_and_tenant() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let inputs = Inputs::new(4)?;
    let egress_profiles = inputs.egress_profiles();
    let id = SandboxId::new();

    let tenant = pplx_space_tenant::TenantId::try_from(Uuid::now_v7())?;
    let mut tx = db.pool.begin().await?;
    crate::create::insert_pooled_with_tenant(
        &mut *tx,
        &inputs.create(id, &egress_profiles),
        None,
        pplx_space_tenant::Tenant::Named(tenant),
    )
    .await?;
    tx.commit().await?;

    let (recorded, tenant_id): (Option<String>, Option<Uuid>) = sqlx::query_as(sql!(
        "SELECT activating_client_id, tenant_id FROM sandboxes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(recorded.as_deref(), Some("client-4"));
    assert_eq!(tenant_id, Some(tenant.as_uuid()));
    Ok(())
}

/// A row's first epoch is its incarnation's. A create executor still fenced
/// at an ID's first incarnation, after a rollback deleted that row and a
/// second create inserted the same ID again, plain or restoring, matches
/// nothing on the new row: it can't finalize or delete it, and the new
/// incarnation's own writes still land.
#[tokio::test(flavor = "current_thread")]
async fn a_stale_incarnation_is_refused_on_a_reinserted_id() -> TestResult {
    use crate::lifecycle_lease::fenced;
    use pplx_space_golden_lifecycle::lease::Epoch;

    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let inputs = Inputs::new(6)?;
    let egress_profiles = inputs.egress_profiles();
    for restore_owner in [None, Some(Uuid::now_v7())] {
        let case = format!("restore owner {restore_owner:?}");
        let id = SandboxId::new();
        let create = inputs.create(id, &egress_profiles);
        let insert = || {
            crate::create::insert_unplaced_at(
                &db.pool,
                &create,
                pplx_space_tenant::Tenant::Unset,
                false,
                restore_owner,
                i64::from(LEASE_SECONDS),
            )
        };
        let first = insert().await?;
        // The first incarnation's rollback deletes its row.
        sqlx::query(sql!("DELETE FROM sandboxes WHERE id = $1"))
            .bind(id)
            .execute(&db.pool)
            .await?;
        let second = insert().await?;
        assert!(
            second.epoch > first.epoch,
            "{case}: {first:?} then {second:?}"
        );
        // Everything but the deadline, which reads relative to now.
        let settled = || async {
            let mut row = row(&db.pool, id).await?;
            row.lease_remaining_secs = None;
            TestResult::Ok(row)
        };
        let before = settled().await?;

        let finalize =
            || crate::create::finalize_created(&db.pool, id, "failed", "unplaced", None, false);
        let stale = Epoch::new(first.epoch);
        assert!(
            !fenced(id, stale, finalize()).await?,
            "{case}: the stale incarnation finalized the new row"
        );
        let mut tx = db.pool.begin().await?;
        let marked = fenced(id, stale, crate::delete::mark_deleting(&mut *tx, id)).await;
        tx.rollback().await?;
        assert!(
            marked.is_err(),
            "{case}: the stale incarnation marked the new row deleting"
        );
        assert_eq!(settled().await?, before, "{case}");

        assert!(
            fenced(id, Epoch::new(second.epoch), finalize()).await?,
            "{case}: the current incarnation must still finalize"
        );
        assert_eq!(row(&db.pool, id).await?.lifecycle, "failed", "{case}");
    }
    Ok(())
}
