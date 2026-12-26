use std::collections::BTreeMap;

use pplx_space_accounts::{ClientId, NodeId, OrgId, UserId};
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use pplx_space_tenant::Tenant;
use sqlx::types::JsonValue;
use uuid::Uuid;

use crate::lifecycle_lease;
use crate::{SandboxMetadata, SandboxStoreError};

/// Values shared by cold creation and warm-pool adoption.
#[derive(Debug)]
pub struct SandboxCreate<'a> {
    pub id: SandboxId,
    pub name: Option<&'a str>,
    pub user_id: UserId,
    pub org_id: OrgId,
    pub managed_by: &'a str,
    pub template: &'a str,
    pub content_hash: &'a str,
    pub vcpu: Option<i32>,
    pub memory_mib: Option<i32>,
    pub disk_mib: Option<i32>,
    pub disk_io_limits: DiskIoLimits,
    pub env: &'a BTreeMap<String, String>,
    pub metadata: &'a SandboxMetadata,
    pub auto_lifecycle: &'a AutoLifecyclePolicy,
    pub network_policy_override_json: Option<&'a JsonValue>,
    pub egress_profiles: &'a [&'a str],
    /// The client whose activation creates the sandbox's first runtime: the
    /// ECW caller's id, or `native`. Written to `activating_client_id`;
    /// `None` (an activation with no client to attribute) leaves it `NULL`.
    pub activating_client_id: Option<&'a ClientId>,
}

/// What a create's insert wrote: its `created_at`, and the epoch its row
/// starts at, which the operation it opened is fenced at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Inserted {
    pub created_at: time::OffsetDateTime,
    pub epoch: i64,
}

/// A fixture's unplaced sandbox: [`insert_unplaced_at`]'s row with no
/// tenant. With a restore owner it opens the `restore` operation as a
/// restoring create does; without one it leaves the `creating` row with
/// nothing open, a row whose create already let go of it, which tests build
/// on. A production create inserts through [`insert_unplaced_at`], which
/// opens its `create`. Returns the row's first epoch.
pub async fn insert_unplaced(
    executor: impl Executor<'_>,
    input: &SandboxCreate<'_>,
    volume_encryption: bool,
    restore_owner: Option<Uuid>,
    restore_lease_seconds: i64,
) -> Result<i64, SandboxStoreError> {
    insert_row(
        executor,
        input,
        Tenant::Unset,
        volume_encryption,
        (restore_owner, false),
        restore_lease_seconds,
    )
    .await
    .map(|inserted| inserted.epoch)
}

/// Insert a create's unplaced sandbox and open its lifecycle operation in
/// the same statement, by the database clock, for `op_lease_seconds`. A
/// restore owner (the public operation that restores it) starts it in
/// `restoring` with a `restore` operation open; otherwise it starts in
/// `creating` with a `create` open at origin `creating`. Absent, where a
/// create starts, is the graph's name for no row and is never stored.
///
/// The row's first epoch is its incarnation's: the next value of
/// `sandbox_incarnation_seq` shifted left by 20 bits, above every epoch an
/// earlier row with the same ID could reach, so a writer still fenced at an
/// earlier incarnation matches nothing on this one. Inside a create's scope
/// ([`lifecycle_lease::inserting`]) the insert fences the scope at that
/// epoch, so every write the create makes from here on is the operation's.
pub async fn insert_unplaced_at(
    executor: impl Executor<'_>,
    input: &SandboxCreate<'_>,
    tenant: Tenant,
    volume_encryption: bool,
    restore_owner: Option<Uuid>,
    op_lease_seconds: i64,
) -> Result<Inserted, SandboxStoreError> {
    let inserted = insert_row(
        executor,
        input,
        tenant,
        volume_encryption,
        (restore_owner, true),
        op_lease_seconds,
    )
    .await?;
    lifecycle_lease::fence_inserted(input.id, inserted.epoch);
    Ok(inserted)
}

/// The low bits of a lifecycle epoch that count its row's writes; the bits
/// above them are the row's incarnation, a draw from
/// `sandbox_incarnation_seq` its insert shifts by this much (the inserts'
/// SQL spells the shift out).
pub const INCARNATION_EPOCH_BITS: u32 = 20;

/// `epoch` counted from its incarnation's first epoch: what it was before
/// rows drew an incarnation, for readers that count a row's writes.
pub fn epoch_within_incarnation(epoch: i64) -> i64 {
    epoch & ((1_i64 << INCARNATION_EPOCH_BITS) - 1)
}

/// The one insert behind [`insert_unplaced_at`] and [`insert_unplaced`]:
/// `opening` is the restore owner and whether a create with none opens its
/// `create`.
async fn insert_row(
    executor: impl Executor<'_>,
    input: &SandboxCreate<'_>,
    tenant: Tenant,
    volume_encryption: bool,
    (restore_owner, opens_create): (Option<Uuid>, bool),
    op_lease_seconds: i64,
) -> Result<Inserted, SandboxStoreError> {
    let (created_at, epoch): (time::OffsetDateTime, i64) = sqlx::query_as(sql!(
        "INSERT INTO sandboxes (
            id, name, user_id, org_id, managed_by, lifecycle, placement,
            template_id, content_hash, vcpu, memory_mib, disk_mib,
            disk_io_max_operations_per_sec,
            disk_io_max_bandwidth_mib_per_sec, env,
            metadata, auto_lifecycle_json, network_policy_override_json,
            network_policy_generation, volume_encryption,
            preserve_local_artifact_on_restore_failure, egress_profiles,
            activating_client_id, tenant_id,
            lifecycle_epoch, op_kind, op_owner, op_origin, op_opened_at, op_deadline
        ) VALUES (
            $1, $2, $3, $4, $5,
            CASE WHEN $18::uuid IS NULL THEN 'creating' ELSE 'restoring' END,
            'unplaced', $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, 1, $17,
            $18::uuid IS NOT NULL, $20, $21, $22,
            nextval('sandbox_incarnation_seq') << 20,
            CASE WHEN $18::uuid IS NOT NULL THEN 'restore' WHEN $23 THEN 'create' END,
            CASE WHEN $18::uuid IS NOT NULL OR $23
                 THEN 'create:' || COALESCE($18::uuid, $1)::text END,
            CASE WHEN $18::uuid IS NOT NULL THEN 'restoring' WHEN $23 THEN 'creating' END,
            CASE WHEN $18::uuid IS NOT NULL OR $23 THEN now() END,
            CASE WHEN $18::uuid IS NOT NULL OR $23
                 THEN now() + make_interval(secs => $19::double precision) END
        )
        RETURNING created_at, lifecycle_epoch"
    ))
    .bind(input.id)
    .bind(input.name)
    .bind(input.user_id)
    .bind(input.org_id)
    .bind(input.managed_by)
    .bind(input.template)
    .bind(input.content_hash)
    .bind(input.vcpu)
    .bind(input.memory_mib)
    .bind(input.disk_mib)
    .bind(i64::try_from(input.disk_io_limits.max_operations_per_sec()).unwrap_or(i64::MAX))
    .bind(i64::try_from(input.disk_io_limits.max_bandwidth_mib_per_sec()).unwrap_or(i64::MAX))
    .bind(sqlx::types::Json(input.env))
    .bind(sqlx::types::Json(input.metadata))
    .bind(sqlx::types::Json(input.auto_lifecycle))
    .bind(input.network_policy_override_json)
    .bind(volume_encryption)
    .bind(restore_owner)
    .bind(op_lease_seconds)
    .bind(input.egress_profiles)
    .bind(input.activating_client_id)
    .bind(tenant.stored())
    .bind(opens_create)
    .fetch_one(executor.into_sqlx())
    .await?;
    Ok(Inserted { created_at, epoch })
}

/// Insert a sandbox adopted from a warm pool with its existing placement,
/// at its incarnation's first epoch as [`insert_unplaced_at`] starts one.
/// Substrates without a database node row pass no active node id.
/// The caller owns the transaction that also records the pool claim. The
/// caller must pass its open transaction.
pub async fn insert_pooled<C>(
    tx: &mut C,
    input: &SandboxCreate<'_>,
    active_node_id: Option<NodeId>,
) -> Result<(), SandboxStoreError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    insert_pooled_with_tenant(tx, input, active_node_id, Tenant::Unset).await
}

/// [`insert_pooled`] with the adopting request's tenant. The caller must
/// pass the open transaction that records the pool claim.
pub async fn insert_pooled_with_tenant<C>(
    tx: &mut C,
    input: &SandboxCreate<'_>,
    active_node_id: Option<NodeId>,
    tenant: Tenant,
) -> Result<(), SandboxStoreError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    sqlx::query(sql!(
        "INSERT INTO sandboxes (
            id, name, user_id, org_id, managed_by, lifecycle, placement,
            active_node_id, target_node_id, placement_changed_at,
            template_id, content_hash, vcpu, memory_mib, disk_mib,
            disk_io_max_operations_per_sec,
            disk_io_max_bandwidth_mib_per_sec, env, metadata,
            auto_lifecycle_json, network_policy_override_json, network_policy_generation,
            egress_profiles, activating_client_id, tenant_id, lifecycle_epoch
        )
        VALUES (
            $1, $2, $3, $4, $5, 'paused', 'on_node',
            $6, $6, NOW(),
            $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, 1, $18, $19, $20,
            nextval('sandbox_incarnation_seq') << 20
        )"
    ))
    .bind(input.id)
    .bind(input.name)
    .bind(input.user_id)
    .bind(input.org_id)
    .bind(input.managed_by)
    .bind(active_node_id)
    .bind(input.template)
    .bind(input.content_hash)
    .bind(input.vcpu)
    .bind(input.memory_mib)
    .bind(input.disk_mib)
    .bind(i64::try_from(input.disk_io_limits.max_operations_per_sec()).unwrap_or(i64::MAX))
    .bind(i64::try_from(input.disk_io_limits.max_bandwidth_mib_per_sec()).unwrap_or(i64::MAX))
    .bind(sqlx::types::Json(input.env))
    .bind(sqlx::types::Json(input.metadata))
    .bind(sqlx::types::Json(input.auto_lifecycle))
    .bind(input.network_policy_override_json)
    .bind(input.egress_profiles)
    .bind(input.activating_client_id)
    .bind(tenant.stored())
    .execute(tx.into_sqlx())
    .await?;
    Ok(())
}

/// Finish a create (or a create that restores from a snapshot) by moving the
/// row to the `lifecycle`, `placement` and `active_node_id` the substrate
/// reported. The create's **closing write**: inside the create's scope it
/// lands only while the row is still at the epoch the insert opened, and
/// closes the operation as `completed` in the same statement
/// ([`closing_write!`](crate::closing_write)). Returns whether the row
/// matched; `false` is a lost epoch (the reconciler took the create over) or
/// a row that moved, not an error.
///
/// The filter accepts three rows:
///
/// * a plain create still `creating` with no conflicting `active_node_id`;
/// * a restoring create still `restoring`, finishing as `started` or
///   `failed`;
/// * a row already `started` at this placement and node. The write is then
///   idempotent.
///
/// In the third case the row already has the reported lifecycle, placement
/// and node, so a create whose row is already `started` on a different node
/// or placement loses. When the write matches that case and reports
/// `on_node` with a node, it also sets `placement_changed_at` to `NOW()` if
/// it is still null (a receipt converged the row without stamping it); no
/// other case changes that column. `command_ready_pending` is set to `!command_ready`
/// only while the row is `creating` (a row trigger clears it again when the
/// write moves the row to a lifecycle other than `started`). Outside a
/// create's scope (a fixture's row with nothing open) it lands only while no
/// operation is open, and bumps the epoch as a background write does.
pub async fn finalize_created(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    lifecycle: &str,
    placement: &str,
    active_node_id: Option<NodeId>,
    command_ready: bool,
) -> Result<bool, DbError> {
    let finalized = sqlx::query_scalar::<_, i64>(crate::lease_sql!(crate::closing_write!(
        "sandboxes",
        "$6",
        "$7",
        "lifecycle = $1,
             placement = $2,
             active_node_id = $3,
             placement_changed_at = CASE
                 WHEN $1 = 'started'
                      AND $2 = 'on_node'
                      AND $3 IS NOT NULL
                      AND lifecycle = 'started'
                 THEN COALESCE(placement_changed_at, NOW())
                 ELSE placement_changed_at
             END,
             command_ready_pending = CASE
                 WHEN lifecycle = 'creating' THEN $5
                 ELSE command_ready_pending
             END,
             preserve_local_artifact_on_restore_failure = CASE
                 WHEN lifecycle = 'restoring' AND $1 IN ('started', 'failed') THEN FALSE
                 ELSE preserve_local_artifact_on_restore_failure
             END",
        "id = $4
           AND (
               (
                   lifecycle = 'creating'
                   AND op_kind IS DISTINCT FROM 'restore'
                   AND (active_node_id IS NULL OR active_node_id = $3)
               )
               OR (lifecycle = 'restoring' AND op_kind = 'restore' AND $1 IN ('started', 'failed'))
               OR (
                   $1 = 'started'
                   AND lifecycle = 'started'
                   AND placement = $2
                   AND active_node_id IS NOT DISTINCT FROM $3
               )
           )",
    )))
    .bind(lifecycle)
    .bind(placement)
    .bind(active_node_id)
    .bind(sandbox_id.as_uuid())
    .bind(!command_ready)
    .bind(lifecycle_lease::fence_epoch(sandbox_id))
    .bind(lifecycle_lease::fence_xact(sandbox_id))
    .fetch_one(executor.into_sqlx())
    .await?
        > 0;
    lifecycle_lease::note_closed(sandbox_id, finalized);
    Ok(finalized)
}

/// Record the node a just-created sandbox landed on and stamp
/// `placement_changed_at`. An **observed projection** of the substrate's
/// create outcome.
///
/// No lifecycle predicate of its own: the `WHERE` checks only the id. It
/// relies on running between a create's substrate call and
/// [`finalize_created`], on the row that create inserted.
pub async fn record_created_placement(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    active_node_id: NodeId,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE sandboxes
                 SET active_node_id = $1,
                     placement_changed_at = NOW()
                 WHERE id = $2"
    ))
    .bind(active_node_id)
    .bind(sandbox_id)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// A failed create's row as its discard reads it ([`discard_view`]).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DiscardView {
    /// The row names nothing a teardown could reach: unplaced, with no
    /// active or target node and no active Kubernetes execution (a retired
    /// one keeps its pod's name), as main's unclaimed check reads it. A
    /// substrate whose create fails leaves a node or an active execution on
    /// the row whenever its own cleanup may have left something on a node
    /// (Direct records the node when its compensating delete fails), so a
    /// discard deletes a row naming neither without a teardown, as main's
    /// failed create does.
    pub names_no_execution: bool,
    /// Seconds left before the open operation's deadline, negative once it
    /// passed; `None` with no operation open.
    pub seconds_to_deadline: Option<f64>,
}

/// Reads a failed create's row for its discard and locks it until the
/// caller's transaction ends, so no other writer deletes it between this
/// read and the discard's mark. `None` when the row is gone: an earlier
/// discard deleted it and tore down its pod.
pub async fn discard_view<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
) -> Result<Option<DiscardView>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let row = sqlx::query_as::<_, (bool, Option<f64>)>(crate::lease_sql!(
        "SELECT s.active_node_id IS NULL
                AND s.target_node_id IS NULL
                AND s.placement = 'unplaced'
                AND NOT (",
        pplx_space_sandbox_execution::k8s_execution!("x"),
        " AND x.execution_active),
                EXTRACT(EPOCH FROM (s.op_deadline - now()))::float8
           FROM sandboxes s
           JOIN sandbox_execution x ON x.execution_sandbox_id = s.id
          WHERE s.id = $1
            FOR NO KEY UPDATE OF s"
    ))
    .bind(sandbox_id)
    .fetch_optional((&mut *tx).into_sqlx())
    .await?;
    Ok(
        row.map(|(names_no_execution, seconds_to_deadline)| DiscardView {
            names_no_execution,
            seconds_to_deadline,
        }),
    )
}

/// Record post-create `active_node_id` and `placement_changed_at` while the row
/// is still `creating` and unplaced. A step of the create: inside its scope
/// it lands only while the row is still at the create's epoch.
pub async fn record_created_placement_if_unplaced_creating(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    active_node_id: NodeId,
) -> Result<(), DbError> {
    sqlx::query(crate::lease_sql!(
        "UPDATE sandboxes
         SET active_node_id = $1,
             placement_changed_at = NOW()
         WHERE id = $2
           AND lifecycle = 'creating'
           AND active_node_id IS NULL
           AND ",
        crate::fence_row!("sandboxes", "$3")
    ))
    .bind(active_node_id)
    .bind(sandbox_id)
    .bind(lifecycle_lease::fence_epoch(sandbox_id))
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}
