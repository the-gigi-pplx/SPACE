//! Lifecycle operations, as the Kubernetes substrate and the control plane
//! issue them against the store: the same public store verbs in the same
//! order and transactions, with the node and pod steps (which never touch
//! Postgres) left out. Every variant tree compiles this file against its own
//! store crate, so a prototype's changes to those verbs are what's measured.

use std::collections::BTreeMap;
use std::future::Future;

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_cluster_pool::WarmPoolStore;
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_k8s_ids::PodUid;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::action_stamp::{self, ActionStamp, StartSubstrate};
use pplx_space_sandbox_store::k8s_executions::{self, claim, materialize, retire, transition};
use pplx_space_sandbox_store::{
    SandboxCreate, create, delete, restore_lease, row_locks, suspend, wake,
};
use pplx_space_snapshot_model::{ArtifactKind, LocalArtifactId};
use pplx_space_substrate::PublishedLocalArtifact;
use uuid::Uuid;

use crate::controllers::ControllerError;

pub type OpResult = Result<(), ControllerError>;

pub const POD_NAMESPACE: &str = "space-sandboxes";
const RESTORE_LEASE_TTL_SECS: i64 = pplx_space_substrate::NODE_RPC_TIMEOUT_SECS as i64;
const RESTORE_OWNERSHIP_TTL_SECS: i64 =
    pplx_space_rpc_contracts::restore_ownership::RESTORE_EXECUTION_OWNERSHIP_TTL.as_secs() as i64;
const ACTIVE_EXECUTION_AGE_SECS: i64 = 600;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OpKind {
    Create,
    Stop,
    Start,
    Pause,
    Resume,
    Suspend,
    Restore,
    Delete,
    /// The row was in a transient lifecycle (another operation in flight):
    /// only the controller's read ran.
    Skip,
}

impl OpKind {
    pub const ALL: [OpKind; 9] = [
        OpKind::Create,
        OpKind::Stop,
        OpKind::Start,
        OpKind::Pause,
        OpKind::Resume,
        OpKind::Suspend,
        OpKind::Restore,
        OpKind::Delete,
        OpKind::Skip,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            OpKind::Create => "create",
            OpKind::Stop => "stop",
            OpKind::Start => "start",
            OpKind::Pause => "pause",
            OpKind::Resume => "resume",
            OpKind::Suspend => "suspend",
            OpKind::Restore => "restore",
            OpKind::Delete => "delete",
            OpKind::Skip => "skip",
        }
    }

    pub fn parse(s: &str) -> Option<OpKind> {
        OpKind::ALL.into_iter().find(|k| k.as_str() == s)
    }

    /// The lifecycle a sandbox must be in for this operation.
    pub fn from_lifecycle(self) -> Option<&'static str> {
        match self {
            OpKind::Stop | OpKind::Pause | OpKind::Suspend => Some("started"),
            OpKind::Resume => Some("paused"),
            OpKind::Start => Some("stopped"),
            OpKind::Restore => Some("suspended"),
            OpKind::Create | OpKind::Delete | OpKind::Skip => None,
        }
    }
}

/// What every operation needs.
pub struct Ctx {
    pub db: Db,
    pub org: OrgId,
    pub user: UserId,
    pub nodes: Vec<(NodeId, String)>,
    #[cfg(feature = "c1")]
    pub gate: crate::golden_lifecycle::Gate,
}

/// Whether C2's enforce mode is on (`SPACE_SANDBOX_AGGREGATE_ENFORCE`), as
/// the substrate reads it.
pub fn c2_enforced() -> bool {
    #[cfg(feature = "c2")]
    {
        pplx_space_sandbox_store::aggregate_enforce::enforced()
    }
    #[cfg(not(feature = "c2"))]
    {
        false
    }
}

/// A small, fast, seedable generator (xorshift64*), so every variant draws
/// the same sequence for the same seed.
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    pub fn below(&mut self, n: usize) -> usize {
        (self.next_u64() % n as u64) as usize
    }

    /// Uniform in [0, 1).
    pub fn unit(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// Which operation the controller picks for a sandbox it read as
/// `lifecycle`, weighted toward suspend/restore churn as in production.
pub fn choose(lifecycle: &str, rng: &mut Rng) -> OpKind {
    let r = rng.unit();
    match lifecycle {
        "started" => match r {
            r if r < 0.45 => OpKind::Suspend,
            r if r < 0.70 => OpKind::Stop,
            r if r < 0.95 => OpKind::Pause,
            _ => OpKind::Delete,
        },
        "paused" => match r {
            r if r < 0.60 => OpKind::Resume,
            r if r < 0.95 => OpKind::Suspend,
            _ => OpKind::Delete,
        },
        "stopped" => {
            if r < 0.95 {
                OpKind::Start
            } else {
                OpKind::Delete
            }
        }
        "suspended" => {
            if r < 0.95 {
                OpKind::Restore
            } else {
                OpKind::Delete
            }
        }
        _ => OpKind::Skip,
    }
}

/// One controller step on `id`: read the row, pick an operation, run it.
/// Returns the operation and, for a create, the new sandbox's ID.
pub async fn step(
    ctx: &Ctx,
    id: SandboxId,
    rng: &mut Rng,
    forced: Option<OpKind>,
) -> (OpKind, OpResult, Option<SandboxId>) {
    let record = match pplx_space_sandbox_store::get(&ctx.db, id).await {
        Ok(record) => record,
        Err(error) => return (OpKind::Skip, Err(error.into()), None),
    };
    let Some(record) = record else {
        let new_id = SandboxId::new();
        let result = create_sandbox(ctx, new_id, rng).await;
        let created = result.is_ok().then_some(new_id);
        return (OpKind::Create, result, created);
    };
    let kind = forced.unwrap_or_else(|| choose(record.lifecycle.as_str(), rng));
    let result = run(ctx, id, kind, rng).await;
    (kind, result, None)
}

/// Runs `kind` on `id` under the C1 gate (when compiled in).
pub async fn run(ctx: &Ctx, id: SandboxId, kind: OpKind, rng: &mut Rng) -> OpResult {
    let node = ctx.nodes[rng.below(ctx.nodes.len())].clone();
    let pod_uid = Uuid::new_v4().to_string();
    let artifact = LocalArtifactId::new();
    match kind {
        OpKind::Skip => Ok(()),
        OpKind::Create => create_sandbox(ctx, id, rng).await,
        OpKind::Stop => gated(ctx, id, kind, stop(ctx, id)).await,
        OpKind::Pause => gated(ctx, id, kind, stamp(ctx, id, ActionStamp::Pause)).await,
        OpKind::Resume => gated(ctx, id, kind, stamp(ctx, id, ActionStamp::Resume)).await,
        OpKind::Start => gated(ctx, id, kind, start(ctx, id, &node, &pod_uid)).await,
        OpKind::Suspend => gated(ctx, id, kind, suspend_op(ctx, id, artifact)).await,
        OpKind::Restore => gated(ctx, id, kind, restore(ctx, id, &node, &pod_uid)).await,
        OpKind::Delete => gated(ctx, id, kind, delete_op(ctx, id)).await,
    }
}

#[cfg(feature = "c1")]
fn golden(kind: OpKind) -> Option<pplx_space_golden_lifecycle::graph::OperationKind> {
    use pplx_space_golden_lifecycle::graph::OperationKind as G;
    Some(match kind {
        OpKind::Stop => G::Stop,
        OpKind::Start => G::Start,
        OpKind::Pause => G::Pause,
        OpKind::Resume => G::Resume,
        OpKind::Suspend => G::Suspend,
        OpKind::Restore => G::Restore,
        OpKind::Delete => G::Delete,
        OpKind::Create | OpKind::Skip => return None,
    })
}

#[allow(unused_variables)]
async fn gated<F>(ctx: &Ctx, id: SandboxId, kind: OpKind, operation: F) -> OpResult
where
    F: Future<Output = OpResult>,
{
    #[cfg(feature = "c1")]
    {
        ctx.gate.guard(&ctx.db, id, golden(kind), operation).await
    }
    #[cfg(not(feature = "c1"))]
    {
        operation.await
    }
}

fn lost(ok: bool, what: &'static str) -> OpResult {
    if ok {
        Ok(())
    } else {
        Err(ControllerError::Lost(what))
    }
}

/// The new sandbox's insert, its first execution, and its finalize.
pub async fn create_sandbox(ctx: &Ctx, id: SandboxId, rng: &mut Rng) -> OpResult {
    let (node_id, node_name) = ctx.nodes[rng.below(ctx.nodes.len())].clone();
    let env = BTreeMap::new();
    let metadata = BTreeMap::<String, pplx_space_sandbox_store::SandboxMetadataValue>::new();
    let policy = AutoLifecyclePolicy::default();
    let name = format!("perf-{}", id.as_uuid().simple());
    let input = SandboxCreate {
        id,
        name: Some(&name),
        user_id: ctx.user,
        org_id: ctx.org,
        managed_by: "k8s",
        template: "perf-template",
        content_hash: "sha256:perf",
        vcpu: Some(2),
        memory_mib: Some(4096),
        disk_mib: Some(10240),
        disk_io_limits: DiskIoLimits::default(),
        env: &env,
        metadata: &metadata,
        auto_lifecycle: &policy,
        network_policy_override_json: None,
        egress_profiles: &[],
        activating_client_id: None,
    };
    create::insert_unplaced(&ctx.db, &input, false, None, 0).await?;
    let pod_uid = Uuid::new_v4().to_string();
    execution_running(ctx, id, &(node_id, node_name), &pod_uid).await?;
    create::record_created_placement(&ctx.db, id, node_id).await?;
    let done =
        create::finalize_created(&ctx.db, id, "started", "on_node", Some(node_id), true, None)
            .await?;
    lost(done, "create finalize")
}

/// A new execution claimed, materialized and running: the database half of
/// a pod start (claim under the row lock, then the pod watcher's writes).
async fn execution_running(
    ctx: &Ctx,
    id: SandboxId,
    node: &(NodeId, String),
    pod_uid: &str,
) -> Result<i64, ControllerError> {
    let mut tx = ctx.db.begin().await?;
    if row_locks::lock_lifecycle_with_active_node_drain(&mut tx, id)
        .await?
        .is_none()
    {
        return Err(ControllerError::Lost("row gone before claim"));
    }
    let generation = claim::mint_generation(&mut tx, id).await?;
    let pod_name = format!("sbx-{}-{generation}", id.as_uuid().simple());
    if claim::insert_creating_claim(&mut tx, id, generation, &pod_name, POD_NAMESPACE)
        .await?
        .is_none()
    {
        return Err(ControllerError::Lost("execution claim"));
    }
    tx.commit().await?;
    materialize::record_pod_metadata(&ctx.db, id, generation, Some(pod_uid), Some("10.0.0.1"))
        .await?;
    transition::compare_and_set_active_state(&ctx.db, id, generation, "running", "creating")
        .await?;
    materialize::record_node_name(&ctx.db, id, &node.1).await?;
    Ok(generation)
}

async fn stop(ctx: &Ctx, id: SandboxId) -> OpResult {
    retire::finish_active(&ctx.db, id, "stopped").await?;
    let stamped = action_stamp::stamp_action_lifecycle(&ctx.db, id, ActionStamp::Stop).await?;
    lost(stamped, "stop stamp")
}

async fn stamp(ctx: &Ctx, id: SandboxId, stamp: ActionStamp) -> OpResult {
    let stamped = action_stamp::stamp_action_lifecycle(&ctx.db, id, stamp).await?;
    lost(stamped, "action stamp")
}

async fn start(ctx: &Ctx, id: SandboxId, node: &(NodeId, String), pod_uid: &str) -> OpResult {
    execution_running(ctx, id, node, pod_uid).await?;
    let stamped =
        action_stamp::stamp_started_after_start(&ctx.db, id, StartSubstrate::ClaimsRestoring)
            .await?;
    lost(stamped, "start stamp")
}

/// The suspend claim, the commit of the node's published artifact, and the
/// pod retirement's finalize, as `K8sStore` runs them.
async fn suspend_op(ctx: &Ctx, id: SandboxId, artifact_id: LocalArtifactId) -> OpResult {
    let Some(active) = k8s_executions::active_execution(&ctx.db, id, ACTIVE_EXECUTION_AGE_SECS).await?
    else {
        return Err(ControllerError::Lost("no active execution"));
    };
    let Some(uid) = active.pod_uid.as_deref() else {
        return Err(ControllerError::Lost("execution not materialized"));
    };
    let pod_uid = PodUid::parse(uid).map_err(|e| ControllerError::Failed(e.to_string()))?;
    let generation = ExecutionGeneration::new(active.generation)
        .map_err(|e| ControllerError::Failed(e.to_string()))?;
    let artifact = PublishedLocalArtifact {
        id: artifact_id,
        kind: ArtifactKind::Full,
    };

    // 1. Claim `suspending`.
    let claimed = if c2_enforced() {
        claim_enforced(ctx, id, generation, &pod_uid).await?
    } else {
        let mut claimed = false;
        for previous in [SandboxLifecycle::Started, SandboxLifecycle::Paused] {
            if suspend::claim(&ctx.db, id, generation, &pod_uid, previous).await? {
                claimed = true;
                break;
            }
        }
        claimed
    };
    if !claimed {
        return Err(ControllerError::Lost("suspend claim"));
    }

    // 2. Persist the node's suspend commit.
    let mut tx = ctx.db.begin().await?;
    if row_locks::lock_id(&mut tx, id).await?.is_none() {
        return Err(ControllerError::Lost("row gone before suspend commit"));
    }
    pplx_space_substrate::reject_deleting_current_local_artifact(&mut tx, id, artifact).await?;
    let marked = k8s_executions::suspend::mark_committed(
        &mut tx,
        id,
        generation.get(),
        pod_uid.as_str(),
        "suspended",
        "running",
    )
    .await?;
    if marked == 0 {
        return Err(ControllerError::Lost("suspend mark committed"));
    }
    if !suspend::record_committed_artifact(&mut tx, id, artifact.id, artifact.kind).await? {
        return Err(ControllerError::Lost("suspend record artifact"));
    }
    tx.commit().await?;

    // 3. Retire the pod and finalize `suspended`.
    let mut tx = ctx.db.begin().await?;
    let Some(lifecycle) =
        suspend::lock_committed_artifact(&mut tx, id, artifact.id, artifact.kind).await?
    else {
        return Err(ControllerError::Lost("suspend lock artifact"));
    };
    let Some(execution_active) = k8s_executions::suspend::lock_suspended_execution(
        &mut tx,
        id,
        generation.get(),
        pod_uid.as_str(),
        "suspended",
    )
    .await?
    else {
        return Err(ControllerError::Lost("suspend lock execution"));
    };
    if c2_enforced() {
        finalize_enforced(&mut tx, id, generation, execution_active, artifact).await?;
    } else {
        let already_finalized = lifecycle == SandboxLifecycle::Suspended.as_str()
            && !execution_active
            && !k8s_executions::successor_exists(&mut tx, id, generation.get()).await?;
        let pending = lifecycle == SandboxLifecycle::Suspending.as_str() && execution_active;
        if !pending && !already_finalized {
            return Err(ControllerError::Lost("suspend finalize precondition"));
        }
        if pending {
            suspend::finalize_with_committed_artifact(&mut tx, id, artifact.id, artifact.kind)
                .await?;
        }
    }
    WarmPoolStore::delete_claimed_slot_for_retired_execution(&mut tx, id)
        .await
        .map_err(|e| ControllerError::Failed(format!("{e:#}")))?;
    tx.commit().await?;
    Ok(())
}

#[cfg(feature = "c2")]
async fn claim_enforced(
    ctx: &Ctx,
    id: SandboxId,
    generation: ExecutionGeneration,
    pod_uid: &PodUid,
) -> Result<bool, ControllerError> {
    Ok(suspend::claim_enforced(&ctx.db, id, generation, pod_uid).await?)
}

#[cfg(not(feature = "c2"))]
async fn claim_enforced(
    _: &Ctx,
    _: SandboxId,
    _: ExecutionGeneration,
    _: &PodUid,
) -> Result<bool, ControllerError> {
    unreachable!("enforce is C2-only")
}

#[cfg(feature = "c2")]
async fn finalize_enforced(
    tx: &mut pplx_space_postgres_pool::Tx<'_>,
    id: SandboxId,
    generation: ExecutionGeneration,
    execution_active: bool,
    artifact: PublishedLocalArtifact,
) -> OpResult {
    let plan = suspend::settle_plan(&mut *tx, id).await?;
    let pending = plan.decided() && execution_active;
    let already_finalized = !plan.decided()
        && !execution_active
        && !k8s_executions::successor_exists(&mut *tx, id, generation.get()).await?;
    if !pending && !already_finalized {
        return Err(ControllerError::Lost("suspend settle precondition"));
    }
    if pending {
        suspend::finalize_enforced(&mut *tx, plan, artifact.id, artifact.kind).await?;
    }
    Ok(())
}

#[cfg(not(feature = "c2"))]
async fn finalize_enforced(
    _: &mut pplx_space_postgres_pool::Tx<'_>,
    _: SandboxId,
    _: ExecutionGeneration,
    _: bool,
    _: PublishedLocalArtifact,
) -> OpResult {
    unreachable!("enforce is C2-only")
}

/// A user restore: claim `restoring` with a lease token, start the
/// execution, complete the owned restore, release the lease, complete the
/// wake.
async fn restore(ctx: &Ctx, id: SandboxId, node: &(NodeId, String), pod_uid: &str) -> OpResult {
    let token = Uuid::now_v7();
    if !restore_claim(ctx, id, token).await? {
        return Err(ControllerError::Lost("restore claim"));
    }
    let generation = execution_running(ctx, id, node, pod_uid).await?;
    if !restore_complete(ctx, id, token, generation).await? {
        return Err(ControllerError::Lost("restore complete"));
    }
    restore_release(ctx, id, token).await?;
    let woke = wake::complete_wake(&ctx.db, id, true).await?;
    lost(woke, "complete wake")
}

async fn restore_claim(ctx: &Ctx, id: SandboxId, token: Uuid) -> Result<bool, ControllerError> {
    #[cfg(feature = "c2")]
    if c2_enforced() {
        return Ok(restore_lease::claim_user_restore_enforced(
            &ctx.db,
            id,
            RESTORE_LEASE_TTL_SECS,
            token,
            RESTORE_OWNERSHIP_TTL_SECS,
            None,
        )
        .await
        .map_err(|e| ControllerError::Failed(format!("{e}")))?
        .is_some());
    }
    Ok(restore_lease::claim_user_restore_checked_with_policy(
        &ctx.db,
        id,
        RESTORE_LEASE_TTL_SECS,
        token,
        RESTORE_OWNERSHIP_TTL_SECS,
        None,
        None,
    )
    .await
    .map_err(|e| ControllerError::Failed(format!("{e}")))?
    .is_some())
}

async fn restore_complete(
    ctx: &Ctx,
    id: SandboxId,
    token: Uuid,
    generation: i64,
) -> Result<bool, ControllerError> {
    #[cfg(all(feature = "c2", feature = "c2-head"))]
    if c2_enforced() {
        return Ok(restore_lease::complete_owned_user_restore_enforced(
            &ctx.db,
            id,
            token,
            Some(generation),
        )
        .await?);
    }
    #[cfg(all(feature = "c2", not(feature = "c2-head")))]
    if c2_enforced() {
        return Ok(
            restore_lease::complete_owned_user_restore_enforced(&ctx.db, id, token).await?,
        );
    }
    let _ = generation;
    Ok(restore_lease::complete_owned_user_restore(&ctx.db, id, token).await?)
}

async fn restore_release(ctx: &Ctx, id: SandboxId, token: Uuid) -> OpResult {
    #[cfg(feature = "c2")]
    if c2_enforced() {
        restore_lease::release_user_restore_lease_enforced(&ctx.db, id, token).await?;
        return Ok(());
    }
    restore_lease::release_user_restore_lease(&ctx.db, id, token).await?;
    Ok(())
}

/// Mark `deleting`, retire the execution, delete the row with its
/// dependents.
async fn delete_op(ctx: &Ctx, id: SandboxId) -> OpResult {
    let mut tx = ctx.db.begin().await?;
    if row_locks::lock_id(&mut tx, id).await?.is_none() {
        return Err(ControllerError::Lost("row gone before delete"));
    }
    delete::mark_deleting(&mut tx, id).await?;
    tx.commit().await?;
    retire::finish_active(&ctx.db, id, "stopped").await?;
    let mut tx = ctx.db.begin().await?;
    delete::delete_with_dependents(&mut tx, id).await?;
    tx.commit().await?;
    Ok(())
}
