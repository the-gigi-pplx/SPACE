use pplx_space_accounts::{OrgId, UserId};

use std::time::Duration;

use axum::http::StatusCode;
use pplx_space_accounts::NodeId;
use pplx_space_accounts_store::User;
use pplx_space_events::{
    SandboxEvent, SandboxEventDetails, SandboxEventSource, SandboxEventTrigger, SandboxEventType,
};
use pplx_space_federated_identity_resolver::MaterializeOwnerError;
use pplx_space_golden_lifecycle::admission::{self, Admission, Request};
use pplx_space_golden_lifecycle::graph::OperationKind as GoldenOperation;
use pplx_space_node_model::NodePoolName;
use pplx_space_postgres_pool::{Db, DbError};
use pplx_space_public_api::{
    OperationKind, PublicErrorCode, PublicOperationResult, PublicSandboxId,
    PublicSandboxOperationResult, RollbackSandboxRequest, SandboxLifecycleAction,
    SandboxLifecycleState, SandboxNetworkPolicyPatch as PublicSandboxNetworkPolicyPatch,
    UpdateSandboxRequest as PublicUpdateSandboxRequest,
};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle, SandboxLifecycleParseError};
use pplx_space_sandbox_store::{
    SandboxMetadata, SandboxMetadataValue as ControllerSandboxMetadataValue,
};
use pplx_space_substrate::controller_error::{
    ControllerError, ControllerRetryAfterCause, SnapshotUploadCheck, SnapshotUploadInFlight,
    TemplateReleaseMiss, db_contention_error,
};
use pplx_space_substrate::metrics::sandbox::api::{
    SandboxApiMetricIdentity, scope_request_client_id,
};
use pplx_space_substrate::{ExecutionActivityKind, fetch_sandbox};
pub use pplx_space_tenant::Tenant;
use serde::{Deserialize, Serialize};
use tracing::Instrument;

use crate::client_concurrency::persisted_client_id_tag;
use crate::controllers::sandbox::FederatedSandboxCreateContext;
use crate::controllers::sandbox::SandboxController;
use crate::controllers::sandbox::lifecycle::user_admission::{
    UserLifecycleRequest, admit_user_lifecycle,
};
use crate::controllers::sandbox::lifecycle::{IdleDeleteGuard, SandboxAction};
use crate::models::{
    CreateSandboxRequest as ControllerCreateSandboxRequest,
    SandboxNetworkPolicyPatch as ControllerSandboxNetworkPolicyPatch,
    UpdateSandboxRequest as ControllerUpdateSandboxRequest,
};
use crate::public_operation_driver::PublicOperationExecutionResult;
use crate::public_operations::{ApiProduct, ClaimedPublicOperation, PublicOperationRequeueReason};

const CREATE_RETRY_AFTER: Duration = Duration::from_secs(5);
/// The longest a durable delete refused by an open lifecycle operation
/// waits before it checks again.
const LIFECYCLE_OPERATION_OPEN_POLL: Duration = Duration::from_secs(2);
/// The floor of the spacing between checks by a native delete held off by a
/// snapshot upload. The spacing grows with how long the delete has waited.
const SNAPSHOT_UPLOAD_RETRY_AFTER: Duration = Duration::from_secs(3);
/// How long a native delete is patient with snapshot uploads before failing
/// with the upload conflict. It is an API bound, not a measure of the upload
/// worker. It is sized against the worker's backoff ladder between attempts,
/// 5 + 30 + 120 + 300 s, about eight minutes. The worker reuses one row across
/// its attempts and heartbeats it at the start of each.
///
/// The delete fails once the stalest blocking upload has gone this long
/// without activity: a row whose worker is gone, or a single attempt that runs
/// longer than this (an attempt may run for up to two hours). It also fails
/// once the delete itself has been in flight this long, which bounds a run of
/// backups that each leave a new row. Waiting on would hold the sandbox's
/// queue until the Native deadline.
pub(crate) const SNAPSHOT_UPLOAD_WAIT_LIMIT: Duration = Duration::from_secs(10 * 60);

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateSandboxOperationPayload {
    pub sandbox_id: PublicSandboxId,
    pub request: pplx_space_public_api::CreateSandboxRequest,
    /// The admitting request's resolved client ID, so metrics from detached
    /// execution keep its attribution. Older operations omit it.
    ///
    /// Same mixed-version rule as `node_pool`: absent payloads serialize
    /// byte-identically and old payloads parse unchanged, while a present key
    /// is rejected by an older executor's `deny_unknown_fields`. Native create
    /// admission sets it only while [`NATIVE_CREATE_CLIENT_ATTRIBUTION_ENV`] is
    /// on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metric_client_id: Option<String>,
    /// Operator-only isolation node pool pin, carried from the admin create
    /// surface. Absent (`None`) on every public/E2B create.
    ///
    /// Mixed-version safety is by **consumer-first rollout**, not a code gate.
    /// `skip_serializing_if = "Option::is_none"` keeps every unpinned payload
    /// byte-identical to what pre-placement producers emit, and `default`
    /// deserializes those old-shape payloads. A *pinned* payload carries a key
    /// an old executor's `deny_unknown_fields` would reject — so every
    /// `space-cluster-controller` replica must be fully on this release before
    /// any pin is issued. Pins are operator-only and experiment-only, so this
    /// is an operational precondition, not a runtime capability handshake.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_pool: Option<NodePoolName>,
    /// Consumers must be upgraded before federated native admission is enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub federated_create: Option<crate::fork_operations::ForkFederatedCreateContext>,
    /// The warm-pool slot claimed for this create at admission, whose reserved
    /// ID is `sandbox_id`. The executor adopts that exact slot, or builds cold
    /// under the same ID if the slot can no longer be adopted.
    ///
    /// Same mixed-version rule as `node_pool`: absent payloads serialize
    /// byte-identically and old payloads parse unchanged, while a present key
    /// is rejected by an older executor's `deny_unknown_fields` — and an
    /// executor that ignored it would cold-boot under the slot's ID next to
    /// the slot's pod. Every `space-cluster-controller` replica must run this
    /// release before any producer sets it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool_claim: Option<CreateSandboxPoolClaim>,
    /// The administrator who submitted this create on the owner's behalf,
    /// for the admin operations API. The operation's `actor_user_id` stays
    /// the owner, which the executor creates the sandbox as; the executor
    /// does not read this field.
    ///
    /// Same mixed-version rule as `node_pool`: absent payloads serialize
    /// byte-identically and old payloads parse unchanged, while a present key
    /// is rejected by an older executor's `deny_unknown_fields`. The admin
    /// create sets it unless [`ADMIN_CREATE_REQUESTED_BY_ENV`] is off.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_by_user_id: Option<UserId>,
    /// Omit unset tenants. Upgrade all executors before callers send
    /// `x-tenant-id`: older executors reject unknown fields.
    #[serde(rename = "tenant_id", skip_serializing_if = "Tenant::is_unset")]
    pub tenant: Tenant,
}

/// Identifies the warm-pool slot claim recorded on an admitted native create.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateSandboxPoolClaim {
    pub claim_id: uuid::Uuid,
    pub pool_slot_id: uuid::Uuid,
}

impl From<CreateSandboxPoolClaim> for pplx_space_substrate::AdmittedPoolClaim {
    fn from(claim: CreateSandboxPoolClaim) -> Self {
        Self {
            claim_id: claim.claim_id,
            pool_slot_id: claim.pool_slot_id,
        }
    }
}

impl From<pplx_space_substrate::AdmittedPoolClaim> for CreateSandboxPoolClaim {
    fn from(claim: pplx_space_substrate::AdmittedPoolClaim) -> Self {
        Self {
            claim_id: claim.claim_id,
            pool_slot_id: claim.pool_slot_id,
        }
    }
}

impl std::fmt::Debug for CreateSandboxOperationPayload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CreateSandboxOperationPayload")
            .field("sandbox_id", &self.sandbox_id)
            .field("node_pool", &self.node_pool)
            .field("federated", &self.federated_create.is_some())
            .field("pool_claim", &self.pool_claim)
            .field("requested_by_user_id", &self.requested_by_user_id)
            .finish_non_exhaustive()
    }
}

impl CreateSandboxOperationPayload {
    pub fn into_json(self) -> serde_json::Value {
        serde_json::to_value(self).expect("create sandbox operation payload serializes")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SandboxLifecycleOperationPayload {
    pub sandbox_id: PublicSandboxId,
    pub action: SandboxLifecycleAction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rollback: Option<RollbackSandboxRequest>,
    /// The activity the system's wake for a session was queued for, which
    /// the executor judges the sandbox's wake policy by when the wake runs.
    /// Only that wake carries it (see [`is_implicit_wake`]), and only while
    /// [`IMPLICIT_WAKE_ACTIVITY_ENV`] is on.
    ///
    /// Same mixed-version rule as `CreateSandboxOperationPayload::node_pool`:
    /// an absent key serializes byte-identically to the payload older
    /// producers emit, and a wake without it, such as one an older API
    /// queued, is judged as a command, as an older executor judges every
    /// system wake. A present key is rejected by an older executor's
    /// `deny_unknown_fields`, so every `space-cluster-controller` replica
    /// must run this release before any producer sets it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wake_activity: Option<ImplicitWakeActivity>,
    /// Optional suspension precondition for a guarded delete.
    ///
    /// Same mixed-version rule as `wake_activity`: an absent key serializes
    /// byte-identically to the payload older producers emit, and an older
    /// executor's `deny_unknown_fields` rejects a present key, so it fails the
    /// operation rather than delete without the precondition.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete_if_idle: Option<DeleteIfIdle>,
    /// The `X-Client-ID` an ECW caller sent, which the executor activates
    /// the sandbox for (`ActivationClient::Client`). Only an
    /// [`ApiProduct::Ecw`] operation carries it, so a reader that parses
    /// the product also reads the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    /// The `client_id` metric tag the ECW caller's route resolved against
    /// the limiter's allowlist, so its detached execution reports the same
    /// tag and never a caller-chosen ID: absent for an unlisted caller. Only
    /// an ECW operation carries it, under the same rule as `client_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metric_client_id: Option<String>,
    /// The `client_class` its route resolved from `SPACE_API_CLIENT_CLASSES`
    /// in its own process, so a detached execution reports the class the
    /// route did without the map: absent reads as `other`. Only an ECW
    /// operation carries it, under the same rule as `client_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metric_client_class: Option<String>,
    /// A wake whose caller found the `started` sandbox's runtime
    /// unreachable or not started: it runs the controller's wake, which
    /// repairs the runtime, instead of answering the sandbox already
    /// running. Absent (false) serializes byte-identically to the payload
    /// older producers emit; under the same rule as `client_id`, every
    /// executor reads it before any producer sets it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub repair: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeleteIfIdle {
    /// The lifecycle stamp of the suspension the caller observed.
    #[serde(with = "time::serde::rfc3339")]
    pub idle_since: time::OffsetDateTime,
}

/// A session's activity, as the wake policy names it, recorded on the
/// system's wake for that session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImplicitWakeActivity {
    Command,
    Access,
}

impl From<ExecutionActivityKind> for ImplicitWakeActivity {
    fn from(activity: ExecutionActivityKind) -> Self {
        match activity {
            ExecutionActivityKind::Command => Self::Command,
            ExecutionActivityKind::Access => Self::Access,
        }
    }
}

impl From<ImplicitWakeActivity> for ExecutionActivityKind {
    fn from(activity: ImplicitWakeActivity) -> Self {
        match activity {
            ImplicitWakeActivity::Command => Self::Command,
            ImplicitWakeActivity::Access => Self::Access,
        }
    }
}

/// The switch for recording [`SandboxLifecycleOperationPayload::wake_activity`]
/// on the system's wakes the API queues: `1`, `true`, `yes`, `on` or
/// `enabled`, in any case, turns it on; unset or anything else keeps it off.
/// Off, every system wake goes in without it and runs as a command wake, as
/// before the field. Turn it on only once every `space-cluster-controller`
/// replica runs a release that reads the field, and off again, letting the
/// wakes queued with it drain, before rolling one back.
pub(crate) const IMPLICIT_WAKE_ACTIVITY_ENV: &str = "SPACE_IMPLICIT_WAKE_ACTIVITY_ENABLED";

/// Whether the API records the activity on the system's wakes it queues; see
/// [`IMPLICIT_WAKE_ACTIVITY_ENV`].
pub(crate) fn implicit_wake_activity_enabled() -> bool {
    pplx_space_env_vars::env_flag_var(IMPLICIT_WAKE_ACTIVITY_ENV, false)
}

/// The switch for recording
/// [`CreateSandboxOperationPayload::requested_by_user_id`] on admin creates,
/// on by default so that admin creates record the operator: `0`, `false`,
/// `no`, `off` or `disabled`, in any case, turns it off; unset or anything
/// else keeps it on. Off, admin creates go in without it, as before the
/// field, and the admin operations API reports no requester. Controllers
/// before #1303 (`e083c944e`) reject the field, and nothing here checks their
/// version, so turn it off:
/// - when upgrading from a release before #1303, since the chart rolls the
///   API and the controllers out together, and turn it on again once every
///   `space-cluster-controller` replica runs this release;
/// - before rolling a controller back below #1303. An API replica reads the
///   setting from its environment, so one started with it on keeps sending the
///   field until it exits, shutdown drain included: wait until every such
///   replica has exited, then until the admin creates queued with the field
///   have finished, and only then roll the controller back.
pub const ADMIN_CREATE_REQUESTED_BY_ENV: &str = "SPACE_ADMIN_CREATE_REQUESTED_BY_ENABLED";

/// Whether admin creates record their requester; see
/// [`ADMIN_CREATE_REQUESTED_BY_ENV`].
pub fn admin_create_requested_by_enabled() -> bool {
    pplx_space_env_vars::env_flag_var(ADMIN_CREATE_REQUESTED_BY_ENV, true)
}

/// The switch for recording [`CreateSandboxOperationPayload::metric_client_id`]
/// on native creates: `1`, `true`, `yes`, `on` or `enabled`, in any case, turns
/// it on; unset or anything else keeps it off. Off, native creates go in
/// without it, as before the field, and metrics from their detached execution
/// report `client_id:unknown`. Both the API's inline runner and the cluster
/// controller's dispatcher execute these creates, so turn it on only once every
/// `space-api` and `space-cluster-controller` replica runs this release or a
/// later one; older ones reject the create's payload. Before rolling either
/// back, turn it off. An API replica reads the setting from its environment, so
/// one started with it on keeps sending the field until it exits, shutdown
/// drain included: wait until every such replica has exited, then until the
/// native creates queued with the field have finished, and only then roll back.
pub(crate) const NATIVE_CREATE_CLIENT_ATTRIBUTION_ENV: &str =
    "SPACE_NATIVE_CREATE_CLIENT_ATTRIBUTION_ENABLED";

/// Whether native creates record their client; see
/// [`NATIVE_CREATE_CLIENT_ATTRIBUTION_ENV`].
pub(crate) fn native_create_client_attribution_enabled() -> bool {
    pplx_space_env_vars::env_flag_var(NATIVE_CREATE_CLIENT_ATTRIBUTION_ENV, false)
}

impl SandboxLifecycleOperationPayload {
    pub fn into_json(self) -> serde_json::Value {
        serde_json::to_value(self).expect("sandbox lifecycle operation payload serializes")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(
    from = "UpdateSandboxOperationPayloadWire",
    into = "UpdateSandboxOperationPayloadWire"
)]
pub struct UpdateSandboxOperationPayload {
    pub sandbox_id: PublicSandboxId,
    pub request: PublicUpdateSandboxRequest,
    /// Legacy `guest_config` patch decoded from in-flight operations enqueued
    /// before live guest-config updates moved to `PUT .../guest-config/*`.
    /// Never populated on newly submitted operations.
    pub legacy_guest_config: Option<pplx_space_guest_config::GuestConfigPatch>,
}

/// Wire representation of [`UpdateSandboxOperationPayload`].
///
/// Lifts `guest_config` to a top-level key when present so older workers whose
/// `UpdateSandboxOperationPayload` has `#[serde(deny_unknown_fields)]` reject
/// the operation visibly instead of silently ignoring `request.guest_config`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateSandboxOperationPayloadWire {
    sandbox_id: PublicSandboxId,
    request: PublicUpdateSandboxRequest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    guest_config: Option<pplx_space_guest_config::GuestConfigPatch>,
}

impl From<UpdateSandboxOperationPayload> for UpdateSandboxOperationPayloadWire {
    fn from(payload: UpdateSandboxOperationPayload) -> Self {
        Self {
            sandbox_id: payload.sandbox_id,
            request: payload.request,
            guest_config: payload.legacy_guest_config,
        }
    }
}

impl From<UpdateSandboxOperationPayloadWire> for UpdateSandboxOperationPayload {
    fn from(wire: UpdateSandboxOperationPayloadWire) -> Self {
        Self {
            sandbox_id: wire.sandbox_id,
            request: wire.request,
            legacy_guest_config: wire.guest_config,
        }
    }
}

impl UpdateSandboxOperationPayload {
    pub fn into_json(self) -> serde_json::Value {
        serde_json::to_value(self).expect("update sandbox operation payload serializes")
    }
}

#[derive(Clone)]
pub struct UpdateSandboxOperationExecutor {
    pool: Db,
    controller: SandboxController,
}

impl UpdateSandboxOperationExecutor {
    pub fn new(pool: impl Into<Db>, controller: SandboxController) -> Self {
        Self {
            pool: pool.into(),
            controller,
        }
    }

    pub async fn execute(
        &self,
        operation: &ClaimedPublicOperation,
    ) -> PublicOperationExecutionResult {
        match self.execute_inner(operation).await {
            Ok(result) => result,
            Err(error) => error.into_result(operation),
        }
    }

    async fn execute_inner(
        &self,
        operation: &ClaimedPublicOperation,
    ) -> Result<PublicOperationExecutionResult, UpdateSandboxExecutionError> {
        let payload: UpdateSandboxOperationPayload =
            serde_json::from_value(operation.payload.clone())
                .map_err(UpdateSandboxExecutionError::InvalidPayload)?;
        if payload
            .request
            .resources
            .as_ref()
            .and_then(|resources| resources.disk_mib)
            .is_some()
        {
            return Err(UpdateSandboxExecutionError::RequiresRestartResource);
        }
        let target_id = operation
            .target_id
            .as_deref()
            .ok_or(UpdateSandboxExecutionError::MissingTargetId)?;
        if target_id != payload.sandbox_id.to_string() {
            return Err(UpdateSandboxExecutionError::TargetMismatch {
                target_id: target_id.to_string(),
                payload_sandbox_id: payload.sandbox_id,
            });
        }

        let sandbox_uuid = payload.sandbox_id;
        let Some(sandbox) = fetch_sandbox(&self.pool, sandbox_uuid.into()).await? else {
            return Err(UpdateSandboxExecutionError::SandboxNotFound);
        };
        if sandbox.org_id != operation.org_id {
            return Err(UpdateSandboxExecutionError::TargetOrgMismatch);
        }

        self.controller
            .update(
                &self.pool,
                &sandbox,
                sandbox_uuid.into(),
                controller_update_request(payload.request, payload.legacy_guest_config),
                None,
            )
            .await?;

        let updated = fetch_sandbox(&self.pool, sandbox_uuid.into()).await?;
        let state = updated
            .as_ref()
            .map(|sandbox| public_lifecycle_state(&sandbox.lifecycle))
            .transpose()?
            .unwrap_or(SandboxLifecycleState::Deleted);

        Ok(PublicOperationExecutionResult::succeeded(
            "sandbox update applied",
            PublicOperationResult::Sandbox(PublicSandboxOperationResult {
                sandbox_id: payload.sandbox_id,
                state,
                action: None,
                controller_response: Some(serde_json::json!({
                    "ok": true,
                    "sandbox_id": payload.sandbox_id.to_string(),
                    "updated": true,
                })),
            }),
        ))
    }
}

fn operation_sandbox_id(operation: &ClaimedPublicOperation) -> Option<String> {
    operation.sandbox_id()
}

#[derive(Clone)]
pub struct CreateSandboxOperationExecutor {
    pool: Db,
    controller: SandboxController,
}

impl CreateSandboxOperationExecutor {
    pub fn new(pool: impl Into<Db>, controller: SandboxController) -> Self {
        Self {
            pool: pool.into(),
            controller,
        }
    }

    pub async fn execute(
        &self,
        operation: &ClaimedPublicOperation,
    ) -> PublicOperationExecutionResult {
        let span = tracing::info_span!(
            "sandbox_lifecycle_operation",
            operation_id = %operation.id,
            claim_generation = operation.claim_generation,
            operation_kind = operation.kind.as_str(),
            target_id = operation.target_id.as_deref().unwrap_or("none"),
            sandbox_id = operation_sandbox_id(operation),
        );
        match self.execute_inner(operation).instrument(span).await {
            Ok(result) => result,
            Err(error) => error.into_result(operation),
        }
    }

    async fn execute_inner(
        &self,
        operation: &ClaimedPublicOperation,
    ) -> Result<PublicOperationExecutionResult, CreateSandboxExecutionError> {
        let payload: CreateSandboxOperationPayload =
            serde_json::from_value(operation.payload.clone())
                .map_err(CreateSandboxExecutionError::InvalidPayload)?;
        let client_id = persisted_client_id_tag(payload.metric_client_id.as_deref());
        scope_request_client_id(client_id, self.execute_create(operation, payload)).await
    }

    /// `Some` while an earlier attempt's create operation is still open on
    /// the planned sandbox's row with no quarantine hold. It's workflow
    /// progress, so it spends no retry budget; the create's deadline and its
    /// reconciler takeover bound it, then a later attempt opens a fresh
    /// create at a new epoch. Its message keeps the earlier attempt's
    /// stored reason, so a final failure records the create's own failure,
    /// not this wait.
    ///
    /// The lease is read after the row, so a row discarded in between reads
    /// as gone here: that's progress too, and the next attempt inserts the
    /// row again. A held row is never success, whatever its lifecycle (a
    /// quarantine keeps the lifecycle it found): it's retried as a row that
    /// doesn't confirm the create, until the attempts or the deadline run
    /// out.
    async fn earlier_create_still_open(
        &self,
        operation: &ClaimedPublicOperation,
        sandbox_id: SandboxId,
    ) -> Result<Option<PublicOperationExecutionResult>, CreateSandboxExecutionError> {
        use pplx_space_golden_lifecycle::graph::OperationKind as LifecycleOp;
        let Some(lease) =
            pplx_space_sandbox_store::lifecycle_lease::read(&self.pool, sandbox_id).await?
        else {
            return Ok(Some(PublicOperationExecutionResult::workflow_progress(
                "an earlier attempt's sandbox row was discarded; creating it again",
                LIFECYCLE_OPERATION_OPEN_POLL,
            )));
        };
        if let Some(reason) = lease.hold {
            return Err(CreateSandboxExecutionError::ExistingRowHeld(reason));
        }
        if !lease
            .open
            .is_some_and(|open| open.kind == LifecycleOp::Create)
        {
            return Ok(None);
        }
        let earlier = match crate::public_operations::PublicOperationStore::new(self.pool.clone())
            .fetch_operation(operation.org_id, operation.id)
            .await
        {
            Ok(record) => record.map(|record| record.progress_message),
            Err(error) => {
                tracing::warn!(
                    operation_id = %operation.id,
                    %sandbox_id,
                    %error,
                    "couldn't read the create operation's earlier progress message"
                );
                None
            }
        };
        Ok(Some(PublicOperationExecutionResult::workflow_progress(
            earlier_create_open_message(earlier.as_deref()),
            LIFECYCLE_OPERATION_OPEN_POLL,
        )))
    }

    async fn execute_create(
        &self,
        operation: &ClaimedPublicOperation,
        payload: CreateSandboxOperationPayload,
    ) -> Result<PublicOperationExecutionResult, CreateSandboxExecutionError> {
        let target_id = operation
            .target_id
            .as_deref()
            .ok_or(CreateSandboxExecutionError::MissingTargetId)?;
        if target_id != payload.sandbox_id.to_string() {
            return Err(CreateSandboxExecutionError::TargetMismatch {
                target_id: target_id.to_string(),
                payload_sandbox_id: payload.sandbox_id,
            });
        }

        if let Some(existing) = fetch_sandbox(&self.pool, payload.sandbox_id.into()).await? {
            if existing.org_id != operation.org_id
                || (payload.federated_create.is_some()
                    && Some(existing.user_id) != operation.actor_user_id)
                || payload.federated_create.as_ref().is_some_and(|context| {
                    !crate::controllers::sandbox::sandbox_matches_federated_owner(
                        &existing,
                        &context.owner(),
                    )
                })
            {
                return Err(CreateSandboxExecutionError::TargetOrgMismatch);
            }
            // An earlier attempt's create still open on the row (its
            // request still running, or the reconciler discarding it) is
            // never success: wait for it to finish or be discarded.
            if let Some(waiting) = self
                .earlier_create_still_open(operation, existing.id)
                .await?
            {
                return Ok(waiting);
            }
            // A retry can renew the grant after an earlier attempt persisted
            // the row; completion scrubs the payload, so persist it now.
            if let Some(context) = &payload.federated_create {
                let (owner, grant) = context
                    .restore()
                    .map_err(CreateSandboxExecutionError::InvalidFederatedContext)?;
                self.controller
                    .upsert_federated_service_grant(&self.pool, existing.id, &owner, &grant)
                    .await?;
            }
            // A failed adoption can leave its row behind for the pool's
            // cleanup to tear down; that row is not a created sandbox.
            if payload.pool_claim.is_some()
                && self
                    .controller
                    .admitted_pool_cleanup_pending(existing.id)
                    .await?
            {
                return Ok(PublicOperationExecutionResult::workflow_progress(
                    "waiting for a failed warm-pool adoption to be cleaned up",
                    CREATE_RETRY_AFTER,
                ));
            }
            let lifecycle = existing.lifecycle.parse::<SandboxLifecycle>()?;
            ensure_existing_row_confirms_create(existing.active_node_id, lifecycle)?;
            return Ok(create_success_result(
                payload.sandbox_id,
                lifecycle,
                "sandbox already exists for create operation",
            ));
        }

        let actor_user_id = operation
            .actor_user_id
            .ok_or(CreateSandboxExecutionError::MissingActor)?;
        let actor = fetch_actor(&self.pool, actor_user_id, operation.org_id).await?;
        let federated = payload
            .federated_create
            .as_ref()
            .map(crate::fork_operations::ForkFederatedCreateContext::restore)
            .transpose()
            .map_err(CreateSandboxExecutionError::InvalidFederatedContext)?;
        if let Some((owner, _)) = &federated {
            let effective =
                pplx_space_federated_identity_resolver::materialize_owner(&self.pool, owner)
                    .await
                    .map_err(materialize_owner_error)?;
            if effective.org_id != operation.org_id || effective.user_id != actor.id {
                return Err(CreateSandboxExecutionError::TargetOrgMismatch);
            }
        }
        let planned_sandbox_id = SandboxId::from(payload.sandbox_id);
        let controller_request = controller_create_request(payload.request, payload.node_pool);
        // Legacy queued creates predate profiles; never apply execution-time defaults.
        let empty_profiles = crate::egress_profiles::EgressProfileSelection::default();
        let federated_context = FederatedSandboxCreateContext::new(
            federated.as_ref().map(|(owner, _)| owner),
            federated.as_ref().map(|(_, grant)| grant),
            payload.tenant,
        )
        .with_egress_profiles(Some(
            payload
                .federated_create
                .as_ref()
                .and_then(|context| context.egress_profiles.as_ref())
                .unwrap_or(&empty_profiles),
        ));
        let response = match payload.pool_claim {
            None => {
                self.controller
                    .create_with_sandbox_id(
                        &self.pool,
                        &actor,
                        &controller_request,
                        SandboxApiMetricIdentity::native("create"),
                        planned_sandbox_id,
                        federated_context,
                    )
                    .await?
            }
            Some(pool_claim) => {
                // Adoption always waits for readiness; `wait_until_ready` on
                // the request still governs only the cold path.
                self.controller
                    .create_with_admitted_pool_claim(
                        &self.pool,
                        &actor,
                        &controller_request,
                        SandboxApiMetricIdentity::native("create"),
                        planned_sandbox_id,
                        pool_claim.into(),
                        federated_context,
                    )
                    .await?
            }
        };
        let lifecycle = response
            .lifecycle
            .as_deref()
            .map(str::parse)
            .transpose()?
            .unwrap_or(SandboxLifecycle::Creating);

        Ok(create_success_result(
            payload.sandbox_id,
            lifecycle,
            "sandbox create dispatched",
        ))
    }
}

#[derive(Clone)]
pub struct SandboxLifecycleOperationExecutor {
    pool: Db,
    controller: SandboxController,
}

impl SandboxLifecycleOperationExecutor {
    pub fn new(pool: impl Into<Db>, controller: SandboxController) -> Self {
        Self {
            pool: pool.into(),
            controller,
        }
    }

    pub async fn execute(
        &self,
        operation: &ClaimedPublicOperation,
    ) -> PublicOperationExecutionResult {
        match self.execute_inner(operation).await {
            Ok(result) => result,
            Err(error) => error.into_result(operation),
        }
    }

    /// A delete refused for an in-flight snapshot upload.
    ///
    /// A native request waits for the upload. Native deletes carry an
    /// Idempotency-Key, and a failed operation is immutable, so a terminal
    /// conflict would leave a caller's cleanup delete failed for the key's
    /// lifetime. ECW deletes carry no key, so an ECW caller can retry after
    /// the 409. Admin force-deletes keep the 409 for the operator to act on.
    /// Only a native delete with an actor waits: an ECW delete is recorded
    /// as [`ApiProduct::Ecw`], or, by an API from before that product, as
    /// an actorless native one.
    /// `actor_user_id` is cleared if the user row is deleted, so a native
    /// delete whose user is deleted while it waits fails at its next check.
    ///
    /// The wait ends with the conflict once the stalest blocking upload has
    /// gone [`SNAPSHOT_UPLOAD_WAIT_LIMIT`] without activity, or once that long
    /// has passed since the delete's first claim. That clock also counts
    /// retries before the delete first met an upload.
    async fn snapshot_upload_result(
        &self,
        operation: &ClaimedPublicOperation,
        sandbox_id: SandboxId,
        upload: SnapshotUploadInFlight,
        error: ControllerError,
    ) -> PublicOperationExecutionResult {
        let conflict = controller_error_result(operation, error);
        if operation.api_product == ApiProduct::Native && operation.actor_user_id.is_some() {
            let waited = crate::public_operations::PublicOperationStore::new(self.pool.clone())
                .time_since_first_claim(operation.id)
                .await;
            match waited {
                Ok(waited) => {
                    let waited = waited.unwrap_or_default();
                    if upload.idle_for() < SNAPSHOT_UPLOAD_WAIT_LIMIT
                        && waited < SNAPSHOT_UPLOAD_WAIT_LIMIT
                    {
                        return waiting_for_snapshot_upload(operation, conflict, waited);
                    }
                    tracing::warn!(
                        operation_id = %operation.id,
                        sandbox_id = %sandbox_id,
                        upload_idle_for_secs = upload.idle_for().as_secs(),
                        waited_secs = waited.as_secs(),
                        "snapshot upload outlasted the delete's wait; failing the delete"
                    );
                }
                Err(error) => {
                    tracing::warn!(
                        operation_id = %operation.id,
                        sandbox_id = %sandbox_id,
                        error = %error,
                        "retrying sandbox delete after database error reading its wait"
                    );
                    return PublicOperationExecutionResult::retry(
                        "database unavailable while checking the snapshot upload",
                        CREATE_RETRY_AFTER,
                    );
                }
            }
        }
        SandboxEvent::new(
            sandbox_id,
            SandboxEventType::DeleteFailed,
            SandboxEventSource::Api,
        )
        .emit_with(
            SandboxEventDetails::default()
                .action("delete")
                .reason(match upload.check {
                    SnapshotUploadCheck::Preflight => "in_flight_suspend_upload",
                    SnapshotUploadCheck::Locked => "in_flight_suspend_upload_locked",
                })
                .routine()
                .trigger(SandboxEventTrigger::User),
        );
        conflict
    }

    async fn execute_inner(
        &self,
        operation: &ClaimedPublicOperation,
    ) -> Result<PublicOperationExecutionResult, SandboxLifecycleExecutionError> {
        let payload: SandboxLifecycleOperationPayload =
            serde_json::from_value(operation.payload.clone())
                .map_err(SandboxLifecycleExecutionError::InvalidPayload)?;
        // A detached execution restores its caller's metric client, as a
        // create's does, so requested-size metrics keep the attribution.
        let client_id = persisted_client_id_tag(payload.metric_client_id.as_deref());
        scope_request_client_id(client_id, self.execute_payload(operation, payload)).await
    }

    async fn execute_payload(
        &self,
        operation: &ClaimedPublicOperation,
        payload: SandboxLifecycleOperationPayload,
    ) -> Result<PublicOperationExecutionResult, SandboxLifecycleExecutionError> {
        let target_id = operation
            .target_id
            .as_deref()
            .ok_or(SandboxLifecycleExecutionError::MissingTargetId)?;
        if target_id != payload.sandbox_id.to_string() {
            return Err(SandboxLifecycleExecutionError::TargetMismatch {
                target_id: target_id.to_string(),
                payload_sandbox_id: payload.sandbox_id,
            });
        }
        if payload.action.operation_kind() != operation.kind {
            return Err(SandboxLifecycleExecutionError::KindMismatch {
                operation_kind: operation.kind,
                action: payload.action,
            });
        }

        let sandbox_uuid = payload.sandbox_id;
        let mut sandbox = fetch_sandbox(&self.pool, sandbox_uuid.into()).await?;
        if payload.action == SandboxLifecycleAction::Delete
            && sandbox.is_none()
            && operation.api_product != ApiProduct::Admin
        {
            // A create can answer before its sandbox has a row. Without the
            // dispatcher's keyed claim, which holds a delete behind its
            // sandbox's create, this delete can run while that create builds
            // the sandbox. Finishing now would report a sandbox the create
            // then records, so wait for it to end.
            if !crate::public_operations::PublicOperationStore::new(self.pool.clone())
                .sandbox_creates_in_flight(operation.org_id, payload.sandbox_id)
                .await?
                .is_empty()
            {
                return Ok(PublicOperationExecutionResult::workflow_progress(
                    "waiting for the sandbox's create to finish",
                    CREATE_RETRY_AFTER,
                ));
            }
            // A create that succeeds commits its row before it leaves queued
            // or running, so one that finished since the first read has a
            // row by now.
            sandbox = fetch_sandbox(&self.pool, sandbox_uuid.into()).await?;
        }
        if let Some(sandbox) = sandbox.as_ref()
            && sandbox.org_id != operation.org_id
        {
            return Err(SandboxLifecycleExecutionError::TargetOrgMismatch);
        }

        if payload.action == SandboxLifecycleAction::Delete {
            admit_user_lifecycle(sandbox_uuid.into(), UserLifecycleRequest::Delete);
            if sandbox.is_none() && operation.api_product != ApiProduct::Admin {
                return Ok(lifecycle_success_result(
                    payload.sandbox_id,
                    payload.action,
                    SandboxLifecycleState::Deleted,
                    serde_json::json!({
                        "ok": true,
                        "action": payload.action.as_str(),
                        "sandbox_id": payload.sandbox_id.to_string(),
                    }),
                    "sandbox already deleted",
                ));
            }
            if let Err(error) = self
                .controller
                .delete_control_plane_with_guard(
                    &self.pool,
                    sandbox_uuid.into(),
                    sandbox.as_ref(),
                    payload.delete_if_idle.map(|condition| IdleDeleteGuard {
                        idle_since: condition.idle_since,
                        org_id: operation.org_id,
                        operation_id: operation.id,
                    }),
                )
                .await
            {
                // The lifecycle gate answers a delete not-found once a delete
                // was accepted (this one's earlier attempt included): the row
                // is `deleting` and the reconciler finishes it, so this
                // delete is done, as it is when the row is already gone.
                if error.status() == StatusCode::NOT_FOUND
                    && operation.api_product != ApiProduct::Admin
                {
                    return Ok(lifecycle_success_result(
                        payload.sandbox_id,
                        payload.action,
                        SandboxLifecycleState::Deleted,
                        serde_json::json!({
                            "ok": true,
                            "action": payload.action.as_str(),
                            "sandbox_id": payload.sandbox_id.to_string(),
                        }),
                        "sandbox delete already accepted",
                    ));
                }
                let Some(upload) = error.snapshot_upload_in_flight_details() else {
                    return Err(error.into());
                };
                return Ok(self
                    .snapshot_upload_result(operation, sandbox_uuid.into(), upload, error)
                    .await);
            }
            return Ok(lifecycle_success_result(
                payload.sandbox_id,
                payload.action,
                SandboxLifecycleState::Deleted,
                serde_json::json!({
                    "ok": true,
                    "action": payload.action.as_str(),
                    "sandbox_id": payload.sandbox_id.to_string(),
                }),
                "sandbox delete dispatched",
            ));
        }

        let Some(sandbox) = sandbox.as_ref() else {
            return Err(SandboxLifecycleExecutionError::SandboxNotFound);
        };
        // The admission gate answers from the row read here, before any
        // runtime call: an accepted delete is not found to every action, a
        // rollback included; a repeat on the target is already completed,
        // as on main; and an action that doesn't run from the lifecycle the
        // row rests in fails for good. An open operation, a hold or a
        // lifecycle still converging is the controller's to answer.
        let admitted = native_admission(payload.action, sandbox);
        if admitted == Admission::Gone {
            return Err(SandboxLifecycleExecutionError::SandboxNotFound);
        }
        // A wake claimed beside a suspend (the claim queue starts a wake
        // with only suspends running ahead of it) runs only on a row a
        // suspend ahead of it holds open (`suspending` under its key, every
        // running one opened), where the gate supersedes it or answers busy. Any other row reads as it did before the suspend
        // landed or after it committed without recording its outcome, and
        // a wake answered or restored from it would be undone by the
        // suspend, or by its redelivery; so is one answered while a suspend
        // ahead of it went back to the queue. Both wait the suspend out.
        // The row is read again after the queue, and the queue after the
        // row, so a suspend that opened after the first read shows in the
        // fresh row, and one whose open rolled back between the reads shows
        // in the second queue read or in the lifecycle epoch.
        let fresh;
        let (sandbox, admitted) = if payload.action == SandboxLifecycleAction::Suspend
            && let Some(target_id) = operation.target_id.as_deref()
        {
            // A suspend, alike, lands after every wake requested before it,
            // which the keyed claim queue also orders; this check keeps the
            // order without relying on how the operation was claimed. With
            // none in flight, every earlier wake has landed, and the gate
            // answers from a row read after them.
            if pplx_space_public_operation_store::claim_queue::wakes_ahead(
                &self.pool,
                operation.org_id,
                target_id,
                operation.id.as_uuid(),
            )
            .await?
            {
                return Err(crate::golden_lifecycle::wake_in_flight(sandbox.id).into());
            }
            fresh = fetch_sandbox(&self.pool, sandbox_uuid.into())
                .await?
                .ok_or(SandboxLifecycleExecutionError::SandboxNotFound)?;
            let admitted = native_admission(payload.action, &fresh);
            if admitted == Admission::Gone {
                return Err(SandboxLifecycleExecutionError::SandboxNotFound);
            }
            (&fresh, admitted)
        } else if payload.action == SandboxLifecycleAction::Wake
            && let Some(target_id) = operation.target_id.as_deref()
        {
            let ahead = || {
                pplx_space_sandbox_store::lifecycle_lease::supersede::suspends_ahead(
                    &self.pool,
                    sandbox.id,
                    operation.org_id,
                    target_id,
                    pplx_space_public_api::PUBLIC_OPERATION_ID_PREFIX,
                    Some(operation.id.as_uuid()),
                )
            };
            let (queued, unopened, running, epoch) = ahead().await?;
            fresh = fetch_sandbox(&self.pool, sandbox_uuid.into())
                .await?
                .ok_or(SandboxLifecycleExecutionError::SandboxNotFound)?;
            let (still_queued, still_unopened, still_running, epoch_after) = ahead().await?;
            // Held open by a suspend ahead of the wake, not by another's.
            let held_open = fresh.lifecycle == SandboxLifecycle::Suspending.as_str()
                && !unopened
                && !still_unopened;
            if queued
                || still_queued
                || epoch != epoch_after
                || (!held_open && (running || still_running))
            {
                return Err(crate::golden_lifecycle::suspend_in_flight(sandbox.id, true).into());
            }
            let admitted = native_admission(payload.action, &fresh);
            if admitted == Admission::Gone {
                return Err(SandboxLifecycleExecutionError::SandboxNotFound);
            }
            (&fresh, admitted)
        } else {
            (sandbox, admitted)
        };
        let caller = OperationCaller::of(operation, &payload);
        // A `started` row whose suspend is still uploading isn't running:
        // a user's wake or resume that settles (see
        // [`OperationCaller::settles_pending_suspend`]) waits for the row to
        // move on, resumes a VM it left paused in place on its pod, or finds
        // it proven running, instead of answering it already running.
        let settled = if caller.settles_pending_suspend(payload.action) {
            // A wake, which never starts a sandbox (admission refuses a
            // wake of a stopped one), also waits out a paused row's upload:
            // a drain that began while the wake was queued may tear the VM
            // down before its snapshot is durable.
            let paused_too = payload.action == SandboxLifecycleAction::Wake;
            // A wake that restores first raises the priority of the upload
            // it restores from, unwaited.
            if paused_too && matches!(sandbox.lifecycle.as_str(), "suspended" | "restoring") {
                self.controller
                    .promote_committed_suspend(&self.pool, sandbox.id)
                    .await;
            }
            self.controller
                .settle_pending_suspend(&self.pool, sandbox, paused_too)
                .await?
        } else {
            None
        };
        let paused_in_place = settled.as_ref().is_some_and(|(_, proof)| {
            *proof == Some(pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Paused)
        });
        let sandbox = settled.as_ref().map_or(sandbox, |(fresh, _)| fresh);
        // The gate answers again from the row the settle handed back: a
        // delete accepted while it waited is not found, and a row it moved
        // is admitted where it now rests.
        let admitted = if settled.is_some() {
            native_admission(payload.action, sandbox)
        } else {
            admitted
        };
        if admitted == Admission::Gone {
            return Err(SandboxLifecycleExecutionError::SandboxNotFound);
        }
        // A user's wake past the fence records so on this attempt, so a
        // waiter whose budget ends answers from that record whether the
        // wake is converging (the recoverable timeout) or still held by a
        // suspend (in progress), not from what the row looks like then. A
        // row still `suspending` has not let the wake past: it runs beside
        // the open suspend, which may yet hold it, so nothing is recorded
        // here; once the wake's restore supersedes the captured suspend the
        // row itself shows it under the wake's key, which the waiter reads
        // as passed, and until then it answers in progress. A write that fails leaves the
        // waiter answering in progress too, which a retry joins. A write the
        // claim fence refuses means another claimant owns the operation, so
        // this attempt stops before any side effect.
        if past_suspend_fence(payload.action, &caller, &sandbox.lifecycle) {
            match pplx_space_public_operation_store::operations::record_fence_passed(
                &self.pool,
                operation.id.as_uuid(),
                operation.claim_generation,
            )
            .await
            {
                Ok(true) => {}
                Ok(false) => return Err(SandboxLifecycleExecutionError::ClaimLost),
                Err(error) => tracing::warn!(
                    operation_id = %operation.id,
                    %error,
                    "failed to record a wake past the suspend fence"
                ),
            }
        }
        let current_state = public_lifecycle_state(&sandbox.lifecycle)?;
        // A repair of a `started` row whose runtime its caller couldn't
        // reach runs the wake, which brings the runtime back.
        let repairs = payload.repair && sandbox.lifecycle == SandboxLifecycle::Started.as_str();
        if admitted == Admission::Done && !paused_in_place && !repairs {
            record_external_lifecycle_timestamp(
                &self.pool,
                sandbox_uuid.into(),
                external_lifecycle_timestamp_for_action(payload.action, None),
            )
            .await?;
            return Ok(lifecycle_success_result(
                payload.sandbox_id,
                payload.action,
                current_state,
                serde_json::json!({
                    "ok": true,
                    "action": payload.action.as_str(),
                    "sandbox_id": payload.sandbox_id.to_string(),
                    "already_completed": true,
                }),
                "sandbox lifecycle action already completed",
            ));
        }
        if admitted == Admission::Invalid {
            let lifecycle = sandbox.lifecycle.trim().parse::<SandboxLifecycle>().ok();
            // A pause of a row with no resident VM answers not running, as
            // on main. Any other action that doesn't run from the row's
            // lifecycle, and any action on a legacy `created` row, fails for
            // good with the admission gate's `412`, as the controller's own
            // refusal of it does.
            if payload.action == SandboxLifecycleAction::Pause
                && lifecycle != Some(SandboxLifecycle::Created)
            {
                return Err(SandboxLifecycleExecutionError::NotRunning {
                    sandbox_id: payload.sandbox_id,
                    action: payload.action,
                    state: current_state,
                });
            }
            let action = sandbox_action(payload.action)?;
            if let Some(error) = crate::golden_lifecycle::admission::refusal(
                sandbox.id,
                action,
                Admission::Invalid,
                lifecycle,
            ) {
                return Err(error.into());
            }
        }
        if payload.action == SandboxLifecycleAction::Rollback {
            admit_user_lifecycle(sandbox_uuid.into(), UserLifecycleRequest::Rollback);
            let rollback = payload
                .rollback
                .ok_or(SandboxLifecycleExecutionError::MissingRollbackRequest)?;
            if rollback.snapshot_name.trim().is_empty() {
                return Err(SandboxLifecycleExecutionError::MissingRollbackSnapshotName);
            }
            let auto_restart = rollback.auto_restart;
            if auto_restart {
                // Record activation intent before dispatching rollback so a
                // transient DB failure aborts before the destructive RPC runs
                // and never triggers a post-rollback replay.
                record_external_lifecycle_timestamp(
                    &self.pool,
                    sandbox_uuid.into(),
                    Some(ExternalLifecycleTimestamp::Activated),
                )
                .await?;
            }
            let body = self
                .controller
                .rollback(
                    &self.pool,
                    sandbox,
                    sandbox_uuid.into(),
                    rollback.snapshot_name,
                    auto_restart,
                )
                .await?;
            if !auto_restart {
                // Rollback has no already-completed short-circuit; once the
                // controller acknowledges it, do not requeue the operation on a
                // transient timestamp write failure.
                record_post_rollback_stop_timestamp(&self.pool, sandbox_uuid.into()).await;
            }
            let updated = fetch_sandbox(&self.pool, sandbox_uuid.into()).await?;
            let state = updated
                .as_ref()
                .map(|sandbox| public_lifecycle_state(&sandbox.lifecycle))
                .transpose()?
                .unwrap_or(SandboxLifecycleState::Deleted);
            return Ok(lifecycle_success_result(
                payload.sandbox_id,
                payload.action,
                state,
                body,
                "sandbox rollback completed",
            ));
        }
        // The system's wake answers to the sandbox's wake policy whichever
        // runtime call it makes, a resident resume included.
        let implicit = if caller == OperationCaller::System {
            let activity = implicit_wake_activity(payload.wake_activity);
            if !activity.allows_implicit_wake(&sandbox.auto_lifecycle) {
                return Err(SandboxLifecycleExecutionError::ImplicitWakeNotAllowed);
            }
            Some(activity)
        } else {
            None
        };
        let controller_action = if let Some(activity) = implicit {
            SandboxAction::ImplicitWake(activity)
        } else {
            sandbox_action(payload.action)?
        };
        let timestamp = external_lifecycle_timestamp_for_action(payload.action, None);
        if timestamp == Some(ExternalLifecycleTimestamp::Activated) {
            // Record activation intent before dispatching Start/Wake/Restore so
            // a transient DB failure aborts before transitioning the sandbox.
            // A wake that joins a restore already in flight only warns on
            // a failed stamp: the restore it joins recorded its own.
            let stamped =
                record_external_lifecycle_timestamp(&self.pool, sandbox_uuid.into(), timestamp)
                    .await;
            match stamped {
                Err(error) if sandbox.lifecycle == SandboxLifecycle::Restoring.as_str() => {
                    tracing::warn!(
                        sandbox_id = %sandbox_uuid,
                        %error,
                        "failed to record external sandbox activation timestamp while joining in-flight restore"
                    );
                }
                stamped => stamped?,
            }
        }
        let body = if paused_in_place {
            // The resident resume a connect runs, fenced to the row's
            // execution generation, not a fresh activation.
            self.controller
                .resume_paused_in_place(
                    &self.pool,
                    sandbox,
                    caller.metric_identity(payload.action),
                    caller.activation_client(),
                    crate::controllers::sandbox::IfResidentGone::for_action(payload.action),
                    matches!(
                        controller_action,
                        SandboxAction::Wake | SandboxAction::ImplicitWake(_)
                    ),
                    std::time::Instant::now(),
                )
                .await?;
            serde_json::json!({
                "ok": true,
                "action": payload.action.as_str(),
                "sandbox_id": payload.sandbox_id.to_string(),
                "resumed_in_place": true,
            })
        } else {
            self.controller
                .action(
                    &self.pool,
                    sandbox_uuid.into(),
                    Some(sandbox),
                    caller.metric_identity(payload.action),
                    controller_action,
                    None,
                    caller.activation_client(),
                )
                .await?
        };
        if timestamp == Some(ExternalLifecycleTimestamp::Stopped) {
            record_external_lifecycle_timestamp(&self.pool, sandbox_uuid.into(), timestamp).await?;
        }
        let updated = fetch_sandbox(&self.pool, sandbox_uuid.into()).await?;
        let state = updated
            .as_ref()
            .map(|sandbox| public_lifecycle_state(&sandbox.lifecycle))
            .transpose()?
            .unwrap_or(SandboxLifecycleState::Deleted);

        Ok(lifecycle_success_result(
            payload.sandbox_id,
            payload.action,
            state,
            body,
            "sandbox lifecycle action dispatched",
        ))
    }
}

/// How long a Native create waits for its guest to answer. One that does not
/// answer in time still succeeds with the sandbox `running`, and the first
/// call waits for the guest, as every Native create did before it waited. A
/// cold create holds a dispatcher execution slot while it waits, so this stays
/// well below the 30 s an ECW create may wait.
pub(crate) const NATIVE_CREATE_COMMAND_READY_WAIT: std::time::Duration =
    std::time::Duration::from_secs(5);

pub(crate) fn controller_create_request(
    request: pplx_space_public_api::CreateSandboxRequest,
    node_pool: Option<NodePoolName>,
) -> ControllerCreateSandboxRequest {
    let resources = request
        .resources
        .unwrap_or(pplx_space_public_api::SandboxResources {
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
        });
    ControllerCreateSandboxRequest {
        name: request.name,
        template: Some(request.template),
        runtime: request.runtime.map(|runtime| runtime.alias().to_string()),
        boot_mode: None,
        env: request.env,
        metadata: controller_metadata(request.metadata),
        vcpu: resources.vcpu,
        memory_mib: resources.memory_mib,
        disk_mib: resources.disk_mib,
        file_changes: None,
        auto_lifecycle: request.auto_lifecycle,
        // The operation succeeds once the guest answers, so a client that
        // waited for it can run a command or a file call at once, as an ECW
        // create answers. The pinned sandbox ID keeps this from adopting a
        // warm-pool slot, which only the admission-time claim does.
        wait_until_ready: true,
        command_ready_wait: Some(NATIVE_CREATE_COMMAND_READY_WAIT),
        network_policy: request.network_policy,
        guest_config: request.guest_config,
        // Placement pin carried from the operator (admin) create surface; the
        // public API never sets it.
        node_pool,
        gpu_count: None,
        gpu_queue_name: None,
        gpu_priority_class: None,
    }
}

fn controller_update_request(
    request: PublicUpdateSandboxRequest,
    legacy_guest_config: Option<pplx_space_guest_config::GuestConfigPatch>,
) -> ControllerUpdateSandboxRequest {
    let resources = request
        .resources
        .unwrap_or(pplx_space_public_api::SandboxResources {
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
        });
    ControllerUpdateSandboxRequest {
        metadata: request.metadata.map(controller_metadata),
        vcpu: resources.vcpu,
        memory_mib: resources.memory_mib,
        pids_max: None,
        auto_lifecycle: request.auto_lifecycle,
        network_policy: request.network_policy.map(|patch| match patch {
            PublicSandboxNetworkPolicyPatch::Set { policy } => {
                ControllerSandboxNetworkPolicyPatch::Set { policy }
            }
            PublicSandboxNetworkPolicyPatch::InheritTemplateDefault => {
                ControllerSandboxNetworkPolicyPatch::InheritTemplateDefault
            }
        }),
        guest_config: legacy_guest_config,
    }
}

fn controller_metadata(metadata: pplx_space_public_api::PublicSandboxMetadata) -> SandboxMetadata {
    metadata
        .into_iter()
        .map(|(key, value)| {
            let value = match value {
                pplx_space_public_api::PublicSandboxMetadataValue::String(value) => {
                    ControllerSandboxMetadataValue::String(value)
                }
                pplx_space_public_api::PublicSandboxMetadataValue::Number(value) => {
                    ControllerSandboxMetadataValue::Number(value)
                }
                pplx_space_public_api::PublicSandboxMetadataValue::Bool(value) => {
                    ControllerSandboxMetadataValue::Bool(value)
                }
            };
            (key, value)
        })
        .collect()
}

async fn fetch_actor(
    db: &Db,
    user_id: UserId,
    org_id: OrgId,
) -> Result<User, CreateSandboxExecutionError> {
    let actor = pplx_space_accounts_store::users::organization_user(db, org_id, user_id).await?;
    actor.ok_or(CreateSandboxExecutionError::ActorNotFound)
}

/// A private copy of `crate::controllers::materialize_owner_error`, so this
/// module can leave the crate; change both together until one is deleted.
fn materialize_owner_error(error: MaterializeOwnerError) -> ControllerError {
    db_contention_error(error.context(), error.database_error())
}

pub(crate) fn create_success_result(
    sandbox_id: PublicSandboxId,
    lifecycle: SandboxLifecycle,
    progress_message: &'static str,
) -> PublicOperationExecutionResult {
    PublicOperationExecutionResult::succeeded(
        progress_message,
        PublicOperationResult::Sandbox(PublicSandboxOperationResult {
            sandbox_id,
            state: SandboxLifecycleState::from(lifecycle),
            action: None,
            controller_response: None,
        }),
    )
}

/// Accept only existing-row states that prove the sandbox was dispatched or
/// progressed beyond creation. Ambiguous failure/cleanup states count as
/// retries so the operation can never claim success for a sandbox that did not
/// finish creating. The explicit match makes new lifecycle variants fail to
/// compile until their create-operation disposition is chosen deliberately.
/// The progress message of a create attempt that found an earlier
/// attempt's create still open: the wait, followed by the earlier attempt's
/// reason, kept as is when it's already such a wait.
fn earlier_create_open_message(earlier: Option<&str>) -> String {
    match earlier {
        Some(earlier) if earlier.starts_with(EARLIER_CREATE_OPEN) => earlier.to_owned(),
        Some(earlier) if !earlier.is_empty() => {
            format!("{EARLIER_CREATE_OPEN}; it last reported: {earlier}")
        }
        _ => EARLIER_CREATE_OPEN.to_owned(),
    }
}

/// The start of [`earlier_create_open_message`]'s message.
const EARLIER_CREATE_OPEN: &str =
    "waiting for an earlier attempt's create of this sandbox to finish";

fn ensure_existing_row_confirms_create(
    active_node_id: Option<NodeId>,
    lifecycle: SandboxLifecycle,
) -> Result<(), CreateSandboxExecutionError> {
    match lifecycle {
        SandboxLifecycle::Creating if active_node_id.is_none() => Err(
            CreateSandboxExecutionError::ExistingRowNotCreateSuccess(lifecycle),
        ),
        // A legacy `created` row is a create that never finished, which the
        // reconciler discards: a retried create doesn't confirm it.
        SandboxLifecycle::Created
        | SandboxLifecycle::Deleting
        | SandboxLifecycle::Quarantined
        | SandboxLifecycle::Failed => Err(
            CreateSandboxExecutionError::ExistingRowNotCreateSuccess(lifecycle),
        ),
        SandboxLifecycle::Creating
        | SandboxLifecycle::Starting
        | SandboxLifecycle::Started
        | SandboxLifecycle::Restoring
        | SandboxLifecycle::Pausing
        | SandboxLifecycle::Paused
        | SandboxLifecycle::Resuming
        | SandboxLifecycle::Suspending
        | SandboxLifecycle::Suspended
        | SandboxLifecycle::Stopping
        | SandboxLifecycle::Stopped
        | SandboxLifecycle::Checkpointing => Ok(()),
    }
}

fn lifecycle_success_result(
    sandbox_id: PublicSandboxId,
    action: SandboxLifecycleAction,
    state: SandboxLifecycleState,
    controller_response: serde_json::Value,
    progress_message: &'static str,
) -> PublicOperationExecutionResult {
    PublicOperationExecutionResult::succeeded(
        progress_message,
        PublicOperationResult::Sandbox(PublicSandboxOperationResult {
            sandbox_id,
            state,
            action: Some(action),
            controller_response: Some(controller_response),
        }),
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExternalLifecycleTimestamp {
    Stopped,
    Activated,
}

fn external_lifecycle_timestamp_for_action(
    action: SandboxLifecycleAction,
    rollback_auto_restart: Option<bool>,
) -> Option<ExternalLifecycleTimestamp> {
    match action {
        SandboxLifecycleAction::Stop | SandboxLifecycleAction::Kill => {
            Some(ExternalLifecycleTimestamp::Stopped)
        }
        SandboxLifecycleAction::Start
        | SandboxLifecycleAction::Wake
        | SandboxLifecycleAction::Restore => Some(ExternalLifecycleTimestamp::Activated),
        SandboxLifecycleAction::Rollback => Some(if rollback_auto_restart.unwrap_or(false) {
            ExternalLifecycleTimestamp::Activated
        } else {
            ExternalLifecycleTimestamp::Stopped
        }),
        SandboxLifecycleAction::Pause
        | SandboxLifecycleAction::Resume
        | SandboxLifecycleAction::Suspend
        | SandboxLifecycleAction::Checkpoint
        | SandboxLifecycleAction::EnableSnapshots
        | SandboxLifecycleAction::DisableSnapshots
        | SandboxLifecycleAction::Delete => None,
    }
}

async fn record_external_lifecycle_timestamp(
    db: &Db,
    sandbox_id: SandboxId,
    timestamp: Option<ExternalLifecycleTimestamp>,
) -> Result<(), DbError> {
    match timestamp {
        Some(ExternalLifecycleTimestamp::Stopped) => {
            pplx_space_sandbox_store::external_lifecycle_timestamps::record_external_stopped(
                db, sandbox_id,
            )
            .await?;
        }
        Some(ExternalLifecycleTimestamp::Activated) => {
            pplx_space_sandbox_store::external_lifecycle_timestamps::record_external_activated(
                db, sandbox_id,
            )
            .await?;
        }
        None => {}
    }
    Ok(())
}

async fn record_post_rollback_stop_timestamp(db: &Db, sandbox_id: SandboxId) {
    if let Err(error) = record_external_lifecycle_timestamp(
        db,
        sandbox_id,
        Some(ExternalLifecycleTimestamp::Stopped),
    )
    .await
    {
        tracing::warn!(
            sandbox_id = %sandbox_id,
            error = %error,
            "failed to record external sandbox stop timestamp after rollback; continuing without requeuing rollback"
        );
    }
}

/// What the admission gate answers for `action` on `sandbox`, the row the
/// operation read. A rollback isn't a lifecycle operation, so only an
/// accepted delete refuses it here; an action or a row this release can't
/// read is left to run, and its own path answers.
fn native_admission(action: SandboxLifecycleAction, sandbox: &crate::models::Sandbox) -> Admission {
    use crate::golden_lifecycle::admission::{request_for, seen_facts};
    let Some(facts) = seen_facts(sandbox) else {
        return Admission::Allowed;
    };
    match sandbox_action(action).ok().and_then(request_for) {
        Some(request) => admission::admit(request, &facts),
        None => match admission::admit(Request::Op(GoldenOperation::Delete), &facts) {
            Admission::Gone => Admission::Gone,
            _ => Admission::Allowed,
        },
    }
}

/// A native wake operation with no actor is the system's wake for a session
/// (`create_or_join_active_sandbox_wake`): no caller asked for it, so it runs
/// only while the sandbox's wake policy, read now, still lets the session's
/// activity wake it (see [`implicit_wake_activity`]). Nothing else creates one,
/// with one exception: `public_operations.actor_user_id` is `ON DELETE SET
/// NULL`, so a caller's queued `:wake` whose user is deleted before it runs is
/// recognized here too, and refused if the policy forbids a command wake; no
/// caller remains to want it. A controller without this check runs it as the
/// plain `:wake` the policy allowed at enqueue. A caller's `:wake` joins the
/// system's wake only while it is queued, giving it that caller as its actor,
/// so the claim that takes it reads that actor and it runs as their `:wake`.
fn is_implicit_wake(operation: &ClaimedPublicOperation, action: SandboxLifecycleAction) -> bool {
    action == SandboxLifecycleAction::Wake
        && operation.kind == OperationKind::WakeSandbox
        && operation.api_product == ApiProduct::Native
        && operation.actor_user_id.is_none()
}

/// The activity the system's wake is judged for when it runs: the one it
/// records, or, for a wake without one, a command. Such a wake was queued by
/// an API from before the field or with [`IMPLICIT_WAKE_ACTIVITY_ENV`] off,
/// and an executor from before the field runs it by the command rule too, so
/// no wake an older executor would run is refused here.
fn implicit_wake_activity(recorded: Option<ImplicitWakeActivity>) -> ExecutionActivityKind {
    recorded.map_or(ExecutionActivityKind::Command, ExecutionActivityKind::from)
}

/// Whom a lifecycle operation acts for, read from the surface that recorded
/// it: the activation it charges and the metric identity it reports under.
/// The one place a product changes how the shared executor runs an action.
#[derive(Debug, Clone, PartialEq, Eq)]
enum OperationCaller {
    /// A caller's native operation, or an operator's.
    Native,
    /// An ECW caller's, with the `X-Client-ID` it sent (its activation
    /// client) and the metric tags its route resolved for it.
    Ecw {
        client_id: Option<String>,
        metric_client_id: Option<String>,
        metric_client_class: Option<String>,
    },
    /// The system's wake for a session ([`is_implicit_wake`]), which acts
    /// for the sandbox's recorded client.
    System,
}

impl OperationCaller {
    fn of(operation: &ClaimedPublicOperation, payload: &SandboxLifecycleOperationPayload) -> Self {
        match operation.api_product {
            ApiProduct::Ecw => Self::Ecw {
                client_id: payload.client_id.clone(),
                metric_client_id: payload.metric_client_id.clone(),
                metric_client_class: payload.metric_client_class.clone(),
            },
            _ if is_implicit_wake(operation, payload.action) => Self::System,
            ApiProduct::Native | ApiProduct::Admin => Self::Native,
        }
    }

    /// Whether this caller's `action` waits out a `started` row's pending
    /// suspend before it runs: a user's wake or resume does, whichever
    /// product recorded it. The system's implicit wake keeps its own
    /// runtime call.
    fn settles_pending_suspend(&self, action: SandboxLifecycleAction) -> bool {
        matches!(
            action,
            SandboxLifecycleAction::Wake | SandboxLifecycleAction::Resume
        ) && *self != Self::System
    }

    fn activation_client(&self) -> pplx_space_substrate::ActivationClient {
        match self {
            Self::Native => pplx_space_substrate::ActivationClient::Native,
            Self::System => pplx_space_substrate::ActivationClient::Inherit,
            Self::Ecw { client_id, .. } => pplx_space_substrate::ActivationClient::Client(
                pplx_space_accounts::ClientId::from_header(client_id.as_deref()),
            ),
        }
    }

    /// ECW names its verbs as the E2B wire does: a suspend is its `pause`
    /// and a wake its `connect`.
    ///
    /// An ECW caller's identity carries the client tags its route stamped
    /// on the same series, as the route resolved them: the class
    /// `SPACE_API_CLIENT_CLASSES` maps its `X-Client-ID` to (`other` when
    /// absent), and the allowlisted, bounded ID (`unknown` for any other
    /// caller).
    fn metric_identity(&self, action: SandboxLifecycleAction) -> SandboxApiMetricIdentity {
        match self {
            Self::Ecw {
                metric_client_id,
                metric_client_class,
                ..
            } => SandboxApiMetricIdentity::ecw(match action {
                SandboxLifecycleAction::Suspend => "pause",
                SandboxLifecycleAction::Wake => "connect",
                action => action.as_str(),
            })
            .with_client_class(
                metric_client_class
                    .as_deref()
                    .and_then(|class| class.parse().ok())
                    .unwrap_or(crate::metrics::sandbox::api::ClientClass::Other),
            )
            .with_client_id(persisted_client_id_tag(metric_client_id.as_deref())),
            Self::Native | Self::System => SandboxApiMetricIdentity::native(action.as_str()),
        }
    }
}

/// Whether an attempt of `action` from `caller`, admitted on a row in
/// `lifecycle` once every pending suspend it settles has settled, is past the
/// suspend fence: a user's wake on a row no suspend still holds open. One
/// beside an open suspend (`suspending`) may yet wait on it.
fn past_suspend_fence(
    action: SandboxLifecycleAction,
    caller: &OperationCaller,
    lifecycle: &str,
) -> bool {
    action == SandboxLifecycleAction::Wake
        && caller.settles_pending_suspend(action)
        && lifecycle != SandboxLifecycle::Suspending.as_str()
}

fn sandbox_action(
    action: SandboxLifecycleAction,
) -> Result<SandboxAction, SandboxLifecycleExecutionError> {
    SandboxAction::try_from(action)
        .map_err(|_| SandboxLifecycleExecutionError::UnsupportedAction(action))
}

fn public_lifecycle_state(
    lifecycle: &str,
) -> Result<SandboxLifecycleState, SandboxLifecycleParseError> {
    Ok(SandboxLifecycleState::from(
        lifecycle.parse::<SandboxLifecycle>()?,
    ))
}

#[derive(Debug, thiserror::Error)]
enum UpdateSandboxExecutionError {
    #[error("invalid update_sandbox operation payload: {0}")]
    InvalidPayload(#[source] serde_json::Error),
    #[error("update_sandbox operation is missing target_id")]
    MissingTargetId,
    #[error(
        "update_sandbox operation target_id '{target_id}' does not match payload sandbox_id '{payload_sandbox_id}'"
    )]
    TargetMismatch {
        target_id: String,
        payload_sandbox_id: PublicSandboxId,
    },
    #[error("update_sandbox operation target belongs to a different org")]
    TargetOrgMismatch,
    #[error("disk_mib is not mutable in place")]
    RequiresRestartResource,
    #[error("sandbox not found")]
    SandboxNotFound,
    #[error("unknown sandbox lifecycle: {0}")]
    UnknownLifecycle(#[from] SandboxLifecycleParseError),
    #[error("database error: {0}")]
    Sql(#[from] DbError),
    #[error("sandbox update failed: {0}")]
    Controller(#[from] ControllerError),
}

impl UpdateSandboxExecutionError {
    fn into_result(self, operation: &ClaimedPublicOperation) -> PublicOperationExecutionResult {
        match self {
            Self::InvalidPayload(_)
            | Self::MissingTargetId
            | Self::TargetMismatch { .. }
            | Self::TargetOrgMismatch
            | Self::RequiresRestartResource
            | Self::UnknownLifecycle(_) => PublicOperationExecutionResult::failed(
                "sandbox update operation is invalid",
                PublicErrorCode::InvalidRequest,
                terminal_error_json(operation, self.to_string()),
            ),
            Self::SandboxNotFound => PublicOperationExecutionResult::failed(
                "sandbox not found",
                PublicErrorCode::NotFound,
                terminal_error_json(operation, self.to_string()),
            ),
            Self::Sql(error) => {
                tracing::warn!(
                    operation_id = %operation.id,
                    sandbox_id = operation_sandbox_id(operation),
                    error = %error,
                    "retrying update_sandbox operation after database error"
                );
                PublicOperationExecutionResult::retry(
                    "database unavailable while updating sandbox",
                    CREATE_RETRY_AFTER,
                )
            }
            Self::Controller(error) => controller_error_result(operation, error),
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum SandboxLifecycleExecutionError {
    #[error("invalid sandbox lifecycle operation payload: {0}")]
    InvalidPayload(#[source] serde_json::Error),
    #[error("sandbox lifecycle operation is missing target_id")]
    MissingTargetId,
    #[error(
        "sandbox lifecycle operation target_id '{target_id}' does not match payload sandbox_id '{payload_sandbox_id}'"
    )]
    TargetMismatch {
        target_id: String,
        payload_sandbox_id: PublicSandboxId,
    },
    #[error("sandbox lifecycle operation kind '{operation_kind}' does not match action '{action}'")]
    KindMismatch {
        operation_kind: OperationKind,
        action: SandboxLifecycleAction,
    },
    #[error("sandbox lifecycle operation target belongs to a different org")]
    TargetOrgMismatch,
    #[error("sandbox not found")]
    SandboxNotFound,
    #[error("rollback action is missing rollback request")]
    MissingRollbackRequest,
    #[error("rollback action is missing snapshot_name")]
    MissingRollbackSnapshotName,
    #[error("unsupported sandbox lifecycle action '{0}'")]
    UnsupportedAction(SandboxLifecycleAction),
    #[error("the sandbox's wake policy no longer lets the waiting session's activity wake it")]
    ImplicitWakeNotAllowed,
    #[error("cannot {action} a sandbox that is {state}")]
    NotRunning {
        sandbox_id: PublicSandboxId,
        action: SandboxLifecycleAction,
        state: SandboxLifecycleState,
    },
    #[error("unknown sandbox lifecycle: {0}")]
    UnknownLifecycle(#[from] SandboxLifecycleParseError),
    #[error("the operation's claim passed to another claimant")]
    ClaimLost,
    #[error("database error: {0}")]
    Sql(#[from] DbError),
    #[error("sandbox lifecycle action failed: {0}")]
    Controller(#[from] ControllerError),
}

impl SandboxLifecycleExecutionError {
    fn into_result(self, operation: &ClaimedPublicOperation) -> PublicOperationExecutionResult {
        match self {
            Self::InvalidPayload(_)
            | Self::MissingTargetId
            | Self::TargetMismatch { .. }
            | Self::KindMismatch { .. }
            | Self::TargetOrgMismatch
            | Self::MissingRollbackRequest
            | Self::MissingRollbackSnapshotName
            | Self::UnsupportedAction(_)
            | Self::UnknownLifecycle(_) => PublicOperationExecutionResult::failed(
                "sandbox lifecycle operation is invalid",
                PublicErrorCode::InvalidRequest,
                terminal_error_json(operation, self.to_string()),
            ),
            Self::SandboxNotFound => PublicOperationExecutionResult::failed(
                "sandbox not found",
                PublicErrorCode::NotFound,
                terminal_error_json(operation, self.to_string()),
            ),
            Self::ImplicitWakeNotAllowed => PublicOperationExecutionResult::failed(
                "sandbox wake policy no longer allows this wake",
                PublicErrorCode::Conflict,
                terminal_error_json(operation, self.to_string()),
            ),
            Self::NotRunning {
                sandbox_id,
                ref state,
                ..
            } => {
                let mut terminal_error = terminal_error_json(operation, self.to_string());
                if let Some(fields) = terminal_error.as_object_mut() {
                    for detail in
                        pplx_space_public_api::sandbox_not_running_details(sandbox_id, state)
                    {
                        fields.insert(detail.key, detail.value.into());
                    }
                }
                PublicOperationExecutionResult::failed(
                    "sandbox is not running",
                    PublicErrorCode::Conflict,
                    terminal_error,
                )
            }
            Self::Sql(error) => {
                tracing::warn!(
                    operation_id = %operation.id,
                    sandbox_id = operation_sandbox_id(operation),
                    error = %error,
                    "retrying sandbox lifecycle operation after database error"
                );
                PublicOperationExecutionResult::retry(
                    "database unavailable while applying sandbox lifecycle action",
                    CREATE_RETRY_AFTER,
                )
            }
            // Recorded under a claim no longer this attempt's, so the
            // driver's write is fenced off and the new claimant's stands.
            Self::ClaimLost => PublicOperationExecutionResult::retry(
                "sandbox lifecycle operation claim passed to another claimant",
                CREATE_RETRY_AFTER,
            ),
            // An action the row's lifecycle doesn't run from, whether the
            // admission gate refuses it or its guarded open loses a race.
            Self::Controller(error) if error.status() == StatusCode::PRECONDITION_FAILED => {
                PublicOperationExecutionResult::failed(
                    "sandbox lifecycle precondition failed",
                    PublicErrorCode::FailedPrecondition,
                    terminal_error_json(operation, error.to_string()),
                )
            }
            Self::Controller(error) => {
                // An ECW request waiting inline answers the error as its
                // in-request path did.
                crate::inline_operations::record_inline_cause(std::sync::Arc::new(error.clone()));
                controller_error_result(operation, error)
            }
        }
    }
}

/// Requeues a delete behind a snapshot upload, carrying `conflict`'s error as
/// the one to record if the operation cannot be requeued again.
///
/// The wait is workflow progress, so it spends no attempt. It is spaced like a
/// deferred retry, by how long the delete has `waited`, so a long wait checks
/// about once a minute.
fn waiting_for_snapshot_upload(
    operation: &ClaimedPublicOperation,
    conflict: PublicOperationExecutionResult,
    waited: Duration,
) -> PublicOperationExecutionResult {
    let retry_after = crate::public_operation_driver::deferred_retry_delay(
        operation.id,
        waited,
        SNAPSHOT_UPLOAD_RETRY_AFTER,
    );
    PublicOperationExecutionResult {
        terminal_error_code: conflict.terminal_error_code,
        terminal_error_json: conflict.terminal_error_json,
        ..PublicOperationExecutionResult::workflow_progress(
            "waiting for the snapshot upload to finalize before deleting",
            retry_after,
        )
    }
}

#[derive(Debug, thiserror::Error)]
enum CreateSandboxExecutionError {
    #[error("invalid create_sandbox operation payload: {0}")]
    InvalidPayload(#[source] serde_json::Error),
    #[error("invalid federated create context")]
    InvalidFederatedContext(#[source] crate::fork_operations::ForkFederatedCreateContextError),
    #[error("create_sandbox operation is missing target_id")]
    MissingTargetId,
    #[error(
        "create_sandbox operation target_id '{target_id}' does not match payload sandbox_id '{payload_sandbox_id}'"
    )]
    TargetMismatch {
        target_id: String,
        payload_sandbox_id: PublicSandboxId,
    },
    #[error("create_sandbox operation target belongs to a different org")]
    TargetOrgMismatch,
    #[error("create_sandbox operation has no actor_user_id")]
    MissingActor,
    #[error("create_sandbox operation actor was not found")]
    ActorNotFound,
    #[error(
        "sandbox create's existing row in lifecycle '{0}' does not confirm create success; retrying"
    )]
    ExistingRowNotCreateSuccess(SandboxLifecycle),
    #[error("sandbox create's existing row is held ({0}); retrying")]
    ExistingRowHeld(String),
    #[error("unknown sandbox lifecycle: {0}")]
    UnknownLifecycle(#[from] SandboxLifecycleParseError),
    #[error("database error: {0}")]
    Sql(#[from] DbError),
    #[error("lifecycle lease read failed: {0}")]
    Lease(#[from] pplx_space_sandbox_store::lifecycle_lease::LeaseError),
    #[error("sandbox create failed: {0}")]
    Controller(#[from] ControllerError),
}

impl CreateSandboxExecutionError {
    fn into_result(self, operation: &ClaimedPublicOperation) -> PublicOperationExecutionResult {
        match self {
            Self::InvalidPayload(_)
            | Self::InvalidFederatedContext(_)
            | Self::MissingTargetId
            | Self::TargetMismatch { .. }
            | Self::TargetOrgMismatch
            | Self::MissingActor
            | Self::ActorNotFound
            | Self::UnknownLifecycle(_) => PublicOperationExecutionResult::failed(
                "sandbox create operation is invalid",
                PublicErrorCode::InvalidRequest,
                terminal_error_json(operation, self.to_string()),
            ),
            Self::ExistingRowNotCreateSuccess(lifecycle) => {
                tracing::warn!(
                    operation_id = %operation.id,
                    sandbox_id = operation_sandbox_id(operation),
                    lifecycle = %lifecycle,
                    "existing sandbox row does not confirm create success; retrying create \
                     instead of reporting it as success"
                );
                PublicOperationExecutionResult::retry(
                    Self::ExistingRowNotCreateSuccess(lifecycle).to_string(),
                    CREATE_RETRY_AFTER,
                )
            }
            Self::ExistingRowHeld(reason) => {
                tracing::warn!(
                    operation_id = %operation.id,
                    sandbox_id = operation_sandbox_id(operation),
                    hold = %reason,
                    "existing sandbox row is held; retrying create instead of reporting it as success"
                );
                PublicOperationExecutionResult::retry(
                    Self::ExistingRowHeld(reason).to_string(),
                    CREATE_RETRY_AFTER,
                )
            }
            Self::Sql(error) => {
                tracing::warn!(
                    operation_id = %operation.id,
                    sandbox_id = operation_sandbox_id(operation),
                    error = %error,
                    "retrying create_sandbox operation after database error"
                );
                PublicOperationExecutionResult::retry(
                    "database unavailable while creating sandbox",
                    CREATE_RETRY_AFTER,
                )
            }
            // A row this release can't read may hold a newer release's open
            // operation: never success, so retry.
            Self::Lease(error) => {
                tracing::warn!(
                    operation_id = %operation.id,
                    sandbox_id = operation_sandbox_id(operation),
                    error = %error,
                    "retrying create_sandbox operation after a lease read error"
                );
                PublicOperationExecutionResult::retry(
                    "sandbox lifecycle lease unreadable while creating sandbox",
                    CREATE_RETRY_AFTER,
                )
            }
            Self::Controller(error) => controller_error_result(operation, error),
        }
    }
}

/// `terminal_error.cause` an operation carries while a v2 node drain refuses
/// it, recorded if the driver fails it instead of requeueing it. A `cause`,
/// not a `reason`: the driver's envelope keeps its own `reason`, naming the
/// bound that ended the wait.
pub(crate) const NODE_DRAINING_V2_CAUSE: &str = "node_draining_v2";

/// `terminal_error.reason` of an operation that named a template the caller
/// may use but that has no published release at all.
pub(crate) const TEMPLATE_HAS_NO_RELEASE_REASON: &str = "template_has_no_release";

/// `terminal_error.reason` of an operation that named a template the caller
/// may use, with releases, none of which matches the requested tag or digest
/// and runtime. `terminal_error.message` names what matched nothing.
pub(crate) const TEMPLATE_RELEASE_NOT_FOUND_REASON: &str = "template_release_not_found";

/// The cause a result records when the controller's error was a bare node
/// RPC timeout (408, 504): a reader that speaks another wire (ECW answers it
/// as the SDK's retryable timeout, from the node) translates it from the
/// stored result, whoever ran the operation.
pub(crate) const NODE_RPC_TIMEOUT_CAUSE: &str = "node_rpc_timeout";

/// The cause a result records when the controller's timeout carried a retry
/// hint (a budget-exhausted node RPC, a convergence wait): the same reader
/// answers the SDK's retryable timeout, from the cluster, as the in-request
/// path classified it.
pub(crate) const CONVERGENCE_TIMEOUT_CAUSE: &str = "convergence_timeout";

/// The cause a result records when the controller refused with a 429 (a
/// client's live cap, cluster activation admission): the same reader answers
/// it as its 429, with the requeue's `Retry-After`.
pub(crate) const RATE_LIMITED_CAUSE: &str = "rate_limited";

/// The field a result records, beside its cause, when the controller's
/// refusal proves the attempt reached no node: a waiter may end such an
/// operation without a mutation left to land.
pub(crate) use pplx_space_public_operation_engine::public_operations::REFUSED_BEFORE_DISPATCH;

/// The cause a result records when the golden gate refused it as busy
/// behind an open lifecycle operation: the dispatcher polls it as progress,
/// and an ECW waiter answers the gate's typed `409` as the in-request path
/// did.
pub(crate) const LIFECYCLE_BUSY_CAUSE: &str = "lifecycle_busy";

/// The cause a result records when a wake or a suspend waits out the other
/// kind, requested ahead of it, that refused it before any runtime call: it
/// answers nothing, and only tells a waiter that the attempt dispatched
/// nothing.
pub(crate) const LIFECYCLE_WAIT_CAUSE: &str = "lifecycle_wait";

/// The cause a result records when the controller's error was contention
/// on its own database rows: a retry is waited out, and one the retries
/// ended answers the retryable contention it was, not an internal error.
pub(crate) const LOCK_CONTENDED_CAUSE: &str = "lock_contended";

/// The cause a result records when the controller answered a plain 503 (an
/// outage it expects to pass): retried as before, and one the retries ended
/// still answers its retryable 503 on a wire that speaks it, not an
/// internal error.
pub(crate) const UNAVAILABLE_CAUSE: &str = "unavailable";

/// The cause a result records when the controller's 500 was kept as a
/// failed precondition (a snapshot that can't load): its stored message is
/// the controller's own diagnostics, which a wire that answered the 500
/// generically still redacts.
pub(crate) const INTERNAL_CAUSE: &str = "internal";

fn controller_error_result(
    operation: &ClaimedPublicOperation,
    error: ControllerError,
) -> PublicOperationExecutionResult {
    // A suspend still finalizing, a wake refused for an open suspend, or a
    // wait a step handed back to the dispatcher (`retry_deferral`), is
    // waited out, not a timeout, whatever disposition the substrate gave
    // it: its retry wakes from the outcome.
    let waits = !error.is_lock_contention()
        && error.retry_after_cause() != Some(ControllerRetryAfterCause::SuspendFinalizing)
        && !error.is_refused_behind_lifecycle_operation()
        && !crate::retry_deferral::current().is_some_and(|deferral| deferral.deferred());
    // As the in-request translation tells them apart: a timeout with a
    // retry hint is the cluster's, a bare 408 or 504 the node's.
    let converging = waits && error.retry_after().is_some();
    let timed_out = waits
        && !converging
        && matches!(
            error.status(),
            StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT
        );
    // A 429 is a rate limit whatever hint it carries; its `Retry-After` is
    // the limit's, so it doesn't make it a timeout.
    let rate_limited = error.status() == StatusCode::TOO_MANY_REQUESTS;
    let contended = error.is_lock_contention();
    // A wake's busy answer for an open suspend is waited out, as the
    // suspend's own refusal is, not a refusal before dispatch.
    let busy = error.status() == StatusCode::CONFLICT
        && error.retry_after_cause() == Some(ControllerRetryAfterCause::LifecycleOperationOpen)
        && !error.is_refused_behind_lifecycle_operation();
    let unavailable = error.status() == StatusCode::SERVICE_UNAVAILABLE;
    let internal =
        error.status().is_server_error() && is_non_retryable_create_controller_error(&error);
    // Only a typed refusal proves the attempt reached no node: the gate's
    // busy answer, admission and the live cap, or a backend's own refused
    // before start. A bare 429 (a node's `ResourceExhausted`) may have
    // landed, so it carries its cause but not this proof.
    let waits_behind = error.is_refused_behind_lifecycle_operation_before_dispatch();
    let refused_before_dispatch = busy
        || waits_behind
        || (rate_limited
            && (error.is_cluster_admission_rejection()
                || error.is_live_cap_refusal()
                || error.is_refused_before_start()));
    let retry_after = error.retry_after_header();
    let mut result = controller_error_outcome(operation, error);
    let cause = if rate_limited {
        Some(RATE_LIMITED_CAUSE)
    } else if busy {
        Some(LIFECYCLE_BUSY_CAUSE)
    } else if waits_behind {
        Some(LIFECYCLE_WAIT_CAUSE)
    } else if contended {
        Some(LOCK_CONTENDED_CAUSE)
    } else if converging {
        Some(CONVERGENCE_TIMEOUT_CAUSE)
    } else if timed_out {
        Some(NODE_RPC_TIMEOUT_CAUSE)
    } else if internal {
        Some(INTERNAL_CAUSE)
    } else if unavailable && waits {
        Some(UNAVAILABLE_CAUSE)
    } else {
        None
    };
    if let Some(cause) = cause {
        let terminal_error = result.terminal_error_json.get_or_insert_with(|| {
            serde_json::json!({
                "operation_id": operation.id.to_string(),
                "kind": operation.kind.as_str(),
                "message": result.progress_message.clone(),
            })
        });
        if let Some(fields) = terminal_error.as_object_mut() {
            fields.entry("cause").or_insert_with(|| cause.into());
            if refused_before_dispatch {
                fields.insert(REFUSED_BEFORE_DISPATCH.to_owned(), true.into());
            }
            // A retry the budget ends terminalizes with this record, so a
            // rate limit keeps its hint for the reader that answers it.
            if (rate_limited || cause == UNAVAILABLE_CAUSE)
                && let Some(retry_after) = retry_after
            {
                fields
                    .entry("retry_after_secs")
                    .or_insert_with(|| retry_after.as_secs().max(1).into());
            }
        }
    }
    result
}

fn controller_error_outcome(
    operation: &ClaimedPublicOperation,
    error: ControllerError,
) -> PublicOperationExecutionResult {
    if let Some(retry_after) = error.retry_after_header()
        && error.retry_after_cause() == Some(ControllerRetryAfterCause::PoolSlotRelease)
    {
        // Waiting for the pool to collect a slot holding this create's ID is
        // bounded by the pool's own sweep, so it is progress, not a failure.
        return PublicOperationExecutionResult::workflow_progress(error.to_string(), retry_after);
    }
    if let Some(retry_after) = error.retry_after_header()
        && (error.retry_after_cause() == Some(ControllerRetryAfterCause::LifecycleOperationOpen)
            || error.is_refused_behind_lifecycle_operation())
    {
        // An operation refused as busy by an open one waits for it to close,
        // which usually comes long before a delete's header counts down, so
        // it polls rather than sleep the whole of it. It spends no attempt:
        // the open operation's deadline and the reconciler's takeover bound
        // each refusal, and this operation's own deadline bounds the wait.
        // A kind with no Native deadline (a stop, a start) is deferred
        // instead, which the deferral window from its first claim bounds. A
        // wake refused before dispatch for a suspend ahead of it keeps its
        // `503`, and waits alike.
        let mut busy = PublicOperationExecutionResult::workflow_progress(
            error.to_string(),
            retry_after.min(LIFECYCLE_OPERATION_OPEN_POLL),
        );
        if !crate::public_operation_driver::has_native_deadline(
            operation.api_product,
            operation.kind,
        ) {
            busy.requeue_reason = PublicOperationRequeueReason::RetryDeferred;
        }
        return busy;
    }
    // A wait for the drain to make the sandbox durable routinely outlasts the
    // attempt budget, so it is deferred: it spends no attempt and is bounded
    // instead by the driver's deferral window, and by the kind's age deadline
    // where it has one. A wait for the node's undrain spends the budget. A
    // wait for a suspend to finalize is deferred the same way: its commit or
    // rollback bounds it, and the in-request connect it stands for waited it
    // out on its budget, never on a count of tries.
    let deferred_wait = match error.retry_after_cause() {
        Some(ControllerRetryAfterCause::NodeDrain) => Some((
            PublicOperationRequeueReason::RetryDeferred,
            Some(NODE_DRAINING_V2_CAUSE),
        )),
        Some(ControllerRetryAfterCause::NodeDrainUntilUndrained) => Some((
            PublicOperationRequeueReason::TransientFailure,
            Some(NODE_DRAINING_V2_CAUSE),
        )),
        Some(ControllerRetryAfterCause::SuspendFinalizing) => {
            Some((PublicOperationRequeueReason::RetryDeferred, None))
        }
        _ => None,
    };
    if let Some(retry_after) = error.retry_after_header()
        && let Some((requeue_reason, cause)) = deferred_wait
    {
        // Whichever bound ends the wait records the wait's error, a
        // retryable 503, rather than `internal`.
        let mut terminal_error = terminal_error_json(operation, error.to_string());
        if let Some(cause) = cause
            && let Some(fields) = terminal_error.as_object_mut()
        {
            fields.insert("cause".into(), cause.into());
        }
        return PublicOperationExecutionResult {
            terminal_error_code: Some(PublicErrorCode::ServiceUnavailable),
            terminal_error_json: Some(terminal_error),
            requeue_reason,
            ..PublicOperationExecutionResult::retry(error.to_string(), retry_after)
        };
    }
    if let Some(retry_after) = error.retry_after_header() {
        let result = PublicOperationExecutionResult::retry(error.to_string(), retry_after);
        // A cluster activation admission 429 is backpressure, not a failure:
        // re-queue behind the limiter without burning the retry budget. Key off
        // the admission cause specifically — not the generic 429 status — so an
        // unrelated controller 429 (e.g. a downstream quota) can't get retried
        // forever without ever exhausting the transient-error budget.
        return if error.retry_after_cause()
            == Some(ControllerRetryAfterCause::ClusterActivationAdmission)
        {
            result.with_backpressure()
        } else {
            result
        };
    }

    if let Some(miss) = error.template_release_miss() {
        let (progress, reason) = match miss {
            TemplateReleaseMiss::NoRelease => (
                "template has no published release",
                TEMPLATE_HAS_NO_RELEASE_REASON,
            ),
            TemplateReleaseMiss::NoMatchingRelease => (
                "no template release matches the requested tag or digest and runtime",
                TEMPLATE_RELEASE_NOT_FOUND_REASON,
            ),
        };
        let mut terminal_error = terminal_error_json(operation, error.to_string());
        if let Some(fields) = terminal_error.as_object_mut() {
            fields.insert("reason".into(), reason.into());
        }
        return PublicOperationExecutionResult::failed(
            progress,
            PublicErrorCode::FailedPrecondition,
            terminal_error,
        );
    }

    match error.status() {
        StatusCode::BAD_REQUEST => PublicOperationExecutionResult::failed(
            "sandbox create request is invalid",
            PublicErrorCode::InvalidRequest,
            terminal_error_json(operation, error.to_string()),
        ),
        StatusCode::NOT_FOUND => PublicOperationExecutionResult::failed(
            "sandbox create dependency was not found",
            PublicErrorCode::NotFound,
            terminal_error_json(operation, error.to_string()),
        ),
        StatusCode::CONFLICT => PublicOperationExecutionResult::failed(
            "sandbox create conflicted",
            PublicErrorCode::Conflict,
            terminal_error_json(operation, error.to_string()),
        ),
        StatusCode::PRECONDITION_FAILED => PublicOperationExecutionResult::failed(
            "sandbox create precondition failed",
            PublicErrorCode::FailedPrecondition,
            terminal_error_json(operation, error.to_string()),
        ),
        StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE => {
            PublicOperationExecutionResult::retry(error.to_string(), CREATE_RETRY_AFTER)
        }
        status if status.is_server_error() && is_non_retryable_create_controller_error(&error) => {
            PublicOperationExecutionResult::failed(
                "sandbox create cannot start from the selected template snapshot",
                PublicErrorCode::FailedPrecondition,
                terminal_error_json(operation, error.to_string()),
            )
        }
        status if status.is_server_error() => {
            tracing::warn!(
                operation_id = %operation.id,
                sandbox_id = operation_sandbox_id(operation),
                status = status.as_u16(),
                error = %error,
                "retrying create_sandbox operation after controller error"
            );
            PublicOperationExecutionResult::retry(error.to_string(), CREATE_RETRY_AFTER)
        }
        _ => PublicOperationExecutionResult::failed(
            "sandbox create failed",
            PublicErrorCode::OperationFailed,
            terminal_error_json(operation, error.to_string()),
        ),
    }
}

pub(crate) fn is_non_retryable_create_controller_error(error: &ControllerError) -> bool {
    let message = error.to_string().to_ascii_lowercase();
    message.contains("load snapshot failed")
        && (message.contains("failed to set kvm vcpu xcrs")
            || message.contains("failed to restore vcpus")
            || message.contains("firecracker api put /snapshot/load: 400 bad request"))
}

fn terminal_error_json(operation: &ClaimedPublicOperation, message: String) -> serde_json::Value {
    serde_json::json!({
        "operation_id": operation.id.to_string(),
        "kind": operation.kind.as_str(),
        "message": message,
    })
}

/// What an ECW wake's inline execution answers its waiter for a controller
/// `error`, through the executor's own conversion, for the route's tests.
#[cfg(test)]
pub(crate) async fn ecw_wake_answer_for_test(
    error: ControllerError,
) -> crate::inline_operations::InlineAnswer {
    let sandbox_id = PublicSandboxId::from(SandboxId::new());
    let payload = SandboxLifecycleOperationPayload {
        sandbox_id,
        action: SandboxLifecycleAction::Wake,
        rollback: None,
        wake_activity: None,
        delete_if_idle: None,
        client_id: None,
        metric_client_id: None,
        metric_client_class: None,
        repair: false,
    };
    let operation = ClaimedPublicOperation {
        id: pplx_space_public_api::OperationId::new(),
        org_id: OrgId::new(),
        actor_user_id: None,
        api_product: crate::public_operations::ApiProduct::Ecw,
        kind: OperationKind::WakeSandbox,
        target_type: Some(pplx_space_public_api::OperationTargetType::Sandbox),
        target_id: Some(sandbox_id.to_string()),
        payload: payload.into_json(),
        attempts: 1,
        claim_generation: 1,
        traceparent: None,
        age_at_first_claim_secs: None,
    };
    let converted =
        async { SandboxLifecycleExecutionError::Controller(error).into_result(&operation) };
    let (result, cause) = crate::inline_operations::with_inline_cause(converted).await;
    crate::inline_operations::InlineAnswer {
        result: result.into(),
        cause,
    }
}

pub(crate) mod inline;

#[cfg(test)]
mod golden_tests;
#[cfg(test)]
mod tests;
