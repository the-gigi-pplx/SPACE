use std::time::Duration;

use subtle::ConstantTimeEq;
use time::OffsetDateTime;
use tonic::{Code, Request, Status};
use uuid::Uuid;

use crate::metrics::internal_api::EcwCredentialVerificationResult;
use pplx_space_accounts::{NodeId, OrgId};
use pplx_space_api_route::SpaceApiRoutePurpose;
use pplx_space_api_route::{
    ed25519::SpaceApiRouteEd25519Authority, ed25519::SpaceApiRouteEd25519Token,
    ed25519::insert_space_api_route_ed25519_token,
};
use pplx_space_cluster_trigger_queue::{
    QueuedRefConflict, enqueue_triggers_tx, queue_node_reconcile_refs,
};
use pplx_space_common_grpc::RetryableNotReady;
use pplx_space_ecw_credential::{EcwCredentialKeyring, EcwCredentialKind, EcwCredentialMatch};
use pplx_space_golden_lifecycle::admission::{Access, AccessAdmission, Facts, admit_access};
use pplx_space_golden_lifecycle::graph::OperationKind;
use pplx_space_k8s_ids::PodUid;
use pplx_space_network_roles::GuestPort;
use pplx_space_node_api_client::WorkerApiClient;
use pplx_space_node_api_client::proto::ImplicitWakeActivity;
use pplx_space_node_model::NodeManagedBy;
use pplx_space_postgres_pool::{Db, Tx};
use pplx_space_public_api::SessionKind;
use pplx_space_rpc_auth::DataPlaneSessionRefreshAuthority;
use pplx_space_rpc_status_protocol::sandbox_service_route_not_ready_status;
use pplx_space_sandbox_model::{
    EcwCredentialEpoch, ExecutionGeneration, RouteGeneration, SandboxActivationAttemptId,
    SandboxId, SandboxLifecycle,
};
use pplx_space_sandbox_store as sandbox_store;
use pplx_space_sbx_mgr_client::proto::SpacedWaitReadyRequest;
use pplx_space_state_reconciliation::{ReconcileReason, ReconcileRef};

use crate::proto::{
    BindDataPlaneSessionProcessRequest, BindDataPlaneSessionProcessResponse,
    DataPlaneBackendEndpoint, DataPlaneReconnectReason, DataPlaneRevocationState,
    DataPlaneRevocationStatus, GetDataPlaneOrgRevocationEpochRequest,
    GetDataPlaneOrgRevocationEpochResponse, GetDataPlaneSessionRevocationStateRequest,
    GetDataPlaneSessionRevocationStateResponse, GetSandboxRuntimeAccessRequest,
    GetSandboxRuntimeAccessResponse, RecordDataPlaneSessionProcessExitedRequest,
    RecordDataPlaneSessionProcessExitedResponse, RecordDataPlaneSessionReconnectRequest,
    RecordDataPlaneSessionReconnectResponse, ResolveDataPlaneSessionRouteRequest,
    ResolveDataPlaneSessionRouteResponse, SandboxRuntimeAccess, SandboxRuntimeAccessDecision,
    SandboxServiceRouteCredentialKind, SandboxServiceRouteKind, SandboxServiceRouteTransport,
    SpaceApiRouteToken as ProtoSpaceApiRouteToken, UnstableResetSandboxServiceRouteRequest,
    UnstableResetSandboxServiceRouteResponse, UnstableResetSandboxServiceRouteResult,
    UnstableResolveSandboxServiceRouteRequest, UnstableResolveSandboxServiceRouteResponse,
};
use crate::route_identity::{SandboxRouteIdentityParts, route_identity_for_signing};
use crate::sandbox_service_ports::{
    SandboxServicePortRouteIdentity, ensure_sandbox_service_port_ingress_path, worker_node_api,
};

mod ecw_authorization;
mod process_binding;
mod revocation;
mod route_rows;
mod route_token;
mod runtime_access;
mod service_route;
mod service_route_reset;
mod session_route;
pub(crate) mod started_recovery;

use ecw_authorization::*;
pub(crate) use process_binding::*;
pub(crate) use revocation::*;
use route_rows::*;
use route_token::*;
pub(crate) use runtime_access::*;
pub(crate) use service_route::*;
pub(crate) use service_route_reset::*;
pub(crate) use session_route::*;

const BACKEND_TRANSPORT_GRPC: &str = "grpc";

fn required(value: &str, field: &str) -> Result<String, Status> {
    let value = value.trim();
    if value.is_empty() {
        return Err(Status::invalid_argument(format!("{field} is required")));
    }
    Ok(value.to_string())
}

fn optional(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
}

#[cfg(test)]
mod tests;

fn activation_may_repair(ingress: bool, error: &Status) -> bool {
    ingress
        && matches!(
            error.code(),
            Code::Unavailable | Code::FailedPrecondition | Code::NotFound | Code::Aborted
        )
}

/// Whether the runtime-access decision reads the lease's open delete
/// (`SPACE_ECW_SHARED_CORE_FILES_EXEC`, off by default, read once): with it
/// on, a sandbox whose delete was accepted answers as a `deleting` one does
/// before the row moves there. Off, the decision reads the lifecycle alone,
/// as it always has. The one accessor the data plane's admission reads.
pub(crate) fn files_exec_reads_open_delete() -> bool {
    static ON: std::sync::LazyLock<bool> =
        std::sync::LazyLock::new(|| pplx_space_env_vars::env_flag_var(FILES_EXEC_ENV, false));
    *ON
}

/// The switch [`files_exec_reads_open_delete`] reads.
pub(crate) const FILES_EXEC_ENV: &str = "SPACE_ECW_SHARED_CORE_FILES_EXEC";

/// What the shared admission gate answers a data-plane file or process
/// access to a sandbox in `lifecycle`: `settling` when it reached `started`
/// within [`POST_WAKE_LISTENER_REBIND_GRACE_SECS`], and `open_delete` when
/// the lease holds an accepted delete the caller reads.
fn data_plane_admission(
    lifecycle: SandboxLifecycle,
    settling: bool,
    open_delete: bool,
) -> AccessAdmission {
    admit_access(
        Access::Files,
        &Facts {
            settling,
            open: open_delete.then_some(OperationKind::Delete),
            ..Facts::resting(lifecycle)
        },
    )
}

/// A data-plane route's refusal, from what admission answers the sandbox
/// it resolves to; `ingress` for a service port or protocol route.
///
/// No route resolves to a sandbox that is `restoring`: its restore can
/// still fail and be rolled back, and the rollback retires the execution
/// and deletes its pod, discarding whatever it served. The resolvers turn
/// this refusal into a wait on the restore through the activation owner,
/// then retry, and return it (retryable `Unavailable`) when the restore
/// didn't reach `started` in their budget. That answer is by design while a
/// restore runs, so it is marked [`RetryableNotReady`] and the gRPC trace
/// layers on both sides log it below error. An ingress route needs the
/// guest running; any other resolves wherever it is placed.
fn refuse_route(lifecycle: SandboxLifecycle, ingress: bool) -> Result<(), RouteRefusal> {
    match data_plane_admission(lifecycle, false, false) {
        AccessAdmission::Converging(SandboxLifecycle::Restoring) => Err(RouteRefusal::Restoring(
            RetryableNotReady.mark(sandbox_service_route_not_ready_status(
                Code::Unavailable,
                "sandbox is restoring; retry once the restore completes",
            )),
        )),
        AccessAdmission::Allowed => Ok(()),
        _ if ingress => Err(RouteRefusal::NotStarted(
            sandbox_service_route_not_ready_status(
                Code::FailedPrecondition,
                "sandbox execution is not started",
            ),
        )),
        _ => Ok(()),
    }
}

/// Why [`refuse_route`] refused, each with its status.
#[derive(Debug)]
enum RouteRefusal {
    Restoring(Status),
    NotStarted(Status),
}

impl From<RouteRefusal> for Status {
    fn from(refusal: RouteRefusal) -> Self {
        match refusal {
            RouteRefusal::Restoring(status) | RouteRefusal::NotStarted(status) => status,
        }
    }
}

/// Preparing the existing path is idempotent and sends no application bytes.
/// Reserve at least three quarters of the remaining budget for activation and
/// attachment when the current worker stalls, with a one-second probe ceiling.
async fn prepare_current_ingress_worker(
    deadline: tokio::time::Instant,
    can_activate: bool,
    prepare: impl std::future::Future<Output = Result<(), Status>>,
) -> Result<(), Status> {
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    let budget = if can_activate {
        (remaining / 4).min(Duration::from_secs(1))
    } else {
        remaining
    };
    tokio::time::timeout(budget, prepare)
        .await
        .map_err(|_| Status::unavailable("current ingress worker preparation timed out"))?
}
