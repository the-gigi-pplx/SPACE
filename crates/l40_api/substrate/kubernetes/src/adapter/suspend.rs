//! Suspend flow: tracked generation suspends, polling the node for the suspend
//! outcome, the published artifact, pod-deletion confirmation, and the suspend
//! handoff.

use super::*;
use pplx_space_sandbox_store::lifecycle_lease::CapturedStep;

pub(super) async fn await_suspend_continuation<T, F>(
    task_tracker: &TaskTracker,
    continuation: F,
) -> Result<T, SubstrateError>
where
    T: Send + 'static,
    F: std::future::Future<Output = Result<T, SubstrateError>> + Send + 'static,
{
    // The tracked task outlives its waiter, so it re-enters the caller's
    // golden-lifecycle fencing scope: its lifecycle writes carry the epoch.
    // Its finalize closes the operation in its own statement, and task
    // locals don't cross a spawn, so the waiter carries that close back to
    // its caller's scope: the gate then knows the lease is closed and
    // doesn't try to close it again.
    let fence = pplx_space_fencing_token::handle();
    let (output, released) = task_tracker
        .spawn(pplx_space_fencing_token::enter_releasing(fence, continuation).in_current_span())
        .await
        .map_err(|error| SubstrateError::Failed {
            message: format!("sandbox suspend task stopped unexpectedly: {error}"),
        })?;
    if released {
        pplx_space_fencing_token::mark_released();
    }
    output
}

impl KubernetesSubstrate {
    /// Keep generation-bound suspend finalization alive after its request
    /// waiter disconnects. The tracked task also remains part of graceful
    /// service shutdown, matching the detached restore-leader path. This is
    /// the adapter's [`SubstrateAdapter::suspend_execution`].
    pub(crate) async fn suspend_execution_tracked(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<PublishedLocalArtifact>, SubstrateError> {
        let substrate = self.clone();
        await_suspend_continuation(&self.task_tracker, async move {
            KubernetesSubstrate::suspend_execution(&substrate, sandbox_id).await
        })
        .await
    }

    /// Run a generation-bound suspend in the caller's task, so it stops when
    /// the caller drops it. The adapter's
    /// [`SubstrateAdapter::suspend_execution`] runs this through
    /// [`Self::suspend_execution_tracked`]. Method syntax on a
    /// `KubernetesSubstrate` resolves to this inherent method, not the trait's:
    /// node drain's evacuation suspends that way. Code that means the adapter
    /// operation calls it by path, `SubstrateAdapter::suspend_execution(..)`.
    /// Node drain reaches this method only because it is `pub` and has the
    /// trait method's name: renaming it, or narrowing its visibility so the
    /// cluster controller cannot see it, still compiles and moves drain's
    /// method-syntax call onto the tracked adapter suspend.
    pub async fn suspend_execution(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<PublishedLocalArtifact>, SubstrateError> {
        let suspend_deadline = Instant::now() + self.budgets.suspend_durability;
        SandboxEvent::new(
            sandbox_id,
            SandboxEventType::SuspendRequested,
            SandboxEventSource::Substrate,
        )
        .emit_with(SandboxEventDetails::default());
        let execution = self
            .store
            .active_execution_status(sandbox_id)
            .await?
            .ok_or_else(|| SubstrateError::SandboxNoPod {
                message: "sandbox is not assigned to a pod".to_string(),
            })?;
        let expected_generation =
            ExecutionGeneration::new(execution.generation).map_err(|error| {
                SubstrateError::Failed {
                    message: format!("invalid active Kubernetes execution generation: {error}"),
                }
            })?;
        let expected_pod_uid =
            execution
                .pod_uid
                .clone()
                .ok_or_else(|| SubstrateError::SandboxNoPod {
                    message: "sandbox pod has no Kubernetes UID for suspend retirement".to_string(),
                })?;
        let suspend_claim = self
            .store
            .claim_suspend_execution(sandbox_id, expected_generation, &expected_pod_uid)
            .await?;
        tracing::info!(
            %sandbox_id,
            generation = %expected_generation,
            claim = %suspend_claim,
            "claimed generation-bound Kubernetes suspend"
        );
        let committed_suspend_artifact = match suspend_claim {
            SuspendExecutionClaim::Completed(artifact) => Some(artifact),
            SuspendExecutionClaim::Claimed | SuspendExecutionClaim::Existing => {
                self.store
                    .committed_suspend_artifact(sandbox_id, expected_generation, &expected_pod_uid)
                    .await?
            }
        };
        let node_suspend_artifact = if committed_suspend_artifact.is_some() {
            tracing::info!(
                sandbox_id = %sandbox_id,
                generation = %expected_generation,
                "resuming pod retirement for a committed Kubernetes suspend"
            );
            None
        } else {
            let k8s_node_name =
                execution
                    .k8s_node_name
                    .as_deref()
                    .ok_or_else(|| SubstrateError::Unavailable {
                        message: "sandbox pod is not assigned to a Kubernetes node".to_string(),
                    })?;
            let target = NodeApiTarget {
                managed_by: SpaceNodeManagedBy::Kubernetes,
                role: SpaceNodeRole::Worker,
                direct_endpoint: None,
                substrate_node_id: Some(k8s_node_name),
            };
            let suspend_path_started_at = Instant::now();
            let endpoint_addr = match tokio::time::timeout_at(
                suspend_deadline,
                self.resolve_node_api_endpoint(&target),
            )
            .await
            {
                Err(_) => {
                    return Err(SubstrateError::Timeout {
                        message: format!(
                            "timed out resolving node-api for generation-bound suspend of sandbox {sandbox_id}"
                        ),
                        phase: None,
                    });
                }
                Ok(Err(err)) => {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        k8s_node_name,
                        elapsed_ms = duration_millis_to_u64(suspend_path_started_at.elapsed()),
                        error = %err,
                        "failed to resolve node-api endpoint for Kubernetes sandbox suspend"
                    );
                    return Err(err);
                }
                Ok(Ok(endpoint_addr)) => endpoint_addr,
            };
            let endpoint = match node_api_endpoint(
                &endpoint_addr,
                POD_WORKER_CONNECT_TIMEOUT,
                NODE_RPC_TIMEOUT,
            ) {
                Ok(endpoint) => endpoint,
                Err(err) => {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        k8s_node_name,
                        node_api_endpoint = %endpoint_addr,
                        elapsed_ms = duration_millis_to_u64(suspend_path_started_at.elapsed()),
                        error = %err,
                        "invalid node-api endpoint for Kubernetes sandbox suspend"
                    );
                    return Err(err.into());
                }
            };
            let mut client = match tokio::time::timeout_at(
                suspend_deadline,
                connect_worker(endpoint),
            )
            .await
            {
                Err(_) => {
                    return Err(SubstrateError::Timeout {
                        message: format!(
                            "timed out connecting node-api for generation-bound suspend of sandbox {sandbox_id}"
                        ),
                        phase: None,
                    });
                }
                Ok(Ok(client)) => client,
                Ok(Err(err)) => {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        k8s_node_name,
                        node_api_endpoint = %endpoint_addr,
                        elapsed_ms = duration_millis_to_u64(suspend_path_started_at.elapsed()),
                        error = %err,
                        "failed to connect node-api for Kubernetes sandbox suspend"
                    );
                    return Err(SubstrateError::Unavailable {
                        message: format!("node-api not reachable at {endpoint_addr}: {err}"),
                    });
                }
            };

            let suspend_rpc_started_at = Instant::now();
            let store = self.store.clone();
            let published_artifact = match await_generation_suspend(
                &mut client,
                sandbox_id,
                expected_generation,
                &endpoint_addr,
                suspend_deadline,
                self.budgets.suspend_durability,
                move |artifact| {
                    let store = store.clone();
                    async move { store.record_suspend_captured(sandbox_id, artifact).await }
                },
            )
            .await
            {
                Ok(GenerationSuspendOutcome::Durable(published_artifact)) => Ok(published_artifact),
                // The node can delete the sandbox after its suspend backup
                // finalized (a failed post-suspend cleanup takes the delete
                // path), and then has no artifact to publish. The ready
                // snapshot still proves the suspend durable; without it the
                // suspend did not complete and the caller may retry.
                Ok(GenerationSuspendOutcome::NodeDeleted) => self
                    .store
                    .durable_suspend_snapshot_artifact(
                        sandbox_id,
                        expected_generation,
                        &expected_pod_uid,
                    )
                    .await?
                    .ok_or_else(|| SubstrateError::Unavailable {
                        message: format!(
                            "sandbox {sandbox_id} was deleted on its node before suspend completed"
                        ),
                    }),
                Err(error) => Err(error),
            };
            let published_artifact = match published_artifact {
                Ok(published_artifact) => published_artifact,
                Err(error) => {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        generation = %expected_generation,
                        k8s_node_name,
                        node_api_endpoint = %endpoint_addr,
                        elapsed_ms = duration_millis_to_u64(suspend_rpc_started_at.elapsed()),
                        error = %error,
                        "generation-bound Kubernetes sandbox suspend did not become durable"
                    );
                    SandboxEvent::new(
                        sandbox_id,
                        SandboxEventType::SuspendFailed,
                        SandboxEventSource::Substrate,
                    )
                    .emit_with(
                        SandboxEventDetails::default()
                            .error(error.to_string())
                            .logged_by_caller(),
                    );
                    return Err(error);
                }
            };
            tracing::info!(
                sandbox_id = %sandbox_id,
                generation = %expected_generation,
                k8s_node_name,
                node_api_endpoint = %endpoint_addr,
                local_artifact_id = %published_artifact.id,
                elapsed_ms = duration_millis_to_u64(suspend_rpc_started_at.elapsed()),
                "generation-bound Kubernetes sandbox suspend became durable"
            );
            Some(published_artifact)
        };

        self.finish_suspend_handoff(
            sandbox_id,
            expected_generation,
            expected_pod_uid,
            execution.pod_name,
            node_suspend_artifact,
        )
        .await
        .map(Some)
    }
}

/// How long a failing suspend's last attempt to record a capture the node
/// reported may take, past the durability deadline. The record is fenced by
/// the suspend's epoch, so a late one can't touch a newer operation's row.
const CAPTURE_RECORD_GRACE: Duration = Duration::from_secs(5);

/// How the node answered a generation-bound suspend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum GenerationSuspendOutcome {
    /// The node published this durable suspend artifact.
    Durable(PublishedLocalArtifact),
    /// A generation-fenced local delete covers the execution, so the node has
    /// no artifact to publish. The suspend may still have become durable
    /// before that delete; only the control plane's snapshot record can say.
    NodeDeleted,
}

pub(super) async fn await_generation_suspend<C, CapturedFut>(
    client: &mut RuntimeClient,
    sandbox_id: SandboxId,
    execution_generation: ExecutionGeneration,
    endpoint_addr: &str,
    deadline: Instant,
    durability_budget: Duration,
    on_captured: C,
) -> Result<GenerationSuspendOutcome, SubstrateError>
where
    C: FnMut(PublishedLocalArtifact) -> CapturedFut,
    CapturedFut: std::future::Future<Output = Result<CapturedStep, SubstrateError>>,
{
    poll_generation_suspend(
        |request| {
            let mut client = client.clone();
            async move { client.prepare_teardown_suspend(request).await }
        },
        sandbox_id,
        execution_generation,
        endpoint_addr,
        deadline,
        durability_budget,
        on_captured,
    )
    .await
}

/// Polls the node until the suspend is durable, refused, or out of budget.
/// The first `Pending` that reports the capture landed calls `on_captured`
/// with its artifact, which records the step under the suspend's epoch.
/// [`CapturedStep::Superseded`] from it means the suspend no longer holds
/// its epoch (a wake superseded it, or the reconciler took it over), and the
/// poll stops; [`CapturedStep::Unfenced`] (a node drain's suspend, which has
/// no operation) carries on. A failed record, or a captured report without a
/// usable artifact, is retried on the next `Pending`.
pub(super) async fn poll_generation_suspend<F, Fut, C, CapturedFut>(
    mut prepare: F,
    sandbox_id: SandboxId,
    execution_generation: ExecutionGeneration,
    endpoint_addr: &str,
    deadline: Instant,
    // The budget `deadline` was derived from, named in the timeout error.
    durability_budget: Duration,
    mut on_captured: C,
) -> Result<GenerationSuspendOutcome, SubstrateError>
where
    C: FnMut(PublishedLocalArtifact) -> CapturedFut,
    CapturedFut: std::future::Future<Output = Result<CapturedStep, SubstrateError>>,
    F: FnMut(
        tonic::Request<pplx_space_sbx_mgr_client::proto::PrepareTeardownSuspendRequest>,
    ) -> Fut,
    Fut: std::future::Future<
            Output = Result<
                tonic::Response<pplx_space_sbx_mgr_client::proto::PrepareTeardownSuspendResponse>,
                tonic::Status,
            >,
        >,
{
    let poll_started_at = Instant::now();
    let poll_budget = deadline.saturating_duration_since(poll_started_at);
    let mut pending_responses = 0_u64;
    let mut reasonless_pending_responses = 0_u64;
    let mut retryable_errors = 0_u64;
    let mut last_pending_reason = None;
    let mut last_reasoned_pending_reason = None;
    let mut last_retryable_code = None;
    let mut pending_reason_logs = 0_u8;
    let mut last_logged_pending_reason = None;
    let mut next_pending_reason_log_at = poll_started_at;
    let mut captured_recorded = false;
    // A capture the node reported whose record didn't land. Kept so the exit
    // path makes one last attempt: an unrecorded capture can't be
    // quarantined, and failing the suspend over it would leave the only
    // local copy unprotected.
    let mut unrecorded_capture = None;
    // The node reported a capture, usable or not: one it reported in a
    // shape this side can't read can't be recorded either, and one it
    // reported staged, ahead of its backup handoff, isn't named for a record
    // yet.
    let mut capture_reported = false;
    let result = async {
        loop {
            let mut request = tonic::Request::new(
                pplx_space_sbx_mgr_client::proto::PrepareTeardownSuspendRequest {
                    sandbox_id: sandbox_id.to_string(),
                    execution_generation: execution_generation.get(),
                    action: pplx_space_sbx_mgr_client::proto::TeardownSuspendAction::BeginOrJoin as i32,
                },
            );
            request.metadata_mut().insert(
                SUSPEND_TRIGGER_METADATA,
                tonic::metadata::MetadataValue::from_static("user"),
            );
            let response = match tokio::time::timeout_at(
                deadline,
                prepare(request),
            )
            .await
            .map_err(|_| SubstrateError::Timeout {
                message: format!(
                    "generation-bound suspend for sandbox {sandbox_id} generation {execution_generation} did not become durable within {durability_budget:?}",
                ),
                phase: None,
            })? {
                Ok(response) => response.into_inner(),
                // Once the capture is recorded, the node's upload goes on
                // whatever an observation answered, so any failed one is
                // retried until the deadline: a failure here would
                // quarantine a capture that may still become durable.
                Err(error) if captured_recorded || generation_suspend_rpc_should_retry(&error) => {
                    retryable_errors += 1;
                    last_retryable_code = Some(error.code());
                    tracing::debug!(
                        %sandbox_id,
                        %execution_generation,
                        node_api_endpoint = %endpoint_addr,
                        code = %error.code(),
                        error = %error,
                        "retrying generation-bound suspend observation after transient node-api failure"
                    );
                    tokio::time::sleep_until(
                        (Instant::now() + Duration::from_millis(250)).min(deadline),
                    )
                    .await;
                    continue;
                }
                Err(error) => {
                    return Err(SubstrateError::Unavailable {
                        message: format!(
                            "node-api generation-bound suspend at {endpoint_addr} failed: {error}"
                        ),
                    });
                }
            };
            let outcome =
                pplx_space_sbx_mgr_client::proto::TeardownSuspendOutcome::try_from(response.outcome)
                    .unwrap_or(pplx_space_sbx_mgr_client::proto::TeardownSuspendOutcome::Unspecified);
            match outcome {
                pplx_space_sbx_mgr_client::proto::TeardownSuspendOutcome::Durable => {
                    return published_generation_suspend_artifact(response, endpoint_addr)
                        .map(GenerationSuspendOutcome::Durable);
                }
                pplx_space_sbx_mgr_client::proto::TeardownSuspendOutcome::Pending => {
                    pending_responses += 1;
                    if response.capture_staged && !captured_recorded {
                        capture_reported = true;
                    }
                    if let Some(captured) = response.captured_artifact.clone()
                        && !captured_recorded
                    {
                        capture_reported = true;
                        let recorded = match generation_suspend_artifact(
                            Some(captured),
                            endpoint_addr,
                            "captured",
                        ) {
                            Ok(artifact) => {
                                unrecorded_capture = Some(artifact);
                                // The record takes a row lock; it's bounded
                                // by the same deadline as the node calls.
                                tokio::time::timeout_at(deadline, on_captured(artifact))
                                    .await
                                    .unwrap_or_else(|_| {
                                        Err(SubstrateError::Timeout {
                                            message: format!(
                                                "sandbox {sandbox_id}: recording the suspend capture outlived the durability budget"
                                            ),
                                            phase: None,
                                        })
                                    })
                            }
                            Err(error) => Err(error),
                        };
                        match recorded {
                            Ok(CapturedStep::Recorded | CapturedStep::Unfenced) => {
                                captured_recorded = true;
                                unrecorded_capture = None;
                            }
                            Ok(CapturedStep::Superseded) => {
                                unrecorded_capture = None;
                                capture_reported = false;
                                return Err(SubstrateError::Conflict {
                                    message: format!(
                                        "sandbox {sandbox_id}: the suspend no longer holds its \
                                         lifecycle epoch after its capture"
                                    ),
                                });
                            }
                            Err(error) => tracing::warn!(
                                %sandbox_id,
                                %execution_generation,
                                %error,
                                "suspend capture unrecorded; retried on the next observation"
                            ),
                        }
                    }
                    // Keep bounded operator diagnostics out of client errors and
                    // SuspendFailed events. A reasonless tail describes the latest
                    // observation without erasing earlier reasoned Pending history.
                    last_pending_reason = response.reason.map(|reason| {
                        pplx_space_grpc_server::truncate_utf8_for_log(
                            &reason,
                            MAX_LOGGED_SUSPEND_PENDING_REASON_BYTES,
                        ).value
                    });
                    if let Some(reason) = &last_pending_reason {
                        last_reasoned_pending_reason = Some(reason.clone());
                    } else {
                        reasonless_pending_responses += 1;
                    }
                    // Suppress ordinary reasonless waits. Once a reason appears,
                    // expose changes (including recovery to None) with both a
                    // cooldown and a hard cap, even if the node keeps oscillating.
                    let now = Instant::now();
                    if pending_reason_logs < MAX_SUSPEND_PENDING_REASON_LOGS
                        && now >= next_pending_reason_log_at
                        && (pending_reason_logs > 0 || last_pending_reason.is_some())
                        && (pending_reason_logs == 0
                            || last_pending_reason != last_logged_pending_reason)
                    {
                        tracing::info!(
                            %sandbox_id,
                            %execution_generation,
                            node_api_endpoint = endpoint_addr,
                            poll_elapsed_ms = duration_millis_to_u64(poll_started_at.elapsed()),
                            pending_responses,
                            ?last_pending_reason,
                            "generation-bound suspend pending observation changed"
                        );
                        pending_reason_logs += 1;
                        last_logged_pending_reason = last_pending_reason.clone();
                        next_pending_reason_log_at = now + SUSPEND_PENDING_REASON_LOG_INTERVAL;
                    }
                }
                pplx_space_sbx_mgr_client::proto::TeardownSuspendOutcome::Superseded => {
                    return Err(SubstrateError::Unavailable {
                        message: response.reason.unwrap_or_else(|| {
                            format!(
                                "execution generation {execution_generation} no longer owns sandbox {sandbox_id}"
                            )
                        }),
                    });
                }
                pplx_space_sbx_mgr_client::proto::TeardownSuspendOutcome::Deleted => {
                    return Ok(GenerationSuspendOutcome::NodeDeleted);
                }
                pplx_space_sbx_mgr_client::proto::TeardownSuspendOutcome::Unspecified => {
                    return Err(SubstrateError::Failed {
                        message: format!(
                            "node-api at {endpoint_addr} returned an invalid generation-bound suspend outcome"
                        ),
                    });
                }
            }
            tokio::time::sleep_until((Instant::now() + Duration::from_millis(250)).min(deadline)).await;
        }
    }
    .await;
    let result = match (result, unrecorded_capture) {
        (Err(error), Some(capture)) if !captured_recorded => {
            match tokio::time::timeout(CAPTURE_RECORD_GRACE, on_captured(capture)).await {
                Ok(Ok(CapturedStep::Superseded)) => Err(SubstrateError::Conflict {
                    message: format!(
                        "sandbox {sandbox_id}: the suspend no longer holds its lifecycle epoch after its capture"
                    ),
                }),
                Ok(Ok(CapturedStep::Recorded | CapturedStep::Unfenced)) => Err(error),
                Ok(Err(record_error)) => Err(SubstrateError::SuspendCaptureUnrecorded {
                    message: format!("{error}; its capture's record also failed: {record_error}"),
                }),
                Err(_) => Err(SubstrateError::SuspendCaptureUnrecorded {
                    message: format!("{error}; recording its capture timed out"),
                }),
            }
        }
        (Err(error), None) if capture_reported && !captured_recorded => {
            Err(SubstrateError::SuspendCaptureUnrecorded {
                message: format!("{error}; the node reported a capture this side couldn't record"),
            })
        }
        (result, _) => result,
    };
    if let Err(error) = &result {
        // One summary for every unsuccessful exit, including terminal RPC and
        // artifact-validation failures; never one event per observation.
        tracing::warn!(
            %sandbox_id,
            %execution_generation,
            node_api_endpoint = endpoint_addr,
            poll_elapsed_ms = duration_millis_to_u64(poll_started_at.elapsed()),
            poll_budget_ms = duration_millis_to_u64(poll_budget),
            pending_responses,
            reasonless_pending_responses,
            retryable_errors,
            ?last_pending_reason,
            ?last_reasoned_pending_reason,
            ?last_retryable_code,
            %error,
            "generation-bound suspend polling failed"
        );
    }
    result
}

pub(crate) fn generation_suspend_rpc_should_retry(error: &tonic::Status) -> bool {
    matches!(
        error.code(),
        tonic::Code::Unavailable | tonic::Code::DeadlineExceeded
    ) || pplx_space_common_grpc::is_temporary_tcp_failure(error)
}

pub(crate) fn published_generation_suspend_artifact(
    response: pplx_space_sbx_mgr_client::proto::PrepareTeardownSuspendResponse,
    endpoint_addr: &str,
) -> Result<PublishedLocalArtifact, SubstrateError> {
    generation_suspend_artifact(response.published_artifact, endpoint_addr, "durable")
}

/// The suspend artifact a node reported for a generation-bound suspend, in
/// the `observation` it reported (`durable`, `captured`): a full artifact of
/// origin `suspend`.
fn generation_suspend_artifact(
    artifact: Option<pplx_space_sbx_mgr_client::proto::PublishedArtifact>,
    endpoint_addr: &str,
    observation: &str,
) -> Result<PublishedLocalArtifact, SubstrateError> {
    let artifact = artifact.ok_or_else(|| SubstrateError::Failed {
        message: format!(
            "node-api at {endpoint_addr} reported {observation} generation suspend without an artifact"
        ),
    })?;
    let origin = pplx_space_sbx_mgr_client::proto::ArtifactOrigin::try_from(artifact.origin)
        .unwrap_or(pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Unspecified);
    if origin != pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend {
        return Err(SubstrateError::Failed {
            message: format!(
                "node-api at {endpoint_addr} reported {observation} generation suspend with {origin:?} artifact origin"
            ),
        });
    }
    PublishedLocalArtifact::from_published(
        Some(artifact),
        "generation-bound suspend",
        ArtifactKind::Full,
    )
}

/// What a node's own records say about one execution generation's local
/// state, read through `PrepareTeardownSuspend` in observe-only mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GenerationTeardownEvidence {
    /// A generation-fenced local delete covers this generation or a newer
    /// one, so nothing of it is left on the node.
    Deleted,
    /// The generation's suspend artifact is remotely ready, and the node
    /// holds the sandbox as a suspended local row.
    Durable,
    /// A newer execution, or a generation-fenced stop or activation rollback,
    /// owns the local runtime resources. The filesystem stays on the node.
    Superseded,
    /// Nothing proves the local state safe to leave: the node has no
    /// journaled outcome, or no row for the sandbox and no delete receipt.
    Pending,
    /// The node refused the generation: its row is terminal in a way that
    /// releases nothing, a quarantined sandbox say.
    Refused,
}

/// Ask the node what its records say about `execution_generation`'s local
/// state. Observe-only never starts a suspend. It does what any caller's poll
/// of a journaled one does: completes or closes it, or resumes its driver
/// when it's still running. A terminal row it refuses
/// (a quarantined sandbox, say) comes back as
/// [`GenerationTeardownEvidence::Refused`], so a reachable node isn't
/// mistaken for an unreachable one.
pub async fn observe_generation_teardown_with_node_api(
    client: &mut NodeApiClient,
    endpoint_addr: &str,
    sandbox_id: SandboxId,
    execution_generation: ExecutionGeneration,
) -> Result<GenerationTeardownEvidence, SubstrateError> {
    let mut client = RetryingWorkerApiClient::new(client);
    let response = match client
        .prepare_teardown_suspend(
            pplx_space_sbx_mgr_client::proto::PrepareTeardownSuspendRequest {
                sandbox_id: sandbox_id.to_string(),
                execution_generation: execution_generation.get(),
                action: pplx_space_sbx_mgr_client::proto::TeardownSuspendAction::ObserveOnly as i32,
            },
            NODE_RPC_TIMEOUT,
        )
        .await
    {
        Ok(response) => response.into_inner(),
        Err(error) => return failed_teardown_observation(error, endpoint_addr),
    };
    generation_teardown_evidence(response, endpoint_addr)
}

/// The error half of [`observe_generation_teardown_with_node_api`]. The node
/// answers `FAILED_PRECONDITION` for a row it refuses (a quarantined sandbox,
/// say), which is an answer from a reachable node, not a failure to reach it.
/// It also returns that code when a generation it had just read as ready to
/// complete stopped being ready before it completed; that race reads as a
/// refusal for the one call, and the caller parks and asks again either way.
pub(crate) fn failed_teardown_observation(
    error: tonic::Status,
    endpoint_addr: &str,
) -> Result<GenerationTeardownEvidence, SubstrateError> {
    if error.code() == tonic::Code::FailedPrecondition {
        return Ok(GenerationTeardownEvidence::Refused);
    }
    Err(SubstrateError::Unavailable {
        message: format!("node-api teardown observation at {endpoint_addr} failed: {error}"),
    })
}

/// The response half of [`observe_generation_teardown_with_node_api`],
/// separate so the mapping is testable without a node.
pub(crate) fn generation_teardown_evidence(
    response: pplx_space_sbx_mgr_client::proto::PrepareTeardownSuspendResponse,
    endpoint_addr: &str,
) -> Result<GenerationTeardownEvidence, SubstrateError> {
    use pplx_space_sbx_mgr_client::proto::TeardownSuspendOutcome;
    match TeardownSuspendOutcome::try_from(response.outcome)
        .unwrap_or(TeardownSuspendOutcome::Unspecified)
    {
        TeardownSuspendOutcome::Deleted => Ok(GenerationTeardownEvidence::Deleted),
        TeardownSuspendOutcome::Durable => Ok(GenerationTeardownEvidence::Durable),
        TeardownSuspendOutcome::Superseded => Ok(GenerationTeardownEvidence::Superseded),
        TeardownSuspendOutcome::Pending => Ok(GenerationTeardownEvidence::Pending),
        TeardownSuspendOutcome::Unspecified => Err(SubstrateError::Failed {
            message: format!(
                "node-api at {endpoint_addr} returned an invalid teardown observation outcome"
            ),
        }),
    }
}

pub(crate) fn suspend_pod_deletion_confirmation(
    outcome: K8sBlockingDeleteOutcome,
    pod_name: &str,
    elapsed: Duration,
) -> Result<(), SubstrateError> {
    match outcome {
        K8sBlockingDeleteOutcome::Deleted | K8sBlockingDeleteOutcome::NotFound => Ok(()),
        K8sBlockingDeleteOutcome::TimedOut => Err(SubstrateError::Timeout {
            message: format!(
                "timed out after {}s waiting for Kubernetes sandbox pod {pod_name} to be absent after suspend",
                elapsed.as_secs()
            ),
            phase: None,
        }),
        K8sBlockingDeleteOutcome::ObserveError => Err(SubstrateError::Unavailable {
            message: format!(
                "could not confirm Kubernetes sandbox pod {pod_name} is absent after suspend"
            ),
        }),
        K8sBlockingDeleteOutcome::PreconditionFailed => Err(SubstrateError::Unavailable {
            message: format!("Kubernetes sandbox pod {pod_name} changed before suspend retirement"),
        }),
    }
}

impl KubernetesSubstrate {
    pub(crate) async fn finish_suspend_handoff(
        &self,
        sandbox_id: SandboxId,
        expected_generation: ExecutionGeneration,
        expected_pod_uid: PodUid,
        pod_name: String,
        node_suspend_artifact: Option<PublishedLocalArtifact>,
    ) -> Result<PublishedLocalArtifact, SubstrateError> {
        let persisted_suspend_artifact = self
            .store
            .committed_suspend_artifact(sandbox_id, expected_generation, &expected_pod_uid)
            .await?;
        let published_artifact = match (persisted_suspend_artifact, node_suspend_artifact) {
            (Some(persisted), Some(from_node)) if persisted != from_node => {
                return Err(SubstrateError::Unavailable {
                    message: "Kubernetes suspend artifact changed before pod retirement"
                        .to_string(),
                });
            }
            (Some(persisted), _) => persisted,
            (None, Some(from_node)) => {
                self.store
                    .persist_or_accept_suspend_commit(
                        sandbox_id,
                        expected_generation,
                        &expected_pod_uid,
                        from_node,
                    )
                    .await?;
                from_node
            }
            (None, None) => {
                return Err(SubstrateError::Unavailable {
                    message: "Kubernetes suspend commit was not persisted".to_string(),
                });
            }
        };

        let delete_started = Instant::now();
        match self
            .k8s_blocking_delete_sandbox_pod_if_uid(&pod_name, &expected_pod_uid)
            .await
        {
            Ok(K8sBlockingDeleteOutcome::Deleted) => {
                tracing::info!(
                    sandbox_id = %sandbox_id,
                    pod_name = %pod_name,
                    "deleted Kubernetes sandbox pod after suspend"
                );
            }
            Ok(K8sBlockingDeleteOutcome::NotFound) => {
                tracing::info!(
                    sandbox_id = %sandbox_id,
                    pod_name = %pod_name,
                    "Kubernetes sandbox pod was already gone after suspend"
                );
            }
            Ok(outcome) => {
                let error =
                    suspend_pod_deletion_confirmation(outcome, &pod_name, delete_started.elapsed())
                        .expect_err("unconfirmed pod deletion cannot finalize suspend");
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    pod_name = %pod_name,
                    delete_outcome = outcome.as_str(),
                    error = %error,
                    "pod deletion is unconfirmed after suspend; keeping the active execution"
                );
                SandboxEvent::new(
                    sandbox_id,
                    SandboxEventType::SuspendFailed,
                    SandboxEventSource::Substrate,
                )
                .emit_with(
                    SandboxEventDetails::default()
                        .pod_name(pod_name.clone())
                        .error(error.to_string())
                        .logged_by_caller(),
                );
                return Err(error);
            }
            Err(err) => {
                SandboxEvent::new(
                    sandbox_id,
                    SandboxEventType::SuspendFailed,
                    SandboxEventSource::Substrate,
                )
                .emit_with(
                    SandboxEventDetails::default()
                        .pod_name(pod_name.clone())
                        .error(err.to_string()),
                );
                return Err(SubstrateError::Failed {
                    message: format!(
                        "failed to delete suspended sandbox pod before marking suspended: {err}"
                    ),
                });
            }
        }

        self.store
            .finish_suspended_execution(
                sandbox_id,
                expected_generation,
                &expected_pod_uid,
                published_artifact,
            )
            .await?;

        SandboxEvent::new(
            sandbox_id,
            SandboxEventType::SuspendCompleted,
            SandboxEventSource::Substrate,
        )
        .emit_with(SandboxEventDetails::default().pod_name(pod_name));

        Ok(published_artifact)
    }
}
