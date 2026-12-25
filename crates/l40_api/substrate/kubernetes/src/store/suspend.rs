//! Suspend compare-and-swap: claiming a suspend, persisting or accepting its
//! committed artifact, and finalizing the suspended execution.

use super::*;
use pplx_space_node_model::NodeDrain;
use pplx_space_sandbox_store::{lifecycle_epoch, suspend, suspend_reads};

impl K8sStore {
    /// Retire the suspended pod's execution and leave the row `suspended`.
    ///
    /// Pending finalization is one CAS ([`suspend::finalize`]) on the
    /// suspend's `epoch` that takes the sandbox row lock and retires the
    /// execution in the same statement. When it misses, or there is no epoch
    /// (the claim found the suspend already finalized), an already-finalized
    /// replay is accepted only under the row lock, so the slot receipt delete
    /// can't race a restore.
    pub(crate) async fn finish_suspended_execution_at(
        &self,
        sandbox_id: SandboxId,
        epoch: Option<LifecycleEpoch>,
        expected_generation: ExecutionGeneration,
        expected_pod_uid: &PodUid,
        published_artifact: pplx_space_substrate::PublishedLocalArtifact,
    ) -> Result<(), SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start suspended pod transaction")?;
        let finalized = match epoch {
            Some(epoch) => suspend::finalize(
                &mut tx,
                sandbox_id,
                epoch,
                expected_generation,
                expected_pod_uid,
                published_artifact.id,
                published_artifact.kind,
                ActiveExecutionState::Suspended.as_str(),
            )
            .await
            .db_context("failed to mark suspended sandbox unplaced")?,
            None => false,
        };
        if !finalized {
            // Nothing pending (or the execution moved under the sandbox
            // CAS): start over and accept only an exact finalized replay.
            tx.rollback()
                .await
                .db_context("failed to roll back suspended pod transaction")?;
            tx = self
                .pool
                .begin()
                .await
                .db_context("failed to start suspended pod transaction")?;
            let exists = pplx_space_sandbox_store::row_locks::lock_id(&mut tx, sandbox_id)
                .await
                .db_context("failed to lock sandbox for suspended pod retirement")?
                .is_some();
            let already_finalized = exists
                && suspend_reads::projection_matches(
                    &mut tx,
                    sandbox_id,
                    suspend_reads::ProjectedSuspend {
                        generation: expected_generation,
                        pod_uid: expected_pod_uid,
                        artifact_id: published_artifact.id,
                        artifact_kind: published_artifact.kind,
                        artifact_origin: ArtifactOrigin::Suspend,
                        execution_state: ActiveExecutionState::Suspended.as_str(),
                    },
                )
                .await
                .db_context("failed to check finalized Kubernetes suspend")?;
            if !already_finalized {
                return Err(SubstrateError::Unavailable {
                    message: "sandbox or execution changed before suspended pod retirement"
                        .to_string(),
                });
            }
        }

        // The claimed pod is gone once the suspend finalizes; drop the slot
        // receipt with it. The stale-claimed sweep decides ownership from
        // slot state rather than the retired compatibility projection.
        let slot_deleted =
            WarmPoolStore::delete_claimed_slot_for_retired_execution(&mut tx, sandbox_id)
                .await
                .db_context("failed to delete claimed pool slot")?;
        if slot_deleted {
            tracing::info!(
                sandbox_id = %sandbox_id,
                path = "suspend_finalize",
                "deleted claimed pool slot inline with pod teardown"
            );
        }

        tx.commit()
            .await
            .db_context("failed to commit suspended pod transaction")?;
        Ok(())
    }

    /// Persist the node's committed suspend artifact, or accept a replay of
    /// one that already finalized.
    ///
    /// The live path is one CAS ([`suspend::commit_artifact`]) on the
    /// suspend's `epoch` that takes the sandbox row lock and marks the
    /// execution committed, then the deleting-artifact fence under that
    /// lock. The rare paths (the pod cleanup already retired the execution
    /// as `forgotten`, or the suspend already finalized) run under the row
    /// lock, with nothing written yet; the `forgotten` one still needs the
    /// row at `epoch`.
    pub(crate) async fn persist_or_accept_suspend_commit_at(
        &self,
        sandbox_id: SandboxId,
        epoch: Option<LifecycleEpoch>,
        generation: ExecutionGeneration,
        expected_pod_uid: &PodUid,
        published_artifact: pplx_space_substrate::PublishedLocalArtifact,
    ) -> Result<(), SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start Kubernetes suspend commit transaction")?;
        let committed = match epoch {
            Some(epoch) => suspend::commit_artifact(
                &mut tx,
                sandbox_id,
                epoch,
                generation,
                expected_pod_uid,
                published_artifact.id,
                published_artifact.kind,
                ActiveExecutionState::Suspended.as_str(),
                ActiveExecutionState::Running.as_str(),
            )
            .await
            .db_context("failed to persist Kubernetes suspend commit")?,
            None => suspend::CommitArtifact {
                sandbox: false,
                execution: false,
            },
        };
        if committed.committed() {
            // A fresh suspend publishes a newly minted local artifact id, so
            // it cannot collide with an older claimed snapshot. This fence
            // protects completion retries that replay an artifact after its
            // snapshot row has already moved to `deleting`.
            reject_deleting_current_local_artifact(&mut tx, sandbox_id, published_artifact).await?;
            tx.commit()
                .await
                .db_context("failed to commit Kubernetes suspend transaction")?;
            return Ok(());
        }
        if committed.sandbox {
            // The execution moved between the statement's snapshot and its
            // lock: drop the marker write and decide again from scratch.
            tx.rollback()
                .await
                .db_context("failed to roll back Kubernetes suspend commit")?;
            tx = self
                .pool
                .begin()
                .await
                .db_context("failed to start Kubernetes suspend commit transaction")?;
        }

        // The rare paths run under the row lock: pod cleanup may already
        // have retired the execution `forgotten`, or the suspend already
        // finalized and this is a replay.
        let locked_epoch = lifecycle_epoch::lock(&mut tx, sandbox_id)
            .await
            .db_context("failed to lock sandbox for Kubernetes suspend commit")?;
        let Some(locked_epoch) = locked_epoch else {
            return Err(SubstrateError::Unavailable {
                message: "sandbox disappeared before its suspend commit was persisted".to_string(),
            });
        };
        reject_deleting_current_local_artifact(&mut tx, sandbox_id, published_artifact).await?;
        let forgotten_execution_committed = if epoch == Some(locked_epoch) {
            pplx_space_sandbox_store::k8s_executions::suspend::mark_forgotten_committed(
                &mut tx,
                sandbox_id,
                generation.get(),
                expected_pod_uid.as_str(),
                ActiveExecutionState::Suspended.as_str(),
            )
            .await
            .db_context("failed to commit suspend after terminal Kubernetes pod cleanup")?
        } else {
            0
        };
        if forgotten_execution_committed == 1 {
            suspend::finalize_with_committed_artifact(
                &mut tx,
                sandbox_id,
                published_artifact.id,
                published_artifact.kind,
            )
            .await
            .db_context("failed to mark suspended sandbox unplaced")?;
            tx.commit()
                .await
                .db_context("failed to commit finalized Kubernetes suspend after pod cleanup")?;
            return Ok(());
        }

        let exact_projection = suspend_reads::projection_matches(
            &mut tx,
            sandbox_id,
            suspend_reads::ProjectedSuspend {
                generation,
                pod_uid: expected_pod_uid,
                artifact_id: published_artifact.id,
                artifact_kind: published_artifact.kind,
                artifact_origin: ArtifactOrigin::Suspend,
                execution_state: ActiveExecutionState::Suspended.as_str(),
            },
        )
        .await
        .db_context("failed to accept projected Kubernetes suspend commit")?;
        if exact_projection {
            tx.commit()
                .await
                .db_context("failed to commit accepted Kubernetes suspend projection")?;
            return Ok(());
        }
        Err(SubstrateError::Unavailable {
            message:
                "sandbox execution changed before its suspend commit was persisted or projected"
                    .to_string(),
        })
    }

    pub(crate) async fn claim_suspend_execution(
        &self,
        sandbox_id: SandboxId,
        generation: ExecutionGeneration,
        expected_pod_uid: &PodUid,
    ) -> Result<SuspendExecutionClaim, SubstrateError> {
        let claimed = suspend::claim(&self.pool, sandbox_id, generation, expected_pod_uid)
            .await
            .db_context("failed to claim Kubernetes suspend execution")?;
        if let Some(epoch) = claimed {
            return Ok(SuspendExecutionClaim::Claimed(epoch));
        }

        let existing =
            suspend_reads::claim_held(&self.pool, sandbox_id, generation, expected_pod_uid)
                .await
                .db_context("failed to verify Kubernetes suspend execution claim")?;
        if let Some(epoch) = existing {
            return Ok(SuspendExecutionClaim::Existing(epoch));
        }

        match self
            .committed_suspend_artifact(sandbox_id, generation, expected_pod_uid)
            .await
        {
            Ok(Some(artifact)) => Ok(SuspendExecutionClaim::Completed(artifact)),
            Ok(None) | Err(SubstrateError::Unavailable { .. }) => {
                Err(SubstrateError::Unavailable {
                    message: "sandbox execution changed before suspend ownership was claimed"
                        .to_string(),
                })
            }
            Err(error) => Err(error),
        }
    }

    /// Match the node's exact suspend observation to an unfinished backup.
    /// The committed sandbox artifact marker is absent or from the prior cycle
    /// until finalization. This separate evidence authorizes only waiting.
    pub(crate) async fn local_suspend_backup_pending(
        &self,
        sandbox_id: SandboxId,
        generation: ExecutionGeneration,
        expected_pod_uid: &PodUid,
    ) -> Result<bool, SubstrateError> {
        suspend_reads::local_backup_pending(&self.pool, sandbox_id, generation, expected_pod_uid)
            .await
            .db_context("failed to observe local suspend backup")
    }

    pub(crate) async fn committed_suspend_artifact(
        &self,
        sandbox_id: SandboxId,
        generation: ExecutionGeneration,
        expected_pod_uid: &PodUid,
    ) -> Result<Option<pplx_space_substrate::PublishedLocalArtifact>, SubstrateError> {
        let what = "failed to load committed Kubernetes suspend artifact";
        let marker =
            suspend_reads::committed_marker(&self.pool, sandbox_id, generation, expected_pod_uid)
                .await
                .db_context(what)?
                .map(CommittedSuspendArtifactRow::try_from)
                .transpose()
                .map_err(|error| error.failed(what))?;
        let Some(marker) = marker else {
            return Err(SubstrateError::Unavailable {
                message: "committed Kubernetes suspend execution changed before pod retirement"
                    .to_string(),
            });
        };
        if marker.execution_state != ActiveExecutionState::Suspended {
            return Ok(None);
        }
        match (
            marker.artifact_id,
            marker.artifact_kind,
            marker.artifact_origin,
        ) {
            (None, None, None) => Ok(None),
            (Some(artifact_id), Some(artifact_kind), Some(artifact_origin)) => {
                if artifact_origin != ArtifactOrigin::Suspend {
                    return Err(SubstrateError::Failed {
                        message: format!(
                            "committed Kubernetes suspend has {artifact_origin} artifact origin"
                        ),
                    });
                }
                Ok(Some(pplx_space_substrate::PublishedLocalArtifact {
                    id: artifact_id,
                    kind: artifact_kind,
                }))
            }
            _ => Err(SubstrateError::Failed {
                message: "committed Kubernetes suspend has incomplete artifact identity"
                    .to_string(),
            }),
        }
    }

    /// The durable suspend artifact of this execution's in-flight suspend, as
    /// recorded by the control plane, for when the node can no longer publish
    /// it: a node that tears the sandbox down after its suspend backup has
    /// finalized answers the suspend poll with a generation-fenced delete.
    ///
    /// Accepts only the newest full suspend snapshot of a `suspending` row,
    /// taken by the active execution's node after the suspend began, ready and
    /// with a live storage location, so a stale or foreign artifact cannot
    /// finalize this suspend.
    pub(crate) async fn durable_suspend_snapshot_artifact(
        &self,
        sandbox_id: SandboxId,
        generation: ExecutionGeneration,
        expected_pod_uid: &PodUid,
    ) -> Result<Option<pplx_space_substrate::PublishedLocalArtifact>, SubstrateError> {
        let row = suspend_reads::durable_suspend_artifact(
            &self.pool,
            sandbox_id,
            generation,
            expected_pod_uid,
        )
        .await
        .db_context("failed to load durable Kubernetes suspend snapshot")?;
        row.map(|row| {
            let kind = ArtifactKind::try_from(row.artifact_kind).map_err(|error| {
                SubstrateError::Failed {
                    message: format!(
                        "durable suspend snapshot has an invalid artifact kind: {error}"
                    ),
                }
            })?;
            Ok(pplx_space_substrate::PublishedLocalArtifact {
                id: LocalArtifactId::from_uuid(row.local_artifact_id),
                kind,
            })
        })
        .transpose()
    }

    /// Who, if anyone, owns the teardown of a pod that went missing or
    /// terminal, so its tracking cleanup must leave the execution active and
    /// the row placed. `lifecycle` (stored, unparsed) and `drained_node`, the
    /// node the row is active on with its drain when it has one, come from
    /// the cleanup's own row lock
    /// ([`Self::lock_sandbox_for_pod_teardown_in`]), so the answer can't race
    /// a lifecycle or placement change.
    ///
    /// - A `suspending` row: the pod belongs to the suspend flow. Finalization
    ///   retires the execution as `suspended`, and the transient-lifecycle
    ///   sweeper ages out suspends that never finish. Forgetting the
    ///   execution here instead clears `active_node_id`, which makes the
    ///   publish ingest drop the node's final `suspended` record — the
    ///   projector requires an actively-placed publisher — and strands the
    ///   row in `suspending`.
    /// - A `started` or `paused` row on a node whose drain may be suspending
    ///   it ([`super::execution_rows::drain_may_be_suspending_resident`]): a
    ///   v2 drain's node suspends the sandbox itself and tears the VM down
    ///   before the snapshot is durable, so the pod exits while the row
    ///   still reads `started` or `paused`. Clearing `active_node_id` would
    ///   hide the drain from the recovery gate, which reads it through that
    ///   column, so a started row's own call would recover it elsewhere; and
    ///   the ready backup's projection, which needs the row active on the
    ///   snapshot's node, would never finalize either row, so the drain's
    ///   evacuation verdict would hold it. Kept, a started row's claim
    ///   answers the drain's retryable 503, a paused row's activations are
    ///   refused by the drain as they were, and the projection finalizes the
    ///   row `suspended`. A VM that died on the node without a capture stays
    ///   placed the same way until the node is undrained.
    ///
    /// The lifecycle is compared trimmed and case-insensitively; a value
    /// this build doesn't know owns nothing.
    pub(super) fn suspend_or_v2_drain_owns_pod_teardown(
        lifecycle: &str,
        drained_node: Option<(NodeId, NodeDrain)>,
    ) -> Option<PodTeardownOwner> {
        match lifecycle.parse::<pplx_space_sandbox_store::StoredSandboxLifecycle>() {
            Ok(pplx_space_sandbox_store::StoredSandboxLifecycle::Live(
                SandboxLifecycle::Suspending,
            )) => Some(PodTeardownOwner::Suspend),
            Ok(pplx_space_sandbox_store::StoredSandboxLifecycle::Live(
                SandboxLifecycle::Started | SandboxLifecycle::Paused,
            )) => drained_node
                .filter(|(_, drain)| {
                    super::execution_rows::drain_may_be_suspending_resident(*drain)
                })
                .map(|(node_id, _)| PodTeardownOwner::NodeDrain(node_id)),
            _ => None,
        }
    }

    pub(crate) async fn finalize_missing_suspending_pod_with_current_snapshot(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        pod_uid: &str,
    ) -> Result<bool, SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to start missing suspend pod transaction")?;
        if !Self::lock_sandbox_for_execution_mutation_in(&mut tx, sandbox_id).await? {
            return Ok(false);
        }

        let clear_marker = suspend_reads::missing_suspending_pod_clear_marker(
            &mut tx, sandbox_id, generation, pod_uid,
        )
        .await
        .db_context("failed to select missing suspended pod finalization")?;
        let Some(clear_marker) = clear_marker else {
            return Ok(false);
        };

        self.finish_active_execution_in(&mut tx, sandbox_id, SandboxLifecycle::Suspended.as_str())
            .await?;

        suspend::finalize_missing_pod_from_current_snapshot(&mut tx, sandbox_id, clear_marker)
            .await
            .db_context("failed to finalize missing suspended pod")?;
        WarmPoolStore::delete_claimed_slot_for_retired_execution(&mut tx, sandbox_id)
            .await
            .db_context("failed to delete claimed pool slot")?;
        tx.commit()
            .await
            .db_context("failed to commit missing suspend pod transaction")?;
        SandboxEvent::new(
            sandbox_id,
            SandboxEventType::SuspendCompleted,
            SandboxEventSource::Substrate,
        )
        .emit_with(
            SandboxEventDetails::default()
                .reason("missing_pod_current_snapshot")
                .execution_generation(generation.to_string()),
        );
        Ok(true)
    }
}

#[cfg(test)]
impl K8sStore {
    async fn current_lifecycle_epoch(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<LifecycleEpoch>, SubstrateError> {
        lifecycle_epoch::read(&self.pool, sandbox_id)
            .await
            .db_context("failed to read the sandbox's lifecycle epoch")
    }

    /// Test shorthand: [`Self::finish_suspended_execution_at`] naming the
    /// row's current epoch, as the suspend's own claimer would.
    pub(crate) async fn finish_suspended_execution(
        &self,
        sandbox_id: SandboxId,
        expected_generation: ExecutionGeneration,
        expected_pod_uid: &PodUid,
        published_artifact: pplx_space_substrate::PublishedLocalArtifact,
    ) -> Result<(), SubstrateError> {
        let epoch = self.current_lifecycle_epoch(sandbox_id).await?;
        self.finish_suspended_execution_at(
            sandbox_id,
            epoch,
            expected_generation,
            expected_pod_uid,
            published_artifact,
        )
        .await
    }

    /// Test shorthand: [`Self::persist_or_accept_suspend_commit_at`] naming
    /// the row's current epoch, as the suspend's own claimer would.
    pub(crate) async fn persist_or_accept_suspend_commit(
        &self,
        sandbox_id: SandboxId,
        generation: ExecutionGeneration,
        expected_pod_uid: &PodUid,
        published_artifact: pplx_space_substrate::PublishedLocalArtifact,
    ) -> Result<(), SubstrateError> {
        let epoch = self.current_lifecycle_epoch(sandbox_id).await?;
        self.persist_or_accept_suspend_commit_at(
            sandbox_id,
            epoch,
            generation,
            expected_pod_uid,
            published_artifact,
        )
        .await
    }
}
