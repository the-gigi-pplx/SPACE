//! A newer execution's restore that takes over a teardown suspend still
//! backing up its capture: a wake that superseded the suspend after the
//! capture landed resumes from the local copy on this node without waiting
//! for the upload.

use super::*;

impl SandboxManagerService {
    /// [`Self::take_over_uploading_teardown`] for a checkpoint start that
    /// requested `identity`, once the start passed the fences every restore
    /// applies before it acts: the requested node and activation claim, and
    /// the execution's currency, the node's restore seal, and a whole local
    /// copy with no replacement
    /// pending, so a start that would be refused, or would restore other
    /// bytes, doesn't retire the running teardown first. The start's own
    /// path applies them again.
    pub(in crate::service) async fn take_over_teardown_for_checkpoint_start(
        &self,
        sandbox: &crate::db::SandboxRow,
        identity: pplx_space_sandbox_model::SpaceApiRouteIdentity,
        provenance: crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance,
        authority: crate::service::activation_support::IdentityFreeDirectActivationAuthority,
    ) -> Result<bool, Status> {
        let resolved = self.resolve_runtime_activation_identity_with_authority(
            &sandbox.id,
            identity,
            sandbox.pool_template.is_some(),
            authority,
        )?;
        let Some(requested) = resolved.identity.execution_generation else {
            return Ok(false);
        };
        let open_route_activation = crate::service::activation_support::open_route_activation_claim(
            &resolved.identity,
            provenance,
            resolved.open_activation_claim_eligible,
        );
        self.refuse_retired_activation_retry(&sandbox.id, open_route_activation.as_ref())
            .await?;
        // A node sealed against restores refuses this one at launch too.
        self.write_gate.check_activation(
            crate::service::start_support::ActivationAdmissionKind::Restore,
            &sandbox.id,
        )?;
        // The restore resumes the local copy only while it's whole and no
        // replacement is pending; otherwise it stages remote bytes, which
        // never hold this capture, so the teardown is left to finish.
        if self.checkpoint_replacement_pending(&sandbox.id)?
            || !crate::service::start::restore_staging::local_suspend_snapshot_materialized(
                self.cache_root(),
                &sandbox.id,
            )
        {
            return Ok(false);
        }
        self.take_over_uploading_teardown(&sandbox.id, requested)
            .await
    }

    /// Takes the row over from a teardown suspend whose capture is staged
    /// and whose backup hasn't finished, for a checkpoint start of
    /// `requested`, a newer execution than the teardown's. The capture's
    /// runtime is finalized as the teardown would after its backup, which
    /// leaves the row `suspended` with the capture still pinned and its
    /// backup intent pending, and the teardown's operation ends as
    /// superseded, so its driver doesn't finalize or capture again once the
    /// upload ends. The upload isn't cancelled. A start retried after a
    /// failed finalization finishes taking over the superseded teardown. A
    /// manager rolled back past this change reads the superseded teardown as
    /// an ordinary failure and refuses its polls without release proof, as it
    /// does any failed teardown; the row and its pinned capture are kept.
    /// `false`: nothing to take over, and nothing changed.
    ///
    /// Only the wake lock and the cleanup fence are taken: the upload runs
    /// outside the capture lock, and the teardown's own finalization takes
    /// the wake lock too, so the two can't both finalize. Callers that already hold the wake lock never get
    /// here, because they start only a row that isn't `suspending`; one that
    /// finds the lock held is told to retry rather than wait on it.
    pub(in crate::service) async fn take_over_uploading_teardown(
        &self,
        sandbox_id: &str,
        requested: pplx_space_sandbox_model::ExecutionGeneration,
    ) -> Result<bool, Status> {
        self.take_over_teardown(sandbox_id, Some(requested)).await
    }

    /// Finishes, on its own task each, every takeover a newer execution's
    /// restore closed the teardown for but didn't finalize, as when its
    /// finalization failed, so a row whose start isn't retried doesn't stay
    /// `suspending` with no driver. A row whose locks are held is left to the
    /// next pass. Returns the rows it started on.
    pub(in crate::service) fn finish_teardown_takeovers(&self) -> Vec<String> {
        let rows = match self.db_conn().and_then(|db| {
            crate::db::scan::superseded_teardown_takeovers(&db)
                .map_err(|error| Status::internal(format!("db error: {error}")))
        }) {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(target: LOG_TARGET, error = %error.message(),
                    "cannot list taken-over teardowns; will retry on the next pass");
                return Vec::new();
            }
        };
        for sandbox_id in &rows {
            let (service, sandbox_id) = (self.clone(), sandbox_id.clone());
            self.task_tracker.spawn(async move {
                if let Err(error) = service.take_over_teardown(&sandbox_id, None).await {
                    tracing::warn!(target: LOG_TARGET, %sandbox_id, error = %error.message(),
                        "cannot finish a teardown takeover; will retry on the next pass");
                }
            });
        }
        rows
    }

    /// Stops the driver of `generation`'s teardown on `sandbox_id`, if one
    /// still runs, once a takeover closed that teardown. The driver only
    /// waits on the capture's upload by then; the upload job carries on and
    /// settles without it. A driver of another execution is left alone.
    fn stop_superseded_teardown_driver(
        &self,
        sandbox_id: &str,
        generation: pplx_space_sandbox_model::ExecutionGeneration,
    ) {
        let Ok(sandbox_id) = sandbox_id.parse::<SandboxId>() else {
            return;
        };
        if let Some(driver) = self.teardown_suspend_drivers.get(&sandbox_id)
            && driver.execution_generation == generation
        {
            driver.superseded.cancel();
        }
    }

    /// `requested`: the newer execution whose start takes the row over,
    /// which may close a running teardown; `None` finishes only a teardown a
    /// takeover already closed.
    async fn take_over_teardown(
        &self,
        sandbox_id: &str,
        requested: Option<pplx_space_sandbox_model::ExecutionGeneration>,
    ) -> Result<bool, Status> {
        let Ok(wake_guard) = self.auto_lifecycle.wake_lock(sandbox_id).try_lock_owned() else {
            return Err(Status::unavailable(
                "a suspend teardown holds the sandbox's wake lock; retry the start",
            ));
        };
        let row = self.lookup_sandbox(sandbox_id)?;
        if !row.state.is_unowned(SandboxState::Suspending) {
            return Ok(false);
        }
        let operation = {
            let db = self.db_conn()?;
            crate::db::read::sandbox_view(&db, sandbox_id)
                .teardown()
                .status()
                .map_err(|error| Status::internal(format!("db error: {error}")))?
                .and_then(|status| status.operation)
        };
        let Some(operation) = operation.filter(|operation| {
            requested.is_none_or(|requested| operation.execution_generation < requested)
                && row.space_api_route_identity.execution_generation
                    == Some(operation.execution_generation)
        }) else {
            return Ok(false);
        };
        let generation = operation.execution_generation;
        let running = requested.is_some()
            && operation.status == crate::db::TeardownSuspendOperationStatus::Running;
        if !running && !operation.superseded {
            return Ok(false);
        }
        let artifact = self.staged_teardown_capture(sandbox_id)?;
        // A capture whose backup isn't handed off yet still registers under
        // the teardown's execution, which a newer one would refuse; the start
        // waits for the handoff rather than lose the capture's backup. A
        // teardown a takeover already closed goes on to cleanup, which
        // settles a backup that failed since.
        if running && !self.suspend_backup_handed_off(&row, artifact.local_artifact_id)? {
            return Err(Status::unavailable(
                "the capture's backup handoff isn't established yet; retry the start",
            ));
        }
        // Take the cleanup fence before closing the teardown, so a busy
        // cleanup refuses the start before anything changed.
        let CleanupLockTryResult::Acquired(cleanup_fence) = self.try_cleanup_fence(sandbox_id)
        else {
            return Err(Status::unavailable(
                "sandbox cleanup is active; retry the start",
            ));
        };
        // The finalization below writes runtime state after this call may
        // have returned, so it's admitted as a state writer before anything
        // changes: a draining manager refuses the takeover here, and a
        // restart drain waits for the finalization. A start passes on its
        // own admission; the resumer takes one.
        let state_writer = self.state_writer_lease("TeardownTakeover")?;
        // Close the teardown first: suspend cleanup refuses to finish while a
        // teardown still awaits its backup. The row stays `suspending` with
        // its capture pinned until the finalization below; if that fails, the
        // retried start or the resumer finds the superseded teardown and
        // finishes it, and a restart finishes the row as one no teardown owns.
        if running {
            let closed = crate::db::fail_teardown_suspend_operation(
                &*self.db_conn()?,
                sandbox_id,
                generation,
                crate::db::TeardownSuspendFailure::Superseded,
            )
            .map_err(|error| {
                Status::internal(format!("persist superseded teardown suspend: {error}"))
            })?;
            if !closed {
                return Ok(false);
            }
        }
        // The closed teardown's driver may still wait on its upload, and its
        // admission would keep the restored execution's next suspend from
        // starting until the upload ends.
        self.stop_superseded_teardown_driver(&row.id, generation);
        // The finalization runs on its own task with both locks and the
        // state-writer admission, so a start cancelled after the teardown
        // closed doesn't strand the row before its cleanup is persisted.
        let service = self.clone();
        let owned_id = sandbox_id.to_string();
        let finalization = async move {
            let _wake_guard = wake_guard;
            service
                .finalize_suspended_runtime(
                    &row,
                    artifact.local_artifact_id,
                    &artifact.local_path,
                    None,
                    Some(cleanup_fence),
                )
                .await?;
            mark_sandbox_dirty(&service.db, &owned_id);
            tracing::info!(
                target: LOG_TARGET,
                sandbox_id = %owned_id,
                %generation,
                ?requested,
                local_artifact_id = %artifact.local_artifact_id,
                "a newer execution's restore took over a teardown suspend during its backup"
            );
            Ok::<(), Status>(())
        };
        self.task_tracker
            .spawn(
                crate::service::drain::with_state_writer(state_writer, finalization).instrument(
                    crate::service::drain::detached_trace_span("TeardownTakeover", sandbox_id),
                ),
            )
            .await
            .map_err(|error| {
                Status::internal(format!("teardown takeover task failed: {error}"))
            })??;
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
