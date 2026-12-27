//! A wake that superseded a suspend after its capture
//! ([`pplx_space_sandbox_store::lifecycle_lease::supersede`]): the suspended
//! execution's pod is retired and the row handed to the wake's restore,
//! which resumes the capture from the source node's local copy while the
//! superseded suspend's upload carries on.

use super::suspend::suspend_pod_deletion_confirmation;
use super::*;

impl KubernetesSubstrate {
    /// Opens a wake's supersede of `sandbox`'s suspend when it's
    /// `suspending` and the wake supersedes it
    /// ([`pplx_space_sandbox_store::lifecycle_lease::PendingOpen::supersede`]):
    /// `None` when it isn't `suspending`, or there's no supersede pending and
    /// no operation in scope; otherwise the charge the restore that follows
    /// carries, once the open committed or joined. Then
    /// [`Self::finish_superseded_handoff`], on a task the request's
    /// cancellation doesn't stop, retires the suspended execution's pod
    /// by UID (blocking, as the
    /// suspend's own handoff does, since the capture is on the node and the
    /// pod holds nothing else), the row moves to `restoring` and unplaced
    /// with the capture still its current local artifact, and hands the
    /// reloaded row to the restore path.
    ///
    /// The superseded suspend may still delete that pod or try to finalize;
    /// the deletion is of the same UID, and its finalize is fenced at its
    /// stale epoch.
    ///
    /// Everything that may refuse the wake runs before the supersede opens,
    /// since the open can't be taken back: the restore's admission
    /// (`charge`, a pre-check of the client's live cap, then its restore
    /// charge) and, for an implicit wake (`wake_activity`), the stored
    /// wake policy, judged in the open's own transaction. The charge comes
    /// back paid for the restore that follows, so its claim doesn't charge
    /// again.
    /// A superseding wake's admission, as a fresh restore claim from
    /// `suspended` decides it: the restore creates a new pod for certain
    /// (the suspended one is retired), so it reserves the client's live slot
    /// before the charge and carries the reservation to that pod's create,
    /// then pays its restore charge. Only a suspend that recorded its
    /// capture gets here, so a wake that's answered busy spends nothing.
    async fn admit_superseding_restore(
        &self,
        charge: &pplx_space_substrate::RecoveryCharge,
        sandbox_id: SandboxId,
    ) -> Result<pplx_space_substrate::RecoveryCharge, SubstrateError> {
        if charge.cap() != pplx_space_substrate::CapPolicy::ReserveAtClaim {
            charge.charge_restore_claim().await?;
            return Ok(charge.after_charge());
        }
        let record = self.unresolved_record(charge, sandbox_id).await?;
        let live = charge.reserve_live_cap(sandbox_id, record.as_ref()).await?;
        let reserved = charge.with_cap(pplx_space_substrate::CapPolicy::Reserved);
        if let Err(error) = reserved.charge_restore_claim().await {
            if let Some(mut live) = live {
                live.no_pod_yet();
            }
            return Err(error);
        }
        let paid = reserved.after_charge();
        Ok(match live {
            Some(live) => paid.with_live(&pplx_space_substrate::client_live_cap::LiveHandoff::new(
                Some(live),
            )),
            None => paid,
        })
    }

    pub(crate) async fn open_superseded_suspend(
        &self,
        sandbox: &Sandbox,
        charge: &pplx_space_substrate::RecoveryCharge,
        wake_activity: Option<pplx_space_substrate::ExecutionActivityKind>,
    ) -> Result<Option<pplx_space_substrate::RecoveryCharge>, SubstrateError> {
        let sandbox_id = sandbox.id;
        if !sandbox
            .lifecycle
            .trim()
            .eq_ignore_ascii_case(SandboxLifecycle::Suspending.as_str())
        {
            return Ok(None);
        }
        // Neither a supersede to open nor an operation in scope that could
        // be one: the plain wake, in the request.
        if !pplx_space_sandbox_store::lifecycle_lease::supersede_is_pending(sandbox_id)
            && pplx_space_sandbox_store::lifecycle_lease::fence_epoch(sandbox_id).is_none()
        {
            return Ok(None);
        }
        // The wake's restore opens over the suspend here, in a commit of
        // its own, before the pod it retires: a suspend that hasn't
        // recorded its capture refuses it, and nothing is touched.
        // Only an admitted supersede opens (`admit_supersede`): one over a
        // suspend still capturing is busy and spends nothing.
        let charge = if pplx_space_sandbox_store::lifecycle_lease::supersede_is_pending(sandbox_id)
            && self.store.suspend_recorded_capture(sandbox_id).await?
        {
            self.store
                .check_superseding_wake_policy(sandbox_id, wake_activity)
                .await?;
            let admitted = self.admit_superseding_restore(charge, sandbox_id).await?;
            pplx_space_sandbox_store::lifecycle_lease::admit_supersede(sandbox_id);
            admitted
        } else {
            charge.clone()
        };
        if let Err(error) = self
            .store
            .open_superseding_restore(sandbox_id, wake_activity)
            .await
        {
            // The restore never opened, so the slot it reserved isn't used.
            if let Some(mut live) = charge.take_live() {
                live.no_pod_yet();
            }
            return Err(error);
        }
        Ok(Some(charge))
    }

    /// The rest of the handoff [`Self::open_superseded_suspend`] opened: the
    /// superseded suspend's pod deleted and the row handed to the restore,
    /// which comes back reloaded. `None` when the open joined, or the
    /// operation isn't a superseding restore of this caller's: nothing to
    /// hand off. Nothing it fails at, or skips, created a pod, so the live
    /// slot the restore reserved is released then; after a failure the row
    /// stays under the restore's lease, whose expiry holds it in quarantine.
    pub(crate) async fn finish_superseded_handoff(
        &self,
        sandbox_id: SandboxId,
        charge: &pplx_space_substrate::RecoveryCharge,
    ) -> Result<Option<Sandbox>, SubstrateError> {
        let handed = match self.store.fenced_by_superseding_restore(sandbox_id).await {
            Ok(true) => self.retire_superseded_suspend(sandbox_id).await.map(Some),
            Ok(false) => Ok(None),
            Err(error) => Err(error),
        };
        if !matches!(handed, Ok(Some(_)))
            && let Some(mut live) = charge.take_live()
        {
            live.no_pod_yet();
        }
        handed
    }

    async fn retire_superseded_suspend(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Sandbox, SubstrateError> {
        // Read under the restore's lease, so the pod deleted below is the
        // superseded suspend's, never a replacement's a later operation
        // installed after this restore lost its lease.
        let epoch = pplx_space_sandbox_store::lifecycle_lease::fence_epoch(sandbox_id).ok_or_else(
            || SubstrateError::Conflict {
                message: format!("sandbox {sandbox_id}: the superseding restore isn't in scope"),
            },
        )?;
        let execution = self
            .store
            .active_execution_status_if_lease_owned(sandbox_id, Some(epoch))
            .await?
            .ok_or_else(|| SubstrateError::SandboxNoPod {
                message: format!(
                    "sandbox {sandbox_id}: the superseded suspend has no execution under the \
                     restore's lease"
                ),
            })?;
        let generation = ExecutionGeneration::new(execution.generation).map_err(|error| {
            SubstrateError::Failed {
                message: format!("invalid active Kubernetes execution generation: {error}"),
            }
        })?;
        let pod_uid = execution
            .pod_uid
            .clone()
            .ok_or_else(|| SubstrateError::SandboxNoPod {
                message: format!("sandbox {sandbox_id}: the superseded suspend's pod has no UID"),
            })?;
        let delete_started = Instant::now();
        let outcome = self
            .k8s_blocking_delete_sandbox_pod_if_uid(&execution.pod_name, &pod_uid)
            .await
            .map_err(|error| SubstrateError::Failed {
                message: format!(
                    "sandbox {sandbox_id}: failed to delete the superseded suspend's pod: {error}"
                ),
            })?;
        suspend_pod_deletion_confirmation(outcome, &execution.pod_name, delete_started.elapsed())?;
        if !self
            .store
            .hand_off_superseded_suspend(sandbox_id, generation, &pod_uid)
            .await?
        {
            return Err(SubstrateError::Unavailable {
                message: format!(
                    "sandbox {sandbox_id} changed before its superseded suspend was handed off"
                ),
            });
        }
        tracing::info!(
            %sandbox_id,
            generation = %generation,
            pod_name = %execution.pod_name,
            "handed a superseded suspend's capture to its wake"
        );
        self.store.require_sandbox(sandbox_id).await
    }
}
