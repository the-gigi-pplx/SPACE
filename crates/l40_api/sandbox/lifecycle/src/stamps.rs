//! The best-effort lifecycle stamps an action writes after its substrate
//! call succeeds.

use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store as sandbox_store;

use crate::action::SandboxAction;

/// The stamp a successful run of `action` writes after its substrate call.
/// `None` for the actions that write no result lifecycle there: start's arm
/// already attempted its full stamp (`maybe_mark_started_after_start`), wake
/// and restore run their own completion CAS, a suspend on a substrate whose
/// suspend commits the lifecycle itself writes none (see
/// `SubstrateCapabilities::suspend_commits_lifecycle`), and the rest leave
/// the lifecycle alone.
pub fn post_action_stamp(
    action: SandboxAction,
    capabilities: pplx_space_substrate::SubstrateCapabilities,
) -> Option<sandbox_store::action_stamp::ActionStamp> {
    use sandbox_store::action_stamp::ActionStamp;
    match action {
        SandboxAction::Resume => Some(ActionStamp::Resume),
        SandboxAction::Pause => Some(ActionStamp::Pause),
        SandboxAction::Stop | SandboxAction::Kill => Some(ActionStamp::Stop),
        SandboxAction::Suspend => {
            (!capabilities.suspend_commits_lifecycle).then_some(ActionStamp::Suspend)
        }
        SandboxAction::Start
        | SandboxAction::Wake
        | SandboxAction::ImplicitWake(_)
        | SandboxAction::Restore
        | SandboxAction::Checkpoint
        | SandboxAction::EnableSnapshots
        | SandboxAction::DisableSnapshots
        | SandboxAction::Stats
        | SandboxAction::OpenPort
        | SandboxAction::Rollback
        | SandboxAction::Spaced
        | SandboxAction::Update => None,
    }
}

/// Best-effort `sandboxes.lifecycle` write of an action's result. Called from
/// the lifecycle action dispatcher after a substrate operation succeeds
/// (e.g. `pause`, `stop`) to stamp the user-facing result lifecycle onto the
/// row.
///
/// The lifecycle lease decides whether it lands (the `action_stamp` module
/// docs in `pplx-space-sandbox-store`): inside the action's operation it's
/// the final write and closes the operation; outside one it lands only while
/// no operation is open, over a row the action can have run on.
///
/// The `maybe_` prefix is preserved: the helper has always been
/// best-effort (the original shape silently swallowed DB errors). A refusal
/// is another writer winning, so it is logged and the action still succeeds
/// rather than 5xx-ing. Long-running paths that *should* surface a CAS-loss
/// (Restore, Wake) carry their own dedicated CAS upstream of this helper.
pub async fn maybe_update_sandbox_lifecycle(
    db: &Db,
    id: SandboxId,
    stamp: sandbox_store::action_stamp::ActionStamp,
) {
    match sandbox_store::action_stamp::stamp_action_lifecycle(db, id, stamp).await {
        Ok(true) => {}
        Ok(false) => tracing::info!(
            sandbox_id = %id,
            lifecycle = %stamp.lifecycle(),
            "sandbox lifecycle stamp refused: another writer owns the row"
        ),
        Err(err) => tracing::warn!(
            sandbox_id = %id,
            lifecycle = %stamp.lifecycle(),
            error = %err,
            "best-effort sandbox lifecycle update failed"
        ),
    }
}

/// Best-effort write of a successful start: `started`, `on_node`, under the
/// same rule as [`maybe_update_sandbox_lifecycle`] with
/// `ActionStamp::Start`; see that function's doc.
///
/// It also drops a `disk` artifact pin. A disk pin names the bytes of a
/// stopped rootfs, and a started guest can write past them, so once the start
/// lands the pin describes nothing current; the node drops its own pin when a
/// cold start completes (sandbox-manager's `mark_start_succeeded`). Left set,
/// the cluster pin would outlive the next stop and make a later forced drain
/// refuse the sandbox as an unattributable artifact on every tick. The pins
/// this clears are the node drain's (`record_stopped_evacuation_artifact`),
/// which a stopped re-placement's finalize keeps in place. A `full` pin is
/// kept: this write also completes a start that restored a suspended sandbox,
/// and the node keeps that pin across a restore (`mark_restore_succeeded`).
pub async fn maybe_mark_started_after_start(db: &Db, id: SandboxId) {
    match sandbox_store::action_stamp::stamp_started_after_start(db, id).await {
        Ok(true) => {}
        Ok(false) => tracing::info!(
            sandbox_id = %id,
            "post-start sandbox state stamp refused: another writer owns the row"
        ),
        Err(err) => tracing::warn!(
            sandbox_id = %id,
            error = %err,
            "best-effort post-start sandbox state update failed"
        ),
    }
}
