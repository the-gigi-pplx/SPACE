//! Post-action stamps: writes of a lifecycle action's user-facing result
//! onto `sandboxes` after its substrate call succeeds (for example `paused`
//! after a pause, or `started`/`on_node` after a start). The api's lifecycle
//! dispatcher makes them, best-effort, except one: a pooled create's wake
//! ends with [`stamp_pooled_post_wake`], and its refusal fails the create.
//!
//! The lifecycle lease decides whether a stamp lands
//! ([`crate::lifecycle_lease`]):
//!
//! - Inside the action's operation ([`lifecycle_lease::fenced`]) the stamp
//!   is the operation's final write: it lands while the lease is still at the
//!   operation's epoch and closes the operation in the same statement. No
//!   other lifecycle operation can have moved the row since it opened, but
//!   the background writers that don't take the lease yet (the
//!   transient-lifecycle sweeper's `failed`, a quarantine, a drain's
//!   evacuation claim and finalize, an idle delete) still can. So the stamp
//!   refuses every value only one of them leaves ([`OUTSIDE_THE_LEASE`]),
//!   and a stop also refuses `suspended`. A start writes over `suspended`,
//!   since a Direct start cold-boots a `suspended` row and claims no
//!   `restoring`; on Kubernetes, a drain that evacuates the sandbox during
//!   the start's node call and finalizes `suspended` before this stamp is
//!   the one case main refuses and this doesn't (see the README's remaining
//!   legacy).
//! - Outside one (a pause or a resume, which open no lease, and a pooled
//!   create's wake) it lands only while no operation is open and no hold is
//!   set, and only over a row its action can have run on: one that's
//!   [`RUNNING`], or, for a start, a stop or a suspend, also `stopped`,
//!   `suspended` or `restoring`. So a sweeper's `failed`, a quarantine, or a
//!   delete, suspend or stop that came and went during the node call keeps
//!   the row.
//!
//! Either way a stamp refuses a row with an unsettled runtime-upgrade
//! dispatch. A refused stamp matches zero rows: another writer won, which
//! each verb returns as `false`.

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};

use crate::lifecycle_lease;

/// A lifecycle action's post-action stamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActionStamp {
    /// `started` after a start.
    Start,
    /// `started` after a resume.
    Resume,
    /// `paused` after a pause.
    Pause,
    /// `stopped` after a stop or a kill.
    Stop,
    /// `suspended` after a suspend on a substrate whose suspend does not
    /// commit the lifecycle itself (Direct).
    Suspend,
}

/// The lifecycles a running sandbox holds, which every stamp outside an
/// operation may write over.
pub const RUNNING: [&str; 8] = [
    "created",
    "creating",
    "starting",
    "started",
    "pausing",
    "paused",
    "resuming",
    "checkpointing",
];

/// The lifecycles only a writer outside the lifecycle lease leaves on a row
/// while an operation is open, which a stamp inside the operation refuses.
pub const OUTSIDE_THE_LEASE: [&str; 6] = [
    "failed",
    "quarantined",
    "deleting",
    "deleted",
    "suspending",
    "stopping",
];

impl ActionStamp {
    /// The lifecycle this stamp writes.
    pub const fn lifecycle(self) -> SandboxLifecycle {
        match self {
            Self::Start | Self::Resume => SandboxLifecycle::Started,
            Self::Pause => SandboxLifecycle::Paused,
            Self::Stop => SandboxLifecycle::Stopped,
            Self::Suspend => SandboxLifecycle::Suspended,
        }
    }

    /// The lifecycles this stamp may write over outside an operation.
    fn outside_operation(self) -> Vec<&'static str> {
        let mut from = RUNNING.to_vec();
        if matches!(self, Self::Start | Self::Stop | Self::Suspend) {
            from.extend(["stopped", "suspended", "restoring"]);
        }
        from
    }

    /// The lifecycles this stamp refuses inside its operation.
    fn refused_in_operation(self) -> Vec<&'static str> {
        let mut refused = OUTSIDE_THE_LEASE.to_vec();
        if !matches!(self, Self::Start | Self::Suspend) {
            refused.push("suspended");
        }
        refused
    }
}

/// **Operation step.** Stamp `stamp`'s lifecycle onto the row, ending a
/// lifecycle action (see the module docs). Returns whether the row was
/// written; `false` means the row is gone or another writer owns it.
pub async fn stamp_action_lifecycle(
    executor: impl Executor<'_>,
    id: SandboxId,
    stamp: ActionStamp,
) -> Result<bool, DbError> {
    let written = match lifecycle_lease::fence_epoch(id) {
        Some(epoch) => {
            sqlx::query_scalar::<_, i64>(crate::lease_sql!(crate::closing_write!(
                "$2",
                "$3",
                "UPDATE sandboxes
                    SET lifecycle = $1
                  WHERE id = $2
                    AND LOWER(TRIM(lifecycle)) <> ALL($4::TEXT[])
                    AND (
                        SELECT 1
                          FROM sandbox_runtime_upgrade_dispatches d
                         WHERE d.sandbox_id = sandboxes.id
                           AND d.settled_at IS NULL
                    ) IS NULL"
            )))
            .bind(stamp.lifecycle().as_str())
            .bind(id)
            .bind(Some(epoch))
            .bind(stamp.refused_in_operation())
            .fetch_one(executor.into_sqlx())
            .await?
                > 0
        }
        None => {
            sqlx::query(crate::lease_sql!(
                "UPDATE sandboxes
                    SET lifecycle = $1
                  WHERE id = $2
                    AND LOWER(TRIM(lifecycle)) = ANY($4::TEXT[])
                    AND (
                        SELECT 1
                          FROM sandbox_runtime_upgrade_dispatches d
                         WHERE d.sandbox_id = sandboxes.id
                           AND d.settled_at IS NULL
                    ) IS NULL
                    AND ",
                crate::lease_allows!("$2", "$3")
            ))
            .bind(stamp.lifecycle().as_str())
            .bind(id)
            .bind(None::<i64>)
            .bind(stamp.outside_operation())
            .execute(executor.into_sqlx())
            .await?
            .rows_affected()
                > 0
        }
    };
    lifecycle_lease::note_closed(id, written);
    Ok(written)
}

/// **Operation step.** Stamp a successful start, `started` and `on_node`,
/// onto the row, dropping a `disk` artifact pin and keeping a `full` one.
/// Same rule as [`stamp_action_lifecycle`] with [`ActionStamp::Start`]; it
/// does not touch the node assignment. Returns whether the row was written.
/// The api's `maybe_mark_started_after_start` documents why the `disk` pin
/// goes.
pub async fn stamp_started_after_start(
    executor: impl Executor<'_>,
    id: SandboxId,
) -> Result<bool, DbError> {
    let epoch = lifecycle_lease::fence_epoch(id);
    let written = sqlx::query_scalar::<_, i64>(crate::lease_sql!(crate::closing_write!(
        "$1",
        "$2",
        "UPDATE sandboxes
            SET lifecycle = 'started',
                placement = 'on_node',
                current_local_artifact_id = CASE
                    WHEN current_local_artifact_kind = 'disk' THEN NULL
                    ELSE current_local_artifact_id
                END,
                current_local_artifact_kind = CASE
                    WHEN current_local_artifact_kind = 'disk' THEN NULL
                    ELSE current_local_artifact_kind
                END,
                current_local_artifact_origin = CASE
                    WHEN current_local_artifact_kind = 'disk' THEN NULL
                    ELSE current_local_artifact_origin
                END
          WHERE id = $1
            AND CASE WHEN $2::BIGINT IS NULL
                     THEN LOWER(TRIM(lifecycle)) = ANY($3::TEXT[])
                     ELSE LOWER(TRIM(lifecycle)) <> ALL($4::TEXT[])
                END
            AND (
                SELECT 1
                  FROM sandbox_runtime_upgrade_dispatches d
                 WHERE d.sandbox_id = sandboxes.id
                   AND d.settled_at IS NULL
            ) IS NULL"
    )))
    .bind(id)
    .bind(epoch)
    .bind(ActionStamp::Start.outside_operation())
    .bind(ActionStamp::Start.refused_in_operation())
    .fetch_one(executor.into_sqlx())
    .await?
        > 0;
    lifecycle_lease::note_closed(id, written);
    Ok(written)
}

/// **Operation step.** Stamp a pooled create's completed wake, `started`
/// and `on_node` on `active_node_id`, onto the row. Returns whether the row
/// was written; `false` means the row is gone or another writer moved it
/// while the wake was in flight, and the caller must surface that rather
/// than report the sandbox started.
///
/// A pooled create opens no operation, so this is a stamp outside one, over
/// a [`RUNNING`] row only: the pooled claim inserts the row `paused`, the
/// wake resumes it, and a Kubernetes activation receipt can project `started`
/// before this stamp.
pub async fn stamp_pooled_post_wake(
    executor: impl Executor<'_>,
    id: SandboxId,
    active_node_id: Option<NodeId>,
) -> Result<bool, DbError> {
    let result = sqlx::query(crate::lease_sql!(
        "UPDATE sandboxes
            SET lifecycle = 'started',
                placement = 'on_node',
                active_node_id = $1,
                placement_changed_at = NOW()
          WHERE id = $2
            AND LOWER(TRIM(lifecycle)) = ANY($3::TEXT[])
            AND ",
        crate::lease_allows!("$2", "$4")
    ))
    .bind(active_node_id)
    .bind(id)
    .bind(ActionStamp::Resume.outside_operation())
    .bind(lifecycle_lease::fence_epoch(id))
    .execute(executor.into_sqlx())
    .await?;
    Ok(result.rows_affected() > 0)
}

#[cfg(test)]
mod tests;
