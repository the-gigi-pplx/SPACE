//! Post-action stamps: writes of a lifecycle action's user-facing result
//! onto `sandboxes` after its substrate call succeeds (for example `paused`
//! after a pause, or `started`/`on_node` after a start). The api's lifecycle
//! dispatcher makes them, best-effort, except one: a pooled create's wake
//! ends with [`stamp_pooled_post_wake`], and its refusal fails the create.
//!
//! Each stamp writes only over a row whose lifecycle, compared case- and
//! whitespace-insensitively, is one its action can be in flight over with no
//! other intent owning the row ([`ActionStamp::admitted`]): the running
//! lifecycles ([`RUNNING`]), plus `stopped` and `restoring` for a start or a
//! stop, and `suspended` for a suspend (a node's projection of the same
//! suspend can land first). So a sweeper's `failed`, a quarantine, a delete's
//! `deleting`, a drain's `suspending`, or a suspend or stop that landed
//! during the node call keeps the row. Those writers don't all take the
//! lifecycle lease yet, so the lease alone can't rule them out.
//!
//! On top of that, the lifecycle lease decides whether the stamp lands
//! ([`crate::lifecycle_lease`]):
//!
//! - Inside the action's operation ([`lifecycle_lease::fenced`]) the stamp
//!   is the operation's final write: it lands while the lease is still at the
//!   operation's epoch and closes the operation in the same statement. A
//!   start also writes over `suspended`, but only one its operation opened
//!   from and that hasn't changed since: a Direct start cold-boots a
//!   `suspended` row and claims no `restoring`, while a `suspended` that
//!   landed after the operation opened (a drain's evacuation) is newer than
//!   the start and keeps the row.
//! - Outside one (a pause or a resume, which open no lease, and a pooled
//!   create's wake) it lands only while no operation is open and no hold is
//!   set. A start outside an operation (only one whose gate found no lease
//!   row, and tests) can't tell its origin, so it writes over `suspended`
//!   as main's Direct start did.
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

/// The lifecycles a running sandbox holds, which every stamp may write over.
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

    /// The lifecycles this stamp may write over outside an operation: its
    /// [`Self::admitted`] ones, and for a start also `suspended` (see the
    /// module docs).
    pub(crate) fn admitted_outside_an_operation(self) -> Vec<&'static str> {
        let mut from = self.admitted();
        if self == Self::Start {
            from.push("suspended");
        }
        from
    }

    /// The lifecycles this stamp may write over inside its operation, on top
    /// of a start's own `suspended` origin (see the module docs).
    pub(crate) fn admitted(self) -> Vec<&'static str> {
        let mut from = RUNNING.to_vec();
        match self {
            Self::Start | Self::Stop => from.extend(["stopped", "restoring"]),
            Self::Suspend => from.push("suspended"),
            Self::Resume | Self::Pause => {}
        }
        from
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
                    AND (
                        LOWER(TRIM(lifecycle)) = ANY($4::TEXT[])
                        OR ($5 AND LOWER(TRIM(lifecycle)) = 'suspended'
                            AND lifecycle_changed_at <= (
                                SELECT go.op_opened_at
                                  FROM sandbox_lifecycle_leases go
                                 WHERE go.sandbox_id = $2
                                   AND go.epoch = $3
                                   AND go.op_kind IS NOT NULL
                                   AND LOWER(TRIM(go.op_origin)) = 'suspended'))
                    )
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
            .bind(stamp.admitted())
            .bind(stamp == ActionStamp::Start)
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
            .bind(stamp.admitted_outside_an_operation())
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
            AND (
                LOWER(TRIM(lifecycle)) = ANY($3::TEXT[])
                OR (LOWER(TRIM(lifecycle)) = 'suspended'
                    AND lifecycle_changed_at <= (
                        SELECT go.op_opened_at
                          FROM sandbox_lifecycle_leases go
                         WHERE go.sandbox_id = $1
                           AND go.epoch = $2
                           AND go.op_kind IS NOT NULL
                           AND LOWER(TRIM(go.op_origin)) = 'suspended'))
            )
            AND (
                SELECT 1
                  FROM sandbox_runtime_upgrade_dispatches d
                 WHERE d.sandbox_id = sandboxes.id
                   AND d.settled_at IS NULL
            ) IS NULL"
    )))
    .bind(id)
    .bind(epoch)
    .bind(match epoch {
        Some(_) => ActionStamp::Start.admitted(),
        None => ActionStamp::Start.admitted_outside_an_operation(),
    })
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
    .bind(ActionStamp::Resume.admitted())
    .bind(lifecycle_lease::fence_epoch(id))
    .execute(executor.into_sqlx())
    .await?;
    Ok(result.rows_affected() > 0)
}

#[cfg(test)]
mod tests;
