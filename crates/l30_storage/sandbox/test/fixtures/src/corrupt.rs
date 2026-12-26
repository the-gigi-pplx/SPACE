//! Values no release writes, and rows no verb chain builds, kept because a
//! reader has a refusal, acceptance or decode-failure arm for them that the
//! test covers.
//!
//! Each function names the value or row and the arm that reads it. No
//! writer in any release stores these values, and no verb chain builds
//! these rows, so a test reaches the arm only by writing them itself.

use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use uuid::Uuid;

use crate::{DbError, Executor, wrote_a_row};

/// Store `cleanup_required` as `sandbox_id`'s lifecycle, through the
/// lifecycle triggers. Fails with `DbErrorKind::NotFound` when the row
/// doesn't exist.
///
/// `cleanup_required` is sandbox-manager's node-local cleanup status, not a
/// stored lifecycle: no control-plane writer in any release has stored it
/// (`pplx_space_sandbox_store`'s lifecycle module docs), and a row holding
/// it parses as an unknown lifecycle. Readers since the initial public
/// release still name it among the terminal values they skip, and the
/// orphaned-restore-pod classifier reads it through its `Unrecognized`
/// arm.
pub async fn node_local_cleanup_status_as_lifecycle(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle = 'cleanup_required' WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Open a memory drop's seal under `token`, expiring 60 seconds from now, at
/// the next epoch of `sandbox_id`'s lifecycle lease. Fails with
/// `DbErrorKind::NotFound` when the row doesn't exist.
///
/// The row is a user restore rolled back to `suspended` with its execution
/// left active, and this seals it. No verb chain builds that: a memory
/// drop's seal (`memory_drop::seal`) refuses the row, since its candidate
/// excludes a row with an active execution. The user restore's sealed-row
/// refusal reads it and reports a memory drop in progress.
pub async fn suspended_row_sealed_beside_its_active_execution(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    token: Uuid,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET lifecycle_epoch = lifecycle_epoch + 1, op_kind = 'suspend',
                    op_owner = 'memory-drop:' || $2::TEXT, op_origin = 'suspended',
                    op_opened_at = NOW(), op_deadline = NOW() + INTERVAL '60 seconds'
              WHERE id = $1"
        ))
        .bind(sandbox_id)
        .bind(token)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Store the `started` evacuation marker on `sandbox_id`'s row, leaving its
/// lifecycle alone. Fails with `DbErrorKind::NotFound` when the row doesn't
/// exist.
///
/// The row is a user restore rolled back to `suspended` with its execution
/// left active. The drain marks a row only as it claims a resident for an
/// evacuation suspend (`drain::claim_evacuation_suspend`, which needs a
/// resident on a force-draining node), and the user restore claim
/// (`restore_lease::claim_user_restore`) clears the marker as it takes the
/// row, so no release marks a rolled-back user restore. The user restore
/// claim reads it through its marked-row refusal, which leaves the row to
/// the evacuation.
pub async fn evacuation_marker_on_a_rolled_back_user_restore(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes SET evacuation_restore_target = 'started' WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move every execution of `sandbox_id` to generation 2, in place. Fails
/// with `DbErrorKind::NotFound` when the sandbox has no execution.
///
/// No writer changes an execution's generation: a replacement claims a new
/// execution under a new pod name, and so a new pod UID. The
/// local-backup-pending read's generation match, which alone refuses the
/// suspend handoff while the pod UID still matches, reads the row.
pub async fn execution_generation_rewritten_in_place(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_execution SET execution_generation = 2 WHERE execution_pod_name IS NOT NULL AND (execution_sandbox_id = $1)"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Delete `sandbox_id`'s row alone, whatever its lifecycle: only what
/// cascades from it goes, and its observed and reconcile state stay. Fails
/// with `DbErrorKind::NotFound` when the row doesn't exist.
///
/// No verb leaves this: a user delete and a discarded create both remove
/// the row through delete's finalization
/// (`pplx_space_sandbox_store::delete::delete_with_dependents`). A reader
/// that meets a row gone from under it (a claimed public delete, an upgrade
/// campaign's member) covers that arm by deleting the row itself.
pub async fn row_deleted_alone(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!("DELETE FROM sandboxes WHERE id = $1"))
            .bind(sandbox_id)
            .execute(executor.into_sqlx())
            .await?,
    )
}
