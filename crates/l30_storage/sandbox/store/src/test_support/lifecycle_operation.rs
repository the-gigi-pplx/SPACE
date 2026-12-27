//! A restore operation another request holds under the lifecycle lease,
//! for other crates' tests whose caller joins or races it: open it, make its
//! writes [`fenced`](crate::lifecycle_lease::fenced) at the returned epoch,
//! then close it, as the api's lifecycle gate does around a restore. A
//! suspend opens the same way ([`open_suspend`]), for a test of its writes.

use std::time::Duration;

use pplx_space_golden_lifecycle::graph::OperationKind;
use pplx_space_golden_lifecycle::lease::{Epoch, Outcome};
use pplx_space_postgres_pool::Executor;
use pplx_space_sandbox_model::SandboxId;

use crate::lifecycle_lease::{self, Acquired, LeaseError};

/// Opens a restore operation on `sandbox_id` for `deadline`, as a connect's
/// wake opens it: a gated `wake` of the same sandbox joins it. `None`: the
/// lease didn't open (another operation is open, a hold is set, or the row
/// is gone).
pub async fn open_restore(
    executor: impl Executor<'_> + Copy,
    sandbox_id: SandboxId,
    deadline: Duration,
) -> Result<Option<Epoch>, LeaseError> {
    Ok(
        match lifecycle_lease::acquire_joinable(
            executor,
            sandbox_id,
            OperationKind::Restore,
            "test-restore-owner",
            None,
            deadline,
            Some("wake"),
        )
        .await?
        {
            Acquired::Opened { epoch, .. } => Some(epoch),
            _ => None,
        },
    )
}

/// Opens a suspend operation on `sandbox_id` for `deadline`, as the api's
/// lifecycle gate opens a suspend. `None`: the lease didn't open.
pub async fn open_suspend(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    deadline: Duration,
) -> Result<Option<Epoch>, LeaseError> {
    Ok(
        match lifecycle_lease::acquire(
            executor,
            sandbox_id,
            OperationKind::Suspend,
            "test-suspend-owner",
            None,
            deadline,
        )
        .await?
        {
            Acquired::Opened { epoch, .. } => Some(epoch),
            _ => None,
        },
    )
}

/// Closes the operation open at `epoch` as completed. `false`: it wasn't.
pub async fn close_completed(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    epoch: Epoch,
) -> Result<bool, LeaseError> {
    lifecycle_lease::close(executor, sandbox_id, epoch, Outcome::Completed).await
}

/// Claims `sandbox_id`'s user restore inside a restore operation opened for
/// `own_ttl` seconds, as the api's gate does around a user restore, and
/// leaves the operation open. Returns the epoch that owns the restore:
/// `None` when the lease didn't open, or the claim lost and the operation
/// closed as failed.
pub async fn claim_user_restore(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    own_ttl: i64,
) -> Result<Option<i64>, LeaseError> {
    let deadline = Duration::from_secs(own_ttl.unsigned_abs());
    let Some(epoch) = open_restore(pool, sandbox_id, deadline).await? else {
        return Ok(None);
    };
    let claim = crate::restore_lease::claim_user_restore(pool, sandbox_id, own_ttl);
    let claimed = lifecycle_lease::fenced(sandbox_id, epoch, claim).await?;
    claimed_or_closed(pool, sandbox_id, epoch, claimed.is_some()).await
}

/// Claims `sandbox_id`'s evacuation restore toward `target` inside a
/// restore operation opened for `deadline`, as the evacuation driver does.
/// Returns the owning epoch, or `None` as [`claim_user_restore`] does.
pub async fn claim_evacuation_restore(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    target: Option<pplx_space_sandbox_model::SandboxLifecycle>,
    deadline: Duration,
) -> Result<Option<i64>, LeaseError> {
    let Some(epoch) = open_restore(pool, sandbox_id, deadline).await? else {
        return Ok(None);
    };
    let claim = crate::restore_lease::claim_evacuation_restore(pool, sandbox_id, target);
    let claimed = lifecycle_lease::fenced(sandbox_id, epoch, claim).await?;
    claimed_or_closed(pool, sandbox_id, epoch, claimed.is_some()).await
}

async fn claimed_or_closed(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    epoch: Epoch,
    claimed: bool,
) -> Result<Option<i64>, LeaseError> {
    if claimed {
        return Ok(Some(epoch.get()));
    }
    lifecycle_lease::close(pool, sandbox_id, epoch, Outcome::Failed).await?;
    Ok(None)
}

/// The epoch of the restore operation a restoring create's insert opened
/// on `sandbox_id` (its incarnation's first epoch). `0`: none is open.
pub async fn create_restore_epoch(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Epoch, LeaseError> {
    let epoch: Option<i64> = sqlx::query_scalar(pplx_space_sql_locator::sql!(
        "SELECT lifecycle_epoch FROM sandboxes WHERE id = $1 AND op_kind = 'restore'"
    ))
    .bind(sandbox_id)
    .fetch_optional(executor.into_sqlx())
    .await
    .map_err(pplx_space_postgres_pool::DbError::from)?;
    Ok(Epoch::new(epoch.unwrap_or(0)))
}

/// Runs `operation` fenced at the create's own restore operation
/// ([`create_restore_epoch`]), as the create's restore writes do.
pub async fn as_create_restore<T>(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    operation: impl std::future::Future<Output = T>,
) -> Result<T, LeaseError> {
    let epoch = create_restore_epoch(executor, sandbox_id).await?;
    Ok(lifecycle_lease::fenced(sandbox_id, epoch, operation).await)
}

/// Runs `operation` fenced at the restore owner's `epoch` (a claim's
/// `restore_epoch`), as the owner's writes run inside its operation.
pub fn as_owner<T>(
    sandbox_id: SandboxId,
    epoch: i64,
    operation: impl std::future::Future<Output = T>,
) -> impl std::future::Future<Output = T> {
    lifecycle_lease::fenced(sandbox_id, Epoch::new(epoch), operation)
}

/// [`close_completed`] for the owner's `epoch` as a claim returns it.
pub async fn close_owner_completed(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    epoch: i64,
) -> Result<bool, LeaseError> {
    close_completed(executor, sandbox_id, Epoch::new(epoch)).await
}

/// Closes the owner's operation at `epoch` as failed, as its gate does once
/// the owner abandons the restore. `false`: it wasn't open at that epoch.
pub async fn close_owner_failed(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    epoch: i64,
) -> Result<bool, LeaseError> {
    lifecycle_lease::close(executor, sandbox_id, Epoch::new(epoch), Outcome::Failed).await
}

/// Closes the create's own restore operation as rolled back, as the create
/// does once its restore rolls back. `false`: it wasn't open any more.
pub async fn roll_back_create_restore(
    executor: impl Executor<'_> + Copy,
    sandbox_id: SandboxId,
) -> Result<bool, LeaseError> {
    let epoch = create_restore_epoch(executor, sandbox_id).await?;
    lifecycle_lease::close(executor, sandbox_id, epoch, Outcome::RolledBack).await
}

/// [`open_restore`] inside the caller's open transaction (`conn`), so a
/// test can hold the opening uncommitted while a concurrent writer waits on
/// the sandbox row: one statement that opens a restore operation for
/// `deadline` when none is open and no hold is set. `None`: it didn't open.
pub async fn open_restore_in(
    conn: &mut sqlx::PgConnection,
    sandbox_id: SandboxId,
    deadline: Duration,
) -> Result<Option<Epoch>, LeaseError> {
    let epoch: Option<i64> = sqlx::query_scalar(crate::lease_sql!(
        "UPDATE sandboxes s
            SET lifecycle_epoch = ",
        crate::epoch_floor!("s"),
        ",
                op_kind = 'restore', op_owner = 'test-restore-owner',
                op_origin = s.lifecycle,
                op_opened_at = now(),
                op_deadline = now() + make_interval(secs => $2::BIGINT)
          WHERE s.id = $1
            AND s.op_kind IS NULL
            AND s.hold_reason IS NULL
          RETURNING s.lifecycle_epoch"
    ))
    .bind(sandbox_id)
    .bind(i64::try_from(deadline.as_secs()).unwrap_or(i64::MAX))
    .fetch_optional(conn)
    .await
    .map_err(pplx_space_postgres_pool::DbError::from)?;
    Ok(epoch.map(Epoch::new))
}

/// Closes whatever operation is open on `sandbox_id` as rolled back and
/// bumps its epoch, as the reconciler leaves a lapsed operation it repaired
/// without moving the row. `false`: none was open.
pub async fn reconciler_rolled_back(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<bool, LeaseError> {
    let closed = sqlx::query(crate::lease_sql!(
        "UPDATE sandboxes s
            SET lifecycle_epoch = ",
        crate::epoch_floor!("s"),
        ",
                op_kind = NULL, op_owner = NULL, op_origin = NULL,
                op_opened_at = NULL, op_deadline = NULL,
                last_outcome = 'rolled_back', last_outcome_at = now()
          WHERE s.id = $1
            AND s.op_kind IS NOT NULL"
    ))
    .bind(sandbox_id)
    .execute(executor.into_sqlx())
    .await
    .map_err(pplx_space_postgres_pool::DbError::from)?;
    Ok(closed.rows_affected() == 1)
}
