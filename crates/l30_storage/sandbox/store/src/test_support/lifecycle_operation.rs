//! A restore operation another request holds under the lifecycle lease,
//! for other crates' tests whose caller joins or races it: open it, make its
//! writes [`fenced`](crate::lifecycle_lease::fenced) at the returned epoch,
//! then close it, as the api's lifecycle gate does around a restore.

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

/// Closes the operation open at `epoch` as completed. `false`: it wasn't.
pub async fn close_completed(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    epoch: Epoch,
) -> Result<bool, LeaseError> {
    lifecycle_lease::close(executor, sandbox_id, epoch, Outcome::Completed).await
}
