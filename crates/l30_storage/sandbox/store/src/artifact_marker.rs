//! Writes of the row's current local artifact marker
//! (`current_local_artifact_id`, `_kind` and `_origin`): which immutable
//! local artifact a node published for the sandbox, and the operation that
//! published it.
//!
//! The caller owns the transaction and the checks around the write: it
//! takes the sandbox row lock (`SELECT ... FOR UPDATE`) first and refuses an
//! artifact already claimed for snapshot deletion before calling here.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId};
use pplx_space_sql_locator::sql;

/// **Observed projection.** Set the current local artifact marker to the
/// artifact a node reported publishing, with `origin` as the operation that
/// published it, or clear all three columns when `artifact` is `None`.
///
/// No guard beyond the id: no lifecycle predicate of its own. It relies on
/// the caller's row lock and deleting-snapshot check in the same
/// transaction. The caller must pass its open transaction.
///
/// A suspend's pin under an open suspend is that suspend's capture landing
/// on its node: the same write records the step (`op_captured_epoch`) at
/// the row's epoch, which the caller's fence holds. A wake may supersede the
/// suspend from then on, while its upload and register run.
pub async fn set_current_local_artifact<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    artifact: Option<(LocalArtifactId, ArtifactKind)>,
    origin: ArtifactOrigin,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET current_local_artifact_id = $2,
                current_local_artifact_kind = $3,
                current_local_artifact_origin = CASE WHEN $2 IS NULL THEN NULL ELSE $4 END,
                op_captured_epoch = CASE
                    WHEN $2 IS NOT NULL AND $4 = 'suspend' AND op_kind = 'suspend'
                    THEN lifecycle_epoch ELSE op_captured_epoch END
          WHERE id = $1"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(artifact.map(|(id, _)| id.as_uuid()))
    .bind(artifact.map(|(_, kind)| kind.as_str()))
    .bind(origin.as_str())
    .execute(tx.into_sqlx())
    .await?;
    Ok(())
}
