//! The connect's settlement of a `suspending` row under the supersede
//! switch ([`crate::golden_lifecycle::Gate::supersedes_captured_suspends`]).

use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_golden_lifecycle::graph::OperationKind;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle as L};
use pplx_space_sandbox_store::lifecycle_lease::{self as lease, Acquired, CapturedStep};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::*;

/// A started sandbox with a suspend open, moved to `suspending`, its capture
/// recorded and its upload still `creating`.
async fn captured_suspend_mid_upload(db: &Db, pool: &PgPool) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, managed_by, lifecycle, placement, network_policy_generation
         )
         VALUES ($1, $2, $3, 'space', 'started', 'on_node', 1)"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;
    let minute = std::time::Duration::from_secs(60);
    let Acquired::Opened { epoch, .. } =
        lease::acquire(db, id, OperationKind::Suspend, "suspender", None, minute).await?
    else {
        return Err("the suspend didn't open".into());
    };
    assert!(lease::write_lifecycle_fenced(db, id, epoch, L::Started, L::Suspending).await?);
    let step = lease::fenced(id, epoch, lease::record_captured(db, id, None)).await?;
    assert_eq!(step, CapturedStep::Recorded);
    sqlx::query(sql!(
        "INSERT INTO snapshots (
             sandbox_id, type, state, artifact_kind, artifact_origin, local_artifact_id
         )
         VALUES ($1, 'full', 'creating', 'full', 'suspend', $2)"
    ))
    .bind(id)
    .bind(uuid::Uuid::now_v7())
    .execute(pool)
    .await?;
    Ok(id)
}

/// With the supersede on, a connect doesn't wait on the upload of a suspend
/// still open, which its wake supersedes; with it off, it waits on that
/// upload, as the connect fence did before the supersede.
#[tokio::test]
async fn an_open_suspend_releases_the_upload_wait_only_with_the_supersede_on() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = captured_suspend_mid_upload(&db, pool).await?;
    let sandbox = crate::controllers::sandbox::fetch_sandbox(pool, id)
        .await?
        .ok_or("the sandbox exists")?;
    assert_eq!(sandbox.lifecycle, "suspending");
    let mut state = AppState::from_pool(pool.clone()).await?;
    for (on, pending) in [(true, false), (false, true)] {
        state.sandbox_controller = state.sandbox_controller.clone().with_golden_lifecycle(
            crate::golden_lifecycle::Gate::new(crate::golden_lifecycle::Config {
                supersede_captured_suspends: on,
                ..crate::golden_lifecycle::Config::default()
            }),
        );
        state.use_test_inline_lifecycle();
        assert_eq!(
            suspend_upload_pending(&state, &sandbox).await,
            pending,
            "supersede on: {on}"
        );
    }
    Ok(())
}

/// A connect that couldn't read the row again answers a wake's `412` as
/// not found, as main's fresh re-read did, and passes every other refusal
/// through.
#[test]
fn an_unread_wake_refusal_answers_not_found() {
    use axum::http::StatusCode;
    let invalid = E2bApiError::new(StatusCode::PRECONDITION_FAILED, "Sandbox is not ready");
    assert_eq!(unread_wake_refusal(invalid).status, StatusCode::NOT_FOUND);
    for status in [
        StatusCode::CONFLICT,
        StatusCode::SERVICE_UNAVAILABLE,
        StatusCode::INTERNAL_SERVER_ERROR,
    ] {
        let err = E2bApiError::new(status, "refused");
        assert_eq!(unread_wake_refusal(err).status, status);
    }
}
