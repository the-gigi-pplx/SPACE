//! Lease-open invariants on real Postgres, each driven to the wait it
//! names by the interleave harness rather than by luck:
//!
//! - a deadline-bound open never lands past its caller's deadline, whatever
//!   it waited on first: a saturated pool (L6) or a row lock released
//!   unchanged (L3);
//! - an open whose key the row records as a superseded suspend's never
//!   lands (L4).
//!
//! "Lands" is what the caller can observe: the deferred open ended
//! [`lease::DeferredEnd::Opened`], or the row isn't byte for byte what it
//! was.

use pplx_space_interleave::{Barrier, saturate};

use super::*;

/// How long the open may take, from when it's issued.
const BUDGET: Duration = Duration::from_millis(300);

/// How long past the budget the obstacle is held, so the open can only
/// reach the row once the deadline has passed.
const OVERSHOOT: Duration = Duration::from_millis(300);

/// What a lone open waits on before it reaches the row.
#[derive(Clone, Copy, Debug)]
enum Obstacle {
    /// Every connection of the opener's pool is held.
    PoolSaturated,
    /// Another transaction holds the sandbox row `FOR UPDATE`, then rolls
    /// back, leaving it unchanged.
    RowLockedUnchanged,
}

/// Whether a lone open of `kind`, bound to [`BUDGET`], landed behind
/// `obstacle`, and how it ended.
async fn lands_late_behind(
    obstacle: Obstacle,
    kind: OperationKind,
    lifecycle: &str,
) -> TestResult<Option<(bool, String)>> {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(None);
    };
    let pool = &test_db.pool;
    let id = insert_sandbox(pool, lifecycle).await?;
    let before = snapshot(pool, id).await?;
    let open_pool = match obstacle {
        Obstacle::PoolSaturated => {
            sqlx::postgres::PgPoolOptions::new()
                .max_connections(1)
                .connect(&test_db.database_url)
                .await?
        }
        Obstacle::RowLockedUnchanged => pool.clone(),
    };
    let db = Db::from(open_pool.clone());
    let late = lease::PendingOpen {
        open_by: Some(Instant::now() + BUDGET),
        ..pending(kind)
    };
    let issued = Instant::now();
    let (opened, end) = match obstacle {
        Obstacle::PoolSaturated => {
            let held = saturate(&open_pool).await?;
            lease::deferred(id, late, async {
                let release = tokio::spawn(async move {
                    tokio::time::sleep(BUDGET + OVERSHOOT).await;
                    drop(held);
                });
                let opened = lease::open_pending_now(&db, id).await;
                release.await?;
                TestResult::Ok(opened)
            })
            .await
        }
        Obstacle::RowLockedUnchanged => {
            let barrier = Barrier::lock_rows(
                pool,
                "SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE",
                id.as_uuid(),
            )
            .await?;
            // Its own pool: the barrier and the open may hold every
            // connection of the test's.
            let observer = sqlx::postgres::PgPoolOptions::new()
                .max_connections(1)
                .connect(&test_db.database_url)
                .await?;
            lease::deferred(id, late, async {
                let release = tokio::spawn(async move {
                    // The open reached the row and waits on it; hold it
                    // until the deadline has passed, then let it go
                    // unchanged.
                    barrier
                        .wait_for_blocked(&observer, "sandboxes", Duration::from_secs(5))
                        .await?;
                    tokio::time::sleep((BUDGET + OVERSHOOT).saturating_sub(issued.elapsed())).await;
                    barrier.abandon().await
                });
                let opened = lease::open_pending_now(&db, id).await;
                release.await?.map_err(|e| format!("the barrier: {e}"))?;
                TestResult::Ok(opened)
            })
            .await
        }
    };
    let opened = opened?;
    let changed = snapshot(pool, id).await? != before;
    let landed = matches!(end, lease::DeferredEnd::Opened { .. }) || changed;
    Ok(Some((
        landed,
        format!(
            "{obstacle:?}: open {:?}, end {end:?}, row changed {changed}, after {:?}",
            opened.as_ref().map_err(ToString::to_string),
            issued.elapsed()
        ),
    )))
}

/// L6: an open that waits for a pooled connection past its caller's
/// deadline lands nothing.
#[tokio::test]
async fn invariant_a_lone_open_never_lands_late_behind_a_saturated_pool() -> TestResult {
    if let Some((landed, how)) =
        lands_late_behind(Obstacle::PoolSaturated, OperationKind::Start, "stopped").await?
    {
        assert!(!landed, "a late open landed: {how}");
    }
    Ok(())
}

/// L3: an open that waits on the sandbox row's lock past its caller's
/// deadline, the row released unchanged, lands nothing.
#[tokio::test]
async fn invariant_a_lone_open_never_lands_late_behind_an_unchanged_row_lock() -> TestResult {
    if let Some((landed, how)) = lands_late_behind(
        Obstacle::RowLockedUnchanged,
        OperationKind::Start,
        "stopped",
    )
    .await?
    {
        assert!(!landed, "a late open landed: {how}");
    }
    Ok(())
}

/// L4: a lone open whose key the row records as a superseded suspend's
/// lands nothing, on a row nothing else holds.
#[tokio::test]
async fn invariant_a_lone_open_with_a_superseded_key_never_lands() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    let key = "superseded-suspend";
    sqlx::query(sql!(
        "UPDATE sandboxes SET op_superseded_keys = ARRAY[$2::TEXT] WHERE id = $1"
    ))
    .bind(id)
    .bind(key)
    .execute(pool)
    .await?;
    let before = snapshot(pool, id).await?;
    let open = lease::PendingOpen {
        key: Some(key.to_owned()),
        ..pending(OperationKind::Suspend)
    };
    let (opened, end) = lease::deferred(id, open, lease::open_pending_now(&db, id)).await;
    let changed = snapshot(pool, id).await? != before;
    assert!(
        !matches!(end, lease::DeferredEnd::Opened { .. }) && !changed,
        "a superseded suspend's open landed: open {:?}, end {end:?}, row changed {changed}",
        opened.as_ref().map_err(ToString::to_string)
    );
    Ok(())
}
