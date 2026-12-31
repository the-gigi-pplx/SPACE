use std::time::Duration;

use pplx_space_db_test_fixtures::try_pg_test_db_with_max_connections;

use crate::{Barrier, fake_session, saturate, terminate};

type TestResult = Result<(), crate::Error>;

/// The barrier sees a statement wait on it, by marker, every time: the
/// `pg_blocking_pids` read the harness stands on is stable.
#[tokio::test]
async fn a_statement_on_a_locked_table_is_seen_waiting_by_its_marker() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(8).await? else {
        return Ok(());
    };
    sqlx::query("CREATE TABLE interleave_probe (id INT PRIMARY KEY, v INT)")
        .execute(&db.pool)
        .await?;
    sqlx::query("INSERT INTO interleave_probe VALUES (1, 0)")
        .execute(&db.pool)
        .await?;
    for round in 0..50 {
        let mut barrier = Barrier::lock_table(&db.pool, "interleave_probe").await?;
        let pool = db.pool.clone();
        let reader = tokio::spawn(async move {
            sqlx::query_scalar::<_, i32>(
                "/*probe-read*/ SELECT v FROM interleave_probe WHERE id = 1",
            )
            .fetch_one(&pool)
            .await
        });
        barrier
            .wait_for_blocked(&db.pool, "probe-read", Duration::from_secs(5))
            .await?;
        sqlx::query("UPDATE interleave_probe SET v = $1 WHERE id = 1")
            .bind(round + 1)
            .execute(barrier.conn())
            .await?;
        barrier.release().await?;
        // The read ran after the write the barrier landed in its gap.
        assert_eq!(reader.await??, round + 1);
    }
    Ok(())
}

/// A statement blocked outside the marker fails the wait instead of
/// passing a test that never reached its interleaving.
#[tokio::test]
async fn a_statement_blocked_outside_the_marker_fails_the_wait() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(8).await? else {
        return Ok(());
    };
    sqlx::query("CREATE TABLE interleave_other (id INT)")
        .execute(&db.pool)
        .await?;
    let barrier = Barrier::lock_table(&db.pool, "interleave_other").await?;
    let pool = db.pool.clone();
    let reader = tokio::spawn(async move {
        sqlx::query("/*unexpected*/ SELECT 1 FROM interleave_other")
            .execute(&pool)
            .await
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let waited = barrier
        .wait_for_blocked(&db.pool, "wanted-statement", Duration::from_secs(2))
        .await;
    waited.expect_err("an unrelated statement is not the marker");
    barrier.abandon().await?;
    reader.await??;
    Ok(())
}

/// A saturated pool's next acquire waits until a held connection drops.
#[tokio::test]
async fn a_saturated_pool_waits_for_a_connection() -> TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db_with_max_connections(2).await?
    else {
        return Ok(());
    };
    let mut held = saturate(&db.pool).await?;
    let waited = tokio::time::timeout(Duration::from_millis(200), db.pool.acquire()).await;
    assert!(waited.is_err(), "the acquire waits");
    held.pop();
    let acquired = tokio::time::timeout(Duration::from_secs(2), db.pool.acquire()).await;
    assert!(acquired.is_ok(), "a dropped connection frees the acquire");
    Ok(())
}

/// A fake session is listed under its name and ends when terminated.
#[tokio::test]
async fn a_fake_session_is_listed_and_terminated() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(8).await? else {
        return Ok(());
    };
    // The server is shared: count this database's sessions only.
    let _session = fake_session(&db.database_url, "interleave-fake-peer").await?;
    let listed: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_stat_activity
          WHERE datname = current_database() AND application_name = 'interleave-fake-peer'",
    )
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(listed, 1);
    assert_eq!(terminate(&db.pool, "interleave-fake-peer").await?, 1);
    Ok(())
}
