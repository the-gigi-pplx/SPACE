//! Deterministic interleavings against a real PostgreSQL, without hooks in
//! the code under test.
//!
//! A race between two writers is a statement of one landing between two
//! statements of the other. The tools here place it there using only the
//! database's own locks, so a test reaches the interleaving at any commit,
//! old or new, without a hook in production code:
//!
//! - [`Barrier`] holds a lock (a table's, or rows' `FOR UPDATE`) in its own
//!   transaction. [`Barrier::wait_for_blocked`] returns once another
//!   session waits on it in a statement that matches a marker, read from
//!   `pg_blocking_pids` and the waiting statement's text, so the test knows
//!   which statement the code under test stopped at. The test then writes
//!   on the barrier's own connection (the other writer's statements, landing
//!   in the gap) and [`Barrier::release`]s it.
//! - [`saturate`] holds every connection of a pool, so the next acquire
//!   waits, as under load.
//! - [`fake_session`] opens a connection under any `application_name`, a
//!   stand-in for another service's replica; [`terminate`] drops sessions
//!   the way a network fault or database restart does.
//!
//! An invariant is then checked on what the code under test answered and
//! on the rows it left, not on its log.

use std::time::Duration;

use sqlx::pool::PoolConnection;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgPool, Postgres};
use sqlx::{Connection, Transaction};
use tokio::time::Instant;

/// The error the harness returns.
pub type Error = Box<dyn std::error::Error + Send + Sync>;

/// How often a wait polls `pg_stat_activity`.
const POLL: Duration = Duration::from_millis(10);

/// A session waiting on a [`Barrier`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Blocked {
    pub pid: i32,
    pub query: String,
}

/// A lock held in its own transaction until [`Barrier::release`].
pub struct Barrier {
    tx: Transaction<'static, Postgres>,
    pid: i32,
}

impl Barrier {
    /// Hold `table` in `ACCESS EXCLUSIVE` mode: every statement that reads
    /// or writes it waits, so the first one the code under test reaches is
    /// where it stops.
    pub async fn lock_table(pool: &PgPool, table: &str) -> Result<Self, Error> {
        let mut tx = pool.begin().await?;
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *tx)
            .await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"
        )))
        .execute(&mut *tx)
        .await?;
        Ok(Self { tx, pid })
    }

    /// Hold the rows `select` (a `SELECT … FOR UPDATE` with `$1`) locks for
    /// `id`, so a writer to them waits without anything changing.
    pub async fn lock_rows(
        pool: &PgPool,
        select: &str,
        id: sqlx::types::Uuid,
    ) -> Result<Self, Error> {
        let mut tx = pool.begin().await?;
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *tx)
            .await?;
        sqlx::query(sqlx::AssertSqlSafe(select.to_owned()))
            .bind(id)
            .execute(&mut *tx)
            .await?;
        Ok(Self { tx, pid })
    }

    /// The barrier's backend.
    #[must_use]
    pub const fn pid(&self) -> i32 {
        self.pid
    }

    /// The barrier's connection, inside its transaction: what a test writes
    /// here lands, when released, before the blocked statement runs.
    pub fn conn(&mut self) -> &mut PgConnection {
        &mut self.tx
    }

    /// Wait until a session (read through `observer`, another pool) waits
    /// on this barrier in a statement containing `marker`, or fail after
    /// `timeout`. A session blocked on the barrier in a statement without
    /// the marker fails at once: the code under test stopped somewhere the
    /// test didn't expect, and the interleaving it meant isn't reached.
    pub async fn wait_for_blocked(
        &self,
        observer: &PgPool,
        marker: &str,
        timeout: Duration,
    ) -> Result<Blocked, Error> {
        let deadline = Instant::now() + timeout;
        loop {
            let blocked = blocked_on(observer, self.pid).await?;
            if let Some(hit) = blocked.iter().find(|b| b.query.contains(marker)) {
                return Ok(hit.clone());
            }
            if let Some(other) = blocked.first() {
                return Err(format!(
                    "blocked on the barrier outside the marked statement ({marker:?}): {}",
                    other.query
                )
                .into());
            }
            if Instant::now() >= deadline {
                return Err(format!("no session blocked on the barrier at {marker:?}").into());
            }
            tokio::time::sleep(POLL).await;
        }
    }

    /// Commit what the test wrote and let the blocked statement run.
    pub async fn release(self) -> Result<(), Error> {
        self.tx.commit().await?;
        Ok(())
    }

    /// Roll back and let the blocked statement run on unchanged rows.
    pub async fn abandon(self) -> Result<(), Error> {
        self.tx.rollback().await?;
        Ok(())
    }
}

/// The sessions `pg_blocking_pids` says wait on `pid`, and the statement
/// each runs.
pub async fn blocked_on(observer: &PgPool, pid: i32) -> Result<Vec<Blocked>, Error> {
    let rows: Vec<(i32, String)> = sqlx::query_as(
        "SELECT pid, query FROM pg_stat_activity
          WHERE $1 = ANY(pg_blocking_pids(pid))
          ORDER BY pid",
    )
    .bind(pid)
    .fetch_all(observer)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(pid, query)| Blocked { pid, query })
        .collect())
}

/// Hold every connection `pool` may open, so its next acquire waits until
/// one is dropped.
pub async fn saturate(pool: &PgPool) -> Result<Vec<PoolConnection<Postgres>>, Error> {
    let max = pool.options().get_max_connections();
    let mut held = Vec::new();
    for _ in 0..max {
        held.push(pool.acquire().await?);
    }
    Ok(held)
}

/// A connection to `database_url` stamped `application_name`, standing in
/// for a replica of another service or release. Dropping it disconnects
/// the stand-in.
pub async fn fake_session(
    database_url: &str,
    application_name: &str,
) -> Result<PgConnection, Error> {
    let options: PgConnectOptions = database_url.parse()?;
    Ok(PgConnection::connect_with(&options.application_name(application_name)).await?)
}

/// End every session of this database named `application_name`, as a
/// network fault or a server restart does. Returns how many ended.
pub async fn terminate(observer: &PgPool, application_name: &str) -> Result<usize, Error> {
    let ended: Vec<bool> = sqlx::query_scalar(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
          WHERE datname = current_database() AND application_name = $1",
    )
    .bind(application_name)
    .fetch_all(observer)
    .await?;
    Ok(ended.into_iter().filter(|ended| *ended).count())
}

#[cfg(test)]
mod tests;
