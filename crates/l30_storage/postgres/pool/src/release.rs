//! Which release each service connected to the database runs, read from
//! Postgres's own session tracking.
//!
//! Every pool stamps `application_name` as `<service>@<level>`, where the
//! level is the reader level of the release the process runs
//! ([`READER_LEVEL`]). A release that predates the stamp sends the bare
//! service name, which reads as level 1. Every service keeps at least one
//! connection open (`min_connections` is never below 1), so
//! `pg_stat_activity` lists each running replica with its level, and a
//! release can refuse to start next to a peer it can't run beside. The one
//! blind spot is a replica of a release before the stamp that holds no
//! connection at that moment.

use pplx_space_sql_locator::sql;

use crate::{DbError, Executor};

/// The reader level of this release: 3 for release N+1, the shared core.
/// Release N, which reads everything the shared core writes, is 2.
pub const READER_LEVEL: u32 = 3;

/// The level a bare service name, from a release before the stamp, reads as.
pub const UNSTAMPED_LEVEL: u32 = 1;

/// The cluster controller's service name.
pub const CLUSTER_CONTROLLER: &str = "space-cluster-controller";

/// The services the release pair's order is between: the public, admin and
/// internal APIs, which queue lifecycle operations and roll together, and
/// the cluster controller, which runs them. A pool a service opens under a
/// longer name (`space-cluster-api-visibility`) counts as that service.
/// Every other service's sessions are left out: they don't read or queue
/// these operations, and they roll on their own schedule.
pub const PAIR_SERVICES: [&str; 4] = [
    "space-api",
    "space-admin-api",
    "space-cluster-api",
    CLUSTER_CONTROLLER,
];

/// `application_name` for `service` at this release's level.
pub(crate) fn stamped(service: &str) -> String {
    format!("{service}@{READER_LEVEL}")
}

/// One connected session's service and release level.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Session {
    pub service: String,
    pub level: u32,
}

impl Session {
    /// Read `application_name`: `<service>@<level>`, or a bare service name
    /// at [`UNSTAMPED_LEVEL`]. A stamp whose level isn't a level is an
    /// error: it could be any release, and no level it could stand for is
    /// safe under every rule.
    pub fn parse(application_name: &str) -> Result<Self, UnreadableLevel> {
        match application_name.rsplit_once('@') {
            Some((service, level)) if !service.is_empty() => level.parse().map_or_else(
                |_| {
                    Err(UnreadableLevel {
                        application_name: application_name.to_owned(),
                    })
                },
                |level| {
                    Ok(Self {
                        service: service.to_owned(),
                        level,
                    })
                },
            ),
            _ => Ok(Self::unstamped(application_name)),
        }
    }

    fn unstamped(service: &str) -> Self {
        Self {
            service: service.to_owned(),
            level: UNSTAMPED_LEVEL,
        }
    }

    #[must_use]
    pub fn is_cluster_controller(&self) -> bool {
        self.service == CLUSTER_CONTROLLER
    }

    /// Whether the session is one of [`PAIR_SERVICES`].
    #[must_use]
    pub fn is_pair_service(&self) -> bool {
        PAIR_SERVICES.iter().any(|service| {
            self.service
                .strip_prefix(service)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('-'))
        })
    }
}

/// A session stamped with a level that isn't one.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("session {application_name:?} names no level, so which release it runs is unknown")]
pub struct UnreadableLevel {
    pub application_name: String,
}

/// Why the sessions proved nothing.
#[derive(Debug, thiserror::Error)]
pub enum SessionsError {
    #[error(transparent)]
    Db(#[from] DbError),
    /// A pair service's session carries a level that isn't one.
    #[error(transparent)]
    UnreadableLevel(UnreadableLevel),
}

/// The distinct [`PAIR_SERVICES`] sessions open on this database under the
/// caller's login, the caller's own included. A pair service's session
/// whose stamp names no level fails the read.
pub async fn space_sessions(executor: impl Executor<'_>) -> Result<Vec<Session>, SessionsError> {
    let names = sqlx::query_scalar::<_, String>(sql!(
        "SELECT DISTINCT application_name
         FROM pg_stat_activity
         WHERE datname = current_database()
           AND usename = current_user
           AND application_name LIKE 'space-%'"
    ))
    .fetch_all(executor.into_sqlx())
    .await
    .map_err(DbError::from)?;
    let mut sessions = Vec::new();
    for name in &names {
        match Session::parse(name) {
            Ok(session) if session.is_pair_service() => sessions.push(session),
            Ok(_) => {}
            Err(error) => {
                let service = name
                    .rsplit_once('@')
                    .map_or(name.as_str(), |(service, _)| service);
                if Session::unstamped(service).is_pair_service() {
                    return Err(SessionsError::UnreadableLevel(error));
                }
            }
        }
    }
    sessions.sort();
    sessions.dedup();
    Ok(sessions)
}

/// When the database server last started, and how long ago.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DatabaseStart {
    /// `pg_postmaster_start_time()`, in microseconds since the epoch: equal
    /// across two reads only if the server didn't restart between them.
    pub started_micros: i64,
    /// How long the server has run.
    pub up: std::time::Duration,
}

/// Read [`DatabaseStart`]. After a restart, sessions reconnect over the
/// following seconds, so a session missing from `pg_stat_activity` then may
/// only not have reconnected yet.
pub async fn database_start(executor: impl Executor<'_>) -> Result<DatabaseStart, DbError> {
    let (started_micros, up_micros) = sqlx::query_as::<_, (i64, i64)>(sql!(
        "SELECT (extract(epoch FROM pg_postmaster_start_time()) * 1000000)::bigint,
                (extract(epoch FROM clock_timestamp() - pg_postmaster_start_time()) * 1000000)::bigint"
    ))
    .fetch_one(executor.into_sqlx())
    .await?;
    Ok(DatabaseStart {
        started_micros,
        up: std::time::Duration::from_micros(u64::try_from(up_micros).unwrap_or(0)),
    })
}

#[cfg(test)]
mod tests;
