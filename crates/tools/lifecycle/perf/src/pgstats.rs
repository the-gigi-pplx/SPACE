//! Postgres statistics snapshots and deltas, read through the superuser pool.

use std::collections::BTreeMap;

use serde_json::{Value, json};
use sqlx::{PgPool, Row};

/// Tables whose size and churn the report always shows.
pub const KEY_TABLES: &[&str] = &[
    "sandboxes",
    "sandbox_k8s_executions",
    "sandbox_lifecycle_leases",
    "sandbox_documents",
    "sandbox_lifecycle_changes",
    "sandbox_lifecycle_feed_consumer",
    "sandbox_snapshots",
];

#[derive(Debug, Clone, Default)]
pub struct TableStats {
    pub n: BTreeMap<&'static str, i64>,
}

#[derive(Debug, Clone)]
pub struct Snapshot {
    pub lsn: String,
    pub db: BTreeMap<&'static str, i64>,
    pub wal: BTreeMap<&'static str, i64>,
    pub tables: BTreeMap<String, TableStats>,
    pub at: std::time::Instant,
}

const TABLE_COLS: &[&str] = &[
    "n_tup_ins",
    "n_tup_upd",
    "n_tup_hot_upd",
    "n_tup_del",
    "n_live_tup",
    "n_dead_tup",
    "seq_scan",
    "seq_tup_read",
    "idx_scan",
    "idx_tup_fetch",
    "vacuum_count",
    "autovacuum_count",
    "analyze_count",
    "autoanalyze_count",
    "heap_bytes",
    "index_bytes",
    "total_bytes",
];

const DB_COLS: &[&str] = &[
    "xact_commit",
    "xact_rollback",
    "deadlocks",
    "tup_returned",
    "tup_fetched",
    "tup_inserted",
    "tup_updated",
    "tup_deleted",
    "blks_read",
    "blks_hit",
    "temp_bytes",
];

const WAL_COLS: &[&str] = &["wal_records", "wal_fpi", "wal_bytes"];

pub async fn snapshot(admin: &PgPool) -> anyhow::Result<Snapshot> {
    let lsn: String = sqlx::query_scalar("SELECT pg_current_wal_lsn()::text")
        .fetch_one(admin)
        .await?;
    let row = sqlx::query(
        "SELECT xact_commit, xact_rollback, deadlocks, tup_returned, tup_fetched,
                tup_inserted, tup_updated, tup_deleted, blks_read, blks_hit, temp_bytes
         FROM pg_stat_database WHERE datname = current_database()",
    )
    .fetch_one(admin)
    .await?;
    let db = DB_COLS
        .iter()
        .map(|c| (*c, row.try_get::<i64, _>(*c).unwrap_or(0)))
        .collect();
    let row = sqlx::query("SELECT wal_records, wal_fpi, wal_bytes::bigint AS wal_bytes FROM pg_stat_wal")
        .fetch_one(admin)
        .await?;
    let wal = WAL_COLS
        .iter()
        .map(|c| (*c, row.try_get::<i64, _>(*c).unwrap_or(0)))
        .collect();
    let rows = sqlx::query(
        "SELECT relname::text AS relname, n_tup_ins, n_tup_upd, n_tup_hot_upd, n_tup_del,
                n_live_tup, n_dead_tup, seq_scan, seq_tup_read,
                COALESCE(idx_scan, 0) AS idx_scan, COALESCE(idx_tup_fetch, 0) AS idx_tup_fetch,
                vacuum_count, autovacuum_count, analyze_count, autoanalyze_count,
                pg_relation_size(relid) AS heap_bytes, pg_indexes_size(relid) AS index_bytes,
                pg_total_relation_size(relid) AS total_bytes
         FROM pg_stat_user_tables",
    )
    .fetch_all(admin)
    .await?;
    let mut tables = BTreeMap::new();
    for row in rows {
        let name: String = row.try_get("relname")?;
        let n = TABLE_COLS
            .iter()
            .map(|c| (*c, row.try_get::<i64, _>(*c).unwrap_or(0)))
            .collect();
        tables.insert(name, TableStats { n });
    }
    Ok(Snapshot {
        lsn,
        db,
        wal,
        tables,
        at: std::time::Instant::now(),
    })
}

/// The change from `a` to `b`: counters as deltas, gauges (live and dead
/// tuples, sizes) as `b`'s values.
pub async fn delta(admin: &PgPool, a: &Snapshot, b: &Snapshot) -> anyhow::Result<Value> {
    let wal_bytes: i64 =
        sqlx::query_scalar("SELECT pg_wal_lsn_diff($1::pg_lsn, $2::pg_lsn)::bigint")
            .bind(&b.lsn)
            .bind(&a.lsn)
            .fetch_one(admin)
            .await?;
    let gauge = |c: &str| matches!(c, "n_live_tup" | "n_dead_tup" | "heap_bytes" | "index_bytes" | "total_bytes");
    let mut tables = serde_json::Map::new();
    for (name, after) in &b.tables {
        let before = a.tables.get(name).cloned().unwrap_or_default();
        let mut out = serde_json::Map::new();
        let mut active = KEY_TABLES.contains(&name.as_str());
        for (c, v) in &after.n {
            let d = if gauge(c) {
                *v
            } else {
                v - before.n.get(c).copied().unwrap_or(0)
            };
            if !gauge(c) && d != 0 && !matches!(*c, "seq_scan" | "idx_scan") {
                active = true;
            }
            out.insert((*c).to_owned(), json!(d));
        }
        if active {
            tables.insert(name.clone(), Value::Object(out));
        }
    }
    let db: serde_json::Map<String, Value> = b
        .db
        .iter()
        .map(|(c, v)| ((*c).to_owned(), json!(v - a.db.get(c).copied().unwrap_or(0))))
        .collect();
    let wal: serde_json::Map<String, Value> = b
        .wal
        .iter()
        .map(|(c, v)| ((*c).to_owned(), json!(v - a.wal.get(c).copied().unwrap_or(0))))
        .collect();
    Ok(json!({
        "seconds": (b.at - a.at).as_secs_f64(),
        "wal_lsn_bytes": wal_bytes,
        "database": db,
        "wal": wal,
        "tables": tables,
    }))
}

pub async fn reset_statements(admin: &PgPool) -> anyhow::Result<()> {
    sqlx::query("SELECT pg_stat_statements_reset()")
        .execute(admin)
        .await?;
    Ok(())
}

/// Statement statistics since the last reset, per role, for this database.
pub async fn statements(admin: &PgPool, top: i64) -> anyhow::Result<Value> {
    let totals = sqlx::query(
        "SELECT r.rolname::text AS role, sum(s.calls)::bigint AS calls,
                (sum(s.calls) FILTER (WHERE s.toplevel))::bigint AS top_calls,
                sum(s.rows)::bigint AS rows,
                sum(s.total_exec_time)::float8 AS exec_ms, sum(s.wal_bytes)::bigint AS wal_bytes,
                sum(s.shared_blks_hit)::bigint AS blks_hit, sum(s.shared_blks_read)::bigint AS blks_read,
                sum(s.shared_blks_dirtied)::bigint AS blks_dirtied
         FROM pg_stat_statements s JOIN pg_roles r ON r.oid = s.userid
         WHERE s.dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
         GROUP BY 1 ORDER BY 1",
    )
    .fetch_all(admin)
    .await?;
    let mut by_role = serde_json::Map::new();
    for row in totals {
        by_role.insert(
            row.try_get("role")?,
            json!({
                "calls": row.try_get::<Option<i64>, _>("calls")?,
                "top_calls": row.try_get::<Option<i64>, _>("top_calls")?,
                "rows": row.try_get::<Option<i64>, _>("rows")?,
                "exec_ms": row.try_get::<Option<f64>, _>("exec_ms")?,
                "wal_bytes": row.try_get::<Option<i64>, _>("wal_bytes")?,
                "blks_hit": row.try_get::<Option<i64>, _>("blks_hit")?,
                "blks_read": row.try_get::<Option<i64>, _>("blks_read")?,
                "blks_dirtied": row.try_get::<Option<i64>, _>("blks_dirtied")?,
            }),
        );
    }
    let rows = sqlx::query(
        "SELECT r.rolname::text AS role, s.queryid, s.toplevel, s.calls, s.rows,
                s.total_exec_time::float8 AS exec_ms, s.mean_exec_time::float8 AS mean_ms,
                s.max_exec_time::float8 AS max_ms, s.wal_bytes::bigint AS wal_bytes,
                s.shared_blks_hit AS blks_hit, s.shared_blks_read AS blks_read,
                left(regexp_replace(s.query, '\\s+', ' ', 'g'), 400) AS query
         FROM pg_stat_statements s JOIN pg_roles r ON r.oid = s.userid
         WHERE s.dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
           AND r.rolname <> 'postgres'
         ORDER BY s.total_exec_time DESC LIMIT $1",
    )
    .bind(top)
    .fetch_all(admin)
    .await?;
    let mut list = Vec::new();
    for row in rows {
        list.push(json!({
            "role": row.try_get::<String, _>("role")?,
            "queryid": row.try_get::<Option<i64>, _>("queryid")?,
            "toplevel": row.try_get::<bool, _>("toplevel")?,
            "calls": row.try_get::<i64, _>("calls")?,
            "rows": row.try_get::<i64, _>("rows")?,
            "exec_ms": row.try_get::<f64, _>("exec_ms")?,
            "mean_ms": row.try_get::<f64, _>("mean_ms")?,
            "max_ms": row.try_get::<f64, _>("max_ms")?,
            "wal_bytes": row.try_get::<Option<i64>, _>("wal_bytes")?,
            "blks_hit": row.try_get::<i64, _>("blks_hit")?,
            "blks_read": row.try_get::<i64, _>("blks_read")?,
            "query": row.try_get::<String, _>("query")?,
        }));
    }
    Ok(json!({ "by_role": by_role, "top": list }))
}

/// Dead-tuple and free-space shares of the key tables (`pgstattuple_approx`).
pub async fn bloat(admin: &PgPool) -> anyhow::Result<Value> {
    let mut out = serde_json::Map::new();
    for table in KEY_TABLES {
        let exists: Option<String> = sqlx::query_scalar("SELECT to_regclass($1)::text")
            .bind(table)
            .fetch_one(admin)
            .await?;
        if exists.is_none() {
            continue;
        }
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT table_len, approx_tuple_count::bigint AS tuples, dead_tuple_count,
                    dead_tuple_percent::float8 AS dead_pct, approx_free_percent::float8 AS free_pct
             FROM pgstattuple_approx('{table}'::regclass)"
        )))
        .fetch_one(admin)
        .await?;
        out.insert(
            (*table).to_owned(),
            json!({
                "table_len": row.try_get::<i64, _>("table_len")?,
                "tuples": row.try_get::<i64, _>("tuples")?,
                "dead_tuples": row.try_get::<i64, _>("dead_tuple_count")?,
                "dead_pct": row.try_get::<f64, _>("dead_pct")?,
                "free_pct": row.try_get::<f64, _>("free_pct")?,
            }),
        );
    }
    Ok(Value::Object(out))
}

/// One sample of live contention and background state.
pub async fn sample(admin: &PgPool, feed: bool) -> anyhow::Result<Value> {
    let row = sqlx::query(
        "SELECT count(*) FILTER (WHERE wait_event_type = 'Lock') AS lock_waits,
                count(*) FILTER (WHERE backend_type = 'autovacuum worker') AS autovacuum,
                count(*) FILTER (WHERE state = 'active' AND backend_type = 'client backend') AS active
         FROM pg_stat_activity WHERE datname = current_database()",
    )
    .fetch_one(admin)
    .await?;
    let dead: Option<i64> = sqlx::query_scalar(
        "SELECT n_dead_tup FROM pg_stat_user_tables WHERE relname = 'sandboxes'",
    )
    .fetch_optional(admin)
    .await?;
    let backlog: Option<i64> = if feed {
        sqlx::query_scalar("SELECT count(*) FROM sandbox_lifecycle_changes")
            .fetch_optional(admin)
            .await?
    } else {
        None
    };
    Ok(json!({
        "lock_waits": row.try_get::<i64, _>("lock_waits")?,
        "autovacuum": row.try_get::<i64, _>("autovacuum")?,
        "active": row.try_get::<i64, _>("active")?,
        "sandboxes_dead": dead,
        "feed_backlog": backlog,
    }))
}
