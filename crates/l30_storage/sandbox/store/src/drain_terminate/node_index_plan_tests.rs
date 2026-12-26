//! Plan tests for the node's execution guards on `sandboxes`: the
//! [`NODE_REFERENCES`](super::NODE_REFERENCES) sample and the
//! [`node_unreferenced`] fragment a v2 node's row is deleted under, both run
//! while the caller holds the node row.
//!
//! Every sandbox has a `sandbox_execution` row now, and the node index
//! (`idx_sandbox_execution_node_active`) isn't partial (see db/README.md),
//! so it holds an entry for every sandbox: one with no execution, or a
//! retired one on the same node. These tests bound the rows and blocks each
//! statement handles under both forced plan cache modes, at two fixture
//! sizes, so a plan that reads the node's retired executions or the
//! execution-less rows breaks the bound. Like the crate's other plan tests,
//! they don't name an index.

use pplx_space_db_test_fixtures::plan::{PLAN_CACHE_MODES, explain_prepared};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_residency::node_unreferenced;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

/// Rows of each bulk shape at the smaller fixture; the larger has four times
/// as many.
const BULK: i64 = 5_000;
/// Sandboxes with an active execution, round-robin over [`NODES`] nodes.
const LIVE: i64 = 200;
const NODES: i64 = 20;
/// The node the statements ask about, which also holds every retired
/// execution.
const NODE: &str = "node-3";

/// Add `bulk` sandboxes whose execution on [`NODE`] is retired and `bulk`
/// with no execution, then analyze.
async fn add_bulk(pool: &PgPool, bulk: i64) -> TestResult {
    sqlx::query(sql!(
        "WITH src AS MATERIALIZED (
             SELECT gen_random_uuid() AS id, n FROM generate_series(1, $4) AS n
         ), parent AS (
             INSERT INTO sandboxes
                 (id, user_id, org_id, managed_by, lifecycle, network_policy_generation)
             SELECT id, $1, $2, $3, 'suspended', 1 FROM src
         )
         INSERT INTO sandbox_execution
             (execution_sandbox_id, execution_generation, execution_active, execution_pod_name,
              execution_pod_namespace, execution_state, execution_created_at,
              execution_updated_at, execution_terminated_at, execution_k8s_node_name)
         SELECT id, 1, FALSE, 'space-sbx-retired-' || n, 'sandboxes', 'suspended', NOW(),
                NOW(), NOW(), $5
           FROM src"
    ))
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Kubernetes)
    .bind(bulk)
    .bind(NODE)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO sandboxes
            (id, user_id, org_id, managed_by, lifecycle, network_policy_generation)
         SELECT gen_random_uuid(), $1, $2, $3, 'suspended', 1
           FROM generate_series(1, $4)"
    ))
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Kubernetes)
    .bind(bulk)
    .execute(pool)
    .await?;
    sqlx::query(sql!("ANALYZE sandboxes, sandbox_execution"))
        .execute(pool)
        .await?;
    Ok(())
}

/// [`LIVE`] sandboxes with an active execution, round-robin over the nodes.
async fn add_live(pool: &PgPool) -> TestResult {
    sqlx::query(sql!(
        "WITH src AS MATERIALIZED (
             SELECT gen_random_uuid() AS id, n FROM generate_series(1, $4) AS n
         ), parent AS (
             INSERT INTO sandboxes
                 (id, user_id, org_id, managed_by, lifecycle, network_policy_generation)
             SELECT id, $1, $2, $3, 'started', 1 FROM src
         )
         INSERT INTO sandbox_execution
             (execution_sandbox_id, execution_generation, execution_active, execution_pod_name,
              execution_pod_namespace, execution_state, execution_created_at,
              execution_updated_at, execution_k8s_node_name)
         SELECT id, 1, TRUE, 'space-sbx-live-' || n, 'sandboxes', 'running', NOW(),
                NOW(), 'node-' || (n % $5)
           FROM src"
    ))
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Kubernetes)
    .bind(LIVE)
    .bind(NODES)
    .execute(pool)
    .await?;
    Ok(())
}

/// Explain `prepare`'s statement with `execute` under both plan cache modes
/// at both fixture sizes, and require each plan to handle at most
/// `max_rows` rows and the larger fixture to touch about the blocks the
/// smaller did.
async fn assert_node_bounded(prepare: &str, execute: &str, max_rows: f64) -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    add_live(pool).await?;
    let mut blocks = Vec::new();
    for added in [BULK, 3 * BULK] {
        add_bulk(pool, added).await?;
        for mode in PLAN_CACHE_MODES {
            let plan = explain_prepared(pool, prepare, execute, mode).await?;
            let outline = plan.outline();
            assert!(plan.rows_handled() <= max_rows, "{mode}:{outline}");
            blocks.push((added, mode, plan.blocks_touched()));
        }
    }
    // Four times the retired and execution-less rows, about the same blocks.
    for mode in PLAN_CACHE_MODES {
        let at = |added| {
            blocks
                .iter()
                .find(|(a, m, _)| *a == added && *m == mode)
                .map_or(f64::MAX, |(_, _, blocks)| *blocks)
        };
        assert!(at(3 * BULK) <= at(BULK) + 4.0, "{mode}: {blocks:?}");
    }
    Ok(())
}

/// The node's execution sample reads that node's active executions only.
/// Each of them is counted by the scan, its `LIMIT` and the `APPEND`.
#[tokio::test(flavor = "current_thread")]
async fn node_references_reads_only_the_nodes_active_executions() -> TestResult {
    let per_node = (LIVE / NODES) as f64;
    assert_node_bounded(
        &format!(
            "PREPARE plan_under_test(UUID, TEXT, BIGINT) AS {}",
            super::NODE_REFERENCES.as_str()
        ),
        &format!("EXECUTE plan_under_test(gen_random_uuid(), '{NODE}', 50)"),
        3.0 * per_node + 4.0,
    )
    .await
}

/// The deletion guard stops at the node's first active execution, and reads
/// none of its retired ones.
#[tokio::test(flavor = "current_thread")]
async fn node_unreferenced_stops_at_the_first_active_execution() -> TestResult {
    assert_node_bounded(
        &format!(
            "PREPARE plan_under_test(UUID, TEXT) AS SELECT {}",
            node_unreferenced("$1", "$2")
        ),
        &format!("EXECUTE plan_under_test(gen_random_uuid(), '{NODE}')"),
        8.0,
    )
    .await
}
