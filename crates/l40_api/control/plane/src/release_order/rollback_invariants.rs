//! Rollback invariants of the order gate, each a class a review found one
//! instance of:
//!
//! 1. A controller whose rules drain on rollback holds on work it can't
//!    run whatever sessions are live, including none (a newer replica that
//!    died is no evidence that its work is gone).
//! 2. The gate reads the rows it drains after every piece of evidence of
//!    which releases run, so work committed by a release seen leaving is
//!    read too.
//! 3. A rollback the shipped controller chart runs keeps a replica that
//!    can drain the work the rolled-back replica waits on, at every
//!    replica count.

use std::time::Duration;

use pplx_space_db_test_fixtures::{SEED_ORG_ID, pg_test_db};
use pplx_space_test_env::TestResult;

use super::*;

/// Invariant 1: with work it can't run queued (an `ecw` operation, which
/// only a newer release runs) and no session of any other release
/// connected, a draining controller doesn't start.
#[tokio::test]
async fn invariant_a_draining_controller_holds_on_queued_work_with_no_newer_session() -> TestResult
{
    if !RULES.controller_rollback_drains {
        // This release runs everything it finds; nothing to drain.
        return Ok(());
    }
    let db = pg_test_db().await?;
    sqlx::query(sqlx::AssertSqlSafe(
        "INSERT INTO public_operations (operation_id, org_id, api_product, kind)
         VALUES (gen_random_uuid(), $1, 'ecw', 'wake_sandbox')",
    ))
    .bind(SEED_ORG_ID)
    .execute(&db.pool)
    .await?;
    let shutdown = CancellationToken::new();
    let gate = {
        let gate_db = Db::from(db.pool.clone());
        let shutdown = shutdown.clone();
        tokio::spawn(async move {
            // No pods beside it: the drain is from the queued work alone.
            await_with(
                &gate_db,
                Role::ClusterController,
                "test",
                &shutdown,
                TIMING,
                &mut Evidence::Listed(pods::Seen {
                    running: Vec::new(),
                    ready_controllers: Vec::new(),
                }),
            )
            .await
        })
    };
    tokio::time::sleep(Duration::from_secs(3)).await;
    let started = gate.is_finished();
    shutdown.cancel();
    let _ = gate.await;
    assert!(
        !started,
        "the controller started with an ecw operation queued and no newer session"
    );
    Ok(())
}

const GATE_SOURCE: &str = include_str!("../release_order.rs");

/// The body of the gate function that reads the rollback rows.
fn work_reader() -> &'static str {
    let (before, after) = GATE_SOURCE
        .split_once("pending_rollback_work(")
        .expect("the gate reads the rollback rows");
    let (_, head) = before
        .rsplit_once("\nasync fn ")
        .expect("inside a function");
    let (tail, _) = after.split_once("\n}\n").unwrap_or((after, ""));
    let body = format!("{head}pending_rollback_work({tail}");
    Box::leak(body.into_boxed_str())
}

/// Invariant 2: in the function that reads the rollback rows, the rows
/// are the last read: every session and pod read comes before them.
#[test]
fn invariant_the_gate_reads_its_rollback_rows_after_its_evidence() {
    let body = work_reader();
    let work = body.find("pending_rollback_work(").expect("the rows");
    for evidence in ["space_sessions(", "pod_sessions("] {
        if let Some(read) = body.find(evidence) {
            assert!(
                read < work,
                "the gate reads {evidence}..) after the rollback rows: \
                 work committed in between is missed\n{body}"
            );
        }
    }
}

/// How the controller's Deployment replaces its pods.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Strategy {
    Recreate,
    Rolling {
        max_unavailable: u32,
        max_surge: u32,
    },
}

const CONTROLLER_CHART: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../../infra/space/kind/charts/space-cluster-controller-local/templates/deployment.yaml"
));

fn setting(block: &str, key: &str) -> u32 {
    block
        .lines()
        .find_map(|line| line.trim().strip_prefix(key)?.trim().parse().ok())
        .unwrap_or(0)
}

/// The strategy the chart renders at `replicas`: the template's one
/// `replicaCount` conditional, if any, picks its branch.
fn strategy(replicas: u32) -> Strategy {
    let (_, block) = CONTROLLER_CHART
        .split_once("  strategy:")
        .expect("a strategy");
    let (block, _) = block.split_once("\n  template:").unwrap_or((block, ""));
    let branch = if block.contains("if gt (int .Values.replicaCount) 1") {
        let (multi, single) = block.split_once("{{- else }}").expect("both branches");
        if replicas > 1 { multi } else { single }
    } else {
        block
    };
    if branch.contains("type: Recreate") {
        Strategy::Recreate
    } else {
        Strategy::Rolling {
            max_unavailable: setting(branch, "maxUnavailable:"),
            max_surge: setting(branch, "maxSurge:"),
        }
    }
}

/// Roll `replicas` newer controller replicas back to older ones with
/// `work` queued that only a newer replica runs. An older replica goes
/// ready only once the work is gone; a newer one drains a unit a step.
/// Returns whether the rollback completes.
fn roll_back(strategy: Strategy, replicas: u32, mut work: u32) -> bool {
    let (mut newer, mut older_ready, mut older_held) = (replicas, 0, 0);
    for _ in 0..(4 * (replicas + work) + 8) {
        if newer == 0 && older_held == 0 && older_ready == replicas {
            return true;
        }
        match strategy {
            Strategy::Recreate => {
                newer = 0;
                older_held = replicas - older_ready;
            }
            Strategy::Rolling {
                max_unavailable,
                max_surge,
            } => {
                // Surge: start older replicas up to replicas + max_surge.
                let room = (replicas + max_surge).saturating_sub(newer + older_ready + older_held);
                let wanted = replicas.saturating_sub(older_ready + older_held);
                older_held += room.min(wanted);
                // Retire newer replicas while availability holds.
                let available = newer + older_ready;
                let floor = replicas.saturating_sub(max_unavailable);
                newer -= available.saturating_sub(floor).min(newer);
            }
        }
        if newer > 0 {
            work = work.saturating_sub(newer);
        }
        if work == 0 {
            older_ready += older_held;
            older_held = 0;
        }
    }
    false
}

/// Invariant 3: under the chart's strategy at 1 to 3 replicas, a rollback
/// with work queued completes.
#[test]
fn invariant_the_shipped_controller_rollout_drains_at_every_replica_count() {
    for replicas in 1..=3 {
        let strategy = strategy(replicas);
        assert!(
            roll_back(strategy, replicas, 3),
            "{replicas} replica(s) under {strategy:?}: the rollback deadlocks, \
             no newer replica is left to drain the work the older one waits on"
        );
    }
}

/// The model itself: Recreate deadlocks, a surge with no unavailability
/// completes, and so does a fleet with nothing queued.
#[test]
fn the_rollout_model_tells_a_drainable_rollback_from_a_deadlock() {
    let surge = Strategy::Rolling {
        max_unavailable: 0,
        max_surge: 1,
    };
    let all_unavailable = Strategy::Rolling {
        max_unavailable: 1,
        max_surge: 0,
    };
    assert!(!roll_back(Strategy::Recreate, 1, 3));
    assert!(!roll_back(all_unavailable, 1, 3));
    assert!(roll_back(all_unavailable, 2, 3));
    assert!(roll_back(surge, 1, 3));
    assert!(roll_back(Strategy::Recreate, 1, 0));
}
