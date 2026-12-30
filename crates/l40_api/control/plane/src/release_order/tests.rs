use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_test_env::TestResult;
use sqlx::ConnectOptions as _;
use sqlx::Connection as _;
use sqlx::postgres::PgConnectOptions;

use super::*;

const API: &str = "space-api";
const CONTROLLER: &str = release::CLUSTER_CONTROLLER;

fn at(service: &str, level: u32) -> Session {
    Session {
        service: service.to_owned(),
        level,
    }
}

const WORK: PendingRollbackWork = PendingRollbackWork {
    wakes_and_resumes: 2,
    ecw: 1,
};

/// The rules release N holds itself to.
const N_RULES: Rules = Rules {
    oldest_peer: release::UNSTAMPED_LEVEL,
    api_needs_controller_at: None,
    controller_rollback_drains: true,
};

#[test]
fn n_starts_beside_the_base_and_itself() {
    let sessions = [at(API, 1), at(CONTROLLER, 1), at(API, 2), at(CONTROLLER, 2)];
    for role in [Role::Api, Role::ClusterController] {
        assert!(!controller_rolls_back(N_RULES, role, 2, &sessions));
        assert_eq!(holds(N_RULES, role, 2, &sessions, Some(WORK)), vec![]);
    }
}

#[test]
fn an_n_controller_under_a_newer_api_waits_for_it_and_the_drain() {
    let sessions = [at(API, 3), at(CONTROLLER, 3), at(CONTROLLER, 2)];
    assert!(controller_rolls_back(
        N_RULES,
        Role::ClusterController,
        2,
        &sessions
    ));
    assert_eq!(
        holds(N_RULES, Role::ClusterController, 2, &sessions, Some(WORK)),
        vec![Hold::NewerApi(at(API, 3)), Hold::RollbackWork(WORK)]
    );
    assert_eq!(
        holds(
            N_RULES,
            Role::ClusterController,
            2,
            &sessions,
            Some(PendingRollbackWork::default())
        ),
        vec![Hold::NewerApi(at(API, 3))]
    );
}

#[test]
fn an_n_controller_under_a_newer_controller_waits_for_the_drain_only() {
    let sessions = [at(API, 2), at(CONTROLLER, 3)];
    assert_eq!(
        holds(N_RULES, Role::ClusterController, 2, &sessions, Some(WORK)),
        vec![Hold::RollbackWork(WORK)]
    );
    assert_eq!(
        holds(
            N_RULES,
            Role::ClusterController,
            2,
            &sessions,
            Some(PendingRollbackWork::default())
        ),
        vec![]
    );
    // An N API rolled back under the same newer controller doesn't wait.
    assert!(!controller_rolls_back(N_RULES, Role::Api, 2, &sessions));
    assert_eq!(holds(N_RULES, Role::Api, 2, &sessions, None), vec![]);
}

#[test]
fn n_plus_1_waits_for_every_base_session() {
    let sessions = [at(API, 1), at(API, 2), at(CONTROLLER, 2)];
    assert_eq!(
        holds(RULES, Role::ClusterController, 3, &sessions, None),
        vec![Hold::OlderPeer(at(API, 1))]
    );
}

#[test]
fn an_n_plus_1_api_waits_until_every_controller_is_upgraded() {
    let n_controller = [at(API, 2), at(CONTROLLER, 2)];
    assert_eq!(
        holds(RULES, Role::Api, 3, &n_controller, None),
        vec![Hold::OlderController(at(CONTROLLER, 2))]
    );
    let mid_rollout = [at(API, 2), at(CONTROLLER, 2), at(CONTROLLER, 3)];
    assert_eq!(
        holds(RULES, Role::Api, 3, &mid_rollout, None),
        vec![Hold::OlderController(at(CONTROLLER, 2))]
    );
    let upgraded = [at(API, 2), at(CONTROLLER, 3)];
    assert_eq!(holds(RULES, Role::Api, 3, &upgraded, None), vec![]);
    // A fresh install starts its controller after its API is ready.
    assert_eq!(holds(RULES, Role::Api, 3, &[], None), vec![]);
    assert_eq!(
        holds(RULES, Role::ClusterController, 3, &upgraded, None),
        vec![]
    );
    // Started under a newer release, N+1 doesn't wait for a drain.
    let newer = [at(API, 4), at(CONTROLLER, 4)];
    assert!(!controller_rolls_back(
        RULES,
        Role::ClusterController,
        3,
        &newer
    ));
    assert_eq!(
        holds(RULES, Role::ClusterController, 3, &newer, Some(WORK)),
        vec![]
    );
}

#[test]
fn every_hold_says_what_to_do() {
    let lines: Vec<String> = [
        Hold::OlderPeer(at(API, 1)),
        Hold::OlderController(at(CONTROLLER, 2)),
        Hold::NewerApi(at(API, 3)),
        Hold::RollbackWork(WORK),
    ]
    .iter()
    .map(ToString::to_string)
    .collect();
    assert_eq!(
        lines,
        [
            "space-api@1 runs a release this one can't run beside",
            "space-cluster-controller@2 still runs; the API starts once every controller is upgraded",
            "space-api@3 is newer; roll the API back before the controller",
            "2 wakes or resumes and 1 ecw operations are queued or running",
        ]
    );
}

/// An N+1 controller started beside a base replica holds, and an N+1 API
/// holds while an N controller is connected; each starts once its order is
/// met.
#[tokio::test]
async fn an_n_plus_1_replica_starts_once_its_order_is_met() -> TestResult {
    let db = pg_test_db().await?;
    let options: PgConnectOptions = db.database_url.parse()?;
    let base_api = options.clone().application_name(API).connect().await?;
    let n_controller = options
        .clone()
        .application_name(&format!("{CONTROLLER}@2"))
        .connect()
        .await?;
    let shutdown = CancellationToken::new();
    let gate = |role| {
        let gate_db = Db::from(db.pool.clone());
        let shutdown = shutdown.clone();
        tokio::spawn(async move { await_release_order(&gate_db, role, "test", &shutdown).await })
    };
    let controller = gate(Role::ClusterController);
    let api = gate(Role::Api);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!controller.is_finished(), "N+1 started beside the base");
    base_api.close().await?;
    assert!(tokio::time::timeout(Duration::from_secs(10), controller).await??);
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert!(
        !api.is_finished(),
        "an N+1 API started beside an N controller"
    );
    let _controller = options
        .application_name(&format!("{CONTROLLER}@3"))
        .connect()
        .await?;
    n_controller.close().await?;
    assert!(tokio::time::timeout(Duration::from_secs(10), api).await??);
    Ok(())
}

/// A held replica stops waiting when it is shut down.
#[tokio::test]
async fn a_held_replica_ends_on_shutdown() -> TestResult {
    let db = pg_test_db().await?;
    let options: PgConnectOptions = db.database_url.parse()?;
    let _base_api = options.application_name(API).connect().await?;
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    assert!(
        !await_release_order(
            &Db::from(db.pool.clone()),
            Role::ClusterController,
            CONTROLLER,
            &shutdown
        )
        .await
    );
    Ok(())
}
