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

/// The rules the next release, N+1, holds itself to.
const NEXT: Rules = Rules {
    oldest_peer: 2,
    api_needs_controller_at: Some(3),
    controller_rollback_drains: false,
};

#[test]
fn n_starts_beside_the_base_and_itself() {
    let sessions = [at(API, 1), at(CONTROLLER, 1), at(API, 2), at(CONTROLLER, 2)];
    for role in [Role::Api, Role::ClusterController] {
        assert!(!controller_rolls_back(RULES, role, 2, &sessions));
        assert_eq!(holds(RULES, role, 2, &sessions, Some(WORK)), vec![]);
    }
}

#[test]
fn an_n_controller_under_a_newer_api_waits_for_it_and_the_drain() {
    let sessions = [at(API, 3), at(CONTROLLER, 3), at(CONTROLLER, 2)];
    assert!(controller_rolls_back(
        RULES,
        Role::ClusterController,
        2,
        &sessions
    ));
    assert_eq!(
        holds(RULES, Role::ClusterController, 2, &sessions, Some(WORK)),
        vec![Hold::NewerApi(at(API, 3)), Hold::RollbackWork(WORK)]
    );
    assert_eq!(
        holds(
            RULES,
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
        holds(RULES, Role::ClusterController, 2, &sessions, Some(WORK)),
        vec![Hold::RollbackWork(WORK)]
    );
    assert_eq!(
        holds(
            RULES,
            Role::ClusterController,
            2,
            &sessions,
            Some(PendingRollbackWork::default())
        ),
        vec![]
    );
    // An N API rolled back under the same newer controller doesn't wait.
    assert!(!controller_rolls_back(RULES, Role::Api, 2, &sessions));
    assert_eq!(holds(RULES, Role::Api, 2, &sessions, None), vec![]);
}

#[test]
fn the_next_release_waits_for_every_base_session() {
    let sessions = [at(API, 1), at(API, 2), at(CONTROLLER, 2)];
    assert_eq!(
        holds(NEXT, Role::ClusterController, 3, &sessions, None),
        vec![Hold::OlderPeer(at(API, 1))]
    );
}

#[test]
fn the_next_api_waits_until_every_controller_is_upgraded() {
    let n_controller = [at(API, 2), at(CONTROLLER, 2)];
    assert_eq!(
        holds(NEXT, Role::Api, 3, &n_controller, None),
        vec![
            Hold::NoCurrentController { level: 3 },
            Hold::OlderController(at(CONTROLLER, 2)),
        ]
    );
    let mid_rollout = [at(API, 2), at(CONTROLLER, 2), at(CONTROLLER, 3)];
    assert_eq!(
        holds(NEXT, Role::Api, 3, &mid_rollout, None),
        vec![Hold::OlderController(at(CONTROLLER, 2))]
    );
    let upgraded = [at(API, 2), at(CONTROLLER, 3)];
    assert_eq!(holds(NEXT, Role::Api, 3, &upgraded, None), vec![]);
    assert_eq!(
        holds(NEXT, Role::ClusterController, 3, &upgraded, None),
        vec![]
    );
}

#[test]
fn every_hold_says_what_to_do() {
    let lines: Vec<String> = [
        Hold::OlderPeer(at(API, 1)),
        Hold::NoCurrentController { level: 3 },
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
            "no space-cluster-controller@3 is connected",
            "space-cluster-controller@2 still runs; the API starts once every controller is upgraded",
            "space-api@3 is newer; roll the API back before the controller",
            "2 wakes or resumes and 1 ecw operations are queued or running",
        ]
    );
}

/// A controller started while a newer API replica is connected holds, and
/// starts once that replica's session ends.
#[tokio::test]
async fn a_rolled_back_controller_starts_once_the_newer_api_leaves() -> TestResult {
    let db = pg_test_db().await?;
    let options: PgConnectOptions = db.database_url.parse()?;
    let newer_api = options.application_name("space-api@3").connect().await?;
    let gate_db = Db::from(db.pool.clone());
    let shutdown = CancellationToken::new();
    let gate = tokio::spawn({
        let shutdown = shutdown.clone();
        async move {
            await_release_order(&gate_db, Role::ClusterController, CONTROLLER, &shutdown).await
        }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !gate.is_finished(),
        "the controller started under a newer API"
    );
    newer_api.close().await?;
    assert!(tokio::time::timeout(Duration::from_secs(10), gate).await??);
    Ok(())
}

/// A held replica stops waiting when it is shut down.
#[tokio::test]
async fn a_held_replica_ends_on_shutdown() -> TestResult {
    let db = pg_test_db().await?;
    let options: PgConnectOptions = db.database_url.parse()?;
    let _newer_api = options.application_name("space-api@3").connect().await?;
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
