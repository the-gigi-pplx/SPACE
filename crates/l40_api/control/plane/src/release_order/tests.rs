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

/// A clock fast enough for tests, which trusts a database of any age.
const FAST: Timing = Timing {
    poll: Duration::from_millis(100),
    restart_window: Duration::ZERO,
    confirm_gap: Duration::from_millis(300),
};

const WORK: PendingRollbackWork = PendingRollbackWork { newer: 2 };

/// The rules release N holds itself to.
const N_RULES: Rules = Rules {
    oldest_peer: release::UNSTAMPED_LEVEL,
    api_needs_controller_at: None,
    controller_rollback_drains: true,
};

#[test]
fn n_starts_beside_the_base_and_itself() {
    let sessions = [at(API, 1), at(CONTROLLER, 1), at(API, 2), at(CONTROLLER, 2)];
    assert!(!controller_drains(N_RULES, Role::Api));
    assert_eq!(holds(N_RULES, Role::Api, 2, &sessions, None), vec![]);
    // N's own work is never marked, so a controller restart beside only N
    // reads no newer work and doesn't wait.
    assert!(controller_drains(N_RULES, Role::ClusterController));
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
}

/// The drain is read from the rows, not inferred from who is connected: an
/// N controller whose N+1 controller died mid-rollback, with the API
/// already on N, still waits on the work only N+1 runs.
#[test]
fn an_n_controller_waits_on_newer_work_after_every_newer_replica_went() {
    let sessions = [at(API, 2), at(CONTROLLER, 2)];
    assert_eq!(
        holds(N_RULES, Role::ClusterController, 2, &sessions, Some(WORK)),
        vec![Hold::RollbackWork(WORK)]
    );
    assert_eq!(
        holds(N_RULES, Role::ClusterController, 2, &[], Some(WORK)),
        vec![Hold::RollbackWork(WORK)]
    );
}

#[test]
fn an_n_controller_under_a_newer_api_waits_for_it_and_the_drain() {
    let sessions = [at(API, 3), at(CONTROLLER, 3), at(CONTROLLER, 2)];
    assert!(controller_drains(N_RULES, Role::ClusterController));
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
    assert!(!controller_drains(N_RULES, Role::Api));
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
    // No controller at this level is connected: absence is no evidence, so
    // the API holds until the controller, which rolls first, is up.
    let none = Some(Hold::NoCurrentController { level: 3 });
    assert_eq!(current_controller_hold(RULES, Role::Api, &[]), none);
    let only_older = [at(API, 2), at(CONTROLLER, 2)];
    assert_eq!(current_controller_hold(RULES, Role::Api, &only_older), none);
    assert_eq!(current_controller_hold(RULES, Role::Api, &upgraded), None);
    assert_eq!(
        current_controller_hold(RULES, Role::ClusterController, &[]),
        None
    );
    assert_eq!(current_controller_hold(N_RULES, Role::Api, &[]), None);
    assert_eq!(
        holds(RULES, Role::ClusterController, 3, &upgraded, None),
        vec![]
    );
    // Started under a newer release, N+1 doesn't wait for a drain.
    let newer = [at(API, 4), at(CONTROLLER, 4)];
    assert!(!controller_drains(RULES, Role::ClusterController));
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
        Hold::DatabaseRestarted { up_secs: 12 },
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
            "2 operations that need a newer executor are queued or running",
            "the database restarted recently (12s ago); waiting for every service to reconnect",
        ]
    );
}

#[test]
fn a_recently_started_database_holds() {
    assert_eq!(
        restart_hold(Duration::from_millis(12_500), RESTART_WINDOW),
        Some(Hold::DatabaseRestarted { up_secs: 12 })
    );
    assert_eq!(restart_hold(RESTART_WINDOW, RESTART_WINDOW), None);
    assert_eq!(
        Hold::DatabaseRestarted { up_secs: 0 }.reason(),
        "database_restarted"
    );
}

#[test]
fn a_restart_hold_that_only_ages_logs_at_the_throttled_cadence() {
    let up = |up_secs| Hold::DatabaseRestarted { up_secs };
    assert!(same_reasons(&[up(3)], &[up(9)]));
    assert!(!same_reasons(
        &[up(3)],
        &[up(9), Hold::OlderPeer(at(API, 1))]
    ));
    assert!(!same_reasons(
        &[Hold::OlderPeer(at(API, 1))],
        &[Hold::OlderPeer(at(API, 2))]
    ));
}

#[test]
fn two_clean_reads_a_gap_apart_on_one_database_start_latch() {
    let t0 = Instant::now();
    let gap = CONFIRM_GAP;
    let mut confirm = Confirm::default();
    assert_eq!(confirm.observe(t0, true, 7, gap), Step::Confirming);
    assert_eq!(confirm.observe(t0 + gap / 2, true, 7, gap), Step::Wait);
    assert_eq!(confirm.observe(t0 + gap, true, 7, gap), Step::Start);
}

#[test]
fn a_held_read_or_a_database_restart_starts_the_confirmation_over() {
    let t0 = Instant::now();
    let gap = CONFIRM_GAP;
    let mut confirm = Confirm::default();
    assert_eq!(confirm.observe(t0, false, 7, gap), Step::Wait);
    assert_eq!(confirm.observe(t0, true, 7, gap), Step::Confirming);
    // A peer seen between the two clean reads.
    assert_eq!(confirm.observe(t0 + gap / 2, false, 7, gap), Step::Wait);
    assert_eq!(confirm.observe(t0 + gap, true, 7, gap), Step::Confirming);
    // The database restarted between the two clean reads.
    assert_eq!(
        confirm.observe(t0 + gap * 2, true, 8, gap),
        Step::Confirming
    );
    assert_eq!(confirm.observe(t0 + gap * 3, true, 8, gap), Step::Start);
}

/// A replica holds on a database that started within the restart window,
/// whatever the sessions show.
#[tokio::test]
async fn a_replica_holds_on_a_database_that_started_recently() -> TestResult {
    let db = pg_test_db().await?;
    let start = release::database_start(&Db::from(db.pool.clone())).await?;
    let timing = Timing {
        restart_window: start.up + Duration::from_secs(3600),
        ..FAST
    };
    let shutdown = CancellationToken::new();
    let gate = {
        let gate_db = Db::from(db.pool.clone());
        let shutdown = shutdown.clone();
        tokio::spawn(async move {
            await_with(
                &gate_db,
                Role::Api,
                "test",
                &shutdown,
                timing,
                &mut Evidence::Sessions,
            )
            .await
        })
    };
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !gate.is_finished(),
        "started on a recently restarted database"
    );
    shutdown.cancel();
    assert!(!tokio::time::timeout(Duration::from_secs(5), gate).await??);
    Ok(())
}

/// A base session that connects between the two clean reads keeps an N+1
/// replica from latching until it goes.
#[tokio::test]
async fn a_peer_seen_between_the_two_clean_reads_holds() -> TestResult {
    let db = pg_test_db().await?;
    let options: PgConnectOptions = db.database_url.parse()?;
    let timing = Timing {
        confirm_gap: Duration::from_secs(1),
        ..FAST
    };
    let shutdown = CancellationToken::new();
    let gate = {
        let gate_db = Db::from(db.pool.clone());
        let shutdown = shutdown.clone();
        tokio::spawn(async move {
            await_with(
                &gate_db,
                Role::ClusterController,
                "test",
                &shutdown,
                timing,
                &mut Evidence::Sessions,
            )
            .await
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    let base_api = options.application_name(API).connect().await?;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(!gate.is_finished(), "latched past a base session");
    base_api.close().await?;
    assert!(tokio::time::timeout(Duration::from_secs(10), gate).await??);
    Ok(())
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
        tokio::spawn(async move {
            await_with(
                &gate_db,
                role,
                "test",
                &shutdown,
                FAST,
                &mut Evidence::Sessions,
            )
            .await
        })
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

/// A held replica stops waiting when it is shut down. It reads the
/// sessions alone, whatever host the test runs on.
#[tokio::test]
async fn a_held_replica_ends_on_shutdown() -> TestResult {
    let db = pg_test_db().await?;
    let options: PgConnectOptions = db.database_url.parse()?;
    let _base_api = options.application_name(API).connect().await?;
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    assert!(
        !await_with(
            &Db::from(db.pool.clone()),
            Role::ClusterController,
            CONTROLLER,
            &shutdown,
            TIMING,
            &mut Evidence::Sessions,
        )
        .await
    );
    Ok(())
}

#[test]
fn every_rule_that_reads_releases_needs_the_pods() {
    assert!(needs_pods(RULES, Role::Api));
    assert!(needs_pods(RULES, Role::ClusterController));
    // N's API holds on nothing; its controller holds on newer API replicas.
    assert!(!needs_pods(N_RULES, Role::Api));
    assert!(needs_pods(N_RULES, Role::ClusterController));
}

#[test]
fn pods_as_evidence_need_no_restart_window_or_confirm_gap() {
    let timing = TIMING.with_pods();
    assert_eq!(timing.poll, POLL);
    assert_eq!(timing.restart_window, Duration::ZERO);
    assert_eq!(timing.confirm_gap, Duration::ZERO);
}

fn pod(name: &str, service: &str, level: Option<&str>) -> pods::PairPod {
    pods::PairPod {
        name: name.to_owned(),
        service: Some(service.to_owned()),
        level: level.map(str::to_owned),
        finished: false,
    }
}

#[test]
fn a_running_pod_holds_whether_or_not_it_is_connected() {
    // No session at all: the database lists nothing, the pods list the
    // base controller (unlabelled) and an N controller.
    let api = [pod("me", API, Some("3"))];
    let controllers = [
        pod("base", CONTROLLER, None),
        pod("n", CONTROLLER, Some("2")),
    ];
    let sessions = pods::pair_sessions(Role::Api, "me", 3, &api, &controllers).expect("found");
    assert_eq!(
        holds(RULES, Role::Api, 3, &sessions, None),
        vec![
            Hold::OlderPeer(at(CONTROLLER, 1)),
            Hold::OlderController(at(CONTROLLER, 2))
        ]
    );
    // A controller pod at this level that isn't connected (pending, or
    // crash-looping) is no running controller: the API holds until one is.
    let controllers = [pod("new", CONTROLLER, Some("3"))];
    let sessions = pods::pair_sessions(Role::Api, "me", 3, &api, &controllers).expect("found");
    assert_eq!(holds(RULES, Role::Api, 3, &sessions, None), vec![]);
    assert_eq!(
        current_controller_hold(RULES, Role::Api, &[]),
        Some(Hold::NoCurrentController { level: 3 })
    );
    assert_eq!(
        current_controller_hold(RULES, Role::Api, &[at(CONTROLLER, 3)]),
        None
    );
    // N's controller, rolled back to, holds on a terminating N+1 API pod.
    let api = [pod("new", API, Some("3")), pod("n-api", API, Some("2"))];
    let controllers = [pod("me", CONTROLLER, Some("2"))];
    let sessions =
        pods::pair_sessions(Role::ClusterController, "me", 2, &api, &controllers).expect("found");
    assert_eq!(
        holds(N_RULES, Role::ClusterController, 2, &sessions, None),
        vec![Hold::NewerApi(at(API, 3))]
    );
}

/// The release pair's deploy order, `bazel/systemtest/release_order.json`,
/// which the Tiltfile and the system-test launcher read.
const DEPLOY_ORDER: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../../bazel/systemtest/release_order.json"
));

/// The phases `rules` let the pair's services roll in from a fleet of the
/// release before (`upgrade`), and back to it (`rollback`): a service
/// another's gate waits on rolls first. An API that needs the controller
/// at this release waits for it, so an upgrade rolls the controller first
/// and a rollback the APIs first; otherwise the reverse. Every API of the
/// pair (serving, admin and internal) rolls in one phase.
fn deploy_phases(rules: Rules) -> (Vec<Vec<&'static str>>, Vec<Vec<&'static str>>) {
    let api = vec![API, "space-admin-api", "space-internal-api"];
    let controller = vec![CONTROLLER];
    let controller_first = vec![controller.clone(), api.clone()];
    let api_first = vec![api, controller];
    if rules.api_needs_controller_at.is_some() {
        (controller_first, api_first)
    } else {
        (api_first, controller_first)
    }
}

/// The deployers roll in the order this release's gate derives, so none
/// rolls a replica its gate holds before the one it waits for.
#[test]
fn the_deployers_roll_in_the_order_the_rules_derive() -> TestResult {
    let order: serde_json::Value = serde_json::from_str(DEPLOY_ORDER)?;
    let phases = |key: &str| serde_json::from_value::<Vec<Vec<String>>>(order[key].clone());
    let (upgrade, rollback) = deploy_phases(RULES);
    assert_eq!(phases("upgrade")?, upgrade);
    assert_eq!(phases("rollback")?, rollback);
    Ok(())
}
