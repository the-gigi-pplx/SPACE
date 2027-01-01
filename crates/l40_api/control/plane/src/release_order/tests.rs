use pplx_space_db_test_fixtures::{SEED_ORG_ID, pg_test_db};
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

/// A pod list that shows nothing, so a test holds on the sessions alone.
fn no_pods() -> Evidence {
    Evidence::Scripted(Box::new(|| Box::pin(async { Vec::new() })))
}

const WORK: PendingRollbackWork = PendingRollbackWork { newer: 2 };

/// The rules the next release, N+1, holds itself to.
const NEXT: Rules = Rules {
    oldest_peer: 2,
    api_needs_controller_at: Some(3),
    controller_rollback_drains: false,
};

#[test]
fn n_starts_beside_the_base_and_itself() {
    let sessions = [at(API, 1), at(CONTROLLER, 1), at(API, 2), at(CONTROLLER, 2)];
    assert!(!controller_drains(RULES, Role::Api));
    assert_eq!(holds(RULES, Role::Api, 2, &sessions, None), vec![]);
    // N's own work is never marked, so a controller restart beside only N
    // reads no newer work and doesn't wait.
    assert!(controller_drains(RULES, Role::ClusterController));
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
}

/// The drain is read from the rows, not inferred from who is connected: an
/// N controller whose N+1 controller died mid-rollback, with the API
/// already on N, still waits on the work only N+1 runs.
#[test]
fn an_n_controller_waits_on_newer_work_after_every_newer_replica_went() {
    let sessions = [at(API, 2), at(CONTROLLER, 2)];
    assert_eq!(
        holds(RULES, Role::ClusterController, 2, &sessions, Some(WORK)),
        vec![Hold::RollbackWork(WORK)]
    );
    assert_eq!(
        holds(RULES, Role::ClusterController, 2, &[], Some(WORK)),
        vec![Hold::RollbackWork(WORK)]
    );
}

#[test]
fn an_n_controller_under_a_newer_api_waits_for_it_and_the_drain() {
    let sessions = [at(API, 3), at(CONTROLLER, 3), at(CONTROLLER, 2)];
    assert!(controller_drains(RULES, Role::ClusterController));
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
    assert!(!controller_drains(RULES, Role::Api));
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
            "2 operations that need a newer executor are queued or running",
        ]
    );
}

/// A controller started while a newer API replica is connected holds, and
/// starts once that replica's session ends. Its pods list nothing, so the
/// test reads the sessions as the extra hold, whatever host it runs on.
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
            await_with(
                &gate_db,
                Role::ClusterController,
                CONTROLLER,
                &shutdown,
                no_pods(),
            )
            .await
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
        !await_with(
            &Db::from(db.pool.clone()),
            Role::ClusterController,
            CONTROLLER,
            &shutdown,
            no_pods(),
        )
        .await
    );
    Ok(())
}

#[test]
fn only_a_rule_that_reads_releases_needs_the_pods() {
    // N's API holds on nothing; its controller holds on newer API replicas.
    assert!(!needs_pods(RULES, Role::Api));
    assert!(needs_pods(RULES, Role::ClusterController));
    assert!(needs_pods(NEXT, Role::Api));
    assert!(needs_pods(NEXT, Role::ClusterController));
}

/// Outside a pod, a controller (whose rules read newer API replicas) refuses
/// to start rather than read the sessions alone, which can't prove a
/// disconnected newer API absent; N's API holds on nothing, so it starts.
#[test]
fn outside_a_pod_a_gated_replica_refuses_to_start() {
    assert_eq!(
        gate(RULES, Role::ClusterController, false, None),
        Err(StartRefused::NoPodEvidence)
    );
    assert_eq!(
        gate(RULES, Role::ClusterController, false, Some("false")),
        Err(StartRefused::NoPodEvidence)
    );
    assert_eq!(
        gate(RULES, Role::ClusterController, true, None),
        Ok(Gate::Pods)
    );
    assert_eq!(gate(RULES, Role::Api, false, None), Ok(Gate::Nothing));
    assert_eq!(gate(RULES, Role::Api, true, None), Ok(Gate::Nothing));
    assert!(
        StartRefused::NoPodEvidence
            .to_string()
            .contains("a mixed-version rollout needs the pair's pods as evidence")
    );
}

/// A single-version run is declared, never inferred: only outside a pod and
/// only by `true`; a pod that declares one, or a value that isn't a bool,
/// refuses.
#[test]
fn a_single_version_run_is_declared_outside_a_pod_only() {
    for role in [Role::Api, Role::ClusterController] {
        assert_eq!(
            gate(RULES, role, true, Some("true")),
            Err(StartRefused::DeclaredInPod)
        );
        assert_eq!(
            gate(RULES, role, false, Some("yes")),
            Err(StartRefused::Unreadable("yes".to_owned()))
        );
    }
    assert_eq!(
        gate(RULES, Role::ClusterController, false, Some("true")),
        Ok(Gate::SingleVersion)
    );
    assert_eq!(
        gate(RULES, Role::ClusterController, false, Some("1")),
        Ok(Gate::SingleVersion)
    );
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
fn a_rolled_back_controller_holds_on_a_newer_api_pod_that_is_not_connected() {
    // No session: the newer API pod is up (or terminating) but disconnected.
    let api = [
        pod("new", API, Some("3")),
        pod("n-api", API, Some("2")),
        pod("base", API, None),
    ];
    let controllers = [pod("me", CONTROLLER, Some("2"))];
    let sessions =
        pods::pair_sessions(Role::ClusterController, "me", 2, &api, &controllers).expect("found");
    assert_eq!(
        holds(RULES, Role::ClusterController, 2, &sessions, None),
        vec![Hold::NewerApi(at(API, 3))]
    );
}

/// A newer API that commits marked work during the pod read and exits
/// before the list (so no pod or session of it is seen) still holds the
/// controller: the rows are read after the evidence that no newer writer
/// runs, so they include whatever it committed.
#[tokio::test]
async fn marked_work_committed_while_the_pods_are_read_still_holds() -> TestResult {
    let db = pg_test_db().await?;
    let pool = db.pool.clone();
    let mut evidence = Evidence::Scripted(Box::new(move || {
        let pool = pool.clone();
        Box::pin(async move {
            sqlx::query(pplx_space_sql_locator::sql!(
                "INSERT INTO public_operations
                     (operation_id, org_id, kind, target_type, target_id, state, requires_level)
                 VALUES (gen_random_uuid(), $1, 'wake_sandbox', 'sandbox', 'sbx', 'queued', 3)"
            ))
            .bind(SEED_ORG_ID)
            .execute(&pool)
            .await
            .expect("the newer API commits a marked wake");
            Vec::new()
        })
    }));
    let holds = read_holds(
        &Db::from(db.pool.clone()),
        Role::ClusterController,
        &mut evidence,
    )
    .await?;
    assert_eq!(
        holds,
        vec![Hold::RollbackWork(PendingRollbackWork { newer: 1 })]
    );
    Ok(())
}

/// What the charts and the gate share, `bazel/systemtest/release_order.json`'s
/// `contract`, which the chart test holds every render to.
const CONTRACT: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../../bazel/systemtest/release_order.json"
));

/// The names the charts and the gate share are the ones the chart test
/// holds every render to, and a chart's level label is this release's.
#[test]
fn the_gate_reads_the_names_the_charts_render() -> TestResult {
    let order: serde_json::Value = serde_json::from_str(CONTRACT)?;
    let contract = &order["contract"];
    for (key, name) in [
        ("level_label", pods::LEVEL_LABEL),
        ("pod_name_env", pods::POD_NAME_ENV),
        ("api_pods_env", pods::API_PODS_ENV),
        ("controller_pods_env", pods::CONTROLLER_PODS_ENV),
    ] {
        assert_eq!(contract[key].as_str(), Some(name), "{key}");
    }
    assert_eq!(
        contract["reader_level"].as_u64(),
        Some(u64::from(release::READER_LEVEL))
    );
    Ok(())
}
