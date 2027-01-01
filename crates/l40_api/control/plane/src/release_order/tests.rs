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

fn floored(levels: &[u32], floor: Option<u32>) -> Evidence {
    Evidence::Floored {
        sessions: levels.iter().map(|level| at(CONTROLLER, *level)).collect(),
        floor,
    }
}

fn recorded_floor(evidence: &Evidence) -> Option<u32> {
    match evidence {
        Evidence::Floored { floor, .. } => *floor,
        _ => unreachable!("a floored evidence"),
    }
}

/// A gated replica below the recorded floor holds; at or above it, the
/// floor adds nothing.
#[tokio::test]
async fn a_controller_below_the_floor_holds() -> TestResult {
    let db = pg_test_db().await?;
    let db = Db::from(db.pool.clone());
    let level = release::READER_LEVEL;
    let mut above = floored(&[level], Some(level + 1));
    assert_eq!(
        read_holds(&db, Role::ClusterController, &mut above).await?,
        vec![Hold::BelowFloor { floor: level + 1 }]
    );
    let mut at_floor = floored(&[level], Some(level));
    assert_eq!(
        read_holds(&db, Role::ClusterController, &mut at_floor).await?,
        Vec::new()
    );
    let hold = Hold::BelowFloor { floor: 3 };
    assert_eq!(hold.reason(), "below_floor");
    assert!(hold.to_string().contains("roll forward"));
    Ok(())
}

/// Only a release that drains a rollback takes the floor down, and only
/// once no newer pod runs, no work the base can't run remains (this
/// release's own marked work included) and no row the base misreads is
/// retained.
#[tokio::test]
async fn only_a_draining_release_takes_the_floor_down_once_nothing_needs_it() -> TestResult {
    let db = pg_test_db().await?;
    let gate_db = Db::from(db.pool.clone());
    let level = release::READER_LEVEL;
    let mut none = floored(&[level], None);
    assert_eq!(clear_once(RULES, &gate_db, &mut none).await?, None);
    let mut newer = floored(&[level, level + 1], Some(level));
    assert_eq!(clear_once(RULES, &gate_db, &mut newer).await?, Some(false));
    assert_eq!(recorded_floor(&newer), Some(level));
    let mut higher = floored(&[level], Some(level + 1));
    assert_eq!(clear_once(RULES, &gate_db, &mut higher).await?, Some(false));
    let mut not_draining = floored(&[level], Some(level));
    assert_eq!(
        clear_once(NEXT, &gate_db, &mut not_draining).await?,
        Some(false)
    );
    sqlx::query(pplx_space_sql_locator::sql!(
        "INSERT INTO public_operations
             (operation_id, org_id, kind, target_type, target_id, state, requires_level)
         VALUES (gen_random_uuid(), $1, 'wake_sandbox', 'sandbox', 'sbx', 'queued', 3)"
    ))
    .bind(SEED_ORG_ID)
    .execute(&db.pool)
    .await?;
    let mut newer_work = floored(&[level], Some(level));
    assert_eq!(
        clear_once(RULES, &gate_db, &mut newer_work).await?,
        Some(false)
    );
    sqlx::query(pplx_space_sql_locator::sql!(
        "DELETE FROM public_operations WHERE requires_level = 3"
    ))
    .execute(&db.pool)
    .await?;
    // Work marked for this release's own level is still work the base, which
    // the delete would let run again, can't run.
    sqlx::query(pplx_space_sql_locator::sql!(
        "INSERT INTO public_operations
             (operation_id, org_id, kind, target_type, target_id, state, requires_level)
         VALUES (gen_random_uuid(), $1, 'wake_sandbox', 'sandbox', 'sbx', 'running', 2)"
    ))
    .bind(SEED_ORG_ID)
    .execute(&db.pool)
    .await?;
    let mut own_level_work = floored(&[level], Some(level));
    assert_eq!(
        clear_once(RULES, &gate_db, &mut own_level_work).await?,
        Some(false)
    );
    sqlx::query(pplx_space_sql_locator::sql!(
        "DELETE FROM public_operations WHERE requires_level = 2"
    ))
    .execute(&db.pool)
    .await?;
    // A settled row the base can't parse keeps the floor up until its
    // retention deletes it.
    sqlx::query(pplx_space_sql_locator::sql!(
        "INSERT INTO public_operations
             (operation_id, org_id, kind, target_type, target_id, state, api_product)
         VALUES (gen_random_uuid(), $1, 'delete_sandbox', 'sandbox', 'sbx', 'succeeded', 'ecw')"
    ))
    .bind(SEED_ORG_ID)
    .execute(&db.pool)
    .await?;
    let mut retained = floored(&[level], Some(level));
    assert_eq!(
        clear_once(RULES, &gate_db, &mut retained).await?,
        Some(false)
    );
    assert_eq!(recorded_floor(&retained), Some(level));
    sqlx::query(pplx_space_sql_locator::sql!(
        "DELETE FROM public_operations WHERE api_product = 'ecw'"
    ))
    .execute(&db.pool)
    .await?;
    let mut clears = floored(&[level - 1, level], Some(level));
    assert_eq!(clear_once(RULES, &gate_db, &mut clears).await?, Some(true));
    assert_eq!(recorded_floor(&clears), None);
    Ok(())
}

/// What the charts and the gate share, `bazel/systemtest/release_order.json`.
const CONTRACT: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../../bazel/systemtest/release_order.json"
));

/// The gate reads the names the charts render, and the charts give each
/// Deployment what this release's rules make it read and write: the chart
/// test holds every render to the same contract.
#[test]
fn the_gate_reads_the_names_the_charts_render() -> TestResult {
    let order: serde_json::Value = serde_json::from_str(CONTRACT)?;
    let contract = &order["contract"];
    for (key, name) in [
        ("level_label", pods::LEVEL_LABEL),
        ("pod_name_env", pods::POD_NAME_ENV),
        ("api_pods_env", pods::API_PODS_ENV),
        ("controller_pods_env", pods::CONTROLLER_PODS_ENV),
        ("floor_config_map", floor::CONFIG_MAP),
        ("floor_level_key", floor::LEVEL_KEY),
        ("floor_probe", floor::PROBE),
        ("reader_level_flag", release::READER_LEVEL_FLAG),
    ] {
        assert_eq!(contract[key].as_str(), Some(name), "{key}");
    }
    // The level every pair chart labels its pods with, and starts them at.
    assert_eq!(
        contract["reader_level"].as_u64(),
        Some(u64::from(release::READER_LEVEL))
    );
    let services = |role| match role {
        Role::Api => vec![API, "space-admin-api"],
        Role::ClusterController => vec![CONTROLLER],
    };
    let mut gating: Vec<&str> = [Role::Api, Role::ClusterController]
        .into_iter()
        .filter(|role| needs_pods(RULES, *role))
        .flat_map(services)
        .collect();
    gating.sort_unstable();
    let mut listed = serde_json::from_value::<Vec<String>>(contract["gating"].clone())?;
    listed.sort_unstable();
    assert_eq!(listed, gating);
    // This release records no floor: a gated replica reads it, and a
    // controller that drains a rollback takes it down.
    let mut grants = std::collections::BTreeMap::new();
    for role in [Role::Api, Role::ClusterController] {
        let mut verbs = Vec::new();
        if needs_pods(RULES, role) {
            verbs.push("get".to_owned());
        }
        if controller_drains(RULES, role) {
            verbs.push("delete".to_owned());
        }
        if !verbs.is_empty() {
            grants.insert(services(role)[0].to_owned(), verbs);
        }
    }
    let listed: std::collections::BTreeMap<String, Vec<String>> =
        serde_json::from_value(contract["floor_grants"].clone())?;
    assert_eq!(listed, grants);
    Ok(())
}

/// Every product the base can't parse keeps the floor up, and only those.
#[test]
fn the_floor_waits_out_every_product_the_base_cannot_parse() {
    for product in ApiProduct::ALL {
        assert_eq!(
            unreadable_products().contains(&product.as_str()),
            first_reader(product) > release::UNSTAMPED_LEVEL,
            "{}",
            product.as_str()
        );
    }
    assert_eq!(unreadable_products(), vec!["ecw"]);
}

/// A declared single-version run replaces only the pod list: an
/// out-of-pod controller started on a database a newer release used still
/// waits out the work only a newer executor may run.
#[tokio::test]
async fn a_declared_single_version_controller_still_waits_out_newer_work() -> TestResult {
    assert!(matches!(
        evidence(Gate::SingleVersion),
        Some(Evidence::Declared)
    ));
    assert!(matches!(evidence(Gate::Pods), Some(Evidence::Pods(None))));
    assert!(evidence(Gate::Nothing).is_none());
    let db = pg_test_db().await?;
    sqlx::query(pplx_space_sql_locator::sql!(
        "INSERT INTO public_operations
             (operation_id, org_id, kind, target_type, target_id, state, requires_level)
         VALUES (gen_random_uuid(), $1, 'wake_sandbox', 'sandbox', 'sbx', 'queued', 3)"
    ))
    .bind(SEED_ORG_ID)
    .execute(&db.pool)
    .await?;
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
                Evidence::Declared,
            )
            .await
        }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!gate.is_finished(), "started past newer work");
    sqlx::query(pplx_space_sql_locator::sql!(
        "DELETE FROM public_operations WHERE requires_level = 3"
    ))
    .execute(&db.pool)
    .await?;
    assert!(tokio::time::timeout(Duration::from_secs(10), gate).await??);
    Ok(())
}
