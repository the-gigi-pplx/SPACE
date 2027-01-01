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

/// A clock fast enough for tests.
const FAST: Timing = Timing {
    poll: Duration::from_millis(100),
    read: Duration::from_secs(10),
    fence: Duration::ZERO,
};

/// No pods beside the sessions, so the sessions alone add holds.
fn no_pods() -> Evidence {
    Evidence::Listed(pods::Seen::default())
}

/// No running pods but a Ready controller pod at `level`.
fn ready_controller(level: u32) -> Evidence {
    Evidence::Listed(pods::Seen {
        running: Vec::new(),
        ready_controllers: vec![level],
        ..pods::Seen::default()
    })
}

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
    // No controller pod at this level is Ready: absence is no evidence, so
    // the API holds until the controller, which rolls first, is up.
    let none = Some(Hold::NoCurrentController { level: 3 });
    assert_eq!(current_controller_hold(RULES, Role::Api, &[]), none);
    assert_eq!(current_controller_hold(RULES, Role::Api, &[2]), none);
    assert_eq!(current_controller_hold(RULES, Role::Api, &[2, 3]), None);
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
        Hold::NoCurrentController { level: 3 },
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
            "no space-cluster-controller@3 is ready",
        ]
    );
}

#[test]
fn two_clean_reads_in_a_row_latch_and_a_held_read_starts_over() {
    let mut confirm = Confirm::default();
    assert_eq!(confirm.observe(false), Step::Wait);
    assert_eq!(confirm.observe(true), Step::Confirming);
    // A peer seen between the two clean reads.
    assert_eq!(confirm.observe(false), Step::Wait);
    assert_eq!(confirm.observe(true), Step::Confirming);
    assert_eq!(confirm.observe(true), Step::Start);
}

/// Outside a pod, a replica whose rules read the releases beside it refuses
/// to start, since the sessions alone can't prove a release absent; one whose
/// rules hold on nothing starts.
#[test]
fn outside_a_pod_a_gated_replica_refuses_to_start() {
    for role in [Role::Api, Role::ClusterController] {
        assert_eq!(
            gate(RULES, role, false, None),
            Err(StartRefused::NoPodEvidence)
        );
        assert_eq!(
            gate(RULES, role, false, Some("false")),
            Err(StartRefused::NoPodEvidence)
        );
        assert_eq!(gate(RULES, role, true, None), Ok(Gate::Pods));
    }
    assert_eq!(gate(N_RULES, Role::Api, false, None), Ok(Gate::Nothing));
    assert_eq!(
        gate(N_RULES, Role::ClusterController, false, None),
        Err(StartRefused::NoPodEvidence)
    );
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
            gate(RULES, role, false, Some("true")),
            Ok(Gate::SingleVersion)
        );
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
        gate(N_RULES, Role::Api, true, Some("1")),
        Err(StartRefused::DeclaredInPod)
    );
}

/// The fence is the chart's request deadline plus the margin, and only a
/// whole number of seconds from 1 to an hour is one: anything else refuses.
#[test]
fn the_fence_is_the_charts_request_deadline_or_a_refusal() {
    assert_eq!(admission_fence(Some("60")), Ok(Duration::from_secs(75)));
    assert_eq!(admission_fence(Some(" 180 ")), Ok(Duration::from_secs(195)));
    assert_eq!(admission_fence(Some("3600")), Ok(Duration::from_secs(3615)));
    for value in [
        None,
        Some(""),
        Some("0"),
        Some("3601"),
        Some("1m"),
        Some("-5"),
        Some("60.5"),
    ] {
        assert_eq!(
            admission_fence(value),
            Err(StartRefused::RequestTimeout(value.map(str::to_owned))),
            "{value:?}"
        );
    }
}

/// A base session that connects between the two clean reads keeps an N+1
/// replica from latching until it goes.
#[tokio::test]
async fn a_peer_seen_between_the_two_clean_reads_holds() -> TestResult {
    let db = pg_test_db().await?;
    let options: PgConnectOptions = db.database_url.parse()?;
    let timing = Timing {
        poll: Duration::from_secs(1),
        read: Duration::from_secs(10),
        fence: Duration::ZERO,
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
                &mut no_pods(),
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
/// holds while an N controller is connected, though an N+1 controller pod
/// is Ready; each starts once its order is met.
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
    let gate = |role, mut evidence: Evidence| {
        let gate_db = Db::from(db.pool.clone());
        let shutdown = shutdown.clone();
        tokio::spawn(async move {
            await_with(&gate_db, role, "test", &shutdown, FAST, &mut evidence).await
        })
    };
    let controller = gate(Role::ClusterController, no_pods());
    let api = gate(Role::Api, ready_controller(3));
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

/// An N+1 API holds beside a connected N+1 controller whose pod isn't
/// Ready: a controller connects before it campaigns, so one that can't
/// reach the `Lease` dispatches nothing, and its session proves no
/// executor runs.
#[tokio::test]
async fn a_connected_controller_that_is_not_ready_holds_the_api() -> TestResult {
    let db = pg_test_db().await?;
    let options: PgConnectOptions = db.database_url.parse()?;
    let _controller = options
        .application_name(&format!("{CONTROLLER}@3"))
        .connect()
        .await?;
    let shutdown = CancellationToken::new();
    let api = {
        let gate_db = Db::from(db.pool.clone());
        let shutdown = shutdown.clone();
        tokio::spawn(async move {
            await_with(&gate_db, Role::Api, "test", &shutdown, FAST, &mut no_pods()).await
        })
    };
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(
        !api.is_finished(),
        "an N+1 API started on a connected controller that isn't Ready"
    );
    shutdown.cancel();
    assert!(!tokio::time::timeout(Duration::from_secs(10), api).await??);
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
        !await_with(
            &Db::from(db.pool.clone()),
            Role::ClusterController,
            CONTROLLER,
            &shutdown,
            Timing {
                poll: POLL,
                read: READ_BUDGET,
                fence: Duration::ZERO,
            },
            &mut no_pods(),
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

/// Only a replica that judges which controller executes reads the controller
/// `Lease`, so a controller's gate needs no `Lease` grant beyond its election's
/// (and a contender refused every `Lease` call still passes its order).
#[test]
fn only_a_reader_that_judges_executors_reads_the_lease() {
    for rules in [RULES, N_RULES] {
        assert!(!needs_executors(rules, Role::ClusterController));
        assert_eq!(
            needs_executors(rules, Role::Api),
            rules.api_needs_controller_at.is_some()
        );
        assert_eq!(
            current_controller_hold(rules, Role::ClusterController, &[]),
            None
        );
    }
    assert!(needs_executors(RULES, Role::Api));
}

fn pod(name: &str, service: &str, level: Option<&str>) -> pods::PairPod {
    pods::PairPod {
        name: name.to_owned(),
        service: Some(service.to_owned()),
        level: level.map(str::to_owned),
        finished: false,
        ready: false,
        // A controller whose evidence its pod carries, its dispatcher on.
        executes: true,
        by_lease: false,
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
    // A controller pod at this level that isn't Ready (pending,
    // crash-looping, or connected but unable to reach the Lease) is no
    // running executor: the API holds until one is Ready.
    let mut new = pod("new", CONTROLLER, Some("3"));
    let seen =
        pods::pair_seen(Role::Api, "me", 3, &api, std::slice::from_ref(&new)).expect("found");
    assert_eq!(holds(RULES, Role::Api, 3, &seen.running, None), vec![]);
    assert_eq!(
        current_controller_hold(RULES, Role::Api, &seen.ready_controllers),
        Some(Hold::NoCurrentController { level: 3 })
    );
    new.ready = true;
    let seen =
        pods::pair_seen(Role::Api, "me", 3, &api, std::slice::from_ref(&new)).expect("found");
    assert_eq!(
        current_controller_hold(RULES, Role::Api, &seen.ready_controllers),
        None
    );
    // A Ready pod that has exited for good is no executor.
    new.finished = true;
    let seen =
        pods::pair_seen(Role::Api, "me", 3, &api, std::slice::from_ref(&new)).expect("found");
    assert!(seen.ready_controllers.is_empty());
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

/// The names the charts and the gate share are the ones the chart test
/// holds every render to (`contract` in the deploy order's file).
#[test]
fn the_gate_reads_the_names_the_charts_render() -> TestResult {
    let order: serde_json::Value = serde_json::from_str(DEPLOY_ORDER)?;
    let contract = &order["contract"];
    for (key, name) in [
        ("level_label", pods::LEVEL_LABEL),
        ("pod_name_env", pods::POD_NAME_ENV),
        ("api_pods_env", pods::API_PODS_ENV),
        ("controller_pods_env", pods::CONTROLLER_PODS_ENV),
        ("controller_container", pods::CONTROLLER_CONTAINER),
        ("dispatcher_enabled_env", DISPATCHER_ENABLED_ENV),
        ("leader_election_enabled_env", LEADER_ELECTION_ENABLED_ENV),
        ("controller_lease", CONTROLLER_LEASE),
        ("floor_config_map", floor::CONFIG_MAP),
        ("floor_level_key", floor::LEVEL_KEY),
        ("floor_probe", floor::PROBE),
        ("membership_probe", floor::MEMBERSHIP_PROBE),
        ("membership_denial", floor::MEMBERSHIP_DENIAL),
        ("reader_level_flag", release::READER_LEVEL_FLAG),
        (
            "apiserver_request_timeout_env",
            APISERVER_REQUEST_TIMEOUT_ENV,
        ),
    ] {
        assert_eq!(contract[key].as_str(), Some(name), "{key}");
    }
    // The level every pair chart labels its pods with, and starts them at.
    assert_eq!(
        contract["reader_level"].as_u64(),
        Some(u64::from(release::READER_LEVEL))
    );
    // The floor policy's denial, which a raise's probe must get back, and
    // the slice it reads the apiservers from.
    assert_eq!(
        contract["floor_denial"].as_str().map(|template| template
            .replace("{level}", "7")
            .replace("{config_map}", floor::CONFIG_MAP)),
        Some(floor::denial("{floor}", "{kind}", 7))
    );
    assert_eq!(
        contract["apiserver_slice"]["namespace"].as_str(),
        Some(floor::APISERVER_SLICE_NAMESPACE)
    );
    assert_eq!(
        contract["apiserver_slice"]["name"].as_str(),
        Some(floor::APISERVER_SLICE)
    );
    // The Deployments whose rules read the pods, and what each does with
    // the floor, derived from this release's rules.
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
    // Every replica that judges which controller executes reads the
    // controller Lease (`PairPods::seen`), for the holder that dispatches;
    // no other gate reads it.
    let mut lease_readers: Vec<&str> = [Role::Api, Role::ClusterController]
        .into_iter()
        .filter(|role| needs_executors(RULES, *role))
        .flat_map(services)
        .collect();
    lease_readers.sort_unstable();
    let mut readers = serde_json::from_value::<Vec<String>>(contract["lease_readers"].clone())?;
    readers.sort_unstable();
    assert_eq!(readers, lease_readers);
    let mut grants = std::collections::BTreeMap::new();
    for role in [Role::Api, Role::ClusterController] {
        let mut verbs = Vec::new();
        if needs_pods(RULES, role) {
            verbs.push("get");
            if floor_to_record(RULES).is_some() {
                verbs.extend(["patch", "create"]);
            }
        }
        if controller_drains(RULES, role) {
            verbs.push("delete");
        }
        if !verbs.is_empty() {
            grants.insert(services(role)[0].to_owned(), verbs);
        }
    }
    let listed: std::collections::BTreeMap<String, Vec<String>> =
        serde_json::from_value(contract["floor_grants"].clone())?;
    assert_eq!(
        listed,
        grants
            .into_iter()
            .map(|(service, verbs)| (service, verbs.into_iter().map(str::to_owned).collect()))
            .collect::<std::collections::BTreeMap<_, _>>()
    );
    Ok(())
}

/// A read that never answers ends at the read budget and counts as a failed
/// one, so the replica reads again and starts once a read answers: no probe
/// restarts a held replica to end a stalled read.
#[tokio::test]
async fn a_stalled_read_ends_at_its_budget_and_the_replica_reads_again() -> TestResult {
    let db = pg_test_db().await?;
    let timing = Timing {
        poll: Duration::from_millis(100),
        read: Duration::from_millis(300),
        fence: Duration::ZERO,
    };
    let mut evidence = Evidence::Stalls(
        2,
        pods::Seen {
            running: Vec::new(),
            ready_controllers: vec![release::READER_LEVEL],
            ..pods::Seen::default()
        },
    );
    let started = tokio::time::timeout(
        Duration::from_secs(10),
        await_with(
            &Db::from(db.pool.clone()),
            Role::Api,
            "test",
            &CancellationToken::new(),
            timing,
            &mut evidence,
        ),
    )
    .await?;
    assert!(started);
    assert!(matches!(evidence, Evidence::Stalls(0, _)));
    Ok(())
}

fn floored(seen: pods::Seen, floor: Option<u32>, failing: u32) -> Evidence {
    Evidence::Floored {
        seen,
        floor,
        failing,
    }
}

fn recorded_floor(evidence: &Evidence) -> Option<u32> {
    match evidence {
        Evidence::Floored { floor, .. } => *floor,
        _ => unreachable!("a floored evidence"),
    }
}

/// N+1 records its floor, N, before it goes ready, and only once no older
/// release runs: recording it while the base still serves would refuse the
/// rollback to the base that the held rollout still allows.
#[tokio::test]
async fn a_replica_records_its_floor_only_once_no_older_release_runs() -> TestResult {
    let db = pg_test_db().await?;
    let db = Db::from(db.pool.clone());
    let shutdown = CancellationToken::new();
    let base = pods::Seen {
        running: vec![at(CONTROLLER, 1)],
        ready_controllers: vec![3],
        ..pods::Seen::default()
    };
    let mut held = floored(base, None, 0);
    let started = tokio::time::timeout(
        Duration::from_millis(600),
        await_with(&db, Role::Api, "test", &shutdown, FAST, &mut held),
    )
    .await;
    assert!(started.is_err(), "N+1 started beside the base");
    assert_eq!(
        recorded_floor(&held),
        None,
        "the floor was recorded beside the base"
    );

    let mut clean = floored(
        pods::Seen {
            running: vec![at(CONTROLLER, 3)],
            ready_controllers: vec![3],
            ..pods::Seen::default()
        },
        None,
        0,
    );
    assert!(await_with(&db, Role::Api, "test", &shutdown, FAST, &mut clean).await);
    assert_eq!(recorded_floor(&clean), Some(2));
    Ok(())
}

/// Once the floor is enforced, the confirming read waits out the request
/// deadline of a pod creation admitted before it, so it sees that pod: no
/// replica starts sooner than the fence after it records its floor.
#[tokio::test]
async fn the_confirming_read_waits_out_creations_admitted_before_the_floor() -> TestResult {
    let db = pg_test_db().await?;
    let db = Db::from(db.pool.clone());
    let shutdown = CancellationToken::new();
    let fence = Duration::from_millis(1500);
    let timing = Timing { fence, ..FAST };
    let mut clean = floored(
        pods::Seen {
            running: vec![at(CONTROLLER, 3)],
            ready_controllers: vec![3],
            ..pods::Seen::default()
        },
        None,
        0,
    );
    let started = Instant::now();
    assert!(await_with(&db, Role::Api, "test", &shutdown, timing, &mut clean).await);
    assert_eq!(recorded_floor(&clean), Some(2));
    assert!(started.elapsed() >= fence, "started inside the fence");
    // The fence is the chart's request deadline and a margin past it.
    assert!(admission_fence(Some("60"))? > Duration::from_secs(60));
    Ok(())
}

/// A replica that can't record its floor doesn't start: the floor is what
/// refuses a rollback below it once this replica serves.
#[tokio::test]
async fn a_replica_that_cannot_record_its_floor_holds() -> TestResult {
    let db = pg_test_db().await?;
    let db = Db::from(db.pool.clone());
    let shutdown = CancellationToken::new();
    let mut evidence = floored(
        pods::Seen {
            running: Vec::new(),
            ready_controllers: vec![3],
            ..pods::Seen::default()
        },
        None,
        u32::MAX,
    );
    let started = tokio::time::timeout(
        Duration::from_millis(800),
        await_with(
            &db,
            Role::ClusterController,
            "test",
            &shutdown,
            FAST,
            &mut evidence,
        ),
    )
    .await;
    assert!(started.is_err(), "started without recording the floor");
    let mut once = floored(pods::Seen::default(), None, 1);
    assert!(
        await_with(
            &db,
            Role::ClusterController,
            "test",
            &shutdown,
            FAST,
            &mut once
        )
        .await
    );
    assert_eq!(recorded_floor(&once), Some(2));
    Ok(())
}

/// A raise never lowers a newer release's floor, and a replica below the
/// recorded floor holds.
#[tokio::test]
async fn a_replica_below_the_floor_holds_and_a_raise_keeps_a_higher_floor() -> TestResult {
    let db = pg_test_db().await?;
    let db = Db::from(db.pool.clone());
    let shutdown = CancellationToken::new();
    let seen = pods::Seen {
        running: Vec::new(),
        ready_controllers: vec![3],
        ..pods::Seen::default()
    };
    let mut above = floored(seen.clone(), Some(release::READER_LEVEL + 1), 0);
    let started = tokio::time::timeout(
        Duration::from_millis(600),
        await_with(&db, Role::Api, "test", &shutdown, FAST, &mut above),
    )
    .await;
    assert!(started.is_err(), "started below the floor");
    let mut at_floor = floored(seen, Some(release::READER_LEVEL), 0);
    assert!(await_with(&db, Role::Api, "test", &shutdown, FAST, &mut at_floor).await);
    assert_eq!(recorded_floor(&at_floor), Some(release::READER_LEVEL));
    let hold = Hold::BelowFloor { floor: 3 };
    assert_eq!(hold.reason(), "below_floor");
    assert!(hold.to_string().contains("roll forward"));
    Ok(())
}

/// Only a release that drains a rollback takes the floor down, and only
/// once no newer pod runs, no newer work remains and no row the base
/// misreads is retained.
#[tokio::test]
async fn only_a_draining_release_takes_the_floor_down_once_nothing_needs_it() -> TestResult {
    let test_db = pg_test_db().await?;
    let db = Db::from(test_db.pool.clone());
    let running = |levels: &[u32]| pods::Seen {
        running: levels.iter().map(|level| at(CONTROLLER, *level)).collect(),
        ready_controllers: Vec::new(),
        ..pods::Seen::default()
    };
    let level = release::READER_LEVEL;
    let mut none = floored(running(&[level]), None, 0);
    assert_eq!(clear_once(N_RULES, &db, &mut none).await?, None);
    let mut newer = floored(running(&[level, level + 1]), Some(level), 0);
    assert_eq!(clear_once(N_RULES, &db, &mut newer).await?, Some(false));
    assert_eq!(recorded_floor(&newer), Some(level));
    let mut higher = floored(running(&[level]), Some(level + 1), 0);
    assert_eq!(clear_once(N_RULES, &db, &mut higher).await?, Some(false));
    let mut not_draining = floored(running(&[level]), Some(level), 0);
    assert_eq!(
        clear_once(RULES, &db, &mut not_draining).await?,
        Some(false)
    );
    // A settled row the base can't parse keeps the floor up until its
    // retention deletes it.
    sqlx::query(pplx_space_sql_locator::sql!(
        "INSERT INTO public_operations
             (operation_id, org_id, kind, target_type, target_id, state, api_product)
         VALUES (gen_random_uuid(), $1, 'delete_sandbox', 'sandbox', 'sbx', 'succeeded', 'ecw')"
    ))
    .bind(SEED_ORG_ID)
    .execute(&test_db.pool)
    .await?;
    let mut retained = floored(running(&[level]), Some(level), 0);
    assert_eq!(clear_once(N_RULES, &db, &mut retained).await?, Some(false));
    assert_eq!(recorded_floor(&retained), Some(level));
    sqlx::query(pplx_space_sql_locator::sql!(
        "DELETE FROM public_operations WHERE api_product = 'ecw'"
    ))
    .execute(&test_db.pool)
    .await?;
    let mut clears = floored(running(&[level - 1, level]), Some(level), 0);
    assert_eq!(clear_once(N_RULES, &db, &mut clears).await?, Some(true));
    assert_eq!(recorded_floor(&clears), None);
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

/// A declared single-version run replaces only the pod list: the sessions
/// still hold it, so an out-of-pod replica beside a connected older release
/// waits, and starts once that release leaves.
#[tokio::test]
async fn a_declared_single_version_replica_still_reads_the_sessions() -> TestResult {
    assert!(matches!(
        evidence(Gate::SingleVersion),
        Some(Evidence::Declared)
    ));
    assert!(matches!(evidence(Gate::Pods), Some(Evidence::Pods(None))));
    assert!(evidence(Gate::Nothing).is_none());
    let test_db = pg_test_db().await?;
    let options: PgConnectOptions = test_db.database_url.parse()?;
    let older = options
        .application_name(&format!("{CONTROLLER}@{}", release::UNSTAMPED_LEVEL + 1))
        .connect()
        .await?;
    let db = Db::from(test_db.pool.clone());
    let shutdown = CancellationToken::new();
    let gate = tokio::spawn({
        let shutdown = shutdown.clone();
        async move {
            await_with(
                &db,
                Role::Api,
                "test",
                &shutdown,
                FAST,
                &mut Evidence::Declared,
            )
            .await
        }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!gate.is_finished(), "started beside an older controller");
    older.close().await?;
    assert!(tokio::time::timeout(Duration::from_secs(10), gate).await??);
    Ok(())
}
