//! The order gate against the release pair's compatibility spec
//! (`pplx-space-release-compat`): its rules are the spec's, every deploy
//! plan the repository ships completes under it, and it doesn't start a
//! replica beside a release it can't run beside when a peer's session is
//! missing (an evidence fault).
//!
//! A test named `open_*` pins a finding that is still open: it asserts the
//! defect still reproduces, so it fails once the defect is fixed, and its
//! doc says what closes it. Replace it then with the positive test it
//! names. (Bazel runs `#[ignore]` tests, so an ignored failing test would
//! break CI rather than park the finding.)

use std::path::PathBuf;

use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_release_compat::plan::{Fleet, Outcome, Run, Unit, first_forbidden};
use pplx_space_release_compat::{SPEC, Service, deploy_order, rules_for, simulate};
use pplx_space_test_env::TestResult;
use sqlx::ConnectOptions as _;
use sqlx::Connection as _;
use sqlx::postgres::PgConnectOptions;

use super::*;

const API: &str = "space-api";
const CONTROLLER: &str = release::CLUSTER_CONTROLLER;

/// The gate's hand-written rules are the ones the spec derives.
#[test]
fn the_gate_rules_are_the_specs() {
    let derived = rules_for(&SPEC, release::READER_LEVEL);
    assert_eq!(
        (
            RULES.oldest_peer,
            RULES.api_needs_controller_at,
            RULES.controller_rollback_drains
        ),
        (
            derived.oldest_peer,
            derived.api_needs_controller_at,
            derived.controller_rollback_drains
        )
    );
}

/// The Tiltfile and the system-test deployer, read at compile time.
const TILTFILE: &str = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../../../../Tiltfile"));
const DEPLOY_PY: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../../bazel/systemtest/deploy.py"
));

/// The deployers' order file, which the Tiltfile and deploy.py read and
/// `release_order::tests` holds to this release's gate.
const RELEASE_ORDER_PATH: &str = "bazel/systemtest/release_order.json";
const RELEASE_ORDER_JSON: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../../bazel/systemtest/release_order.json"
));

/// The order file's phases for `direction` (`upgrade` or `rollback`):
/// every unit of a phase rolls after every unit of the phases before it.
fn phases(direction: &str) -> Vec<Vec<String>> {
    let file: serde_json::Value =
        serde_json::from_str(RELEASE_ORDER_JSON).expect("the order file is JSON");
    serde_json::from_value(file[direction].clone())
        .unwrap_or_else(|e| panic!("{RELEASE_ORDER_PATH}: {direction}: {e}"))
}

/// The upgrade phases, which the deployers roll.
fn waves() -> Vec<Vec<String>> {
    phases("upgrade")
}

/// A direction's phases as services, a run of one service at a time.
fn services_of(direction: &str) -> Vec<Service> {
    let mut services: Vec<Service> = Vec::new();
    for wave in phases(direction) {
        let kinds: Vec<Service> = wave.iter().map(|u| service_of(u)).collect();
        assert!(
            kinds.windows(2).all(|w| w[0] == w[1]),
            "{RELEASE_ORDER_PATH}: a {direction} phase mixes services: {wave:?}"
        );
        if let Some(&kind) = kinds.first()
            && services.last() != Some(&kind)
        {
            services.push(kind);
        }
    }
    services
}

fn service_of(unit: &str) -> Service {
    if unit == CONTROLLER {
        Service::Controller
    } else {
        Service::Api
    }
}

fn leak(s: &str) -> &'static str {
    Box::leak(s.to_owned().into_boxed_str())
}

/// The units of the waves ahead of `unit`'s in the order file.
fn ahead_of(unit: &str) -> Vec<String> {
    let mut ahead = Vec::new();
    for wave in waves() {
        if wave.iter().any(|u| u == unit) {
            return ahead;
        }
        ahead.extend(wave);
    }
    Vec::new()
}

/// The plan a deployer that rolls the order file's waves runs.
fn spec_order_plan() -> Vec<Unit> {
    let mut plan = Vec::new();
    let mut before: &'static [&'static str] = &[];
    for wave in waves() {
        for unit in &wave {
            plan.push(Unit {
                name: leak(unit),
                service: service_of(unit),
                after: before,
            });
        }
        let mut names: Vec<&'static str> = before.to_vec();
        names.extend(wave.iter().map(|u| leak(u)));
        before = Box::leak(names.into_boxed_slice());
    }
    plan
}

/// The `resource_deps` of Tilt resource `name`, read from the Tiltfile.
fn tilt_deps(tiltfile: &str, name: &str) -> Vec<String> {
    let (_, block) = tiltfile
        .split_once(&format!("k8s_resource(\n    \"{name}\","))
        .unwrap_or_else(|| panic!("no k8s_resource {name}"));
    let (block, _) = block.split_once("\n)").expect("the resource closes");
    let (_, deps) = block.split_once("resource_deps").expect("resource_deps");
    let mut found: Vec<String> = deps
        .split('"')
        .skip(1)
        .step_by(2)
        // A dependency's own name appears in the conditions that add an
        // image preload (`if "<name>" in PRELOAD_PREBUILT_IMAGES`) and in
        // its `RELEASE_ORDER_DEPS["<name>"]` lookup.
        .filter(|dep| dep.starts_with("space-") && *dep != name)
        .map(str::to_owned)
        .collect();
    // The order file's waves, as the Tiltfile's `RELEASE_ORDER_DEPS`
    // expands them.
    if deps.contains(&format!("RELEASE_ORDER_DEPS[\"{name}\"]")) {
        found.extend(ahead_of(name));
    }
    found
}

/// The release pair's units as the Tiltfile orders them.
fn tilt_plan() -> Vec<Unit> {
    let tiltfile = TILTFILE;
    let leak = |deps: Vec<String>| -> &'static [&'static str] {
        let deps: Vec<&'static str> = deps
            .into_iter()
            .filter(|d| {
                [
                    "space-api",
                    "space-admin-api",
                    "space-internal-api",
                    CONTROLLER,
                ]
                .contains(&d.as_str())
            })
            .map(|d| &*Box::leak(d.into_boxed_str()))
            .collect();
        Box::leak(deps.into_boxed_slice())
    };
    vec![
        Unit {
            name: "space-api",
            service: Service::Api,
            after: leak(tilt_deps(tiltfile, "space-api")),
        },
        Unit {
            name: "space-admin-api",
            service: Service::Api,
            after: leak(tilt_deps(tiltfile, "space-admin-api")),
        },
        Unit {
            name: "space-internal-api",
            service: Service::Api,
            after: leak(tilt_deps(tiltfile, "space-internal-api")),
        },
        Unit {
            name: CONTROLLER,
            service: Service::Controller,
            after: leak(tilt_deps(tiltfile, CONTROLLER)),
        },
    ]
}

/// The system-test launcher's order. Reading the order file
/// (`charts_ahead_of_the_api`), it rolls the waves ahead of the API first;
/// otherwise it rolls the API (`serving-rollout`) before it starts the
/// followers, the cluster controller among them.
fn launcher_plan() -> Vec<Unit> {
    let deploy = DEPLOY_PY;
    if deploy.contains("charts_ahead_of_the_api()") && deploy.contains(RELEASE_ORDER_PATH) {
        let api_after: Vec<&'static str> = ahead_of("space-api").iter().map(|u| leak(u)).collect();
        let controller_after: Vec<&'static str> =
            ahead_of(CONTROLLER).iter().map(|u| leak(u)).collect();
        return vec![
            Unit {
                name: "space-api",
                service: Service::Api,
                after: Box::leak(api_after.into_boxed_slice()),
            },
            Unit {
                name: CONTROLLER,
                service: Service::Controller,
                after: Box::leak(controller_after.into_boxed_slice()),
            },
        ];
    }
    let serving = deploy
        .find("launch(\"serving-rollout\", serving)")
        .expect("the launcher rolls the API");
    let followers = deploy
        .find("followers = {")
        .expect("the launcher starts followers");
    let controller_after: &'static [&'static str] = if serving < followers {
        &["space-api"]
    } else {
        &[]
    };
    vec![
        Unit {
            name: "space-api",
            service: Service::Api,
            after: &[],
        },
        Unit {
            name: CONTROLLER,
            service: Service::Controller,
            after: controller_after,
        },
    ]
}

/// The README's upgrade order for the pair: the controller first.
fn controller_first_plan() -> Vec<Unit> {
    vec![
        Unit {
            name: CONTROLLER,
            service: Service::Controller,
            after: &[],
        },
        Unit {
            name: "space-api",
            service: Service::Api,
            after: &[CONTROLLER],
        },
    ]
}

/// This release's gate, as the plan simulation asks it: what a starting
/// replica holds on beside the sessions it sees.
fn gate(service: Service, level: u32, sessions: &[(Service, u32)]) -> Option<String> {
    let role = match service {
        Service::Api => Role::Api,
        Service::Controller => Role::ClusterController,
    };
    let sessions: Vec<Session> = sessions
        .iter()
        .map(|&(service, level)| Session {
            service: match service {
                Service::Api => API.to_owned(),
                Service::Controller => CONTROLLER.to_owned(),
            },
            level,
        })
        .collect();
    let found = holds(
        RULES,
        role,
        level,
        &sessions,
        Some(PendingRollbackWork::default()),
    );
    (!found.is_empty()).then(|| {
        found
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ")
    })
}

fn roll(plan: &[Unit], before: &Fleet) -> Run {
    simulate(plan, before, release::READER_LEVEL, gate)
}

fn assert_completes(name: &str, run: &Run) {
    assert!(
        matches!(run.outcome, Outcome::Completed { .. }),
        "{name}: {:?}",
        run.outcome
    );
    let rules = rules_for(&SPEC, release::READER_LEVEL);
    assert_eq!(
        first_forbidden(run, rules, release::READER_LEVEL),
        None,
        "{name}"
    );
}

/// A fresh install completes under every plan the repository ships.
#[test]
fn a_fresh_install_completes_under_every_shipped_plan() {
    assert_completes("tilt, fresh", &roll(&tilt_plan(), &Fleet::fresh()));
    assert_completes("launcher, fresh", &roll(&launcher_plan(), &Fleet::fresh()));
}

/// An upgrade over a uniform N completes in the README's order.
#[test]
fn an_upgrade_over_n_completes_controller_first() {
    let plan = controller_first_plan();
    assert_completes(
        "controller first, over N",
        &roll(&plan, &Fleet::uniform(&plan, 2)),
    );
}

/// #11: an upgrade over a uniform N completes under both plans the
/// repository ships, now that both roll the order file's waves.
#[test]
fn an_upgrade_over_n_completes_under_every_shipped_plan() {
    for (name, plan) in [("tilt", tilt_plan()), ("launcher", launcher_plan())] {
        assert_completes(
            &format!("{name}, over N"),
            &roll(&plan, &Fleet::uniform(&plan, 2)),
        );
    }
}

/// The order file's waves are the spec's derived upgrade order for this
/// release, a service at a time, so the deployers that read it can't drift
/// from the spec (`release_order::tests` holds the same file to the gate).
#[test]
fn the_deployers_order_file_is_the_specs() {
    let order = deploy_order(&SPEC, release::READER_LEVEL);
    assert_eq!(
        services_of("upgrade"),
        order.upgrade,
        "{RELEASE_ORDER_PATH} drifted from the spec's upgrade order"
    );
    assert_eq!(
        services_of("rollback"),
        order.rollback,
        "{RELEASE_ORDER_PATH} drifted from the spec's rollback order"
    );
}

/// The spec's order completes fresh and over a uniform N, and never runs
/// a pair the spec forbids.
#[test]
fn the_specs_deploy_order_completes_fresh_and_over_n() {
    let plan = spec_order_plan();
    assert_completes("spec order, fresh", &roll(&plan, &Fleet::fresh()));
    assert_completes(
        "spec order, over N",
        &roll(&plan, &Fleet::uniform(&plan, 2)),
    );
}

/// Both deployers read the order file rather than hand-order the pair.
#[test]
fn the_deployers_read_the_order_file() {
    for (name, source) in [("Tiltfile", TILTFILE), ("deploy.py", DEPLOY_PY)] {
        assert!(
            source.contains(RELEASE_ORDER_PATH),
            "{name} no longer reads {RELEASE_ORDER_PATH}"
        );
    }
}

/// A controller-first rollout over N that leaves an N controller replica
/// running but disconnected: an extra unit at level 2 the plan doesn't roll.
fn fleet_with_a_disconnected_straggler(plan: &[Unit]) -> Fleet {
    let mut before = Fleet::uniform(plan, 2);
    before
        .replicas
        .push(pplx_space_release_compat::plan::Replica {
            unit: "space-cluster-controller-straggler",
            service: Service::Controller,
            level: 2,
            connected: false,
            ready: true,
        });
    before
}

/// #15 on the pod path, closed: when the gate reads the pair's pods (every
/// shipped chart, `pod_evidence_holds_in_the_shipped_charts`), a running N
/// controller counts whether or not it has a session, so an N+1 API holds
/// through the whole rollout.
#[test]
fn an_api_holds_beside_a_disconnected_older_controller_pod() {
    let plan = controller_first_plan();
    let before = fleet_with_a_disconnected_straggler(&plan);
    let running: Vec<(Service, u32)> = before
        .replicas
        .iter()
        .filter(|replica| !replica.connected)
        .map(|replica| (replica.service, replica.level))
        .collect();
    let run = simulate(
        &plan,
        &before,
        release::READER_LEVEL,
        |service, level, sessions| {
            let mut seen = sessions.to_vec();
            seen.extend(running.iter().copied());
            gate(service, level, &seen)
        },
    );
    let rules = rules_for(&SPEC, release::READER_LEVEL);
    assert_eq!(first_forbidden(&run, rules, release::READER_LEVEL), None);
}

/// #15's sessions-only case, closed at c721d08f0e: a replica outside a
/// pod can't list the releases beside it, so a missing session could hide
/// a running N controller. Rather than trust the sessions, a replica whose
/// rules need the pair's pods refuses to start there, unless a
/// single-version run is declared. Before, `Evidence::Sessions` let an
/// N+1 API start beside an unseen N straggler once an N+1 controller
/// connected.
#[test]
fn outside_a_pod_a_paired_replica_refuses_rather_than_trust_the_sessions() {
    assert_eq!(
        super::gate(RULES, Role::Api, false, None),
        Err(StartRefused::NoPodEvidence),
        "#15: an N+1 API outside a pod starts on sessions alone"
    );
    for role in [Role::Api, Role::ClusterController] {
        let outside = super::gate(RULES, role, false, None);
        assert!(
            matches!(
                outside,
                Err(StartRefused::NoPodEvidence) | Ok(Gate::Nothing)
            ),
            "{role:?} outside a pod: {outside:?}"
        );
        assert!(
            super::gate(RULES, role, true, None).is_ok(),
            "{role:?} refuses in a pod"
        );
    }
}

/// What the gate does beside an older peer whose session drops while its
/// pod still runs (so the pod list still shows it) and returns
/// `reconnect_after` later: whether it started in the gap, watched for
/// `watch`.
async fn starts_in_a_disconnect(
    peer: &str,
    pod: Session,
    role: Role,
    timing: Timing,
    reconnect_after: Option<Duration>,
    watch: Duration,
) -> TestResult<bool> {
    let db = pg_test_db().await?;
    let options: PgConnectOptions = db.database_url.parse()?;
    let session = options.clone().application_name(peer).connect().await?;
    let shutdown = CancellationToken::new();
    let gate = {
        let gate_db = Db::from(db.pool.clone());
        let shutdown = shutdown.clone();
        tokio::spawn(async move {
            await_with(
                &gate_db,
                role,
                "test",
                &shutdown,
                timing,
                // An N+1 controller is Ready, so the only thing to hold on
                // is the older peer's pod, which runs throughout.
                &mut Evidence::Listed(pods::Seen {
                    running: vec![pod],
                    ready_controllers: vec![release::READER_LEVEL],
                }),
            )
            .await
        })
    };
    tokio::time::sleep(timing.poll * 3).await;
    assert!(!gate.is_finished(), "held beside {peer}");
    // The peer's pool drops its connection (a network fault, an idle
    // reap) while the replica runs.
    session.close().await?;
    let started = Instant::now();
    let mut back = None;
    while started.elapsed() < watch {
        if gate.is_finished() {
            break;
        }
        if back.is_none() && reconnect_after.is_some_and(|after| started.elapsed() >= after) {
            back = Some(options.clone().application_name(peer).connect().await?);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let started_in_gap = gate.is_finished();
    shutdown.cancel();
    let _ = gate.await?;
    Ok(started_in_gap)
}

/// The production clock.
const PRODUCTION: Timing = TIMING;

/// The production clock scaled down tenfold.
const SCALED: Timing = Timing {
    poll: Duration::from_millis(200),
    read: Duration::from_secs(3),
};

fn pod_at(service: &str, level: u32) -> Session {
    Session {
        service: service.to_owned(),
        level,
    }
}

/// A brief fault: a base API whose session drops and reconnects
/// within 5 s doesn't let an N+1 replica start in the gap.
#[tokio::test]
async fn a_brief_disconnect_of_an_older_peer_does_not_start_the_gate() -> TestResult {
    let started = starts_in_a_disconnect(
        API,
        pod_at(API, release::UNSTAMPED_LEVEL),
        Role::ClusterController,
        PRODUCTION,
        Some(Duration::from_secs(5)),
        Duration::from_secs(8),
    )
    .await?;
    assert!(!started, "started beside a base API in a 5 s disconnect");
    Ok(())
}

/// #15 on Postgres, closed at 1f6862477d: an N controller whose session
/// drops for longer than the confirm gap while its pod runs doesn't let an
/// N+1 API start. Before the fix, sessions alone let it start.
#[tokio::test]
async fn a_long_disconnect_of_an_older_controller_holds_the_api() -> TestResult {
    let started = starts_in_a_disconnect(
        &format!("{CONTROLLER}@2"),
        pod_at(CONTROLLER, 2),
        Role::Api,
        SCALED,
        None,
        Duration::from_secs(6),
    )
    .await?;
    assert!(
        !started,
        "#15: an N+1 API started in a long disconnect of an N controller"
    );
    Ok(())
}

/// Whether non-test source under `crates/` (the spec's own crate aside)
/// names `env` outside a comment.
fn source_reads(env: &str) -> bool {
    fn walk(dir: &std::path::Path, env: &str) -> bool {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return false;
        };
        entries.flatten().any(|entry| {
            let path = entry.path();
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if path.ends_with("l20_domain/release/compat") {
                return false;
            }
            if path.is_dir() {
                return !matches!(name, "tests" | "test_support" | "target" | "benches")
                    && walk(&path, env);
            }
            if !name.ends_with(".rs") || name == "tests.rs" || name.ends_with("_tests.rs") {
                return false;
            }
            std::fs::read_to_string(&path).is_ok_and(|text| {
                text.lines()
                    .any(|line| !line.trim_start().starts_with("//") && line.contains(env))
            })
        })
    }
    walk(&crates_dir(), env)
}

/// The workspace's `crates/`, found at run time from the package directory
/// Cargo sets (a path baked in at compile time would break hermetic builds).
fn crates_dir() -> PathBuf {
    let package = std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR");
    PathBuf::from(package).join("../../../../crates")
}

/// The spec's switch rows say truly whether this release reads each
/// switch: a release that stops reading one says so in the spec, where
/// [`pplx_space_release_compat::merge_blockers`] asks for its approval
/// and the requirements on it are checked.
#[test]
fn the_switch_rows_match_what_this_release_reads() {
    // Bazel's sandbox holds this package's sources only, so a scan there
    // would find nothing and pass vacuously; `cargo nextest` runs it.
    if !crates_dir()
        .join("l40_api/control/plane/src/release_order.rs")
        .is_file()
    {
        assert!(
            std::env::var_os("TEST_SRCDIR").is_some(),
            "the source scan can't find the workspace's crates/ outside Bazel"
        );
        return;
    }
    for switch in SPEC.switches {
        assert_eq!(
            source_reads(switch.env),
            switch.read_at.contains(&release::READER_LEVEL),
            "{}: the spec and the source disagree on whether level {} reads it",
            switch.env,
            release::READER_LEVEL
        );
    }
}

fn pair_pod(name: &str, service: &str, level: u32) -> pods::PairPod {
    pods::PairPod {
        name: name.to_owned(),
        service: Some(service.to_owned()),
        level: Some(level.to_string()),
        finished: false,
        // A straggler that runs and serves: readiness doesn't hide it.
        ready: true,
    }
}

/// #15, the positive evidence: an N+1 API that reads the pair's pods holds
/// beside an N controller pod that runs with no session at all, as long as
/// the pod runs.
#[test]
fn pod_evidence_holds_an_api_beside_a_disconnected_older_controller() {
    let level = release::READER_LEVEL;
    let api = [pair_pod("api-0", API, level)];
    let controllers = [pair_pod("controller-0", CONTROLLER, level - 1)];
    let sessions = pods::pair_sessions(Role::Api, "api-0", level, &api, &controllers)
        .expect("the API finds itself among the pods");
    assert!(
        !holds(RULES, Role::Api, level, &sessions, None).is_empty(),
        "an N+1 API starts beside a running N controller pod: {sessions:?}"
    );
}

/// The shipped API and controller charts take the pod path: each names
/// itself and the pair's pods, and stamps its pods with this release's
/// level, so a running pod is evidence whether or not it is connected.
#[test]
fn pod_evidence_holds_in_the_shipped_charts() {
    for (chart, deployment) in [
        ("space-api-local", API_DEPLOYMENT),
        ("space-cluster-controller-local", CONTROLLER_DEPLOYMENT),
    ] {
        for needed in [
            pods::POD_NAME_ENV,
            pods::API_PODS_ENV,
            pods::CONTROLLER_PODS_ENV,
        ] {
            assert!(deployment.contains(needed), "{chart} doesn't set {needed}");
        }
        let stamp = format!("{}: \"{}\"", pods::LEVEL_LABEL, release::READER_LEVEL);
        assert!(
            deployment.contains(&stamp),
            "{chart}'s pods aren't stamped {stamp}"
        );
    }
}

const API_DEPLOYMENT: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../../infra/space/kind/charts/space-api-local/templates/deployment.yaml"
));
const CONTROLLER_DEPLOYMENT: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../../infra/space/kind/charts/space-cluster-controller-local/templates/deployment.yaml"
));
