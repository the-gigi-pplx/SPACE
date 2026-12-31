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

/// The spec's deploy order as the deployers read it, and where from.
const RELEASE_ORDER_PATH: &str = "bazel/systemtest/release_order.json";
const RELEASE_ORDER_JSON: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../../bazel/systemtest/release_order.json"
));

/// The deployer units of each service of the pair.
const API_UNITS: &[&str] = &["space-api", "space-admin-api", "space-internal-api"];

fn units_of(service: Service) -> Vec<String> {
    match service {
        Service::Api => API_UNITS.iter().map(|&u| u.to_owned()).collect(),
        Service::Controller => vec![CONTROLLER.to_owned()],
    }
}

/// The phases of `direction` (`upgrade` or `rollback`) in the checked-in
/// order file.
fn file_phases(direction: &str) -> Vec<Vec<String>> {
    let file: serde_json::Value =
        serde_json::from_str(RELEASE_ORDER_JSON).expect("the order file is JSON");
    serde_json::from_value(file[direction].clone())
        .unwrap_or_else(|e| panic!("{RELEASE_ORDER_PATH}: {direction}: {e}"))
}

/// The plan a deployer that follows the order file's upgrade phases runs:
/// each unit after every unit of the phase before.
fn spec_order_plan() -> Vec<Unit> {
    let phases = file_phases("upgrade");
    let leak = |s: &str| -> &'static str { Box::leak(s.to_owned().into_boxed_str()) };
    let mut plan = Vec::new();
    let mut before: &'static [&'static str] = &[];
    for phase in &phases {
        for unit in phase {
            let service = if unit == CONTROLLER {
                Service::Controller
            } else {
                Service::Api
            };
            plan.push(Unit {
                name: leak(unit),
                service,
                after: before,
            });
        }
        let names: Vec<&'static str> = phase.iter().map(|u| leak(u)).collect();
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
    deps.split('"')
        .skip(1)
        .step_by(2)
        // A dependency's own name appears in the conditions that add an
        // image preload (`if "<name>" in PRELOAD_PREBUILT_IMAGES`).
        .filter(|dep| dep.starts_with("space-") && *dep != name)
        .map(str::to_owned)
        .collect()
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

/// The system-test launcher's order: it rolls the API (`serving-rollout`)
/// before it starts the followers, the cluster controller among them.
fn launcher_plan() -> Vec<Unit> {
    let deploy = DEPLOY_PY;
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

/// Open: an upgrade over a uniform N deadlocks under both plans the
/// repository ships. The Tiltfile and the launcher roll the API first, and
/// the API holds on the N controller, which waits for the API. The upgrade
/// order lives only in the README and in the spec's order file
/// (`bazel/systemtest/release_order.json`), which no deployer reads yet.
/// Both deployers ordering by that file closes it. Then assert every
/// shipped plan completes over N.
#[test]
fn open_an_upgrade_over_n_deadlocks_under_every_shipped_plan() {
    for (name, plan) in [("tilt", tilt_plan()), ("launcher", launcher_plan())] {
        let run = roll(&plan, &Fleet::uniform(&plan, 2));
        assert!(
            matches!(run.outcome, Outcome::Deadlock { .. }),
            "{name} completes over N now: the finding is fixed, assert completion instead"
        );
    }
}

/// The checked-in order file is the spec's derived deploy order for this
/// release, so a deployer that reads it can't drift from the spec. On a
/// mismatch, the message is the file to write.
#[test]
fn the_release_order_file_is_the_specs() {
    let order = deploy_order(&SPEC, release::READER_LEVEL);
    let phases = |services: &[Service]| -> Vec<Vec<String>> {
        services.iter().map(|&s| units_of(s)).collect()
    };
    let derived = (phases(&order.upgrade), phases(&order.rollback));
    assert_eq!(
        (file_phases("upgrade"), file_phases("rollback")),
        derived,
        "{RELEASE_ORDER_PATH} drifted from the spec: write upgrade {:?}, rollback {:?}",
        derived.0,
        derived.1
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

/// Open (with #11): neither deployer reads the spec's order file; each
/// hand-orders the pair, the API first. Closes when the Tiltfile and
/// deploy.py both read it (and order by it). Then assert both read it,
/// and flip `open_an_upgrade_over_n_deadlocks_under_every_shipped_plan`.
#[test]
fn open_the_deployers_do_not_read_the_specs_deploy_order() {
    let file = RELEASE_ORDER_PATH.rsplit('/').next().expect("a file name");
    assert!(
        !(TILTFILE.contains(file) && DEPLOY_PY.contains(file)),
        "both deployers read {RELEASE_ORDER_PATH} now: assert they do instead"
    );
}

/// Open: an N+1 API goes ready beside an N controller that runs but
/// whose session is missing. The gate reads sessions only, so an absent
/// session reads as no replica (the module's documented blind spot).
/// Positive evidence of what runs (the deployment's ReplicaSet labels)
/// closes it. Then assert `first_forbidden` is `None`.
#[test]
fn open_an_api_starts_beside_a_disconnected_older_controller() {
    let plan = controller_first_plan();
    // The controller rolled but an N replica of it lingers, disconnected:
    // model it as an extra unit at level 2 the plan doesn't roll.
    let mut before = Fleet::uniform(&plan, 2);
    before
        .replicas
        .push(pplx_space_release_compat::plan::Replica {
            unit: "space-cluster-controller-straggler",
            service: Service::Controller,
            level: 2,
            connected: false,
            ready: true,
        });
    let run = roll(&plan, &before);
    let rules = rules_for(&SPEC, release::READER_LEVEL);
    assert!(
        first_forbidden(&run, rules, release::READER_LEVEL).is_some(),
        "the API no longer starts beside the straggler: assert None instead"
    );
}

/// What the gate does beside an older peer whose session drops while it
/// still runs and returns `reconnect_after` later: whether it started in
/// the gap, watched for `watch`.
async fn starts_in_a_disconnect(
    peer: &str,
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
        tokio::spawn(async move { await_with(&gate_db, role, "test", &shutdown, timing).await })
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

/// The production clock, trusting a database of any age (the shared test
/// server may have started under a minute ago).
const PRODUCTION: Timing = Timing {
    restart_window: Duration::ZERO,
    ..TIMING
};

/// The production clock scaled down tenfold.
const SCALED: Timing = Timing {
    poll: Duration::from_millis(200),
    restart_window: Duration::ZERO,
    confirm_gap: Duration::from_secs(3),
};

/// A brief fault: a base API whose session drops and reconnects
/// within 5 s doesn't let an N+1 replica start in the gap.
#[tokio::test]
async fn a_brief_disconnect_of_an_older_peer_does_not_start_the_gate() -> TestResult {
    let started = starts_in_a_disconnect(
        API,
        Role::ClusterController,
        PRODUCTION,
        Some(Duration::from_secs(5)),
        Duration::from_secs(8),
    )
    .await?;
    assert!(!started, "started beside a base API in a 5 s disconnect");
    Ok(())
}

/// Open, a long fault: an N controller that runs disconnected
/// for longer than the confirm gap lets an N+1 API start. The gate confirms
/// absence over time only; positive evidence closes it. Then assert the API
/// doesn't start.
#[tokio::test]
async fn open_a_long_disconnect_of_an_older_controller_starts_the_api() -> TestResult {
    let started = starts_in_a_disconnect(
        &format!("{CONTROLLER}@2"),
        Role::Api,
        SCALED,
        None,
        Duration::from_secs(6),
    )
    .await?;
    assert!(
        started,
        "the API waits out a long disconnect now: assert it doesn't start instead"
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
