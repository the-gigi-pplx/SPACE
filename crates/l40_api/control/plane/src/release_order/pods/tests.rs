use super::*;

fn pod(name: &str, service: &str, level: Option<&str>) -> PairPod {
    PairPod {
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

fn at(service: &str, level: u32) -> Session {
    Session {
        service: service.to_owned(),
        level,
    }
}

#[test]
fn every_running_pod_is_a_release_and_an_unlabelled_one_is_the_oldest() {
    let api = [
        pod("api-new", "space-api", Some("3")),
        pod("api-old", "space-api", None),
        pod("internal", "space-internal-api", Some("2")),
    ];
    let mut done = pod("controller-done", "space-cluster-controller", Some("1"));
    done.finished = true;
    let controllers = [
        pod("controller", "space-cluster-controller", Some("2")),
        done,
    ];
    assert_eq!(
        pair_sessions(Role::Api, "api-new", 3, &api, &controllers),
        Ok(vec![
            at("space-api", 1),
            at("space-cluster-controller", 2),
            at("space-internal-api", 2),
            at("space-api", 3),
        ])
    );
}

/// A label that isn't a level could be any release, so the pods prove
/// nothing, whichever direction the rules check.
#[test]
fn a_label_that_is_not_a_level_proves_nothing() {
    for (role, api, controllers) in [
        (
            Role::Api,
            vec![
                pod("me", "space-api", Some("3")),
                pod("odd", "space-api", Some("three")),
            ],
            vec![],
        ),
        (
            Role::ClusterController,
            vec![pod("odd", "space-api", Some(""))],
            vec![pod("me", "space-cluster-controller", Some("3"))],
        ),
        (
            Role::Api,
            vec![pod("me", "space-api", Some("3"))],
            vec![pod("odd", "space-cluster-controller", Some("3a"))],
        ),
    ] {
        let label = api
            .iter()
            .chain(&controllers)
            .find(|pod| pod.name == "odd")
            .and_then(|pod| pod.level.clone())
            .expect("an odd pod");
        assert_eq!(
            pair_sessions(role, "me", 3, &api, &controllers),
            Err(PodsError::UnreadableLevel {
                pod: "odd".to_owned(),
                label
            })
        );
    }
}

#[test]
fn a_replica_not_under_its_own_selector_proves_nothing() {
    let api = [pod("api", "space-api", Some("3"))];
    let controllers = [pod("other", "space-cluster-controller", Some("3"))];
    assert_eq!(
        pair_sessions(Role::ClusterController, "me", 3, &api, &controllers),
        Err(PodsError::OwnPodMissing {
            pod: "me".to_owned()
        })
    );
    // Found under the other role's selector only is still missing.
    assert_eq!(
        pair_sessions(Role::Api, "other", 3, &api, &controllers),
        Err(PodsError::OwnPodMissing {
            pod: "other".to_owned()
        })
    );
}

#[test]
fn a_replica_labelled_with_another_level_proves_nothing() {
    for label in [None, Some("2"), Some("4")] {
        let controllers = [pod("me", "space-cluster-controller", label)];
        assert_eq!(
            pair_sessions(Role::ClusterController, "me", 3, &[], &controllers),
            Err(PodsError::OwnLevel {
                label: label.map(str::to_owned),
                level: 3
            })
        );
    }
}

/// A Ready controller that doesn't run the dispatcher (a standby, or its
/// switch off) runs no operation, so it is no evidence that its release's
/// executor runs; it still counts as a running release.
#[test]
fn a_controller_that_does_not_execute_is_no_executor() {
    let api = [pod("api", "space-api", Some("3"))];
    let mut on = pod("controller-on", "space-cluster-controller", Some("2"));
    on.ready = true;
    let mut off = pod("controller-off", "space-cluster-controller", Some("3"));
    off.ready = true;
    off.executes = false;
    let seen = pair_seen(Role::Api, "api", 3, &api, &[on, off]).expect("seen");
    assert_eq!(seen.ready_controllers, vec![2]);
    assert!(seen.running.contains(&at("space-cluster-controller", 3)));
}

fn controller_spec(
    name: &str,
    env: Vec<k8s_openapi::api::core::v1::EnvVar>,
    env_from: bool,
) -> k8s_openapi::api::core::v1::PodSpec {
    use k8s_openapi::api::core::v1::{ConfigMapEnvSource, Container, EnvFromSource, PodSpec};
    PodSpec {
        containers: vec![Container {
            name: name.to_owned(),
            env: Some(env),
            env_from: env_from.then(|| {
                vec![EnvFromSource {
                    config_map_ref: Some(ConfigMapEnvSource {
                        name: "extra".to_owned(),
                        optional: None,
                    }),
                    ..EnvFromSource::default()
                }]
            }),
            ..Container::default()
        }],
        ..PodSpec::default()
    }
}

fn var(value: &str) -> k8s_openapi::api::core::v1::EnvVar {
    k8s_openapi::api::core::v1::EnvVar {
        name: DISPATCHER_ENABLED_ENV.to_owned(),
        value: Some(value.to_owned()),
        value_from: None,
    }
}

/// The gate reads a pod spec as the process reads its environment, and
/// counts an executor only when the spec shows it dispatches.
#[test]
fn a_spec_dispatches_only_when_it_shows_the_dispatcher_on() {
    use k8s_openapi::api::core::v1::{ConfigMapKeySelector, EnvVar, EnvVarSource};
    let on = |env, env_from| {
        spec_dispatches(Some(&controller_spec(CONTROLLER_CONTAINER, env, env_from)))
    };
    assert!(on(vec![var("true")], false));
    assert!(on(vec![], false), "unset defaults on");
    assert!(
        on(vec![var("junk")], false),
        "malformed defaults on, as the process reads it"
    );
    assert!(!on(vec![var("false")], false));
    assert!(!on(vec![var("0")], false));
    assert!(
        !on(vec![var("true"), var("false")], false),
        "the last entry wins"
    );
    assert!(
        on(vec![var("false"), var("1")], false),
        "the last entry wins"
    );
    assert!(
        !on(vec![var("$(SWITCH)")], false),
        "a reference the spec can't resolve"
    );
    assert!(!on(vec![], true), "an envFrom source could set it");
    assert!(
        on(vec![var("true")], true),
        "an explicit entry overrides envFrom"
    );
    let from = EnvVar {
        name: DISPATCHER_ENABLED_ENV.to_owned(),
        value: None,
        value_from: Some(EnvVarSource {
            config_map_key_ref: Some(ConfigMapKeySelector {
                name: "switch".to_owned(),
                key: "on".to_owned(),
                optional: None,
            }),
            ..EnvVarSource::default()
        }),
    };
    assert!(!on(vec![from], false), "a valueFrom the spec can't resolve");
    assert!(!spec_dispatches(Some(&controller_spec(
        "sidecar",
        vec![var("true")],
        false
    ))));
    assert!(!spec_dispatches(None));
}

#[test]
fn the_dispatcher_switch_parses_as_the_controller_reads_it() {
    for on in ["1", "true", "True", "TRUE", "yes", ""] {
        assert!(dispatcher_enabled(Some(on)), "{on}");
    }
    for off in ["0", "false", "False", "FALSE"] {
        assert!(!dispatcher_enabled(Some(off)), "{off}");
    }
    assert!(dispatcher_enabled(None));
}

fn switch(name: &str, value: &str) -> k8s_openapi::api::core::v1::EnvVar {
    k8s_openapi::api::core::v1::EnvVar {
        name: name.to_owned(),
        value: Some(value.to_owned()),
        value_from: None,
    }
}

/// Only the controller that runs the reconcilers dispatches: the `Lease`
/// holder, or any replica whose election is off. A warm standby, Ready and
/// with its dispatcher on, runs nothing; so does the holder with its
/// dispatcher off. The holder is named by the election's identity, the
/// hostname.
#[test]
fn only_the_lease_holder_or_an_unelected_controller_executes() {
    use k8s_openapi::api::core::v1::{ConfigMapKeySelector, EnvVar, EnvVarSource};
    let spec = |env| controller_spec(CONTROLLER_CONTAINER, env, false);
    let on = spec(vec![]);
    assert!(executes("leader", Some(&on), Some("leader")));
    assert!(
        !executes("standby", Some(&on), Some("leader")),
        "a warm standby"
    );
    assert!(!executes("leader", Some(&on), None), "no holder");
    let off = spec(vec![var("false")]);
    assert!(
        !executes("leader", Some(&off), Some("leader")),
        "the holder, switched off"
    );
    let unelected = spec(vec![switch(LEADER_ELECTION_ENABLED_ENV, "false")]);
    assert!(executes("any", Some(&unelected), None), "no election");
    assert!(
        executes("any", Some(&unelected), Some("other")),
        "no election"
    );
    let elected = spec(vec![switch(LEADER_ELECTION_ENABLED_ENV, "junk")]);
    assert!(
        !executes("any", Some(&elected), Some("other")),
        "malformed reads as on"
    );
    let referenced = spec(vec![EnvVar {
        name: LEADER_ELECTION_ENABLED_ENV.to_owned(),
        value: None,
        value_from: Some(EnvVarSource {
            config_map_key_ref: Some(ConfigMapKeySelector {
                name: "switch".to_owned(),
                key: "on".to_owned(),
                optional: None,
            }),
            ..EnvVarSource::default()
        }),
    }]);
    assert!(
        !executes("any", Some(&referenced), Some("other")),
        "an election switch the spec can't show"
    );
    assert!(
        !executes("any", Some(&referenced), Some("any")),
        "an election switch the spec can't show"
    );
    let mut hosted = spec(vec![]);
    hosted.hostname = Some("host".to_owned());
    assert!(
        executes("pod", Some(&hosted), Some("host")),
        "the spec's hostname"
    );
    assert!(
        !executes("pod", Some(&hosted), Some("pod")),
        "the spec's hostname"
    );
    let renamed = spec(vec![switch("HOSTNAME", "named")]);
    assert!(
        executes("pod", Some(&renamed), Some("named")),
        "the env's HOSTNAME"
    );
    assert!(
        !executes("pod", Some(&renamed), Some("pod")),
        "the env's HOSTNAME"
    );
    assert!(!executes("pod", None, Some("pod")));
}

#[test]
fn both_controller_switches_parse_as_the_controller_reads_them() {
    for raw in [
        None,
        Some("1"),
        Some("true"),
        Some("TRUE"),
        Some("junk"),
        Some(""),
    ] {
        assert!(leader_election_enabled(raw), "{raw:?}");
        assert_eq!(leader_election_enabled(raw), dispatcher_enabled(raw));
    }
    for raw in ["0", "false", "False", "FALSE"] {
        assert!(!leader_election_enabled(Some(raw)), "{raw}");
        assert!(!dispatcher_enabled(Some(raw)), "{raw}");
    }
}

/// Only a Lease whose holder's last renewal, as the apiserver stamped it,
/// is within its duration of the apiserver's clock names a holder: an
/// expired one, one renewed only by another writer, one with no holder or
/// duration, one whose holder hasn't confirmed its term, and one judged
/// with no clock name none.
#[test]
fn only_a_live_lease_names_its_holder() {
    use k8s_openapi::api::coordination::v1::{Lease, LeaseSpec};
    use k8s_openapi::apimachinery::pkg::apis::meta::v1::{
        FieldsV1, ManagedFieldsEntry, MicroTime, ObjectMeta, Time,
    };
    let at = |text: &str| -> jiff::Timestamp { text.parse().expect("a timestamp") };
    let entry = |time: &str, fields: serde_json::Value| ManagedFieldsEntry {
        time: Some(Time(at(time))),
        fields_v1: Some(FieldsV1(fields)),
        ..ManagedFieldsEntry::default()
    };
    let renewal = || serde_json::json!({ "f:spec": { "f:renewTime": {}, "f:holderIdentity": {} } });
    let annotation = || serde_json::json!({ "f:metadata": { "f:annotations": { "f:note": {} } } });
    let lease = |holder: Option<&str>, secs: Option<i32>, fields: Vec<ManagedFieldsEntry>| Lease {
        metadata: ObjectMeta {
            managed_fields: Some(fields),
            ..ObjectMeta::default()
        },
        spec: Some(LeaseSpec {
            holder_identity: holder.map(str::to_owned),
            lease_duration_seconds: secs,
            // Renewed after it was acquired: a confirmed term.
            acquire_time: Some(MicroTime(at("2027-01-01T09:59:00Z"))),
            renew_time: Some(MicroTime(at("2027-01-01T10:00:00Z"))),
            ..LeaseSpec::default()
        }),
    };
    let held = lease(
        Some("controller-0"),
        Some(60),
        vec![
            entry("2027-01-01T10:00:00Z", renewal()),
            entry("2027-01-01T09:00:00Z", annotation()),
        ],
    );
    // Held for what the election guarantees past the stamp, its renew
    // deadline (60 s less the 12 s margin) less the renew interval every
    // confirming call is cut off at (a third of it), not to the deadline
    // or the Lease's expiry: the stamp may land up to that interval after
    // the instant the holder's deadline counts from.
    assert_eq!(
        pplx_space_kube_leader_election::acting_past_renewal(std::time::Duration::from_secs(60)),
        Some(std::time::Duration::from_secs(32))
    );
    assert_eq!(
        live_holder(&held, Some(at("2027-01-01T10:00:31Z"))),
        Some("controller-0".to_owned())
    );
    assert_eq!(live_holder(&held, Some(at("2027-01-01T10:00:32Z"))), None);
    assert_eq!(live_holder(&held, Some(at("2027-01-01T10:00:47Z"))), None);
    assert_eq!(live_holder(&held, Some(at("2027-01-01T10:00:59Z"))), None);
    assert_eq!(live_holder(&held, Some(at("2027-01-01T10:01:00Z"))), None);
    assert_eq!(live_holder(&held, Some(at("2027-01-01T11:00:00Z"))), None);
    assert_eq!(live_holder(&held, None), None);
    // Another writer's later write doesn't renew it.
    let touched = lease(
        Some("controller-0"),
        Some(60),
        vec![
            entry("2027-01-01T09:00:00Z", renewal()),
            entry("2027-01-01T10:00:00Z", annotation()),
        ],
    );
    assert_eq!(
        live_holder(&touched, Some(at("2027-01-01T10:00:30Z"))),
        None
    );
    let now = Some(at("2027-01-01T10:00:30Z"));
    let fresh = || vec![entry("2027-01-01T10:00:00Z", renewal())];
    assert_eq!(live_holder(&lease(None, Some(60), fresh()), now), None);
    assert_eq!(live_holder(&lease(Some(" "), Some(60), fresh()), now), None);
    assert_eq!(
        live_holder(&lease(Some("controller-0"), None, fresh()), now),
        None
    );
    assert_eq!(
        live_holder(&lease(Some("controller-0"), Some(0), fresh()), now),
        None
    );
    // A holder that wrote only to acquire, or renewed within that second:
    // its winning write may have gone unanswered, so it may not dispatch.
    for renewed in ["2027-01-01T09:59:00Z", "2027-01-01T09:58:00Z"] {
        let mut unconfirmed = held.clone();
        if let Some(spec) = unconfirmed.spec.as_mut() {
            spec.renew_time = Some(MicroTime(at(renewed)));
        }
        assert_eq!(live_holder(&unconfirmed, now), None, "renewed {renewed}");
    }
    let mut unstamped = held.clone();
    if let Some(spec) = unstamped.spec.as_mut() {
        spec.acquire_time = None;
    }
    assert_eq!(live_holder(&unstamped, now), None);
    // A duration no election writes, below or above what it resolves to.
    assert_eq!(
        live_holder(&lease(Some("controller-0"), Some(12), fresh()), now),
        None
    );
    assert_eq!(
        live_holder(&lease(Some("controller-0"), Some(301), fresh()), now),
        None
    );
    assert_eq!(
        live_holder(&lease(Some("controller-0"), Some(-60), fresh()), now),
        None
    );
    assert_eq!(
        live_holder(&lease(Some("controller-0"), Some(60), vec![]), now),
        None
    );
    assert_eq!(live_holder(&Lease::default(), now), None);
}

/// The election's identity is the pod's hostname, which the kubelet cuts
/// to 63 characters and trims of a trailing `-` or `.`: a holder whose pod
/// name is longer still reads as that pod.
#[test]
fn a_holder_is_matched_by_the_hostname_the_kubelet_gives_its_pod() {
    let short = "space-cluster-controller-665f667bb-g67nf";
    assert_eq!(kubelet_hostname(short, None), Some(short));
    let long = format!("{}-665f667bb-g67nf", "a".repeat(60));
    let cut = long.get(..63).expect("ASCII");
    assert_eq!(kubelet_hostname(&long, None), Some(cut));
    let at_dash = format!("{}-.b-665f667bb-g67nf", "a".repeat(61));
    assert_eq!(
        kubelet_hostname(&at_dash, None),
        at_dash.get(..61),
        "a cut ending in '-' or '.' is trimmed of them"
    );
    assert_eq!(kubelet_hostname(&"-".repeat(70), None), None);
    assert_eq!(kubelet_hostname(&long, Some("named")), Some("named"));
    let on = controller_spec(CONTROLLER_CONTAINER, vec![], false);
    assert!(executes(&long, Some(&on), Some(cut)));
    assert!(
        !executes(&long, Some(&on), Some(&long)),
        "not the untruncated name"
    );
    assert_eq!(acts(&long, Some(&on), Some(cut)), Acts::Holding);
    let unelected = controller_spec(
        CONTROLLER_CONTAINER,
        vec![switch(LEADER_ELECTION_ENABLED_ENV, "false")],
        false,
    );
    assert_eq!(acts("any", Some(&unelected), None), Acts::Unelected);
}

/// A holder's pod is an executor only while the holding stands when the
/// executors are judged, after every other read: past its stop, or with no
/// clock to judge it by, it is none; an unelected executor stays one.
#[tokio::test(start_paused = true)]
async fn a_holder_executes_only_while_its_holding_stands_when_judged() {
    let second: jiff::Timestamp = "2027-01-01T10:00:00Z".parse().expect("a timestamp");
    let (_, clock) = super::super::floor::stamped(async { Ok::<_, ()>(()) }, |()| Some(second))
        .await
        .expect("answered");
    let stops = second
        .checked_add(jiff::SignedDuration::from_secs(10))
        .expect("in range");
    let seen = Seen {
        ready_controllers: vec![2],
        holder_levels: vec![3],
        holding: Some(Holding { stops, clock }),
        ..Seen::default()
    };
    // The clock's latest is the stamped second's end: 9 s of room left.
    assert_eq!(seen.executors(), vec![2, 3]);
    tokio::time::advance(std::time::Duration::from_secs(8)).await;
    assert_eq!(seen.executors(), vec![2, 3]);
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    assert_eq!(
        seen.executors(),
        vec![2],
        "the holding stops as the reads run on"
    );
    let unclocked = Seen {
        holding: Some(Holding { stops, clock: None }),
        ..seen.clone()
    };
    assert_eq!(unclocked.executors(), vec![2]);
    let unheld = Seen {
        holding: None,
        ..seen
    };
    assert_eq!(unheld.executors(), vec![2]);
}
