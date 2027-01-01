use super::*;

fn pod(name: &str, service: &str, level: Option<&str>) -> PairPod {
    PairPod {
        name: name.to_owned(),
        service: Some(service.to_owned()),
        level: level.map(str::to_owned),
        finished: false,
        ready: false,
        // The chart runs every controller's dispatcher.
        dispatches: true,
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
        // Read as a session's stamp is (`parse_level`): digits only.
        (
            Role::Api,
            vec![pod("me", "space-api", Some("3"))],
            vec![pod("odd", "space-cluster-controller", Some("+3"))],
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

/// A Ready controller whose dispatcher is off runs no operation, so it is
/// no evidence that its release's executor runs; it still counts as a
/// running release.
#[test]
fn a_controller_that_does_not_dispatch_is_no_executor() {
    let api = [pod("api", "space-api", Some("3"))];
    let mut on = pod("controller-on", "space-cluster-controller", Some("2"));
    on.ready = true;
    let mut off = pod("controller-off", "space-cluster-controller", Some("3"));
    off.ready = true;
    off.dispatches = false;
    let seen = pair_seen(Role::Api, "api", 3, &api, &[on.clone(), off.clone()]).expect("seen");
    // Either may hold the `Lease`, so neither is evidence.
    assert_eq!(seen.ready_controllers, Vec::<u32>::new());
    assert!(seen.running.contains(&at("space-cluster-controller", 3)));
    // A standby that dispatches beside a leader that doesn't is no executor
    // either, nor is one whose switch is off before it is Ready.
    let mut standby = pod("controller-standby", "space-cluster-controller", Some("3"));
    standby.ready = true;
    let mut starting = off.clone();
    starting.ready = false;
    for controllers in [
        vec![off.clone(), standby.clone()],
        vec![standby.clone(), starting],
    ] {
        let seen = pair_seen(Role::Api, "api", 3, &api, &controllers).expect("seen");
        assert_eq!(seen.ready_controllers, Vec::<u32>::new());
    }
    // A finished pod's switch doesn't count.
    let mut gone = off;
    gone.finished = true;
    let seen = pair_seen(Role::Api, "api", 3, &api, &[on, standby, gone]).expect("seen");
    assert_eq!(seen.ready_controllers, vec![2, 3]);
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
