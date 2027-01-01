use super::*;

fn pod(name: &str, service: &str, level: Option<&str>) -> PairPod {
    PairPod {
        name: name.to_owned(),
        service: Some(service.to_owned()),
        level: level.map(str::to_owned),
        finished: false,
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
