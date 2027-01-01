use super::*;

fn at(level: u32) -> Recorded {
    Recorded {
        level,
        version: "7".to_owned(),
        enforced_since: None,
    }
}

#[test]
fn only_a_replica_below_the_floor_is_below_it() {
    assert_eq!(below(None, 1), None);
    assert_eq!(below(Some(&at(2)), 1), Some(2));
    assert_eq!(below(Some(&at(2)), 2), None);
    assert_eq!(below(Some(&at(2)), 3), None);
    assert_eq!(below(Some(&at(3)), 2), Some(3));
}

#[test]
fn a_raise_never_lowers_the_floor() {
    assert_eq!(raised(None, 2), 2);
    assert_eq!(raised(Some(&at(1)), 2), 2);
    assert_eq!(raised(Some(&at(3)), 2), 3);
}

/// The floor comes down only at or below the clearing replica's level,
/// with nothing newer running, no newer work and no row the base misreads left.
#[test]
fn the_floor_comes_down_only_once_nothing_needs_it() {
    assert!(clears(Some(&at(2)), 2, [1, 2, 2], Left::default()));
    assert!(clears(Some(&at(1)), 2, [2], Left::default()));
    assert!(
        !clears(None, 2, [2], Left::default()),
        "nothing to take down"
    );
    assert!(
        !clears(Some(&at(2)), 2, [2, 3], Left::default()),
        "a newer pod runs"
    );
    assert!(
        !clears(
            Some(&at(2)),
            2,
            [2],
            Left {
                newer_work: true,
                ..Left::default()
            }
        ),
        "newer work remains"
    );
    assert!(
        !clears(
            Some(&at(2)),
            2,
            [2],
            Left {
                unreadable_rows: true,
                ..Left::default()
            }
        ),
        "a row the base misreads remains"
    );
    assert!(
        !clears(Some(&at(3)), 2, [2], Left::default()),
        "a newer release's floor"
    );
}

#[test]
fn a_floor_that_is_not_a_level_reads_as_unreadable() {
    let map = |level: Option<&str>| ConfigMap {
        metadata: ObjectMeta {
            resource_version: Some("9".to_owned()),
            ..ObjectMeta::default()
        },
        data: level.map(|level| BTreeMap::from([(LEVEL_KEY.to_owned(), level.to_owned())])),
        ..ConfigMap::default()
    };
    assert_eq!(
        recorded(map(Some("2"))),
        Ok(Recorded {
            level: 2,
            version: "9".to_owned(),
            enforced_since: None,
        })
    );
    assert_eq!(
        recorded(map(Some("two"))),
        Err(FloorError::Unreadable(Some("two".to_owned())))
    );
    assert_eq!(recorded(map(None)), Err(FloorError::Unreadable(None)));
}

/// A raise counts as enforced only once every apiserver refuses a probe one
/// level below the floor, and only the floor policy's own denial at that
/// floor counts: an RBAC `403`, another admission policy's, or the floor
/// policy's at a lower floor says nothing about this floor.
#[test]
fn only_the_floor_policys_denial_at_the_floor_proves_it_enforced() {
    let probe = probe(2);
    assert_eq!(probe.metadata.name.as_deref(), Some(PROBE));
    assert_eq!(
        probe
            .data
            .as_ref()
            .and_then(|data| data.get(LEVEL_KEY))
            .map(String::as_str),
        Some("1")
    );
    assert_eq!(
        super::probe(0)
            .data
            .and_then(|data| data.get(LEVEL_KEY).cloned()),
        Some("0".to_owned())
    );
    let vap = |policy: &str, message: &str| {
        format!(
            "configmaps \"space-release-floor-probe\" is forbidden: ValidatingAdmissionPolicy \
             '{policy}' with binding '{policy}' denied request: {message}"
        )
    };
    let floor = |at: &str| {
        vap(
            "space-space-release-floor",
            &format!(
                "{}, a release that misreads what a newer one wrote. Roll back to a release at \
                 or above the floor",
                denial(at, "ConfigMap", 1)
            ),
        )
    };
    assert!(refused_by_floor(403, &floor("2"), 2));
    assert!(refused_by_floor(403, &floor("3"), 2), "a higher floor");
    assert!(!refused_by_floor(403, &floor("1"), 2), "a lower floor");
    assert!(!refused_by_floor(403, &floor("2x"), 2), "not a level");
    assert!(!refused_by_floor(409, &floor("2"), 2));
    assert!(
        !refused_by_floor(
            403,
            &vap("require-team-label", "every ConfigMap needs a team label"),
            2
        ),
        "another admission policy"
    );
    assert!(
        !refused_by_floor(
            403,
            "configmaps is forbidden: User \"system:serviceaccount:space:api\" cannot create \
             resource",
            2
        ),
        "RBAC"
    );
    assert!(
        !refused_by_floor(403, &denial("2", "Pod", 1), 2),
        "a pod's denial, not the probe's"
    );
}

/// Only the membership policy's own refusal of its probe proves it in
/// force: an RBAC `403`, the floor policy's, another policy's, or a refusal
/// that isn't a `403` says nothing about membership.
#[test]
fn refused_by_membership() {
    let probe = membership_probe();
    assert_eq!(probe.metadata.name.as_deref(), Some(MEMBERSHIP_PROBE));
    assert_eq!(probe.data, None);
    let vap = |policy: &str, message: &str| {
        format!(
            "configmaps \"{MEMBERSHIP_PROBE}\" is forbidden: ValidatingAdmissionPolicy \
             '{policy}' with binding '{policy}' denied request: {message}"
        )
    };
    let ours = vap("space-space-release-membership", MEMBERSHIP_DENIAL);
    assert!(super::refused_by_membership(403, &ours));
    assert!(!super::refused_by_membership(409, &ours), "not a refusal");
    assert!(
        !super::refused_by_membership(
            403,
            &vap("space-space-release-floor", &denial("2", "ConfigMap", 1))
        ),
        "the floor policy's"
    );
    assert!(
        !super::refused_by_membership(
            403,
            &vap("require-team-label", "every ConfigMap needs a team label")
        ),
        "another admission policy"
    );
    assert!(
        !super::refused_by_membership(
            403,
            "configmaps is forbidden: User \"system:serviceaccount:space:api\" cannot create \
             resource"
        ),
        "RBAC"
    );
    assert_eq!(answered(None), "admitted");
    assert_eq!(answered(Some((403, "no".to_owned()))), "403: no");
}

/// The probe asks every apiserver in the slice at its own address, IPv6
/// included, whatever its conditions; a slice that names no apiserver or no
/// port answers nothing.
#[test]
fn every_apiserver_in_the_slice_is_asked() {
    use k8s_openapi::api::discovery::v1::{Endpoint, EndpointConditions, EndpointPort};
    let endpoint = |address: &str, ready: bool| Endpoint {
        addresses: vec![address.to_owned()],
        conditions: Some(EndpointConditions {
            ready: Some(ready),
            ..EndpointConditions::default()
        }),
        ..Endpoint::default()
    };
    let slice = |ports: Vec<EndpointPort>, endpoints: Vec<Endpoint>| EndpointSlice {
        address_type: "IPv4".to_owned(),
        endpoints,
        ports: Some(ports),
        ..EndpointSlice::default()
    };
    let https = EndpointPort {
        name: Some("https".to_owned()),
        port: Some(6443),
        ..EndpointPort::default()
    };
    assert_eq!(
        apiservers(&slice(
            vec![https.clone()],
            vec![
                endpoint("10.0.0.1", true),
                endpoint("10.0.0.2", false),
                endpoint("fd00::3", true)
            ]
        )),
        Ok(vec![
            "https://10.0.0.1:6443".to_owned(),
            "https://10.0.0.2:6443".to_owned(),
            "https://[fd00::3]:6443".to_owned(),
        ])
    );
    let unnamed = EndpointPort {
        name: None,
        ..https.clone()
    };
    assert_eq!(
        apiservers(&slice(
            vec![unnamed.clone()],
            vec![endpoint("10.0.0.1", true)]
        )),
        Ok(vec!["https://10.0.0.1:6443".to_owned()])
    );
    assert_eq!(
        apiservers(&slice(
            vec![unnamed.clone(), unnamed],
            vec![endpoint("10.0.0.1", true)]
        ))
        .map_err(|error| error.contains("no https port")),
        Err(true)
    );
    assert_eq!(
        apiservers(&slice(vec![https], vec![])).map_err(|error| error.contains("no apiserver")),
        Err(true)
    );
}

/// The fence runs from the moment every apiserver first enforced the
/// floor's level, on the apiserver's clock: all of it when that moment
/// isn't known, what is left of it after, nothing once it passed.
#[test]
fn a_replica_waits_only_what_is_left_of_the_fence() {
    let fence = Duration::from_secs(75);
    let since: jiff::Timestamp = "2027-01-01T10:00:00Z".parse().expect("a timestamp");
    let later = |secs| {
        since
            .checked_add(jiff::SignedDuration::from_secs(secs))
            .expect("in range")
    };
    assert_eq!(fence_left(None, Some(later(500)), fence), fence);
    assert_eq!(fence_left(Some(since), None, fence), fence);
    assert_eq!(fence_left(Some(since), Some(since), fence), fence);
    assert_eq!(
        fence_left(Some(since), Some(later(30)), fence),
        Duration::from_secs(45)
    );
    assert_eq!(
        fence_left(Some(since), Some(later(75)), fence),
        Duration::ZERO
    );
    assert_eq!(
        fence_left(Some(since), Some(later(900)), fence),
        Duration::ZERO
    );
    // A clock behind the record waits all of it.
    assert_eq!(fence_left(Some(later(10)), Some(since), fence), fence);
}

/// The record of when the floor was enforced is read back, and the second
/// the apiserver wrote it in is its latest managed-field time.
#[test]
fn the_enforcement_record_and_the_write_clock_read_back() {
    use k8s_openapi::apimachinery::pkg::apis::meta::v1::{ManagedFieldsEntry, Time};
    let at = |text: &str| -> jiff::Timestamp { text.parse().expect("a timestamp") };
    let map = ConfigMap {
        metadata: ObjectMeta {
            resource_version: Some("9".to_owned()),
            annotations: Some(BTreeMap::from([(
                ENFORCED_SINCE.to_owned(),
                "2027-01-01T10:00:00Z".to_owned(),
            )])),
            managed_fields: Some(vec![
                ManagedFieldsEntry {
                    time: Some(Time(at("2027-01-01T10:00:05Z"))),
                    ..ManagedFieldsEntry::default()
                },
                ManagedFieldsEntry {
                    time: Some(Time(at("2027-01-01T09:00:00Z"))),
                    ..ManagedFieldsEntry::default()
                },
            ]),
            ..ObjectMeta::default()
        },
        data: Some(BTreeMap::from([(LEVEL_KEY.to_owned(), "2".to_owned())])),
        ..ConfigMap::default()
    };
    assert_eq!(written_at(&map), Some(at("2027-01-01T10:00:05Z")));
    assert_eq!(
        recorded(map).map(|recorded| recorded.enforced_since),
        Ok(Some(at("2027-01-01T10:00:00Z")))
    );
}

/// A clock read from a call bounds the apiserver's clock however long the
/// call and its answer were in flight: the latest counts from before the
/// call went out, to the end of the stamped second, the earliest from the
/// answer's arrival, at the stamped second.
#[tokio::test(start_paused = true)]
async fn the_server_clock_bounds_the_apiserver_clock_however_slow_the_call() {
    let at = |text: &str| -> jiff::Timestamp { text.parse().expect("a timestamp") };
    let (answer, clock) = stamped(
        async {
            // The call in flight, stamped, then its answer in flight.
            tokio::time::sleep(Duration::from_secs(7)).await;
            let answer = at("2027-01-01T10:00:05Z");
            tokio::time::sleep(Duration::from_secs(4)).await;
            Ok::<_, String>(answer)
        },
        |answer| Some(*answer),
    )
    .await
    .expect("answered");
    assert_eq!(answer, at("2027-01-01T10:00:05Z"));
    let clock = clock.expect("stamped");
    assert_eq!(clock.earliest(), Some(at("2027-01-01T10:00:05Z")));
    assert_eq!(clock.latest(), Some(at("2027-01-01T10:00:17Z")));
    tokio::time::advance(Duration::from_secs(3)).await;
    assert_eq!(clock.earliest(), Some(at("2027-01-01T10:00:08Z")));
    assert_eq!(clock.latest(), Some(at("2027-01-01T10:00:20Z")));
    // An answer with no stamp reads no clock, and a failed call none.
    let (_, none) = stamped(async { Ok::<_, String>(()) }, |()| None)
        .await
        .expect("answered");
    assert_eq!(none, None);
    let refused = stamped(async { Err::<(), _>("refused".to_owned()) }, |()| None).await;
    assert_eq!(refused, Err("refused".to_owned()));
}

#[test]
fn a_level_reads_only_as_the_admission_policy_admits_it() {
    // The policy admits a recorded level only if it matches `^[0-9]+$`;
    // the reader accepts exactly those, within `u32`.
    use crate::release_order::parse_level;
    assert_eq!(parse_level("2"), Some(2));
    assert_eq!(parse_level("02"), Some(2));
    assert_eq!(parse_level("4294967295"), Some(u32::MAX));
    for refused in [
        "",
        " 2",
        "2 ",
        "+2",
        "-2",
        "2\n",
        "two",
        "4294967296",
        "\u{0662}",
    ] {
        assert_eq!(parse_level(refused), None, "{refused:?}");
    }
}
