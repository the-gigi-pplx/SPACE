use super::*;

fn at(level: u32) -> Recorded {
    Recorded {
        level,
        version: "7".to_owned(),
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
            version: "9".to_owned()
        })
    );
    assert_eq!(
        recorded(map(Some("two"))),
        Err(FloorError::Unreadable(Some("two".to_owned())))
    );
    assert_eq!(recorded(map(None)), Err(FloorError::Unreadable(None)));
}

/// A raise counts as enforced only once admission refuses a probe one level
/// below the floor, and only the policy's refusal counts: an RBAC `403`
/// says nothing about the floor.
#[test]
fn only_the_policy_refusing_a_below_floor_probe_proves_the_floor_enforced() {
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
    assert!(refused_by_policy(
        403,
        "configmaps \"space-release-floor-probe\" is forbidden: ValidatingAdmissionPolicy \
         'space-space-release-floor' with binding 'space-space-release-floor' denied request"
    ));
    assert!(!refused_by_policy(
        403,
        "configmaps is forbidden: User \"system:serviceaccount:space:api\" cannot create resource"
    ));
    assert!(!refused_by_policy(409, "ValidatingAdmissionPolicy"));
}
