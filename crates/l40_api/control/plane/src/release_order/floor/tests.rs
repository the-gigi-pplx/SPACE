use std::collections::BTreeMap;

use kube::api::ObjectMeta;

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
