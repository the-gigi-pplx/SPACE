use crate::spec::{DURABLE_SUSPEND_SUPERSEDE, SPEC};
use crate::{Blocker, Drain, Rules, merge_blockers, rollback_drain, rules_for, unmet_requirements};

/// The gate rules each release hard-codes follow from the rows.
#[test]
fn the_gate_rules_follow_from_the_rows() {
    assert_eq!(
        rules_for(&SPEC, 3),
        Rules {
            oldest_peer: 2,
            api_needs_controller_at: Some(3),
            controller_rollback_drains: false,
        }
    );
    assert_eq!(
        rules_for(&SPEC, 2),
        Rules {
            oldest_peer: 1,
            api_needs_controller_at: None,
            controller_rollback_drains: true,
        }
    );
}

/// A rollback from N+1 to N drains every `ecw` operation and every wake
/// and resume, native ones too.
#[test]
fn a_rollback_to_n_drains_ecw_work_and_every_activation() {
    assert_eq!(
        rollback_drain(&SPEC, 3, 2),
        vec![
            Drain {
                kinds: &[],
                products: &["ecw"],
            },
            Drain {
                kinds: &["wake_sandbox", "resume_sandbox"],
                products: &[],
            },
        ]
    );
    assert!(rollback_drain(&SPEC, 2, 1).is_empty());
}

/// N+1 can't merge while N is only merged, nor while it retires the
/// supersede switch (off by default under N) without approval.
#[test]
fn n_plus_1_is_blocked_until_n_is_deployed_and_the_retirement_approved() {
    assert_eq!(
        merge_blockers(&SPEC, 3),
        vec![
            Blocker::PrerequisiteNotDeployed {
                level: 2,
                name: "release N (readers)",
            },
            Blocker::SwitchRetiredWithoutApproval {
                env: DURABLE_SUSPEND_SUPERSEDE,
            },
        ]
    );
}

/// The inline claim's keyed-claim requirement holds at N+1 and is assumed,
/// not proven, for N: the assumption is reported.
#[test]
fn the_inline_claim_requirement_is_assumed_for_n() {
    let (unmet, assumed) = unmet_requirements(&SPEC, 3);
    assert!(unmet.is_empty(), "{unmet:?}");
    assert_eq!(assumed.len(), 1);
    assert_eq!(assumed[0].levels, &[2]);
}

/// The same rows with N+1 still reading the keyed-claim switch (as before
/// it was retired) leave the inline claim's requirement unmet at N+1.
#[test]
fn an_n_plus_1_that_can_turn_the_keyed_claim_off_fails_its_inline_claim() {
    let switches: Vec<crate::Switch> = SPEC
        .switches
        .iter()
        .map(|s| {
            let mut s = *s;
            if s.env == crate::spec::KEYED_CLAIM {
                s.read_at = &[1, 2, 3];
            }
            s
        })
        .collect();
    let spec = crate::Spec {
        switches: Box::leak(switches.into_boxed_slice()),
        ..SPEC
    };
    let (unmet, _) = unmet_requirements(&spec, 3);
    assert_eq!(unmet.len(), 1, "{unmet:?}");
    assert_eq!(unmet[0].controller_level, 3);
}
