use std::time::Duration;

use pplx_space_sandbox_model::SandboxLifecycle;
use time::OffsetDateTime;

use crate::classify::{
    Agreement, Bounds, Cell, Converging, Facts, ObservedFact, ProblemKind, Repair, StoredFact,
    classify, decide_expired, decide_expired_retaining_claims, node_agrees,
};
use crate::graph::{
    Dependency, FailurePolicy, GoldenState, GraphError, Machine, OperationKind, OperationSpec,
    SUSPEND_CAPTURED, Step,
};
use crate::lease::{Epoch, LeaseModel, LeaseRefusal, LeaseView, OpenOperation, Outcome};

fn t0() -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(1_800_000_000).expect("valid timestamp")
}

fn secs(n: i64) -> time::Duration {
    time::Duration::seconds(n)
}

// --- graphs ---

#[test]
fn every_operation_graph_keeps_the_structural_rules() {
    for kind in OperationKind::ALL {
        let spec = kind.spec();
        assert_eq!(spec.kind, *kind);
        assert_eq!(spec.validate(), Ok(()), "{kind}");
        assert!(spec.rolls_back(), "{kind}: opening step compensates");
    }
}

#[test]
fn operation_kinds_round_trip_through_their_names() {
    for kind in OperationKind::ALL {
        assert_eq!(kind.as_str().parse::<OperationKind>(), Ok(*kind));
    }
    "wake"
        .parse::<OperationKind>()
        .expect_err("wake is not an operation of its own");
    for outcome in Outcome::ALL {
        assert_eq!(outcome.as_str().parse::<Outcome>(), Ok(*outcome));
    }
}

#[test]
fn golden_states_round_trip_through_lifecycles() {
    for state in GoldenState::ALL {
        match state.lifecycle() {
            Some(lifecycle) => assert_eq!(GoldenState::from_lifecycle(lifecycle), Some(*state)),
            None => assert!(
                matches!(state, GoldenState::Absent | GoldenState::Warm),
                "{state:?}"
            ),
        }
    }
    // `created` names no golden state: no operation ends there.
    assert_eq!(GoldenState::from_lifecycle(SandboxLifecycle::Created), None);
    for kind in OperationKind::ALL {
        assert!(
            !kind.spec().opens_from(SandboxLifecycle::Created),
            "{kind} opens from created"
        );
    }
    assert_eq!(OperationKind::for_wake(SandboxLifecycle::Created), None);
    for lifecycle in SandboxLifecycle::all() {
        if let Some(state) = GoldenState::from_lifecycle(*lifecycle) {
            assert!(
                !lifecycle.is_transient(),
                "{lifecycle} is golden, not transient"
            );
            assert_eq!(state.lifecycle(), Some(*lifecycle));
        }
    }
}

#[test]
fn suspend_is_suspended_only_once_durable_and_registered() {
    let spec = OperationKind::Suspend.spec();
    for id in ["upload", "register"] {
        let step = spec
            .steps
            .iter()
            .find(|s| s.id == id)
            .expect("upload and register steps");
        assert_eq!(step.dependency, Dependency::Hard, "{id}");
        assert_eq!(step.on_failure, FailurePolicy::Retry, "{id}");
    }
    assert!(
        spec.steps
            .iter()
            .all(|s| s.on_failure != FailurePolicy::Degrade),
        "a suspend has no local-only variant"
    );
    // Only facet delivery trails the user-visible state.
    assert!(spec.has_async_tail());
    assert!(
        spec.steps
            .iter()
            .filter(|s| s.dependency == Dependency::AsyncWithDeadline)
            .all(|s| s.machine == Machine::Facets)
    );
    // Every machine the C1 sketch names for suspend is in the graph.
    for machine in [
        Machine::Sandbox,
        Machine::Execution,
        Machine::Artifact,
        Machine::NetworkSlot,
        Machine::PortExposure,
        Machine::Facets,
    ] {
        assert!(
            spec.steps.iter().any(|s| s.machine == machine),
            "{machine:?}"
        );
    }
}

#[test]
fn wake_resolves_to_exactly_one_operation_that_opens_from_the_lifecycle() {
    for lifecycle in SandboxLifecycle::all() {
        if let Some(kind) = OperationKind::for_wake(*lifecycle) {
            assert!(kind.spec().opens_from(*lifecycle), "{lifecycle} -> {kind}");
            assert_eq!(kind.spec().target, GoldenState::Started);
        }
    }
    assert_eq!(OperationKind::for_wake(SandboxLifecycle::Started), None);
}

/// The step the lease records as the suspend's capture is the suspend's
/// own hard local-artifact step.
#[test]
fn the_recorded_capture_is_the_suspends_local_artifact_step() {
    let captured = OperationKind::Suspend
        .spec()
        .steps
        .iter()
        .find(|s| s.id == SUSPEND_CAPTURED)
        .expect("the captured step is in the suspend graph");
    assert_eq!(captured.machine, Machine::Artifact);
    assert_eq!(captured.target, "local");
    assert_eq!(captured.dependency, Dependency::Hard);
}

const fn s(
    id: &'static str,
    after: &'static [&'static str],
    dependency: Dependency,
    on_failure: FailurePolicy,
) -> Step {
    Step {
        id,
        machine: Machine::Execution,
        target: "x",
        after,
        dependency,
        on_failure,
    }
}

const OPEN: Step = Step {
    id: "open",
    machine: Machine::Sandbox,
    target: "x",
    after: &[],
    dependency: Dependency::Hard,
    on_failure: FailurePolicy::Compensate,
};

fn broken<const N: usize>(steps: [Step; N]) -> OperationSpec {
    OperationSpec {
        steps: Box::leak(Box::new(steps)),
        ..*OperationKind::Stop.spec()
    }
}

#[test]
fn validate_rejects_each_broken_rule() {
    use Dependency::{AsyncWithDeadline as A, Hard as H};
    use FailurePolicy::Retry as R;
    let stop = OperationKind::Stop;
    assert_eq!(broken([]).validate(), Err(GraphError::Empty(stop)));
    assert_eq!(
        broken([s("open", &[], H, R)]).validate(),
        Err(GraphError::FirstStepNotOpen(stop))
    );
    assert_eq!(
        broken([OPEN, s("a", &["open"], H, R), s("a", &["open"], H, R)]).validate(),
        Err(GraphError::DuplicateStep(stop, "a"))
    );
    // A forward reference is how a cycle would have to be written.
    assert_eq!(
        broken([OPEN, s("a", &["b"], H, R), s("b", &["a"], H, R)]).validate(),
        Err(GraphError::UnknownOrLaterDependency(stop, "a", "b"))
    );
    assert_eq!(
        broken([OPEN, s("a", &[], H, R)]).validate(),
        Err(GraphError::ExtraRoot(stop, "a"))
    );
    assert_eq!(
        broken([OPEN, s("a", &["open"], A, R), s("b", &["a"], H, R)]).validate(),
        Err(GraphError::UserVisibleWaitsOnAsync(stop, "b", "a"))
    );
    let not_transient = OperationSpec {
        transitional: SandboxLifecycle::Stopped,
        ..*OperationKind::Stop.spec()
    };
    assert_eq!(
        not_transient.validate(),
        Err(GraphError::TransitionalNotTransient(
            stop,
            SandboxLifecycle::Stopped
        ))
    );
    let target_is_origin = OperationSpec {
        target: GoldenState::Started,
        ..*OperationKind::Stop.spec()
    };
    assert_eq!(
        target_is_origin.validate(),
        Err(GraphError::BadOriginTarget(stop, GoldenState::Started))
    );
}

// --- classifier: the exhaustive cell sweep ---

fn stored_facts() -> Vec<StoredFact> {
    let mut all: Vec<_> = SandboxLifecycle::all()
        .iter()
        .copied()
        .map(StoredFact::Live)
        .collect();
    all.push(StoredFact::Tombstone);
    all.push(StoredFact::Unknown("cleanup_required".into()));
    all
}

fn observed_facts() -> Vec<ObservedFact> {
    let mut all = vec![
        ObservedFact::Absent,
        ObservedFact::Unknown("mystery".into()),
        ObservedFact::Stale,
    ];
    all.extend(
        SandboxLifecycle::all()
            .iter()
            .copied()
            .map(ObservedFact::Reported),
    );
    all
}

/// Every lease shape: none, idle, held, and an operation of every kind from
/// every origin, at epoch 7, with its deadline at `t0 + 30s`.
fn leases() -> Vec<Option<LeaseView>> {
    let epoch = Epoch::new(7);
    let mut all = vec![
        None,
        Some(LeaseView {
            epoch,
            open: None,
            hold: None,
        }),
        Some(LeaseView {
            epoch,
            open: None,
            hold: Some("quarantined by reconciler".into()),
        }),
    ];
    for kind in OperationKind::ALL {
        for origin in SandboxLifecycle::all() {
            all.push(Some(LeaseView {
                epoch,
                open: Some(OpenOperation {
                    kind: *kind,
                    epoch,
                    owner: "api".into(),
                    origin: *origin,
                    opened_at: t0(),
                    deadline: t0() + secs(30),
                    captured: false,
                }),
                hold: None,
            }));
        }
    }
    all
}

/// Within every bound, past the operation deadline but within lag, and past
/// every bound.
fn instants() -> [OffsetDateTime; 3] {
    [t0() + secs(10), t0() + secs(45), t0() + secs(3_600)]
}

fn sweep(mut check: impl FnMut(&Facts, OffsetDateTime, &Cell)) -> usize {
    let bounds = Bounds::default();
    let mut cells = 0;
    for stored in stored_facts() {
        for observed in observed_facts() {
            for lease in leases() {
                for now in instants() {
                    let facts = Facts {
                        stored: stored.clone(),
                        lifecycle_changed_at: t0(),
                        observed: observed.clone(),
                        lease: lease.clone(),
                    };
                    let cell = classify(&facts, now, bounds);
                    check(&facts, now, &cell);
                    cells += 1;
                }
            }
        }
    }
    cells
}

fn open_of(facts: &Facts) -> Option<&OpenOperation> {
    facts.lease.as_ref().and_then(|lease| lease.open.as_ref())
}

#[test]
fn the_sweep_covers_every_combination() {
    let expected = stored_facts().len() * observed_facts().len() * leases().len() * 3;
    assert_eq!(sweep(|_, _, _| {}), expected);
    // 18 stored x 19 observed x 115 lease shapes x 3 instants.
    assert!(expected > 100_000, "{expected}");
}

#[test]
fn golden_cells_have_no_open_operation_no_hold_and_an_agreeing_node() {
    sweep(|facts, _, cell| {
        if let Cell::Golden(state) = cell {
            if let Some(lease) = &facts.lease {
                assert!(lease.open.is_none() && lease.hold.is_none(), "{facts:?}");
            }
            if *state != GoldenState::Absent {
                assert_eq!(
                    facts.stored,
                    StoredFact::Live(state.lifecycle().expect("row"))
                );
                assert_eq!(node_agrees(*state, &facts.observed), Agreement::Agrees);
            } else {
                assert_eq!(facts.stored, StoredFact::Tombstone);
            }
        }
    });
}

#[test]
fn an_open_operation_converges_until_its_deadline_and_is_a_problem_after() {
    sweep(|facts, now, cell| {
        let Some(open) = open_of(facts) else { return };
        if facts.lease.as_ref().is_some_and(|l| l.hold.is_some()) {
            return;
        }
        if now <= open.deadline {
            assert!(
                matches!(cell, Cell::Converging(Converging::Operation { epoch, .. }) if *epoch == open.epoch),
                "{facts:?} {cell:?}"
            );
        } else if facts.observed == ObservedFact::Stale
            && now <= open.deadline + time::Duration::try_from(Bounds::default().lag).expect("lag")
        {
            assert!(
                matches!(cell, Cell::Converging(Converging::AwaitingReport { epoch, .. }) if *epoch == open.epoch),
                "a stale report waits for the current placement: {facts:?} {cell:?}"
            );
        } else {
            let Cell::Problem(problem) = cell else {
                panic!("expired operation must be a problem: {facts:?} {cell:?}");
            };
            assert!(matches!(problem.kind, ProblemKind::OperationExpired { .. }));
            assert_eq!(problem.repair, decide_expired(open, facts));
        }
    });
}

#[test]
fn every_expired_operation_has_exactly_one_epoch_carrying_repair() {
    sweep(|facts, _, cell| {
        let Cell::Problem(problem) = cell else { return };
        let ProblemKind::OperationExpired { kind, epoch, .. } = problem.kind else {
            return;
        };
        let open = open_of(facts).expect("expired operation has an open record");
        let spec = kind.spec();
        if let Repair::Converge { to, .. } | Repair::RollBack { to, .. } = problem.repair {
            assert_eq!(
                Some(&facts.stored),
                to.lifecycle().map(StoredFact::Live).as_ref(),
                "a repair only finalizes a row already at rest: {facts:?}"
            );
        }
        match problem.repair {
            Repair::Converge { epoch: e, to } => {
                assert_eq!((e, to), (epoch, spec.target));
                assert_ne!(kind, OperationKind::Delete, "a delete never converges here");
            }
            Repair::RollBack { epoch: e, to } => {
                assert_eq!(e, epoch);
                assert_ne!(
                    kind,
                    OperationKind::Create,
                    "a create never rolls back to a row"
                );
                assert_eq!(Some(to), GoldenState::from_lifecycle(open.origin));
            }
            Repair::DiscardCreate { epoch: e } => {
                assert_eq!(e, epoch);
                assert_eq!(kind, OperationKind::Create, "only a create discards");
                let born = [SandboxLifecycle::Paused, SandboxLifecycle::Created];
                assert!(
                    facts.stored == StoredFact::Live(SandboxLifecycle::Creating)
                        || (born.contains(&open.origin)
                            && facts.stored == StoredFact::Live(open.origin)),
                    "only a row still holding what its create wrote discards: {facts:?}"
                );
            }
            Repair::RetryDelete { epoch: e } => {
                assert_eq!(e, epoch);
                assert_eq!(kind, OperationKind::Delete, "only a delete retries");
                assert_eq!(
                    facts.stored,
                    StoredFact::Live(SandboxLifecycle::Deleting),
                    "only a marked delete retries: {facts:?}"
                );
            }
            Repair::ReleaseLegacyCreated { epoch: e } => {
                assert_eq!(e, epoch);
                assert_ne!(kind, OperationKind::Create, "an adopted create discards");
                assert_eq!(open.origin, SandboxLifecycle::Created);
                assert_eq!(
                    facts.stored,
                    StoredFact::Live(SandboxLifecycle::Created),
                    "only a row still resting at created is released there: {facts:?}"
                );
            }
            Repair::Quarantine { epoch: e } => assert_eq!(e, epoch),
            Repair::OperatorHold | Repair::DiscardLegacyCreated => {
                panic!("expired operations are owned by their repair: {facts:?}")
            }
        }
    });
}

#[test]
fn target_and_origin_evidence_never_both_hold() {
    // If both did, the repair would depend on check order. Checked for every
    // kind, every origin it opens from, and every fact combination.
    for kind in OperationKind::ALL {
        let spec = kind.spec();
        for origin in spec.origins {
            // Absent and Warm, create's origins, have no row.
            let rows = [
                Some(spec.transitional),
                origin.lifecycle(),
                spec.target.lifecycle(),
            ]
            .into_iter()
            .flatten();
            for stored in rows {
                for observed in observed_facts() {
                    let target_ok = spec.target != GoldenState::Absent
                        && node_agrees(spec.target, &observed) == Agreement::Agrees;
                    let origin_ok = node_agrees(*origin, &observed) == Agreement::Agrees;
                    let target_row = spec.target.lifecycle() == Some(stored);
                    let origin_row = origin.lifecycle() == Some(stored);
                    assert!(
                        !(target_ok && target_row && origin_ok && origin_row),
                        "{kind} from {origin}: {stored} / {observed:?}"
                    );
                }
            }
        }
    }
}

#[test]
fn unknown_facts_never_produce_a_convergent_action() {
    sweep(|facts, _, cell| {
        let unknown = matches!(facts.stored, StoredFact::Unknown(_))
            || matches!(facts.observed, ObservedFact::Unknown(_));
        if !unknown {
            return;
        }
        if let Cell::Problem(problem) = cell {
            // A marked delete's retry, and a create's discard (a legacy
            // `created` row's too), read only the row, which is known.
            let retried_delete = (matches!(problem.repair, Repair::RetryDelete { .. })
                && facts.stored == StoredFact::Live(SandboxLifecycle::Deleting))
                || discards_an_unfinished_create(problem.repair, facts);
            assert!(
                retried_delete
                    || matches!(
                        problem.repair,
                        Repair::Quarantine { .. } | Repair::OperatorHold
                    ),
                "{facts:?} {cell:?}"
            );
        }
        assert!(!matches!(cell, Cell::Golden(_)), "{facts:?}");
    });
}

/// A report from a node the sandbox no longer runs on never converges or rolls
/// an expired operation back: it waits up to the lag bound for the current
/// placement, then quarantines.
#[test]
fn a_stale_report_never_repairs_an_expired_operation() {
    sweep(|facts, _, cell| {
        if facts.observed != ObservedFact::Stale {
            return;
        }
        if let Cell::Problem(problem) = cell {
            // A marked delete's retry, and a create's discard (a legacy
            // `created` row's too), read no report: they tear down whatever runs and delete the row.
            let retried_delete = (matches!(problem.repair, Repair::RetryDelete { .. })
                && facts.stored == StoredFact::Live(SandboxLifecycle::Deleting))
                || discards_an_unfinished_create(problem.repair, facts);
            assert!(
                retried_delete
                    || matches!(
                        problem.repair,
                        Repair::Quarantine { .. } | Repair::OperatorHold
                    ),
                "{facts:?} {cell:?}"
            );
        }
        assert!(!matches!(cell, Cell::Golden(_)), "{facts:?}");
    });
}

/// A create's discard, on a row that still holds what the create wrote: its
/// cold `creating`, or a claim's `paused` while the claim's own create is
/// open. It reads only the row.
fn discards_an_unfinished_create(repair: Repair, facts: &Facts) -> bool {
    // A warm claim's row is born `paused`; an adopted legacy row keeps
    // `created`.
    let born = [SandboxLifecycle::Paused, SandboxLifecycle::Created];
    let legacy = repair == Repair::DiscardLegacyCreated
        && facts.stored == StoredFact::Live(SandboxLifecycle::Created);
    legacy
        || matches!(repair, Repair::DiscardCreate { .. })
            && (facts.stored == StoredFact::Live(SandboxLifecycle::Creating)
                || open_of(facts).is_some_and(|open| {
                    born.contains(&open.origin) && facts.stored == StoredFact::Live(open.origin)
                }))
}

#[test]
fn problems_without_an_open_operation_are_operator_holds_or_a_legacy_discard() {
    sweep(|facts, _, cell| {
        if open_of(facts).is_some() {
            return;
        }
        if let Cell::Problem(problem) = cell {
            if facts.stored == StoredFact::Live(SandboxLifecycle::Created)
                && facts
                    .lease
                    .as_ref()
                    .is_none_or(|lease| lease.hold.is_none())
            {
                assert_eq!(problem.kind, ProblemKind::LegacyCreated, "{facts:?}");
                assert_eq!(problem.repair, Repair::DiscardLegacyCreated, "{facts:?}");
            } else {
                assert_eq!(problem.repair, Repair::OperatorHold, "{facts:?}");
            }
        }
    });
}

#[test]
fn a_legacy_created_row_is_never_golden_or_a_live_sandbox() {
    for observed in observed_facts() {
        let facts = Facts {
            stored: StoredFact::Live(SandboxLifecycle::Created),
            lifecycle_changed_at: t0(),
            observed: observed.clone(),
            lease: None,
        };
        let cell = classify(&facts, t0() + secs(10), Bounds::default());
        let Cell::Problem(problem) = cell else {
            panic!("{observed:?}: {cell:?}");
        };
        assert_eq!(problem.kind, ProblemKind::LegacyCreated);
        assert_eq!(problem.repair, Repair::DiscardLegacyCreated);
    }
}

#[test]
fn a_hold_wins_over_every_other_fact() {
    sweep(|facts, _, cell| {
        if facts.lease.as_ref().is_some_and(|l| l.hold.is_some()) {
            assert!(
                matches!(cell, Cell::Problem(p) if matches!(p.kind, ProblemKind::Held(_))),
                "{cell:?}"
            );
        }
    });
}

#[test]
fn node_lag_converges_within_its_bound_then_diverges() {
    let facts = Facts {
        stored: StoredFact::Live(SandboxLifecycle::Started),
        lifecycle_changed_at: t0(),
        observed: ObservedFact::Absent,
        lease: None,
    };
    let bounds = Bounds {
        lag: Duration::from_secs(60),
        ..Bounds::default()
    };
    assert!(matches!(
        classify(&facts, t0() + secs(59), bounds),
        Cell::Converging(Converging::Lag {
            state: GoldenState::Started,
            ..
        })
    ));
    assert!(matches!(
        classify(&facts, t0() + secs(61), bounds),
        Cell::Problem(p) if matches!(p.kind, ProblemKind::Diverged { .. })
    ));
}

fn expired(
    kind: OperationKind,
    origin: SandboxLifecycle,
    stored: SandboxLifecycle,
    observed: ObservedFact,
) -> Repair {
    let open = OpenOperation {
        kind,
        epoch: Epoch::new(3),
        owner: "api".into(),
        origin,
        opened_at: t0(),
        deadline: t0() + secs(1),
        captured: false,
    };
    let facts = Facts {
        stored: StoredFact::Live(stored),
        lifecycle_changed_at: t0(),
        observed,
        lease: None,
    };
    decide_expired(&open, &facts)
}

/// An expired suspend that recorded its capture is quarantined even where
/// the row and the node rest at its origin: the capture may be the only
/// copy. Registered, so durable, it converges as any suspend does.
#[test]
fn an_expired_suspend_that_recorded_its_capture_never_rolls_back() {
    use ObservedFact::{Absent, Reported};
    use SandboxLifecycle as L;
    let e = Epoch::new(3);
    let decide = |stored: L, observed: ObservedFact| {
        let open = OpenOperation {
            kind: OperationKind::Suspend,
            epoch: e,
            owner: "api".into(),
            origin: L::Started,
            opened_at: t0(),
            deadline: t0() + secs(1),
            captured: true,
        };
        let facts = Facts {
            stored: StoredFact::Live(stored),
            lifecycle_changed_at: t0(),
            observed,
            lease: None,
        };
        decide_expired(&open, &facts)
    };
    assert_eq!(
        decide(L::Started, Reported(L::Started)),
        Repair::Quarantine { epoch: e }
    );
    assert_eq!(
        decide(L::Suspended, Absent),
        Repair::Converge {
            epoch: e,
            to: GoldenState::Suspended
        }
    );
}

/// An expired restore that superseded a captured suspend opened from
/// `suspending`, which has no rest to roll back to: it converges once the
/// row and the node are `started`, and is quarantined otherwise, never
/// rolled back to `suspended`.
#[test]
fn an_expired_superseding_restore_never_rolls_back() {
    use ObservedFact::{Absent, Reported};
    use SandboxLifecycle as L;
    let e = Epoch::new(3);
    assert_eq!(
        expired(
            OperationKind::Restore,
            L::Suspending,
            L::Started,
            Reported(L::Started)
        ),
        Repair::Converge {
            epoch: e,
            to: GoldenState::Started
        }
    );
    for (stored, observed) in [
        (L::Suspending, Reported(L::Suspended)),
        (L::Restoring, Absent),
        (L::Suspended, Absent),
    ] {
        assert_eq!(
            expired(
                OperationKind::Restore,
                L::Suspending,
                stored,
                observed.clone()
            ),
            Repair::Quarantine { epoch: e },
            "{stored:?} {observed:?}"
        );
    }
}

#[test]
fn expired_operations_finalize_only_from_rest_and_quarantine_transitional_rows() {
    use ObservedFact::{Absent, Reported};
    use SandboxLifecycle as L;
    let e = Epoch::new(3);
    // The owner finalized the row but never closed the lease.
    assert_eq!(
        expired(OperationKind::Suspend, L::Started, L::Suspended, Absent),
        Repair::Converge {
            epoch: e,
            to: GoldenState::Suspended
        }
    );
    // The node released the VM but the row still says suspending: nothing
    // shows the snapshot committed, so an operator decides.
    assert_eq!(
        expired(OperationKind::Suspend, L::Started, L::Suspending, Absent),
        Repair::Quarantine { epoch: e }
    );
    // Nothing happened: the row and the node still rest at the origin.
    assert_eq!(
        expired(
            OperationKind::Suspend,
            L::Started,
            L::Started,
            Reported(L::Started)
        ),
        Repair::RollBack {
            epoch: e,
            to: GoldenState::Started
        }
    );
    // The node still runs it but the row says suspending: the artifact may
    // already be committed, so moving the row back isn't safe.
    assert_eq!(
        expired(
            OperationKind::Suspend,
            L::Started,
            L::Suspending,
            Reported(L::Started)
        ),
        Repair::Quarantine { epoch: e }
    );
    // The node is half way.
    assert_eq!(
        expired(
            OperationKind::Suspend,
            L::Started,
            L::Suspending,
            Reported(L::Suspending)
        ),
        Repair::Quarantine { epoch: e }
    );
    // A delete never converges here: only its owner finalizes the row.
    assert_eq!(
        expired(OperationKind::Delete, L::Stopped, L::Stopped, Absent),
        Repair::RollBack {
            epoch: e,
            to: GoldenState::Stopped
        }
    );
    // A marked delete never reverts: its teardown is retried.
    assert_eq!(
        expired(OperationKind::Delete, L::Stopped, L::Deleting, Absent),
        Repair::RetryDelete { epoch: e }
    );
    assert_eq!(
        expired(OperationKind::Delete, L::Started, L::Deleting, Absent),
        Repair::RetryDelete { epoch: e }
    );
    // Only a delete's mark is retried this way.
    assert_eq!(
        expired(OperationKind::Stop, L::Started, L::Deleting, Absent),
        Repair::Quarantine { epoch: e }
    );
}

#[test]
fn only_create_opens_where_no_row_exists_and_its_rollback_is_a_delete() {
    for kind in OperationKind::ALL {
        let spec = kind.spec();
        let rowless = spec.origins.iter().any(|origin| !origin.has_row());
        assert_eq!(rowless, *kind == OperationKind::Create, "{kind}");
        assert_eq!(spec.rolls_back_through_delete(), rowless, "{kind}");
    }
    let create = OperationKind::Create.spec();
    assert_eq!(create.origins, &[GoldenState::Absent, GoldenState::Warm]);
    assert_eq!(create.transitional, SandboxLifecycle::Creating);
    assert_eq!(create.target, GoldenState::Started);
    // No stored lifecycle is absent or warm, so no acquire opens a create on
    // a row that was already there: only the transaction that inserts the
    // row opens one (a cold create's insert, or a claim's).
    for lifecycle in SandboxLifecycle::all() {
        assert!(!create.opens_from(*lifecycle), "{lifecycle}");
    }
}

#[test]
fn validate_keeps_absent_to_create() {
    static OPEN_ONLY: [Step; 1] = [Step {
        machine: Machine::Sandbox,
        ..s("open", &[], Dependency::Hard, FailurePolicy::Compensate)
    }];
    let steps: &'static [Step] = &OPEN_ONLY;
    let start_from_absent = OperationSpec {
        kind: OperationKind::Start,
        origins: &[GoldenState::Absent],
        transitional: SandboxLifecycle::Starting,
        target: GoldenState::Started,
        steps,
    };
    assert_eq!(
        start_from_absent.validate(),
        Err(GraphError::AbsentOrigin(OperationKind::Start))
    );
    let create_from_a_row = OperationSpec {
        kind: OperationKind::Create,
        origins: &[GoldenState::Absent, GoldenState::Stopped],
        transitional: SandboxLifecycle::Creating,
        target: GoldenState::Started,
        steps,
    };
    assert_eq!(
        create_from_a_row.validate(),
        Err(GraphError::AbsentOrigin(OperationKind::Create))
    );
    let create_without_absent = OperationSpec {
        origins: &[GoldenState::Stopped],
        ..create_from_a_row
    };
    assert_eq!(
        create_without_absent.validate(),
        Err(GraphError::AbsentOrigin(OperationKind::Create))
    );
    let start_from_warm = OperationSpec {
        origins: &[GoldenState::Warm],
        ..start_from_absent
    };
    assert_eq!(
        start_from_warm.validate(),
        Err(GraphError::AbsentOrigin(OperationKind::Start))
    );
    let claim_or_a_row = OperationSpec {
        origins: &[GoldenState::Warm, GoldenState::Paused],
        ..create_from_a_row
    };
    assert_eq!(
        claim_or_a_row.validate(),
        Err(GraphError::AbsentOrigin(OperationKind::Create))
    );
    let claim_only = OperationSpec {
        origins: &[GoldenState::Warm],
        ..create_from_a_row
    };
    assert_eq!(claim_only.validate(), Ok(()));
}

#[test]
fn an_expired_warm_claim_discards_and_never_rolls_back_to_paused() {
    use ObservedFact::{Absent, Reported};
    use SandboxLifecycle as L;
    let e = Epoch::new(3);
    // A claim's row is born holding the adopted runtime's `paused`, which
    // the create records as its origin.
    let claim = |stored, observed| expired(OperationKind::Create, L::Paused, stored, observed);
    // The wake settled but the create never closed.
    assert_eq!(
        claim(L::Started, Reported(L::Started)),
        Repair::Converge {
            epoch: e,
            to: GoldenState::Started
        }
    );
    // Still paused, whatever the node shows, even resting at paused: the
    // rollback deletes the row and tears down the pod, never leaving a
    // paused sandbox nobody asked for.
    for observed in [
        Absent,
        Reported(L::Paused),
        Reported(L::Started),
        ObservedFact::Stale,
    ] {
        assert_eq!(
            claim(L::Paused, observed.clone()),
            Repair::DiscardCreate { epoch: e },
            "{observed:?}"
        );
    }
    assert_eq!(claim(L::Deleting, Absent), Repair::Quarantine { epoch: e });
    assert_eq!(claim(L::Suspended, Absent), Repair::Quarantine { epoch: e });
}

#[test]
fn every_pool_operation_moves_a_slot_between_absent_and_warm() {
    use crate::graph::{PoolGraphError, PoolOperation, PoolOperationSpec};
    for kind in PoolOperation::ALL {
        let spec = kind.spec();
        assert_eq!(spec.kind, *kind);
        assert_eq!(spec.validate(), Ok(()), "{kind}");
        assert!(
            spec.steps
                .iter()
                .all(|step| step.machine != Machine::Sandbox),
            "{kind} touches no sandbox row"
        );
    }
    assert_eq!(
        (
            PoolOperation::Refill.spec().origin,
            PoolOperation::Refill.spec().target
        ),
        (GoldenState::Absent, GoldenState::Warm)
    );
    assert_eq!(
        (
            PoolOperation::Evict.spec().origin,
            PoolOperation::Evict.spec().target
        ),
        (GoldenState::Warm, GoldenState::Absent)
    );
    let to_a_row = PoolOperationSpec {
        target: GoldenState::Started,
        ..*PoolOperation::Refill.spec()
    };
    assert_eq!(
        to_a_row.validate(),
        Err(PoolGraphError::BadOriginTarget(PoolOperation::Refill))
    );
    static SANDBOX_FIRST: [Step; 1] = [Step {
        machine: Machine::Sandbox,
        ..s("open", &[], Dependency::Hard, FailurePolicy::Compensate)
    }];
    let opens_a_row = PoolOperationSpec {
        steps: &SANDBOX_FIRST,
        ..*PoolOperation::Refill.spec()
    };
    assert_eq!(
        opens_a_row.validate(),
        Err(PoolGraphError::FirstStepNotOpen(PoolOperation::Refill))
    );
}

#[test]
fn an_expired_create_converges_discards_or_quarantines() {
    use ObservedFact::{Absent, Reported};
    use SandboxLifecycle as L;
    let e = Epoch::new(3);
    // The insert's origin is the row it wrote.
    let create = |stored, observed| expired(OperationKind::Create, L::Creating, stored, observed);
    // The owner, or an activation receipt, reached started but never closed.
    assert_eq!(
        create(L::Started, Reported(L::Started)),
        Repair::Converge {
            epoch: e,
            to: GoldenState::Started
        }
    );
    // Still creating, whatever runs: the rollback deletes the row and tears
    // down the pod.
    for observed in [
        Absent,
        Reported(L::Started),
        Reported(L::Creating),
        ObservedFact::Stale,
    ] {
        assert_eq!(
            create(L::Creating, observed.clone()),
            Repair::DiscardCreate { epoch: e },
            "{observed:?}"
        );
    }
    // A rollback already marked deleting that outlived its deadline is
    // held for an operator: never absent, never creating again.
    assert_eq!(create(L::Deleting, Absent), Repair::Quarantine { epoch: e });
    // A started row the node doesn't confirm, or a failed one, is held too.
    assert_eq!(create(L::Started, Absent), Repair::Quarantine { epoch: e });
    assert_eq!(create(L::Failed, Absent), Repair::Quarantine { epoch: e });
}

// --- lease model: random interleavings ---

/// A small deterministic generator, so the interleavings replay exactly.
struct XorShift(u64);

impl XorShift {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

#[test]
fn lease_protocol_invariants_hold_under_random_interleavings() {
    const ACTORS: usize = 5;
    let mut accepted_closes = 0u32;
    let mut stale_rejections = 0u32;
    let acquirable: Vec<OperationKind> = OperationKind::ALL
        .iter()
        .copied()
        .filter(|kind| *kind != OperationKind::Create)
        .collect();
    for seed in 1..=500u64 {
        let mut rng = XorShift(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let mut lease = LeaseModel::default();
        // The epoch each actor believes it holds.
        let mut held: [Option<Epoch>; ACTORS] = [None; ACTORS];
        let mut now = t0();
        let mut last_epoch = 0i64;
        for _ in 0..200 {
            now += secs(i64::try_from(rng.below(20)).expect("small"));
            let actor = usize::try_from(rng.below(ACTORS as u64)).expect("small");
            // A create opens only through its insert, never an acquire.
            let kind =
                acquirable[usize::try_from(rng.below(acquirable.len() as u64)).expect("small")];
            match rng.below(4) {
                0 => {
                    if let Ok(epoch) = lease.acquire(kind, now + secs(30)) {
                        held[actor] = Some(epoch);
                    }
                }
                1 => {
                    if let Some(epoch) = held[actor].take() {
                        match lease.close(epoch) {
                            Ok(()) => accepted_closes += 1,
                            Err(LeaseRefusal::Stale { presented, current }) => {
                                assert!(presented < current || lease.open.is_none());
                                stale_rejections += 1;
                            }
                            Err(other) => panic!("close refused with {other:?}"),
                        }
                    }
                }
                2 => {
                    // The reconciler: reads the lease, then takes over if expired.
                    if let Some((_, epoch, _)) = lease.open
                        && let Ok(new) = lease.take_over(epoch, now, now + secs(5))
                    {
                        held[actor] = Some(new);
                    }
                }
                _ => {
                    if lease.held && rng.below(4) == 0 {
                        // An operator clears the hold.
                        lease.held = false;
                    } else if let Some(epoch) = held[actor]
                        && lease.quarantine(epoch).is_ok()
                    {
                        held[actor] = None;
                    }
                }
            }
            // The epoch never goes backwards.
            assert!(lease.epoch >= last_epoch);
            last_epoch = lease.epoch;
            // At most one actor holds the current epoch, and it's the open one.
            let current = Epoch::new(lease.epoch);
            let holders = held.iter().filter(|e| **e == Some(current)).count();
            match lease.open {
                Some((_, epoch, _)) => {
                    assert_eq!(epoch, current);
                    assert!(holders <= 1);
                }
                None => {
                    // Whoever still believes it holds an epoch is stale.
                    for epoch in held.iter().flatten() {
                        assert_eq!(
                            lease.clone().close(*epoch),
                            Err(LeaseRefusal::Stale {
                                presented: *epoch,
                                current
                            })
                        );
                    }
                }
            }
            // Every epoch older than the current one is refused.
            for epoch in held.iter().flatten().filter(|e| **e < current) {
                assert!(matches!(
                    lease.clone().close(*epoch),
                    Err(LeaseRefusal::Stale { .. })
                ));
            }
            assert!(!(lease.held && lease.open.is_some()));
        }
    }
    // The schedules exercised both sides of the fence.
    assert!(accepted_closes > 1_000, "{accepted_closes}");
    assert!(stale_rejections > 100, "{stale_rejections}");
}

#[test]
fn a_takeover_fences_the_late_actor() {
    let mut lease = LeaseModel::default();
    let api = lease
        .acquire(OperationKind::Suspend, t0() + secs(30))
        .expect("opens");
    assert_eq!(api, Epoch::new(1));
    // Before the deadline the reconciler can't take over.
    assert_eq!(
        lease.take_over(api, t0() + secs(30), t0() + secs(35)),
        Err(LeaseRefusal::NotExpired { epoch: api })
    );
    let reconciler = lease
        .take_over(api, t0() + secs(31), t0() + secs(36))
        .expect("expired");
    assert_eq!(reconciler, api.next());
    // The late API completion is stale.
    assert_eq!(
        lease.close(api),
        Err(LeaseRefusal::Stale {
            presented: api,
            current: reconciler
        })
    );
    // A second actor is refused while the reconciler holds it.
    assert!(matches!(
        lease.acquire(OperationKind::Stop, t0() + secs(60)),
        Err(LeaseRefusal::Busy { epoch, .. }) if epoch == reconciler
    ));
    lease.close(reconciler).expect("current owner closes");
    assert_eq!(
        lease.acquire(OperationKind::Restore, t0() + secs(90)),
        Ok(Epoch::new(3))
    );
}

/// A reconciler that still retains expired warm claims rolls one back to
/// `paused` when the row and node rest there and quarantines it otherwise,
/// as releases before Warm did; the discard is only [`decide_expired`]'s.
#[test]
fn a_reconciler_retaining_claims_rolls_an_expired_claim_back() {
    use ObservedFact::{Absent, Reported};
    use SandboxLifecycle as L;
    let e = Epoch::new(3);
    let open = |origin: L| OpenOperation {
        kind: OperationKind::Create,
        epoch: e,
        owner: "api".into(),
        origin,
        opened_at: t0(),
        deadline: t0() + secs(1),
        captured: false,
    };
    let facts = |stored: L, observed: ObservedFact| Facts {
        stored: StoredFact::Live(stored),
        lifecycle_changed_at: t0(),
        observed,
        lease: None,
    };
    let resting = facts(L::Paused, Reported(L::Paused));
    assert_eq!(
        decide_expired(&open(L::Paused), &resting),
        Repair::DiscardCreate { epoch: e }
    );
    assert_eq!(
        decide_expired_retaining_claims(&open(L::Paused), &resting),
        Repair::RollBack {
            epoch: e,
            to: GoldenState::Paused
        }
    );
    // The node no longer reports the claimed runtime paused.
    assert_eq!(
        decide_expired_retaining_claims(&open(L::Paused), &facts(L::Paused, Absent)),
        Repair::Quarantine { epoch: e }
    );
    // The claim's wake landed: it converges either way.
    let started = facts(L::Started, Reported(L::Started));
    assert_eq!(
        decide_expired_retaining_claims(&open(L::Paused), &started),
        decide_expired(&open(L::Paused), &started)
    );
    // A cold create is still discarded.
    let cold = facts(L::Creating, Absent);
    assert_eq!(
        decide_expired_retaining_claims(&open(L::Creating), &cold),
        Repair::DiscardCreate { epoch: e }
    );
}

/// An operation an earlier release opened from a legacy `created` row is
/// released where that release rolled it back to: the row stays `created`
/// for the cleanup or a delete, and `created` never becomes a golden origin.
#[test]
fn an_expired_operation_from_legacy_created_is_released_where_it_rests() {
    use ObservedFact::{Absent, Reported};
    use SandboxLifecycle as L;
    let e = Epoch::new(3);
    for kind in [OperationKind::Start, OperationKind::Delete] {
        assert_eq!(
            expired(kind, L::Created, L::Created, Absent),
            Repair::ReleaseLegacyCreated { epoch: e },
            "{kind:?}"
        );
        assert_eq!(
            expired(kind, L::Created, L::Created, Reported(L::Created)),
            Repair::ReleaseLegacyCreated { epoch: e },
            "{kind:?}"
        );
        // The node runs something the row doesn't say.
        assert_eq!(
            expired(kind, L::Created, L::Created, Reported(L::Started)),
            Repair::Quarantine { epoch: e },
            "{kind:?}"
        );
    }
    // The start landed: it converges as any start does.
    assert_eq!(
        expired(
            OperationKind::Start,
            L::Created,
            L::Started,
            Reported(L::Started)
        ),
        Repair::Converge {
            epoch: e,
            to: GoldenState::Started
        }
    );
    // A transitional row is never enough.
    assert_eq!(
        expired(OperationKind::Start, L::Created, L::Starting, Absent),
        Repair::Quarantine { epoch: e }
    );
    // A create from `created` is the legacy cleanup's adoption, which leaves
    // the row `created`: it's discarded, whatever the node reports.
    for observed in [Absent, Reported(L::Created), Reported(L::Started)] {
        assert_eq!(
            expired(
                OperationKind::Create,
                L::Created,
                L::Created,
                observed.clone()
            ),
            Repair::DiscardCreate { epoch: e },
            "{observed:?}"
        );
    }
}
