use pplx_space_sandbox_model::SandboxLifecycle as L;

use super::{
    Access, AccessAdmission, Admission, Blocker, Facts, Request, admit, admit_access, opens_from,
};
use crate::graph::{GoldenState, OperationKind as K};

const LIFECYCLES: &[L] = L::all();

/// The requests the lifecycle verbs make, in the table's column order.
const REQUESTS: &[Request] = &[
    Request::Op(K::Pause),
    Request::Op(K::Resume),
    Request::Op(K::Suspend),
    Request::Op(K::Stop),
    Request::Op(K::Delete),
    Request::BringUp,
    Request::Wake,
];

/// One cell of the expected table, short so a row fits on a line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum E {
    /// Allowed.
    A,
    /// Done.
    D,
    /// Busy, converging on the row's own lifecycle.
    C,
    /// Invalid.
    I,
    /// Gone.
    G,
}

/// What each request answers on a row resting in each lifecycle, with
/// nothing open and no hold. A transitional lifecycle is busy for a
/// request that runs where it settles, and invalid for one that doesn't; a
/// stop, like a delete, runs from any live lifecycle but `created`.
/// Columns: pause, resume, suspend, stop (and kill), delete, bring-up
/// (start, restore), wake.
const RESTING: &[(L, [E; 7])] = {
    use E::{A, C, D, G, I};
    &[
        (L::Created, [I, I, I, I, A, I, I]),
        (L::Creating, [C, C, C, A, A, C, C]),
        (L::Starting, [C, C, C, A, A, C, C]),
        (L::Started, [A, D, A, A, A, D, D]),
        (L::Restoring, [C, C, C, A, A, A, A]),
        (L::Pausing, [A, C, C, A, A, C, C]),
        (L::Paused, [D, A, A, A, A, A, A]),
        (L::Resuming, [C, A, C, A, A, C, C]),
        (L::Suspending, [I, I, A, A, A, C, C]),
        (L::Suspended, [I, I, D, A, A, A, A]),
        (L::Stopping, [I, I, I, A, A, C, I]),
        (L::Stopped, [I, I, I, D, A, A, I]),
        (L::Deleting, [G, G, G, G, G, G, G]),
        (L::Checkpointing, [C, C, C, A, A, C, C]),
        (L::Quarantined, [I, I, I, A, A, I, I]),
        (L::Failed, [I, I, I, A, A, I, I]),
    ]
};

fn expected(cell: E, lifecycle: L) -> Admission {
    match cell {
        E::A => Admission::Allowed,
        E::D => Admission::Done,
        E::C => Admission::Busy(Blocker::Converging(lifecycle)),
        E::I => Admission::Invalid,
        E::G => Admission::Gone,
    }
}

#[test]
fn every_request_on_every_resting_lifecycle_answers_its_table_cell() {
    let listed: Vec<L> = RESTING.iter().map(|(lifecycle, _)| *lifecycle).collect();
    assert_eq!(listed, LIFECYCLES, "one row per lifecycle");
    for (lifecycle, row) in RESTING {
        for (request, cell) in REQUESTS.iter().zip(row) {
            assert_eq!(
                admit(*request, &Facts::resting(*lifecycle)),
                expected(*cell, *lifecycle),
                "{request:?} on {lifecycle:?}"
            );
        }
    }
}

#[test]
fn an_open_operation_makes_every_request_busy_unless_done_or_gone() {
    for lifecycle in LIFECYCLES {
        for open in K::ALL {
            for request in REQUESTS {
                let facts = Facts {
                    lifecycle: Some(*lifecycle),
                    open: Some(*open),
                    held: false,
                };
                let resting = admit(*request, &Facts::resting(*lifecycle));
                let want = match resting {
                    _ if *open == K::Delete => Admission::Gone,
                    Admission::Done | Admission::Gone => resting,
                    _ => Admission::Busy(Blocker::Operation(*open)),
                };
                assert_eq!(
                    admit(*request, &facts),
                    want,
                    "{request:?} on {lifecycle:?} with {open} open"
                );
            }
        }
    }
}

#[test]
fn a_hold_makes_every_request_busy_unless_done_or_gone() {
    for lifecycle in LIFECYCLES {
        for open in [None, Some(K::Pause)] {
            for request in REQUESTS {
                let facts = Facts {
                    lifecycle: Some(*lifecycle),
                    open,
                    held: true,
                };
                let resting = admit(*request, &Facts::resting(*lifecycle));
                let want = match resting {
                    Admission::Done | Admission::Gone => resting,
                    _ => Admission::Busy(Blocker::Hold),
                };
                assert_eq!(
                    admit(*request, &facts),
                    want,
                    "{request:?} on {lifecycle:?}"
                );
            }
        }
    }
}

#[test]
fn no_row_is_gone_for_every_request_and_access() {
    for request in REQUESTS {
        assert_eq!(admit(*request, &Facts::default()), Admission::Gone);
    }
    for access in Access::ALL {
        assert_eq!(
            admit_access(*access, &Facts::default()),
            AccessAdmission::Gone
        );
    }
}

#[test]
fn an_operation_opens_from_its_graph_origins_and_its_own_transitional_lifecycle() {
    for kind in K::ALL {
        let spec = kind.spec();
        let mut want: Vec<L> = spec
            .origins
            .iter()
            .filter_map(|origin| origin.lifecycle())
            .collect();
        want.push(spec.transitional);
        assert_eq!(opens_from(*kind), want, "{kind}");
        for lifecycle in LIFECYCLES {
            // A teardown runs from more than its origins (the table's).
            if matches!(kind, K::Delete | K::Stop)
                || *lifecycle == L::Deleting
                || spec.target.lifecycle() == Some(*lifecycle)
            {
                continue;
            }
            assert_eq!(
                admit(Request::Op(*kind), &Facts::resting(*lifecycle)) == Admission::Allowed,
                want.contains(lifecycle),
                "{kind} on {lifecycle:?}"
            );
        }
    }
}

#[test]
fn a_guarded_open_lands_where_admission_allows_or_finds_it_done() {
    for kind in K::ALL {
        let lands = super::guarded_open_from(*kind);
        for lifecycle in LIFECYCLES {
            let answer = admit(Request::Op(*kind), &Facts::resting(*lifecycle));
            if matches!(kind, K::Delete | K::Stop) {
                continue;
            }
            assert_eq!(
                lands.contains(lifecycle),
                matches!(answer, Admission::Allowed | Admission::Done),
                "{kind} on {lifecycle:?}: {answer:?}"
            );
        }
    }
}

#[test]
fn a_repeat_on_the_target_is_done_for_every_operation_with_a_row_target() {
    for kind in K::ALL {
        let Some(target) = kind.spec().target.lifecycle() else {
            assert_eq!(kind.spec().target, GoldenState::Absent, "{kind}");
            continue;
        };
        assert_eq!(
            admit(Request::Op(*kind), &Facts::resting(target)),
            Admission::Done,
            "{kind}"
        );
    }
}

#[test]
fn bring_up_and_wake_resolve_through_for_wake() {
    assert_eq!(Request::BringUp.operation(L::Stopped), K::Start);
    assert_eq!(Request::Wake.operation(L::Stopped), K::Restore);
    for request in [Request::BringUp, Request::Wake] {
        assert_eq!(request.operation(L::Paused), K::Resume);
        assert_eq!(request.operation(L::Suspended), K::Restore);
        assert_eq!(request.operation(L::Restoring), K::Restore);
        assert_eq!(request.operation(L::Started), K::Restore);
    }
}

/// One cell of the expected access table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum X {
    /// Allowed.
    A,
    /// Needs a resume.
    R,
    /// Needs a restore.
    W,
    /// Not running.
    N,
    /// Invalid.
    I,
    /// Gone.
    G,
}

/// What each access answers on each lifecycle. Columns: exec, connect,
/// files, ports, snapshot.
const ACCESS: &[(L, [X; 5])] = {
    use X::{A, G, I, N, R, W};
    &[
        (L::Created, [I, I, I, I, I]),
        (L::Creating, [N, N, N, N, N]),
        (L::Starting, [N, N, N, N, N]),
        (L::Started, [A, A, A, A, A]),
        (L::Restoring, [W, W, W, W, N]),
        (L::Pausing, [N, N, N, N, N]),
        (L::Paused, [R, R, R, R, A]),
        (L::Resuming, [N, N, N, N, N]),
        (L::Suspending, [W, W, W, W, N]),
        (L::Suspended, [W, W, W, W, N]),
        (L::Stopping, [N, N, N, N, N]),
        (L::Stopped, [N, N, N, N, N]),
        (L::Deleting, [G, G, G, G, G]),
        (L::Checkpointing, [N, N, N, N, N]),
        (L::Quarantined, [N, N, N, N, N]),
        (L::Failed, [N, N, N, N, N]),
    ]
};

#[test]
fn every_access_on_every_lifecycle_answers_its_table_cell() {
    let listed: Vec<L> = ACCESS.iter().map(|(lifecycle, _)| *lifecycle).collect();
    assert_eq!(listed, LIFECYCLES, "one row per lifecycle");
    for (lifecycle, row) in ACCESS {
        for (access, cell) in Access::ALL.iter().zip(row) {
            let want = match cell {
                X::A => AccessAdmission::Allowed,
                X::R => AccessAdmission::Wake(K::Resume),
                X::W => AccessAdmission::Wake(K::Restore),
                X::N => AccessAdmission::NotRunning,
                X::I => AccessAdmission::Invalid,
                X::G => AccessAdmission::Gone,
            };
            // An open operation or a hold doesn't change an access's answer
            // unless the open operation is a delete.
            for (open, held) in [(None, false), (Some(K::Pause), false), (None, true)] {
                let facts = Facts {
                    lifecycle: Some(*lifecycle),
                    open,
                    held,
                };
                assert_eq!(
                    admit_access(*access, &facts),
                    want,
                    "{} on {lifecycle:?}",
                    access.as_str()
                );
            }
            let deleting = Facts {
                lifecycle: Some(*lifecycle),
                open: Some(K::Delete),
                held: false,
            };
            assert_eq!(admit_access(*access, &deleting), AccessAdmission::Gone);
        }
    }
}

#[test]
fn an_access_that_wakes_names_the_operation_a_wake_admits() {
    for lifecycle in LIFECYCLES {
        if let AccessAdmission::Wake(kind) = admit_access(Access::Exec, &Facts::resting(*lifecycle))
        {
            assert_eq!(kind, Request::Wake.operation(*lifecycle), "{lifecycle:?}");
        }
    }
}
