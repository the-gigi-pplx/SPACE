use pplx_space_sandbox_model::SandboxLifecycle as L;

use super::*;
use crate::document::{OperationKind, StoredLifecycle};

fn live(lifecycle: L) -> StoredLifecycle {
    StoredLifecycle::Live(lifecycle)
}

#[test]
fn operations_open_complete_and_fail_directly() {
    assert_eq!(
        classify_edge(live(L::Started), live(L::Stopping)),
        EdgeKind::Direct
    );
    assert_eq!(
        classify_edge(live(L::Stopping), live(L::Stopped)),
        EdgeKind::Direct
    );
    assert_eq!(
        classify_edge(live(L::Restoring), live(L::Failed)),
        EdgeKind::Direct
    );
    assert_eq!(
        classify_edge(live(L::Deleting), StoredLifecycle::Deleted),
        EdgeKind::Direct
    );
}

#[test]
fn a_reverted_operation_returns_directly_to_where_it_opened() {
    for kind in OperationKind::all() {
        let Some(back) = kind.reverts_to() else {
            continue;
        };
        assert_eq!(
            classify_edge(live(kind.transient()), back),
            EdgeKind::Direct,
            "{kind:?}"
        );
    }
    assert_eq!(
        classify_edge(live(L::Restoring), live(L::Suspended)),
        EdgeKind::Direct
    );
}

#[test]
fn no_operation_quarantines_so_quarantine_is_a_repair() {
    for from in [L::Paused, L::Started, L::Suspending, L::Failed] {
        assert_eq!(
            classify_edge(live(from), live(L::Quarantined)),
            EdgeKind::Repair,
            "{from:?}"
        );
    }
    assert_eq!(
        classify_edge(StoredLifecycle::Deleted, live(L::Quarantined)),
        EdgeKind::Illegal
    );
}

#[test]
fn an_unseen_transient_is_a_skip() {
    assert_eq!(
        classify_edge(live(L::Started), live(L::Stopped)),
        EdgeKind::Skipped
    );
    assert_eq!(
        classify_edge(live(L::Suspended), live(L::Started)),
        EdgeKind::Skipped
    );
    assert_eq!(
        classify_edge(live(L::Started), StoredLifecycle::Deleted),
        EdgeKind::Skipped
    );
}

#[test]
fn leaving_a_hold_is_a_repair() {
    assert_eq!(
        classify_edge(live(L::Failed), live(L::Suspended)),
        EdgeKind::Repair
    );
    assert_eq!(
        classify_edge(live(L::Quarantined), live(L::Stopped)),
        EdgeKind::Repair
    );
}

#[test]
fn moves_through_an_unseen_settled_lifecycle_are_missed() {
    // Completed, then a new operation opened, between two observations.
    assert_eq!(
        classify_edge(live(L::Starting), live(L::Stopping)),
        EdgeKind::Missed
    );
    assert_eq!(
        classify_edge(live(L::Created), live(L::Paused)),
        EdgeKind::Missed
    );
    assert_eq!(
        classify_edge(live(L::Stopped), live(L::Suspended)),
        EdgeKind::Missed
    );
    // A repair out of a hold, then a restore.
    assert_eq!(
        classify_edge(live(L::Failed), live(L::Restoring)),
        EdgeKind::Missed
    );
}

#[test]
fn moves_no_transition_explains_are_illegal() {
    assert_eq!(
        classify_edge(StoredLifecycle::Deleted, live(L::Started)),
        EdgeKind::Illegal
    );
    // Nothing reopens a create.
    assert_eq!(
        classify_edge(live(L::Started), live(L::Creating)),
        EdgeKind::Illegal
    );
    assert_eq!(
        classify_edge(live(L::Stopped), live(L::Created)),
        EdgeKind::Illegal
    );
}

#[test]
fn every_lifecycle_can_be_deleted() {
    for from in StoredLifecycle::all().filter(|l| *l != StoredLifecycle::Deleted) {
        assert!(is_direct(from, live(L::Deleting)), "{from}");
        assert_ne!(
            classify_edge(from, StoredLifecycle::Deleted),
            EdgeKind::Illegal,
            "{from}"
        );
    }
}

#[test]
fn the_tombstone_is_terminal() {
    for to in StoredLifecycle::all().filter(|l| *l != StoredLifecycle::Deleted) {
        assert_eq!(
            classify_edge(StoredLifecycle::Deleted, to),
            EdgeKind::Illegal,
            "{to}"
        );
    }
}
