use std::collections::{HashSet, VecDeque};
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::SandboxLifecycle as L;

use super::*;
use crate::classify::{Classification, classify};
use crate::lifecycle_graph::is_direct;
use crate::test_util::t0;

fn live(lifecycle: L) -> StoredLifecycle {
    StoredLifecycle::Live(lifecycle)
}

fn begin(kind: OperationKind) -> Command {
    Command::Begin {
        kind,
        actor: Actor::User,
        deadline: None,
    }
}

/// Apply `command` and return the written document at the next version.
fn step(current: &Versioned, command: &Command) -> Versioned {
    match apply(current, command, t0()) {
        Ok(Outcome::Write { document, .. }) => Versioned {
            version: current.version.next(),
            document,
        },
        other => panic!("{command:?} on {current:?}: {other:?}"),
    }
}

fn epoch_of(current: &Versioned) -> DocumentVersion {
    current
        .document
        .operation
        .as_ref()
        .map(|op| op.epoch)
        .expect("an open operation")
}

fn first() -> Versioned {
    Versioned {
        version: DocumentVersion::FIRST,
        document: SandboxDocument::creating(Actor::User, t0()),
    }
}

#[test]
fn a_sandbox_walks_its_lifecycle_as_document_transitions() {
    let node = NodeId::new();
    let mut doc = first();
    assert_eq!(epoch_of(&doc), DocumentVersion::FIRST);
    doc = step(
        &doc,
        &Command::Complete {
            epoch: epoch_of(&doc),
            node: None,
        },
    );
    assert_eq!(doc.document.lifecycle, live(L::Created));
    assert_eq!(classify(&doc.document, t0()), Classification::Golden);

    for (kind, settles_in) in [
        (OperationKind::Start, L::Started),
        (OperationKind::Pause, L::Paused),
        (OperationKind::Resume, L::Started),
        (OperationKind::Checkpoint, L::Started),
        (OperationKind::Suspend, L::Suspended),
        (OperationKind::Restore, L::Started),
        (OperationKind::Stop, L::Stopped),
    ] {
        let read = doc.version;
        doc = step(&doc, &begin(kind));
        assert_eq!(epoch_of(&doc), read.next(), "the opening write's version");
        assert_eq!(doc.document.lifecycle, live(kind.transient()));
        assert!(matches!(
            classify(&doc.document, t0()),
            Classification::Converging { .. }
        ));
        doc = step(
            &doc,
            &Command::Complete {
                epoch: epoch_of(&doc),
                node: Some(node),
            },
        );
        assert_eq!(doc.document.lifecycle, live(settles_in), "{kind}");
        assert_eq!(
            doc.document.node.is_some(),
            kind.node_after() != NodeAfter::Cleared,
            "{kind}"
        );
        assert_eq!(
            classify(&doc.document, t0()),
            Classification::Golden,
            "{kind}"
        );
    }

    doc = step(&doc, &begin(OperationKind::Delete));
    doc = step(
        &doc,
        &Command::Complete {
            epoch: epoch_of(&doc),
            node: None,
        },
    );
    assert_eq!(doc.document.lifecycle, StoredLifecycle::Deleted);
    assert_eq!(classify(&doc.document, t0()), Classification::Golden);
    assert_eq!(
        apply(&doc, &begin(OperationKind::Start), t0()),
        Err(Refusal::Tombstoned)
    );
}

#[test]
fn a_second_operation_is_refused_while_one_is_open() {
    let doc = step(
        &first(),
        &Command::Complete {
            epoch: DocumentVersion::FIRST,
            node: None,
        },
    );
    let doc = step(&doc, &begin(OperationKind::Start));
    assert_eq!(
        apply(&doc, &begin(OperationKind::Stop), t0()),
        Err(Refusal::Busy {
            open: OperationKind::Start,
            epoch: epoch_of(&doc),
        })
    );
}

#[test]
fn an_operation_opens_only_from_its_lifecycles() {
    let doc = step(
        &first(),
        &Command::Complete {
            epoch: DocumentVersion::FIRST,
            node: None,
        },
    );
    assert_eq!(
        apply(&doc, &begin(OperationKind::Restore), t0()),
        Err(Refusal::NotFrom {
            kind: OperationKind::Restore,
            lifecycle: live(L::Created),
        })
    );
}

#[test]
fn delete_supersedes_an_open_operation_and_fences_its_completion() {
    let doc = step(
        &first(),
        &Command::Complete {
            epoch: DocumentVersion::FIRST,
            node: None,
        },
    );
    let doc = step(&doc, &begin(OperationKind::Start));
    let start_epoch = epoch_of(&doc);
    let doc = step(&doc, &begin(OperationKind::Delete));
    let delete_epoch = epoch_of(&doc);
    assert_ne!(start_epoch, delete_epoch);

    let stale = Command::Complete {
        epoch: start_epoch,
        node: Some(NodeId::new()),
    };
    assert_eq!(
        apply(&doc, &stale, t0()),
        Err(Refusal::StaleEpoch {
            named: start_epoch,
            open: Some(delete_epoch),
        })
    );
    assert_eq!(
        apply(&doc, &Command::Fail { epoch: start_epoch }, t0()),
        Err(Refusal::StaleEpoch {
            named: start_epoch,
            open: Some(delete_epoch),
        })
    );
    assert_eq!(
        apply(&doc, &begin(OperationKind::Delete), t0()),
        Err(Refusal::Busy {
            open: OperationKind::Delete,
            epoch: delete_epoch,
        })
    );
}

#[test]
fn failing_an_operation_holds_the_sandbox() {
    let doc = step(
        &first(),
        &Command::Fail {
            epoch: DocumentVersion::FIRST,
        },
    );
    assert_eq!(doc.document.lifecycle, live(L::Failed));
    assert_eq!(classify(&doc.document, t0()).as_str(), "operator_hold");
    assert_eq!(
        apply(&doc, &begin(OperationKind::Start), t0()),
        Err(Refusal::NotFrom {
            kind: OperationKind::Start,
            lifecycle: live(L::Failed),
        })
    );
    step(&doc, &begin(OperationKind::Delete));
}

#[test]
fn an_unknown_schema_refuses_every_command() {
    let mut doc = first();
    doc.document.schema += 1;
    for command in [
        begin(OperationKind::Delete),
        Command::Complete {
            epoch: DocumentVersion::FIRST,
            node: None,
        },
        Command::Observe {
            lifecycle: live(L::Started),
            node: None,
            changed_at: t0(),
        },
    ] {
        assert_eq!(
            apply(&doc, &command, t0()),
            Err(Refusal::UnknownSchema {
                schema: SandboxDocument::SCHEMA + 1
            })
        );
    }
}

#[test]
fn an_observation_mirrors_a_legacy_writer() {
    let node = NodeId::new();
    let seen = Versioned {
        version: DocumentVersion::FIRST,
        document: SandboxDocument::observed(live(L::Started), Some(node), t0()),
    };
    assert_eq!(classify(&seen.document, t0()), Classification::Golden);
    let same = Command::Observe {
        lifecycle: live(L::Started),
        node: Some(node),
        changed_at: t0(),
    };
    assert_eq!(apply(&seen, &same, t0()), Ok(Outcome::Unchanged));

    let later = t0() + Duration::from_secs(3);
    let suspending = Command::Observe {
        lifecycle: live(L::Suspending),
        node: Some(node),
        changed_at: later,
    };
    let Ok(Outcome::Write { document, edge }) = apply(&seen, &suspending, later) else {
        panic!("an observed move writes");
    };
    assert_eq!(
        edge,
        Some(ObservedEdge {
            from: live(L::Started),
            to: live(L::Suspending),
            kind: EdgeKind::Direct,
        })
    );
    assert_eq!(document.desired, DesiredState::Suspended);
    let op = document.operation.clone().expect("a shadow operation");
    assert_eq!(op.kind, OperationKind::Suspend);
    assert_eq!(op.epoch, DocumentVersion::FIRST.next());
    assert_eq!(op.actor, Actor::Shadow);
    assert_eq!(op.opened_at, later);

    // The node moving while the lifecycle stays (legacy node writes leave
    // the lifecycle timestamp alone) keeps the operation, re-stamped with
    // the write's version: the old epoch no longer completes it.
    let moved = Versioned {
        version: DocumentVersion::FIRST.next(),
        document,
    };
    let Ok(Outcome::Write { document, edge }) = apply(
        &moved,
        &Command::Observe {
            lifecycle: live(L::Suspending),
            node: None,
            changed_at: later,
        },
        later,
    ) else {
        panic!("an observed node change writes");
    };
    assert_eq!(edge, None);
    let restamped = moved.version.next();
    assert_eq!(
        document.operation,
        Some(OpenOperation {
            epoch: restamped,
            ..op.clone()
        })
    );
    assert_eq!(document.lifecycle_changed_at, later);
    let after = Versioned {
        version: restamped,
        document,
    };
    let old = Command::Complete {
        epoch: op.epoch,
        node: None,
    };
    assert_eq!(
        apply(&after, &old, later),
        Err(Refusal::StaleEpoch {
            named: op.epoch,
            open: Some(restamped),
        })
    );
}

#[test]
fn an_observation_with_an_older_timestamp_still_mirrors() {
    // The legacy trigger stamps a transaction's start, so a later commit can
    // carry an earlier timestamp. The source read after the document wins.
    let later = t0() + Duration::from_secs(5);
    let stopped = Versioned {
        version: DocumentVersion::FIRST.next(),
        document: SandboxDocument::observed(live(L::Stopped), None, later),
    };
    let earlier = Command::Observe {
        lifecycle: live(L::Started),
        node: None,
        changed_at: t0(),
    };
    let Ok(Outcome::Write { document, .. }) = apply(&stopped, &earlier, later) else {
        panic!("a moved lifecycle writes whatever its timestamp");
    };
    assert_eq!(document.lifecycle, live(L::Started));
    assert_eq!(document.lifecycle_changed_at, t0());
}

#[test]
fn an_earlier_timestamp_on_an_unchanged_transient_lifecycle_is_reentry() {
    // Left and re-entered checkpointing between polls, the second time in a
    // transaction that started before the first one's.
    let later = t0() + Duration::from_secs(5);
    let checkpointing = Versioned {
        version: DocumentVersion::FIRST.next(),
        document: SandboxDocument::observed(live(L::Checkpointing), None, later),
    };
    let earlier = Command::Observe {
        lifecycle: live(L::Checkpointing),
        node: None,
        changed_at: t0(),
    };
    let Ok(Outcome::Write { document, .. }) = apply(&checkpointing, &earlier, later) else {
        panic!("a different stamp on a transient lifecycle is a new operation");
    };
    let op = document.operation.expect("open");
    assert_eq!(op.epoch, checkpointing.version.next());
    assert_eq!(document.lifecycle_changed_at, t0());
}

#[test]
fn an_unchanged_document_rewritten_outside_the_transitions_fences_its_operation() {
    let stopped = Versioned {
        version: DocumentVersion::FIRST,
        document: SandboxDocument::observed(live(L::Stopped), None, t0()),
    };
    let starting = step(&stopped, &begin(OperationKind::Start));
    let epoch = starting.document.operation.as_ref().expect("open").epoch;
    // A raw compare-and-set wrote the same document at the next version.
    let rewritten = Versioned {
        version: starting.version.next(),
        document: starting.document.clone(),
    };
    assert_eq!(
        apply(&rewritten, &Command::Fail { epoch }, t0()),
        Err(Refusal::StaleEpoch {
            named: epoch,
            open: Some(epoch),
        })
    );
}

#[test]
fn a_reentry_a_microsecond_later_is_still_a_new_operation() {
    // The legacy delete claim can advance its timestamp by one microsecond.
    let deleting = step(
        &Versioned {
            version: DocumentVersion::FIRST,
            document: SandboxDocument::observed(live(L::Started), None, t0()),
        },
        &Command::Observe {
            lifecycle: live(L::Deleting),
            node: None,
            changed_at: t0(),
        },
    );
    let reclaimed = Command::Observe {
        lifecycle: live(L::Deleting),
        node: None,
        changed_at: t0() + Duration::from_micros(1),
    };
    let Ok(Outcome::Write { document, .. }) = apply(&deleting, &reclaimed, t0()) else {
        panic!("a newer claim on the same lifecycle writes");
    };
    let op = document.operation.expect("open");
    assert_eq!(op.epoch, deleting.version.next());
}

#[test]
fn a_custom_deadline_is_stored_at_document_precision() {
    let stopped = Versioned {
        version: DocumentVersion::FIRST,
        document: SandboxDocument::observed(live(L::Stopped), None, t0()),
    };
    let begin = Command::Begin {
        kind: OperationKind::Start,
        actor: Actor::User,
        deadline: Some(Duration::from_nanos(1_500)),
    };
    let Ok(Outcome::Write { document, .. }) = apply(&stopped, &begin, t0()) else {
        panic!("start opens from stopped");
    };
    let deadline = document.operation.expect("open").deadline;
    assert_eq!(deadline, to_document_precision(deadline));
    assert_eq!(deadline - t0(), time::Duration::microseconds(1));
}

#[test]
fn a_deadline_past_the_representable_range_is_refused() {
    let stopped = Versioned {
        version: DocumentVersion::FIRST,
        document: SandboxDocument::observed(live(L::Stopped), None, t0()),
    };
    for deadline in [
        Duration::MAX,
        Duration::from_secs(u64::from(u32::MAX) * 1_000),
    ] {
        let begin = Command::Begin {
            kind: OperationKind::Start,
            actor: Actor::User,
            deadline: Some(deadline),
        };
        assert_eq!(
            apply(&stopped, &begin, t0()).unwrap_err(),
            Refusal::DeadlineOutOfRange { deadline }
        );
    }
}

#[test]
fn reentering_a_transient_lifecycle_opens_a_new_operation() {
    // Checkpointing, then started and checkpointing again between two
    // observations: the second checkpoint gets its own opening time and
    // deadline, not the first one's.
    let node = NodeId::new();
    let first_seen = Versioned {
        version: DocumentVersion::FIRST,
        document: SandboxDocument::observed(live(L::Checkpointing), Some(node), t0()),
    };
    let again = t0() + Duration::from_secs(3600);
    let Ok(Outcome::Write { document, edge }) = apply(
        &first_seen,
        &Command::Observe {
            lifecycle: live(L::Checkpointing),
            node: Some(node),
            changed_at: again,
        },
        again,
    ) else {
        panic!("a re-entry writes");
    };
    assert_eq!(edge, None);
    let op = document.operation.expect("a shadow operation");
    assert_eq!(op.opened_at, again);
    assert_eq!(op.epoch, DocumentVersion::FIRST.next());
    assert_eq!(document.lifecycle_changed_at, again);
}

#[test]
fn pause_resume_and_stop_keep_the_resident_node() {
    let node = NodeId::new();
    let mut doc = Versioned {
        version: DocumentVersion::FIRST,
        document: SandboxDocument::observed(live(L::Started), Some(node), t0()),
    };
    for kind in [
        OperationKind::Pause,
        OperationKind::Resume,
        OperationKind::Checkpoint,
        OperationKind::Stop,
    ] {
        doc = step(&doc, &begin(kind));
        doc = step(
            &doc,
            &Command::Complete {
                epoch: epoch_of(&doc),
                node: None,
            },
        );
        assert_eq!(doc.document.node, Some(node), "{kind}");
    }
    doc = step(&doc, &begin(OperationKind::Start));
    doc = step(
        &doc,
        &Command::Complete {
            epoch: epoch_of(&doc),
            node: None,
        },
    );
    doc = step(&doc, &begin(OperationKind::Suspend));
    doc = step(
        &doc,
        &Command::Complete {
            epoch: epoch_of(&doc),
            node: Some(node),
        },
    );
    assert_eq!(
        doc.document.node, None,
        "a suspended sandbox is off its node"
    );
}

#[test]
fn an_observed_skip_or_illegal_move_is_still_mirrored() {
    let seen = Versioned {
        version: DocumentVersion::FIRST,
        document: SandboxDocument::observed(StoredLifecycle::Deleted, None, t0()),
    };
    let Ok(Outcome::Write { document, edge }) = apply(
        &seen,
        &Command::Observe {
            lifecycle: live(L::Started),
            node: None,
            changed_at: t0(),
        },
        t0(),
    ) else {
        panic!("an observed move writes");
    };
    assert_eq!(edge.map(|edge| edge.kind), Some(EdgeKind::Illegal));
    assert_eq!(document.lifecycle, live(L::Started));
}

/// Every command a writer could send to `doc`: each operation, and
/// completing or failing at the open epoch and at a stale one.
fn commands(doc: &Versioned) -> Vec<Command> {
    let mut commands: Vec<_> = OperationKind::all()
        .iter()
        .map(|&kind| begin(kind))
        .collect();
    let open = doc.document.operation.as_ref().map(|op| op.epoch);
    for epoch in open.into_iter().chain([doc.version.next()]) {
        commands.push(Command::Complete {
            epoch,
            node: Some(NodeId::from_uuid(uuid_for(epoch))),
        });
        commands.push(Command::Fail { epoch });
    }
    commands
}

fn uuid_for(epoch: DocumentVersion) -> uuid::Uuid {
    uuid::Uuid::from_u128(u128::from(epoch.get()))
}

/// The documents `apply` can reach from a create within `depth` writes.
fn reachable(depth: usize) -> Vec<(Versioned, Command, Versioned)> {
    let mut edges = Vec::new();
    let mut seen = HashSet::new();
    let mut queue = VecDeque::from([(first(), 0)]);
    while let Some((doc, d)) = queue.pop_front() {
        if d == depth {
            continue;
        }
        for command in commands(&doc) {
            let Ok(Outcome::Write { document, .. }) = apply(&doc, &command, t0()) else {
                continue;
            };
            let next = Versioned {
                version: doc.version.next(),
                document,
            };
            let key = (
                next.document.lifecycle,
                next.document.desired,
                next.document.operation.as_ref().map(|op| op.kind),
                next.document.node.is_some(),
            );
            edges.push((doc.clone(), command, next.clone()));
            if seen.insert(key) {
                queue.push_back((next, d + 1));
            }
        }
    }
    edges
}

#[test]
fn property_every_written_document_keeps_the_aggregate_invariants() {
    let edges = reachable(8);
    // From the create, the exploration reaches every operation's transient
    // and target, and the hold.
    let reached: HashSet<StoredLifecycle> = edges
        .iter()
        .map(|(_, _, after)| after.document.lifecycle)
        .chain([first().document.lifecycle])
        .collect();
    for &kind in OperationKind::all() {
        assert!(
            reached.contains(&live(kind.transient())),
            "{kind}: {reached:?}"
        );
        assert!(reached.contains(&kind.target()), "{kind}: {reached:?}");
    }
    assert!(reached.contains(&live(L::Failed)), "{reached:?}");
    for (before, command, after) in &edges {
        let doc = &after.document;
        // An operation is open exactly while the lifecycle is transient,
        // and its epoch names a write no later than this one.
        assert_eq!(
            doc.operation.is_some(),
            doc.lifecycle.is_transient(),
            "{command:?} -> {doc:?}"
        );
        if let Some(op) = &doc.operation {
            assert!(op.epoch <= after.version, "{command:?} -> {doc:?}");
            assert_eq!(live(op.kind.transient()), doc.lifecycle);
            assert_eq!(op.kind.desired(), doc.desired);
        }
        // Every write the aggregate makes is an edge it calls direct.
        assert!(
            is_direct(before.document.lifecycle, doc.lifecycle),
            "{} -> {} by {command:?}",
            before.document.lifecycle,
            doc.lifecycle
        );
        // So a document only apply wrote is golden, converging or held.
        let class = classify(doc, t0());
        assert!(
            matches!(
                class,
                Classification::Golden | Classification::Converging { .. }
            ) || class.as_str() == "operator_hold",
            "{command:?} -> {doc:?}: {class:?}"
        );
    }
}

#[test]
fn property_only_the_open_epoch_completes_or_fails() {
    for (_, _, doc) in reachable(6) {
        let open = doc.document.operation.as_ref().map(|op| op.epoch);
        for raw in 1..=doc.version.get() + 1 {
            let epoch = DocumentVersion::new(raw).expect("non-zero");
            for command in [
                Command::Complete { epoch, node: None },
                Command::Fail { epoch },
            ] {
                let applied = apply(&doc, &command, t0());
                if Some(epoch) == open {
                    assert!(matches!(applied, Ok(Outcome::Write { .. })), "{command:?}");
                } else {
                    assert_eq!(
                        applied,
                        Err(Refusal::StaleEpoch { named: epoch, open }),
                        "{command:?} on {doc:?}"
                    );
                }
            }
        }
    }
}

#[test]
fn property_observations_converge_to_what_they_saw() {
    for from in StoredLifecycle::all() {
        for to in StoredLifecycle::all() {
            let seen = Versioned {
                version: DocumentVersion::FIRST,
                document: SandboxDocument::observed(from, None, t0()),
            };
            let observe = Command::Observe {
                lifecycle: to,
                node: None,
                changed_at: t0(),
            };
            let next = match apply(&seen, &observe, t0()) {
                Ok(Outcome::Unchanged) => {
                    assert_eq!(from, to);
                    continue;
                }
                Ok(Outcome::Write { document, edge }) => {
                    assert_eq!(edge.map(|e| (e.from, e.to)), Some((from, to)));
                    document
                }
                Err(refusal) => panic!("{from} -> {to}: {refusal}"),
            };
            assert_eq!(next.lifecycle, to);
            assert_eq!(
                next.operation.is_some(),
                to.is_transient(),
                "{from} -> {to}"
            );
            let again = Versioned {
                version: DocumentVersion::FIRST.next(),
                document: next,
            };
            assert_eq!(apply(&again, &observe, t0()), Ok(Outcome::Unchanged));
        }
    }
}
