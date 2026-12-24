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
            execution: None,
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
                execution: None,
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
            execution: None,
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
            execution: None,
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
            execution: None,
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
            execution: None,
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
        execution: None,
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
            execution: None,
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
        execution: None,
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
                execution: None,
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
            execution: None,
        },
    );
    doc = step(&doc, &begin(OperationKind::Suspend));
    doc = step(
        &doc,
        &Command::Complete {
            epoch: epoch_of(&doc),
            node: Some(node),
            execution: None,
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
            execution: None,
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
                Command::Complete {
                    epoch,
                    node: None,
                    execution: None,
                },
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

/// Apply `command` at `now` and return the written document at the next
/// version.
fn step_at(current: &Versioned, command: &Command, now: time::OffsetDateTime) -> Versioned {
    match apply(current, command, now) {
        Ok(Outcome::Write { document, .. }) => Versioned {
            version: current.version.next(),
            document,
        },
        other => panic!("{command:?} on {current:?}: {other:?}"),
    }
}

fn settled_in(lifecycle: L) -> Versioned {
    Versioned {
        version: DocumentVersion::FIRST,
        document: SandboxDocument::observed(live(lifecycle), None, t0()),
    }
}

fn claim(kind: OperationKind, owner: uuid::Uuid) -> Command {
    Command::Claim {
        kind,
        actor: Actor::User,
        owner,
        deadline: Duration::from_secs(60),
    }
}

#[test]
fn a_claim_past_its_deadline_is_taken_over_and_fences_the_old_owner() {
    let (a, b) = (uuid::Uuid::from_u128(1), uuid::Uuid::from_u128(2));
    let claimed = step(&settled_in(L::Suspended), &claim(OperationKind::Restore, a));
    let op = claimed.document.operation.clone().expect("open");
    assert_eq!(claimed.document.lifecycle, live(L::Restoring));
    assert_eq!(
        (op.kind, op.owner, op.epoch),
        (OperationKind::Restore, Some(a), claimed.version)
    );
    assert_eq!(op.deadline, t0() + Duration::from_secs(60));

    assert_eq!(
        apply(&claimed, &claim(OperationKind::Restore, b), t0()),
        Err(Refusal::Busy {
            open: OperationKind::Restore,
            epoch: claimed.version
        })
    );
    let later = t0() + Duration::from_secs(61);
    let taken = step_at(&claimed, &claim(OperationKind::Restore, b), later);
    let op = taken.document.operation.clone().expect("open");
    assert_eq!(
        (op.owner, op.epoch, op.opened_at),
        (Some(b), taken.version, t0())
    );
    assert_eq!(op.deadline, later + Duration::from_secs(60));

    let node = NodeId::new();
    for stale in [
        Command::Settle {
            kind: OperationKind::Restore,
            owner: Some(a),
            node: Some(node),
            execution: None,
        },
        Command::Release { owner: a },
        Command::Revert {
            kind: OperationKind::Restore,
            owner: Some(a),
        },
    ] {
        assert_eq!(
            apply(&taken, &stale, later),
            Err(Refusal::NotHeld {
                kind: match stale {
                    Command::Release { .. } => None,
                    _ => Some(OperationKind::Restore),
                },
                open: Some(OperationKind::Restore)
            }),
            "{stale:?}"
        );
    }
    let done = step_at(
        &taken,
        &Command::Settle {
            kind: OperationKind::Restore,
            owner: Some(b),
            node: Some(node),
            execution: None,
        },
        later,
    );
    assert_eq!(done.document.lifecycle, live(L::Started));
    assert_eq!(
        (done.document.node, done.document.operation.as_ref()),
        (Some(node), None)
    );
    // An owned settle isn't idempotent: a retry can't tell its own completion
    // from another owner's.
    assert!(matches!(
        apply(
            &done,
            &Command::Settle {
                kind: OperationKind::Restore,
                owner: Some(b),
                node: None,
                execution: None,
            },
            later
        ),
        Err(Refusal::NotHeld { open: None, .. })
    ));
}

#[test]
fn a_claim_takes_over_an_unowned_operation_before_its_deadline() {
    let b = uuid::Uuid::from_u128(2);
    // A legacy writer's restore, mirrored: open, live, and no owner.
    let observed = step(
        &settled_in(L::Suspended),
        &Command::Observe {
            lifecycle: live(L::Restoring),
            node: None,
            changed_at: t0(),
        },
    );
    let op = observed.document.operation.clone().expect("open");
    assert_eq!(op.owner, None);
    assert!(op.deadline > t0());
    let taken = step(&observed, &claim(OperationKind::Restore, b));
    let op = taken.document.operation.expect("open");
    assert_eq!((op.owner, op.epoch), (Some(b), taken.version));
}

#[test]
fn a_release_lets_the_next_claim_take_over_at_once() {
    let (a, b) = (uuid::Uuid::from_u128(1), uuid::Uuid::from_u128(2));
    let claimed = step(&settled_in(L::Suspended), &claim(OperationKind::Restore, a));
    assert!(matches!(
        apply(&claimed, &Command::Release { owner: b }, t0()),
        Err(Refusal::NotHeld { .. })
    ));
    let released = step(&claimed, &Command::Release { owner: a });
    let op = released.document.operation.clone().expect("still open");
    assert_eq!(
        (op.deadline, op.epoch, op.owner),
        (t0(), released.version, Some(a))
    );
    assert_eq!(released.document.lifecycle, live(L::Restoring));
    assert_eq!(
        apply(&released, &Command::Release { owner: a }, t0()),
        Ok(Outcome::Unchanged)
    );
    let taken = step(&released, &claim(OperationKind::Restore, b));
    assert_eq!(taken.document.operation.expect("open").owner, Some(b));
}

#[test]
fn an_unowned_settle_survives_a_restamp_and_is_idempotent() {
    let node = NodeId::new();
    let started = Versioned {
        version: DocumentVersion::FIRST,
        document: SandboxDocument::observed(live(L::Started), Some(node), t0()),
    };
    let suspending = step(&started, &begin(OperationKind::Suspend));
    let restamped = step(
        &suspending,
        &Command::Observe {
            lifecycle: live(L::Suspending),
            node: None,
            changed_at: suspending.document.lifecycle_changed_at,
        },
    );
    assert_ne!(epoch_of(&restamped), epoch_of(&suspending));
    let settle = Command::Settle {
        kind: OperationKind::Suspend,
        owner: None,
        node: Some(node),
        execution: None,
    };
    let suspended = step(&restamped, &settle);
    assert_eq!(suspended.document.lifecycle, live(L::Suspended));
    assert_eq!(
        (
            suspended.document.node,
            suspended.document.operation.clone()
        ),
        (None, None)
    );
    assert_eq!(apply(&suspended, &settle, t0()), Ok(Outcome::Unchanged));
    assert_eq!(
        apply(
            &suspended,
            &Command::Settle {
                kind: OperationKind::Restore,
                owner: None,
                node: None,
                execution: None,
            },
            t0()
        ),
        Err(Refusal::NotHeld {
            kind: Some(OperationKind::Restore),
            open: None
        })
    );
}

#[test]
fn a_revert_returns_the_sandbox_to_where_the_kind_opens_from() {
    let a = uuid::Uuid::from_u128(1);
    let claimed = step(&settled_in(L::Suspended), &claim(OperationKind::Restore, a));
    let back = step(
        &claimed,
        &Command::Revert {
            kind: OperationKind::Restore,
            owner: Some(a),
        },
    );
    assert_eq!(back.document.lifecycle, live(L::Suspended));
    assert_eq!(back.document.desired, DesiredState::Suspended);
    assert_eq!(back.document.operation, None);

    let suspending = step(&settled_in(L::Started), &begin(OperationKind::Suspend));
    assert_eq!(
        apply(
            &suspending,
            &Command::Revert {
                kind: OperationKind::Suspend,
                owner: None
            },
            t0()
        ),
        Err(Refusal::NoRevert {
            kind: OperationKind::Suspend
        })
    );
    for &kind in OperationKind::all() {
        if let Some(to) = kind.reverts_to() {
            assert!(kind.opens_from(to), "{kind}");
            let others = StoredLifecycle::all().filter(|&l| l != to && kind.opens_from(l));
            assert_eq!(others.count(), 0, "{kind}");
        }
    }
}

#[test]
fn a_delete_supersedes_a_claimed_lease() {
    let a = uuid::Uuid::from_u128(1);
    let claimed = step(&settled_in(L::Suspended), &claim(OperationKind::Restore, a));
    let deleting = step(&claimed, &begin(OperationKind::Delete));
    let op = deleting.document.operation.clone().expect("open");
    assert_eq!((op.kind, op.owner), (OperationKind::Delete, None));
    assert!(matches!(
        apply(
            &deleting,
            &Command::Settle {
                kind: OperationKind::Restore,
                owner: Some(a),
                node: None,
                execution: None,
            },
            t0()
        ),
        Err(Refusal::NotHeld {
            open: Some(OperationKind::Delete),
            ..
        })
    ));
}

#[test]
fn an_owned_operation_settles_and_reverts_only_for_its_owner() {
    let (a, b) = (uuid::Uuid::from_u128(1), uuid::Uuid::from_u128(2));
    let claimed = step(&settled_in(L::Suspended), &claim(OperationKind::Restore, a));
    for owner in [None, Some(b)] {
        let settle = Command::Settle {
            kind: OperationKind::Restore,
            owner,
            node: None,
            execution: None,
        };
        assert!(
            matches!(apply(&claimed, &settle, t0()), Err(Refusal::NotHeld { .. })),
            "settle by {owner:?}"
        );
        let revert = Command::Revert {
            kind: OperationKind::Restore,
            owner,
        };
        assert!(
            matches!(apply(&claimed, &revert, t0()), Err(Refusal::NotHeld { .. })),
            "revert by {owner:?}"
        );
    }
    let reverted = step(
        &claimed,
        &Command::Revert {
            kind: OperationKind::Restore,
            owner: Some(a),
        },
    );
    assert_eq!(reverted.document.lifecycle, live(L::Suspended));
}

fn record(current: &Versioned, recorded: Option<u64>) -> Versioned {
    step(current, &Command::RecordExecution { recorded })
}

fn generation_of(current: &Versioned) -> u64 {
    current
        .document
        .execution_generation
        .expect("a recorded execution")
}

fn settle_named(kind: OperationKind, owner: Option<uuid::Uuid>, execution: u64) -> Command {
    Command::Settle {
        kind,
        owner,
        node: None,
        execution: Some(execution),
    }
}

#[test]
fn a_sandboxs_first_execution_is_generation_one() {
    // The create's opening write is version 1, so the first execution's
    // generation is its epoch, and the generation-1 rules still read it as
    // the first.
    let created = record(&first(), None);
    assert_eq!(epoch_of(&first()), DocumentVersion::FIRST);
    assert_eq!(generation_of(&created), 1);
    // A warm-pool reservation's retired generation 1 moves it past.
    assert_eq!(generation_of(&record(&first(), Some(1))), 2);
}

#[test]
fn a_new_execution_takes_the_epoch_of_the_operation_that_creates_it() {
    let mut doc = record(&first(), None);
    // The record is a write inside the operation, so it fences an
    // epoch-named completion: an operation that records an execution
    // finishes by settling.
    assert_eq!(
        apply(
            &doc,
            &Command::Complete {
                epoch: DocumentVersion::FIRST,
                node: None,
                execution: Some(1),
            },
            t0()
        ),
        Err(Refusal::StaleEpoch {
            named: DocumentVersion::FIRST,
            open: Some(DocumentVersion::FIRST)
        })
    );
    doc = step(&doc, &settle_named(OperationKind::Create, None, 1));
    let mut last = generation_of(&doc);
    for kind in [
        OperationKind::Start,
        OperationKind::Suspend,
        OperationKind::Restore,
        OperationKind::Stop,
        OperationKind::Start,
    ] {
        // The follower's observations and other writes bump the version
        // between operations, which leaves gaps in the generations but
        // never reorders them.
        doc = Versioned {
            version: DocumentVersion::new(doc.version.get() + 3).expect("non-zero"),
            document: doc.document.clone(),
        };
        doc = step(&doc, &begin(kind));
        let epoch = epoch_of(&doc);
        let creates = matches!(kind, OperationKind::Start | OperationKind::Restore);
        if creates {
            doc = record(&doc, Some(last));
            assert_eq!(generation_of(&doc), epoch.get(), "{kind}");
            assert!(generation_of(&doc) > last + 1, "{kind}: a gap");
            last = generation_of(&doc);
        }
        let settle = Command::Settle {
            kind,
            owner: None,
            node: None,
            execution: creates.then_some(last),
        };
        doc = step(&doc, &settle);
        assert_eq!(doc.document.execution_generation, Some(last), "{kind}");
    }
}

#[test]
fn a_recovery_with_nothing_open_takes_its_own_write() {
    let mut doc = record(&settled_in(L::Started), Some(1));
    let read = doc.version;
    doc = record(&doc, Some(generation_of(&doc)));
    assert_eq!(generation_of(&doc), read.next().get());
}

#[test]
fn the_generation_never_goes_back_across_legacy_and_enforced_minters() {
    // A sandbox an older build ran up to generation 9 at a low document
    // version: the enforced minter takes one past the rows, not the epoch.
    let owner = uuid::Uuid::from_u128(1);
    let mut doc = step(
        &settled_in(L::Suspended),
        &claim(OperationKind::Restore, owner),
    );
    assert!(epoch_of(&doc).get() < 10);
    doc = record(&doc, Some(9));
    assert_eq!(generation_of(&doc), 10);
    // A reset claim in the same operation takes the next one up.
    doc = record(&doc, Some(10));
    assert_eq!(generation_of(&doc), 11);
    // An old build's minter after it takes one past the rows (12); the
    // document never saw it, and the next enforced mint goes past it too.
    doc = record(&doc, Some(12));
    assert_eq!(generation_of(&doc), 13);
    // And with the rows behind the document (a row an old build's cleanup
    // removed), the document's own record still moves it forward.
    doc = record(&doc, Some(3));
    assert_eq!(generation_of(&doc), 14);
}

#[test]
fn a_stale_generation_and_epoch_pair_is_refused() {
    let (a, b) = (uuid::Uuid::from_u128(1), uuid::Uuid::from_u128(2));
    let mut doc = step(&settled_in(L::Suspended), &claim(OperationKind::Restore, a));
    doc = record(&doc, Some(1));
    let superseded = generation_of(&doc);
    // `b` takes the restore over past its deadline and claims a new
    // execution.
    doc = step_at(
        &doc,
        &claim(OperationKind::Restore, b),
        t0() + Duration::from_secs(120),
    );
    doc = record(&doc, Some(superseded));
    let current = generation_of(&doc);
    assert!(current > superseded);
    // `a`'s completion names its own execution: refused on the generation
    // even before the owner check, and either way it writes nothing.
    assert_eq!(
        apply(
            &doc,
            &settle_named(OperationKind::Restore, Some(a), superseded),
            t0()
        ),
        Err(Refusal::StaleGeneration {
            named: superseded,
            current
        })
    );
    // `b` naming the superseded generation is refused too.
    assert_eq!(
        apply(
            &doc,
            &settle_named(OperationKind::Restore, Some(b), superseded),
            t0()
        ),
        Err(Refusal::StaleGeneration {
            named: superseded,
            current
        })
    );
    let settled = step(
        &doc,
        &settle_named(OperationKind::Restore, Some(b), current),
    );
    assert_eq!(settled.document.lifecycle, live(L::Started));
    assert_eq!(settled.document.execution_generation, Some(current));
}

#[test]
fn a_completion_naming_a_newer_execution_catches_the_record_up() {
    // An old build claimed generation 7 the document never recorded.
    let owner = uuid::Uuid::from_u128(1);
    let mut doc = step(
        &settled_in(L::Suspended),
        &claim(OperationKind::Restore, owner),
    );
    doc = record(&doc, Some(1));
    assert!(generation_of(&doc) < 7);
    let settled = step(&doc, &settle_named(OperationKind::Restore, Some(owner), 7));
    assert_eq!(settled.document.execution_generation, Some(7));
    // And a document with no record takes the named one.
    let unrecorded = step(
        &settled_in(L::Suspended),
        &claim(OperationKind::Restore, owner),
    );
    let settled = step(
        &unrecorded,
        &settle_named(OperationKind::Restore, Some(owner), 4),
    );
    assert_eq!(settled.document.execution_generation, Some(4));
}

#[test]
fn a_deleted_sandbox_records_no_execution() {
    let doc = settled_in(L::Started);
    let deleted = Versioned {
        version: doc.version,
        document: SandboxDocument {
            lifecycle: StoredLifecycle::Deleted,
            ..doc.document
        },
    };
    assert_eq!(
        apply(
            &deleted,
            &Command::RecordExecution { recorded: Some(1) },
            t0()
        ),
        Err(Refusal::Tombstoned)
    );
}

#[test]
fn property_a_recorded_generation_is_past_everything_before_it() {
    for (_, _, doc) in reachable(6) {
        for prior in [None, Some(1), Some(doc.version.get() + 5)] {
            let doc = Versioned {
                version: doc.version,
                document: SandboxDocument {
                    execution_generation: prior,
                    ..doc.document.clone()
                },
            };
            for recorded in [None, Some(1), Some(doc.version.get() + 9)] {
                let Ok(Outcome::Write { document, .. }) =
                    apply(&doc, &Command::RecordExecution { recorded }, t0())
                else {
                    assert_eq!(doc.document.lifecycle, StoredLifecycle::Deleted);
                    continue;
                };
                let generation = document.execution_generation.expect("recorded");
                assert!(
                    recorded.is_none_or(|r| generation > r),
                    "{doc:?} {recorded:?}"
                );
                assert!(prior.is_none_or(|p| generation > p), "{doc:?} {recorded:?}");
                if recorded.is_some() || prior.is_some() {
                    let anchor = doc
                        .document
                        .operation
                        .as_ref()
                        .map_or(doc.version.next(), |op| op.epoch);
                    assert!(generation >= anchor.get(), "{doc:?} {recorded:?}");
                } else {
                    assert_eq!(generation, 1);
                }
                // Nothing else in the document moves.
                assert_eq!(
                    SandboxDocument {
                        execution_generation: prior,
                        ..document
                    },
                    doc.document
                );
            }
        }
    }
}
