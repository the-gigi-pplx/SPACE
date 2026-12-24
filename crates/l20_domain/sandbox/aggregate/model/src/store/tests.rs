use std::collections::{BTreeMap, BTreeSet};

use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle as L};

use super::*;
use crate::classify::{Classification, classify};
use crate::document::{Actor, OperationKind, StoredLifecycle};
use crate::test_util::{XorShift, ready, t0};

const ATTEMPTS: u32 = 64;

fn begin(kind: OperationKind, actor: Actor) -> Command {
    Command::Begin {
        kind,
        actor,
        deadline: None,
    }
}

/// A store holding one sandbox, created and started on a node.
fn started() -> (MemoryDocumentStore, SandboxId, NodeId) {
    let store = MemoryDocumentStore::new();
    let id = SandboxId::new();
    let node = NodeId::new();
    let doc = SandboxDocument::creating(Actor::User, t0());
    assert_eq!(ready(store.create(id, &doc)), Ok(CreateOutcome::Created));
    let complete = |epoch| Command::Complete {
        epoch,
        node: Some(node),
        execution: None,
    };
    ready(drive(
        &store,
        id,
        &complete(DocumentVersion::FIRST),
        t0(),
        ATTEMPTS,
    ))
    .expect("created");
    let DriveOutcome::Written { version, .. } = ready(drive(
        &store,
        id,
        &begin(OperationKind::Start, Actor::User),
        t0(),
        ATTEMPTS,
    ))
    .expect("starts") else {
        panic!("start opens");
    };
    ready(drive(&store, id, &complete(version), t0(), ATTEMPTS)).expect("started");
    (store, id, node)
}

fn load(store: &MemoryDocumentStore, id: SandboxId) -> Versioned {
    ready(store.load(id)).expect("infallible").expect("stored")
}

#[test]
fn create_stores_once() {
    let store = MemoryDocumentStore::new();
    let id = SandboxId::new();
    let doc = SandboxDocument::creating(Actor::User, t0());
    assert_eq!(ready(store.create(id, &doc)), Ok(CreateOutcome::Created));
    let other = SandboxDocument::observed(StoredLifecycle::Live(L::Started), None, t0());
    assert_eq!(
        ready(store.create(id, &other)),
        Ok(CreateOutcome::Exists(Versioned {
            version: DocumentVersion::FIRST,
            document: doc,
        }))
    );
}

#[test]
fn a_stale_version_writer_is_rejected_with_the_current_version() {
    let (store, id, _) = started();
    let read = load(&store, id);
    let Ok(Outcome::Write { document, .. }) = apply(
        &read,
        &begin(OperationKind::Suspend, Actor::IdleLifecycle),
        t0(),
    ) else {
        panic!("suspend opens from started");
    };
    // Another writer gets in first.
    ready(drive(
        &store,
        id,
        &begin(OperationKind::Stop, Actor::User),
        t0(),
        ATTEMPTS,
    ))
    .expect("stop opens");
    assert_eq!(
        ready(store.compare_and_set(id, read.version, &document)),
        Ok(CasOutcome::Stale {
            current: Some(read.version.next()),
        })
    );
    let stored = load(&store, id);
    assert_eq!(
        stored.document.lifecycle,
        StoredLifecycle::Live(L::Stopping)
    );
    assert_eq!(
        ready(store.compare_and_set(SandboxId::new(), read.version, &document)),
        Ok(CasOutcome::Stale { current: None })
    );
}

#[test]
fn concurrent_actors_open_exactly_one_operation() {
    let (store, id, _) = started();
    let actors = [
        (OperationKind::Stop, Actor::User),
        (OperationKind::Suspend, Actor::IdleLifecycle),
        (OperationKind::Suspend, Actor::Drain),
        (OperationKind::Pause, Actor::User),
        (OperationKind::Checkpoint, Actor::Reconciler),
        (OperationKind::Stop, Actor::Drain),
        (OperationKind::Suspend, Actor::User),
        (OperationKind::Pause, Actor::Reconciler),
    ];
    let outcomes: Vec<_> = std::thread::scope(|scope| {
        let handles: Vec<_> = actors
            .iter()
            .map(|&(kind, actor)| {
                let store = &store;
                scope.spawn(move || {
                    ready(drive(store, id, &begin(kind, actor), t0(), ATTEMPTS))
                        .expect("no store error")
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().expect("joins"))
            .collect()
    });
    let written: Vec<_> = outcomes
        .iter()
        .filter_map(|o| match o {
            DriveOutcome::Written { document, .. } => document.operation.clone(),
            _ => None,
        })
        .collect();
    assert_eq!(written.len(), 1, "{outcomes:?}");
    let winner = &written[0];
    for outcome in &outcomes {
        match outcome {
            DriveOutcome::Written { .. } => {}
            DriveOutcome::Refused { refusal, .. } => assert_eq!(
                *refusal,
                Refusal::Busy {
                    open: winner.kind,
                    epoch: winner.epoch,
                }
            ),
            DriveOutcome::Unchanged { .. } => panic!("{outcome:?}"),
        }
    }
    assert_eq!(load(&store, id).document.operation.as_ref(), Some(winner));
}

#[test]
fn a_superseded_operation_cannot_complete() {
    let (store, id, node) = started();
    let DriveOutcome::Written {
        document: suspending,
        ..
    } = ready(drive(
        &store,
        id,
        &begin(OperationKind::Suspend, Actor::IdleLifecycle),
        t0(),
        ATTEMPTS,
    ))
    .expect("suspend opens")
    else {
        panic!("suspend opens");
    };
    let suspend_epoch = suspending.operation.expect("open").epoch;
    // The owner deletes while the suspend is still in flight.
    let DriveOutcome::Written { document, .. } = ready(drive(
        &store,
        id,
        &begin(OperationKind::Delete, Actor::User),
        t0(),
        ATTEMPTS,
    ))
    .expect("delete supersedes") else {
        panic!("delete supersedes");
    };
    let delete_epoch = document.operation.expect("open").epoch;
    // The suspend's worker comes back, re-reads and is refused.
    let late = ready(drive(
        &store,
        id,
        &Command::Complete {
            epoch: suspend_epoch,
            node: Some(node),
            execution: None,
        },
        t0(),
        ATTEMPTS,
    ))
    .expect("no store error");
    assert_eq!(
        late,
        DriveOutcome::Refused {
            refusal: Refusal::StaleEpoch {
                named: suspend_epoch,
                open: Some(delete_epoch),
            },
            version: load(&store, id).version,
            conflicts: 0,
        }
    );
    assert_eq!(
        load(&store, id).document.lifecycle,
        StoredLifecycle::Live(L::Deleting)
    );
}

#[test]
fn drive_reports_a_missing_document() {
    let store = MemoryDocumentStore::new();
    let id = SandboxId::new();
    let err = ready(drive(
        &store,
        id,
        &begin(OperationKind::Start, Actor::User),
        t0(),
        ATTEMPTS,
    ))
    .expect_err("missing");
    assert!(matches!(err, DriveError::Missing(missing) if missing == id));
}

/// One writer's read-decide-write, run a step at a time so the test picks
/// the interleaving.
struct Writer {
    command: Command,
    read: Option<Versioned>,
    done: bool,
}

/// Interleave writers' reads and compare-and-sets in the order `rng` picks,
/// and check that the version is the fence: every successful write is the
/// read version plus one, no two writes store the same version, and no
/// operation completes twice or after another write superseded it.
fn run_interleaving(seed: u64) {
    let (store, id, node) = started();
    let mut rng = XorShift::new(seed);
    let base = load(&store, id);
    let kinds = OperationKind::all();
    let mut writers: Vec<Writer> = (0..6)
        .map(|_| {
            let kind = kinds[rng.below(kinds.len())];
            Writer {
                command: begin(kind, Actor::User),
                read: None,
                done: false,
            }
        })
        .collect();
    let mut stored_versions = BTreeSet::from([base.version]);
    let mut completed_epochs = BTreeMap::new();
    let mut steps = 0;
    while writers.iter().any(|w| !w.done) && steps < 500 {
        steps += 1;
        let i = rng.below(writers.len());
        if writers[i].done {
            continue;
        }
        let Some(read) = writers[i].read.take() else {
            writers[i].read = Some(load(&store, id));
            continue;
        };
        let decided = apply(&read, &writers[i].command, t0());
        let Ok(Outcome::Write { document, .. }) = decided else {
            writers[i].done = true;
            continue;
        };
        match ready(store.compare_and_set(id, read.version, &document)).expect("infallible") {
            CasOutcome::Written(version) => {
                assert_eq!(version, read.version.next(), "seed {seed}");
                assert!(
                    stored_versions.insert(version),
                    "seed {seed}: {version} twice"
                );
                if let Command::Complete { epoch, .. } | Command::Fail { epoch } =
                    writers[i].command
                {
                    let prior = completed_epochs.insert(epoch, version);
                    assert_eq!(prior, None, "seed {seed}: {epoch} settled twice");
                    writers[i].done = true;
                } else if let Some(op) = &document.operation {
                    // An opener's worker finishes the operation it opened,
                    // or fails it, as its next write.
                    writers[i].command = if rng.below(4) == 0 {
                        Command::Fail { epoch: op.epoch }
                    } else {
                        Command::Complete {
                            epoch: op.epoch,
                            node: Some(node),
                            execution: None,
                        }
                    };
                }
            }
            CasOutcome::Stale { current } => {
                assert!(current > Some(read.version), "seed {seed}");
            }
        }
    }
    // Every settlement named the epoch open at the version it read.
    let last = load(&store, id);
    assert_eq!(
        last.version.get() - base.version.get(),
        u64::try_from(stored_versions.len() - 1).expect("fits"),
        "seed {seed}: versions are dense"
    );
    let class = classify(&last.document, t0());
    assert!(
        matches!(
            class,
            Classification::Golden | Classification::Converging { .. }
        ) || class.as_str() == "operator_hold",
        "seed {seed}: {class:?}"
    );
}

#[test]
fn property_interleaved_writers_are_fenced_by_the_version() {
    for seed in 0..2_000 {
        run_interleaving(seed);
    }
}

#[test]
fn observations_are_not_driven() {
    let (store, id, node) = started();
    let observe = Command::Observe {
        lifecycle: StoredLifecycle::Live(L::Stopped),
        node: Some(node),
        changed_at: t0(),
    };
    let error = ready(drive(&store, id, &observe, t0(), ATTEMPTS)).unwrap_err();
    assert!(matches!(error, DriveError::Observation), "{error}");
}
