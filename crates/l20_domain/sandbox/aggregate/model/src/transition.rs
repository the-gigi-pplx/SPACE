//! Lifecycle operations as document transitions.
//!
//! [`apply`] is the only way a document changes: it takes the document as
//! read, with its version, and a [`Command`], and returns the document to
//! write back by compare-and-set on that version, or why the command doesn't
//! apply. It is pure, so a writer that loses the compare-and-set re-reads and
//! applies the same command to the fresh document, where it may now be
//! refused: that re-decision is what fences a stale writer.

use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::SandboxLifecycle;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::document::{
    Actor, DesiredState, DocumentVersion, NodeAfter, OpenOperation, OperationKind, SandboxDocument,
    StoredLifecycle, Versioned, to_document_precision,
};
use crate::lifecycle_graph::{EdgeKind, classify_edge};

/// A request to change a document.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Command {
    /// Open an operation. Records the owner's new desire and moves the
    /// sandbox into the operation's transient lifecycle; the write's version
    /// becomes the operation's epoch. Delete supersedes an open operation;
    /// any other kind is refused while one is open.
    Begin {
        kind: OperationKind,
        actor: Actor,
        /// How long the operation may stay open; the kind's default when
        /// `None`.
        deadline: Option<Duration>,
    },
    /// Complete the operation opened at `epoch`, settling the sandbox in the
    /// operation's target lifecycle. `node` is where a placing operation left
    /// the sandbox; a non-placing operation clears the node.
    Complete {
        epoch: DocumentVersion,
        node: Option<NodeId>,
        /// The generation of the execution the operation finished, when
        /// the writer knows it: one older than the document's record is a
        /// stale writer's and is refused ([`Refusal::StaleGeneration`]); a
        /// newer one (an execution an older build claimed) catches the
        /// record up.
        execution: Option<u64>,
    },
    /// Fail the operation opened at `epoch`: the sandbox moves to `failed`,
    /// an operator hold.
    Fail { epoch: DocumentVersion },
    /// Open an operation as a lease `owner` holds until `deadline` from now,
    /// as [`Command::Begin`] opens one, or take over an open operation of
    /// the same kind whose deadline has passed or that no owner holds (one
    /// a legacy writer opened or moved, whose liveness the caller judges
    /// from the legacy row's own lease). A takeover re-stamps the
    /// operation with this write's epoch, the new owner and a new deadline,
    /// so the previous owner's settle, release or revert is refused.
    Claim {
        kind: OperationKind,
        actor: Actor,
        owner: Uuid,
        deadline: Duration,
    },
    /// Complete the open operation of `kind`, settling the sandbox in the
    /// kind's target lifecycle; `owner` must hold it (`None` settles only an
    /// unowned operation). Unlike
    /// [`Command::Complete`] this names the operation rather than its epoch,
    /// so an observation that re-stamped the epoch (a node change) doesn't
    /// fence it. Without an owner, a document already settled in the target
    /// with nothing open is unchanged, so a retried settle is idempotent.
    Settle {
        kind: OperationKind,
        owner: Option<Uuid>,
        node: Option<NodeId>,
        /// As [`Command::Complete`]'s.
        execution: Option<u64>,
    },
    /// Record a new execution of the sandbox, at the generation
    /// [`SandboxDocument::next_execution_generation`] gives this write, with
    /// `recorded` the highest generation the execution rows already hold.
    /// The caller projects the execution row at that generation in the same
    /// transaction. The record is a write inside the open operation, so it
    /// fences an epoch-named [`Command::Complete`] or [`Command::Fail`] as
    /// any write does: an operation that records an execution finishes by
    /// [`Command::Settle`], as the enforce slice's owned operations do.
    RecordExecution { recorded: Option<u64> },
    /// End the lease on the open operation `owner` holds, leaving it open
    /// with its deadline at now so the next claim takes it over.
    Release { owner: Uuid },
    /// Give up the open operation of `kind` held by `owner` (`None` for an
    /// unowned one):
    /// the sandbox goes back to the lifecycle the kind opens from
    /// ([`OperationKind::reverts_to`]).
    Revert {
        kind: OperationKind,
        owner: Option<Uuid>,
    },
    /// Mirror a lifecycle a legacy writer stored. Always applies to a
    /// document of this schema; the outcome reports how the aggregate
    /// explains the change ([`EdgeKind`]).
    Observe {
        lifecycle: StoredLifecycle,
        node: Option<NodeId>,
        changed_at: OffsetDateTime,
    },
}

/// What a command does to a document.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Outcome {
    /// Write `document` back at the read version plus one.
    Write {
        document: SandboxDocument,
        /// For an observation that moved the lifecycle: the change and how
        /// the aggregate explains it.
        edge: Option<ObservedEdge>,
    },
    /// The document already says what the command would make it say; write
    /// nothing.
    Unchanged,
}

/// A lifecycle change an observation mirrored.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct ObservedEdge {
    pub from: StoredLifecycle,
    pub to: StoredLifecycle,
    pub kind: EdgeKind,
}

/// Why a command doesn't apply to the document as read.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum Refusal {
    #[error("the sandbox is deleted")]
    Tombstoned,
    #[error("a {open} operation opened at {epoch} is still open")]
    Busy {
        open: OperationKind,
        epoch: DocumentVersion,
    },
    #[error("a {kind} operation doesn't open from {lifecycle}")]
    NotFrom {
        kind: OperationKind,
        lifecycle: StoredLifecycle,
    },
    /// The writer's epoch no longer names the open operation: something else
    /// wrote the document after the operation opened.
    #[error("epoch {named} is stale; the open operation's epoch is {open:?}")]
    StaleEpoch {
        named: DocumentVersion,
        open: Option<DocumentVersion>,
    },
    #[error("document schema {schema} is newer than this code's")]
    UnknownSchema { schema: u32 },
    /// The open operation isn't one (of `kind`, when named) that the writer
    /// holds.
    #[error("no {kind:?} operation the writer holds is open (open: {open:?})")]
    NotHeld {
        kind: Option<OperationKind>,
        open: Option<OperationKind>,
    },
    /// A revert of a kind that opens from more than one lifecycle.
    #[error("a {kind} operation has no single lifecycle to revert to")]
    NoRevert { kind: OperationKind },
    /// The writer names an execution older than the newest one the
    /// document recorded: its execution was superseded.
    #[error("execution generation {named} is stale; the document's is {current}")]
    StaleGeneration { named: u64, current: u64 },
    /// The begin's deadline lies past the last instant a document can hold.
    #[error("a deadline {deadline:?} from now can't be represented")]
    DeadlineOutOfRange { deadline: Duration },
}

impl SandboxDocument {
    /// The document the create path writes first: a Create operation open
    /// at [`DocumentVersion::FIRST`].
    pub fn creating(actor: Actor, now: OffsetDateTime) -> Self {
        let now = to_document_precision(now);
        let kind = OperationKind::Create;
        Self {
            schema: Self::SCHEMA,
            desired: kind.desired(),
            lifecycle: StoredLifecycle::Live(kind.transient()),
            node: None,
            operation: Some(OpenOperation {
                kind,
                epoch: DocumentVersion::FIRST,
                actor,
                opened_at: now,
                deadline: now + kind.default_deadline(),
                owner: None,
            }),
            lifecycle_changed_at: now,
            execution_generation: None,
        }
    }

    /// The document the shadow follower writes first for a sandbox a legacy
    /// writer already holds in `lifecycle`.
    pub fn observed(
        lifecycle: StoredLifecycle,
        node: Option<NodeId>,
        changed_at: OffsetDateTime,
    ) -> Self {
        let changed_at = to_document_precision(changed_at);
        Self {
            schema: Self::SCHEMA,
            desired: desired_for(lifecycle, DesiredState::Created),
            lifecycle,
            node,
            operation: shadow_operation(lifecycle, None, DocumentVersion::FIRST, changed_at),
            lifecycle_changed_at: changed_at,
            execution_generation: None,
        }
    }
}

/// Apply `command` to `current`, as of `now`.
///
/// # Errors
///
/// The [`Refusal`] that says why the command doesn't apply to the document
/// as read.
pub fn apply(
    current: &Versioned,
    command: &Command,
    now: OffsetDateTime,
) -> Result<Outcome, Refusal> {
    let doc = &current.document;
    if doc.schema != SandboxDocument::SCHEMA {
        return Err(Refusal::UnknownSchema { schema: doc.schema });
    }
    let next_epoch = current.version.next();
    let now = to_document_precision(now);
    match *command {
        Command::Begin {
            kind,
            actor,
            deadline,
        } => begin(doc, kind, actor, deadline, next_epoch, now),
        Command::Complete {
            epoch,
            node,
            execution,
        } => {
            let op = open_at(current, epoch)?;
            let execution_generation = finished_execution(doc, execution)?;
            let node = match op.kind.node_after() {
                NodeAfter::Placed => node.or(doc.node),
                NodeAfter::Kept => doc.node,
                NodeAfter::Cleared => None,
            };
            Ok(write(SandboxDocument {
                lifecycle: op.kind.target(),
                node,
                operation: None,
                lifecycle_changed_at: now,
                execution_generation,
                ..doc.clone()
            }))
        }
        Command::Claim {
            kind,
            actor,
            owner,
            deadline,
        } => claim(doc, kind, actor, owner, deadline, next_epoch, now),
        Command::Settle {
            kind,
            owner,
            node,
            execution,
        } => settle(doc, kind, owner, node, execution, now),
        Command::RecordExecution { recorded } => {
            if doc.lifecycle == StoredLifecycle::Deleted {
                return Err(Refusal::Tombstoned);
            }
            Ok(write(SandboxDocument {
                execution_generation: Some(doc.next_execution_generation(next_epoch, recorded)),
                ..doc.clone()
            }))
        }
        Command::Release { owner } => {
            let op = held(doc, None, Some(owner))?;
            if op.deadline <= now {
                return Ok(Outcome::Unchanged);
            }
            Ok(write(SandboxDocument {
                operation: Some(OpenOperation {
                    epoch: next_epoch,
                    deadline: now,
                    ..op.clone()
                }),
                ..doc.clone()
            }))
        }
        Command::Revert { kind, owner } => {
            held(doc, Some(kind), owner)?;
            let back = kind.reverts_to().ok_or(Refusal::NoRevert { kind })?;
            Ok(write(SandboxDocument {
                desired: desired_for(back, doc.desired),
                lifecycle: back,
                operation: None,
                lifecycle_changed_at: now,
                ..doc.clone()
            }))
        }
        Command::Fail { epoch } => {
            open_at(current, epoch)?;
            Ok(write(SandboxDocument {
                lifecycle: StoredLifecycle::Live(SandboxLifecycle::Failed),
                operation: None,
                lifecycle_changed_at: now,
                ..doc.clone()
            }))
        }
        Command::Observe {
            lifecycle,
            node,
            changed_at,
        } => observe(doc, lifecycle, node, changed_at, next_epoch),
    }
}

fn begin(
    doc: &SandboxDocument,
    kind: OperationKind,
    actor: Actor,
    deadline: Option<Duration>,
    epoch: DocumentVersion,
    now: OffsetDateTime,
) -> Result<Outcome, Refusal> {
    if doc.lifecycle == StoredLifecycle::Deleted {
        return Err(Refusal::Tombstoned);
    }
    if let Some(open) = &doc.operation {
        // Delete supersedes any other operation; the superseded one's epoch
        // no longer names the open operation, so its completion is refused.
        if kind != OperationKind::Delete || open.kind == OperationKind::Delete {
            return Err(Refusal::Busy {
                open: open.kind,
                epoch: open.epoch,
            });
        }
    } else if !kind.opens_from(doc.lifecycle) {
        return Err(Refusal::NotFrom {
            kind,
            lifecycle: doc.lifecycle,
        });
    }
    let deadline = deadline.unwrap_or_else(|| kind.default_deadline());
    let due = time::Duration::try_from(deadline)
        .ok()
        .and_then(|d| now.checked_add(d))
        .ok_or(Refusal::DeadlineOutOfRange { deadline })?;
    Ok(write(SandboxDocument {
        desired: kind.desired(),
        lifecycle: StoredLifecycle::Live(kind.transient()),
        operation: Some(OpenOperation {
            kind,
            epoch,
            actor,
            opened_at: now,
            deadline: to_document_precision(due),
            owner: None,
        }),
        lifecycle_changed_at: now,
        ..doc.clone()
    }))
}

/// Open `kind` as a lease, or take over an expired one of the same kind.
fn claim(
    doc: &SandboxDocument,
    kind: OperationKind,
    actor: Actor,
    owner: Uuid,
    deadline: Duration,
    epoch: DocumentVersion,
    now: OffsetDateTime,
) -> Result<Outcome, Refusal> {
    let due = time::Duration::try_from(deadline)
        .ok()
        .and_then(|d| now.checked_add(d))
        .ok_or(Refusal::DeadlineOutOfRange { deadline })?;
    let due = to_document_precision(due);
    match &doc.operation {
        Some(open) if open.kind == kind && (open.deadline <= now || open.owner.is_none()) => {
            Ok(write(SandboxDocument {
                operation: Some(OpenOperation {
                    epoch,
                    actor,
                    deadline: due,
                    owner: Some(owner),
                    ..open.clone()
                }),
                ..doc.clone()
            }))
        }
        Some(open) => Err(Refusal::Busy {
            open: open.kind,
            epoch: open.epoch,
        }),
        None => {
            let Outcome::Write { mut document, edge } =
                begin(doc, kind, actor, Some(deadline), epoch, now)?
            else {
                unreachable!("a begin writes");
            };
            if let Some(op) = &mut document.operation {
                op.owner = Some(owner);
            }
            Ok(Outcome::Write { document, edge })
        }
    }
}

/// Complete the open operation of `kind` that `owner` holds.
fn settle(
    doc: &SandboxDocument,
    kind: OperationKind,
    owner: Option<Uuid>,
    node: Option<NodeId>,
    execution: Option<u64>,
    now: OffsetDateTime,
) -> Result<Outcome, Refusal> {
    if doc.operation.is_none() && owner.is_none() && doc.lifecycle == kind.target() {
        return Ok(Outcome::Unchanged);
    }
    let execution_generation = finished_execution(doc, execution)?;
    held(doc, Some(kind), owner)?;
    let node = match kind.node_after() {
        NodeAfter::Placed => node.or(doc.node),
        NodeAfter::Kept => doc.node,
        NodeAfter::Cleared => None,
    };
    Ok(write(SandboxDocument {
        lifecycle: kind.target(),
        node,
        operation: None,
        lifecycle_changed_at: now,
        execution_generation,
        ..doc.clone()
    }))
}

/// The document's execution record after an operation finished `named`:
/// refused when `named` is older than the record (a superseded execution's
/// writer), else the newer of the two.
fn finished_execution(doc: &SandboxDocument, named: Option<u64>) -> Result<Option<u64>, Refusal> {
    match (named, doc.execution_generation) {
        (Some(named), Some(current)) if named < current => {
            Err(Refusal::StaleGeneration { named, current })
        }
        (Some(named), current) => Ok(Some(current.map_or(named, |current| current.max(named)))),
        (None, current) => Ok(current),
    }
}

/// The open operation, when it is of `kind` (any kind when `None`) and
/// `owner` holds it: an owned operation only for its owner, and an unowned
/// one only for a command without an owner.
fn held(
    doc: &SandboxDocument,
    kind: Option<OperationKind>,
    owner: Option<Uuid>,
) -> Result<&OpenOperation, Refusal> {
    match &doc.operation {
        Some(op) if kind.is_none_or(|kind| op.kind == kind) && op.owner == owner => Ok(op),
        open => Err(Refusal::NotHeld {
            kind,
            open: open.as_ref().map(|op| op.kind),
        }),
    }
}

/// The open operation, when `epoch` names it and nothing has written the
/// document since: the named epoch must be both the open operation's and
/// the version read. Every transition that keeps an operation open re-stamps
/// its epoch, so the two agree unless a write bypassed the transitions (a
/// raw compare-and-set of an unchanged document, say), and that write
/// fences the operation too.
fn open_at(current: &Versioned, epoch: DocumentVersion) -> Result<&OpenOperation, Refusal> {
    match &current.document.operation {
        Some(op) if op.epoch == epoch && current.version == epoch => Ok(op),
        open => Err(Refusal::StaleEpoch {
            named: epoch,
            open: open.as_ref().map(|op| op.epoch),
        }),
    }
}

/// Mirror what a legacy writer stored. The caller orders observations: it
/// reads the source after the document, so the write that commits last saw
/// the freshest source (see the shadow follower). The source's lifecycle
/// timestamp isn't a revision (the legacy trigger stamps the transaction's
/// start, and node-only changes don't touch it), so it's used only to spot
/// re-entry: a different timestamp, earlier or later, on an unchanged
/// lifecycle means the sandbox left and re-entered it between
/// observations, so its operation, if any, is a new one.
fn observe(
    doc: &SandboxDocument,
    lifecycle: StoredLifecycle,
    node: Option<NodeId>,
    changed_at: OffsetDateTime,
    epoch: DocumentVersion,
) -> Result<Outcome, Refusal> {
    let changed_at = to_document_precision(changed_at);
    let moved = doc.lifecycle != lifecycle;
    let reentered = !moved && changed_at != doc.lifecycle_changed_at;
    if !moved && !reentered && doc.node == node {
        return Ok(Outcome::Unchanged);
    }
    let edge = moved.then(|| ObservedEdge {
        from: doc.lifecycle,
        to: lifecycle,
        kind: classify_edge(doc.lifecycle, lifecycle),
    });
    let kept = (!moved && !reentered)
        .then_some(doc.operation.as_ref())
        .flatten();
    Ok(Outcome::Write {
        document: SandboxDocument {
            desired: desired_for(lifecycle, doc.desired),
            lifecycle,
            node,
            operation: shadow_operation(lifecycle, kept, epoch, changed_at),
            lifecycle_changed_at: changed_at,
            ..doc.clone()
        },
        edge,
    })
}

/// The desire a legacy writer's lifecycle implies: a transient lifecycle's
/// target, a settled lifecycle itself, and for an operator hold the desire
/// it had before.
fn desired_for(lifecycle: StoredLifecycle, before: DesiredState) -> DesiredState {
    if let StoredLifecycle::Live(live) = lifecycle
        && let Some(kind) = OperationKind::of_transient(live)
    {
        return kind.desired();
    }
    DesiredState::satisfied_by(lifecycle).unwrap_or(before)
}

/// The operation a mirrored lifecycle implies: the one already open when the
/// lifecycle didn't move, re-stamped with this write's `epoch` so the write
/// fences its old holders; a new one at `epoch` for a transient lifecycle
/// the sandbox just entered; none for a settled lifecycle.
fn shadow_operation(
    lifecycle: StoredLifecycle,
    kept: Option<&OpenOperation>,
    epoch: DocumentVersion,
    changed_at: OffsetDateTime,
) -> Option<OpenOperation> {
    let StoredLifecycle::Live(live) = lifecycle else {
        return None;
    };
    let kind = OperationKind::of_transient(live)?;
    if let Some(kept) = kept.filter(|op| op.kind == kind) {
        return Some(OpenOperation {
            epoch,
            ..kept.clone()
        });
    }
    Some(OpenOperation {
        kind,
        epoch,
        actor: Actor::Shadow,
        opened_at: changed_at,
        deadline: changed_at + kind.default_deadline(),
        owner: None,
    })
}

fn write(document: SandboxDocument) -> Outcome {
    Outcome::Write {
        document,
        edge: None,
    }
}

#[cfg(test)]
mod tests;
