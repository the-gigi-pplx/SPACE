//! The admission gate: whether a request may run on a sandbox, read off the
//! operation graph.
//!
//! This completes G2's design: the graph is the admission gate. Each
//! operation's [`OperationSpec::origins`] are the golden states it opens
//! from, and its [`OperationSpec::target`] is where a repeat of it already
//! is. [`admit`] answers every lifecycle request from those and from what
//! the sandbox row shows ([`Facts`]), and [`admit_access`] answers the
//! data-plane requests (exec, connect, files, ports) and a snapshot (a
//! checkpoint or a rollback) from one table over the same facts.
//!
//! The answer is one of:
//!
//! - [`Admission::Allowed`]: the request opens its operation;
//! - [`Admission::Done`]: the sandbox already rests where the operation
//!   would take it, so a repeat succeeds without running;
//! - [`Admission::Busy`]: another operation is open, a hold is set, or the
//!   row holds a transitional lifecycle no operation guards; a retry may
//!   succeed (a hold's doesn't until an operator clears it);
//! - [`Admission::Invalid`]: the operation doesn't open from the lifecycle
//!   the row rests in, and no retry changes that;
//! - [`Admission::Gone`]: no live row has the ID, or a delete was accepted.
//!
//! Nothing here reads or writes anything. A caller answers from the row it
//! already read, or from the row a guarded write's refusal reads again, so
//! admission adds no statement of its own. The guarded writes stay as the
//! backstop, and the lifecycles they land on are [`guarded_open_from`]'s.

use pplx_space_sandbox_model::SandboxLifecycle;

use crate::graph::OperationKind;

#[cfg(test)]
mod tests;

/// What admission reads of a sandbox: its stored lifecycle, the operation
/// open on it, and whether a hold is set. All of it is on the `sandboxes`
/// row.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Facts {
    /// The stored lifecycle, or `None` when no live row has the ID (none,
    /// or a tombstone).
    pub lifecycle: Option<SandboxLifecycle>,
    /// The operation open on the row, if any.
    pub open: Option<OperationKind>,
    /// Whether an operator hold is set.
    pub held: bool,
    /// Whether the row reached `started` so recently that its guest may
    /// still be bringing its listeners back up, which only a data-plane
    /// access reads: an access then waits for it as for a start in flight.
    pub settling: bool,
}

impl Facts {
    /// A row in `lifecycle` with nothing open and no hold.
    pub const fn resting(lifecycle: SandboxLifecycle) -> Self {
        Self {
            lifecycle: Some(lifecycle),
            open: None,
            held: false,
            settling: false,
        }
    }
}

/// What makes a request [`Admission::Busy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Blocker {
    /// Another operation is open.
    Operation(OperationKind),
    /// An operator hold is set; only an operator clears it.
    Hold,
    /// The row holds a transitional lifecycle that no open operation
    /// guards (a checkpoint, or a writer that predates the lease): it's
    /// moving, and the classifier repairs it if it stays there.
    Converging(SandboxLifecycle),
}

/// The admission gate's answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admission {
    Allowed,
    Done,
    Busy(Blocker),
    Invalid,
    Gone,
}

/// A lifecycle request, as admission sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Request {
    /// One operation: a pause, a resume, a suspend, a stop or a kill, a
    /// delete.
    Op(OperationKind),
    /// A start or a restore: brings the sandbox up from wherever it rests,
    /// a stopped sandbox included.
    BringUp,
    /// A wake, explicit or implicit: brings the sandbox up, but not from
    /// stopped. A stopped sandbox is started, never woken.
    Wake,
}

impl Request {
    /// The operation whose graph admits this request on a row in
    /// `lifecycle`. A bring-up or a wake resolves through
    /// [`OperationKind::for_wake`]: a paused row's resume, a suspended
    /// row's restore, and for a bring-up a stopped row's start. Any other
    /// lifecycle resolves to the restore, whose graph answers the rest: a
    /// `restoring` row is its own retry, a started row is its target, and
    /// the others it doesn't open from.
    pub fn operation(self, lifecycle: SandboxLifecycle) -> OperationKind {
        match self {
            Self::Op(kind) => kind,
            Self::BringUp | Self::Wake => OperationKind::for_wake(lifecycle)
                .filter(|kind| self == Self::BringUp || *kind != OperationKind::Start)
                .unwrap_or(OperationKind::Restore),
        }
    }
}

/// The lifecycles `kind` opens from: its graph's origins, and its own
/// transitional lifecycle, which a retry of it finds after an attempt that
/// failed before its result.
pub fn opens_from(kind: OperationKind) -> Vec<SandboxLifecycle> {
    let spec = kind.spec();
    spec.origins
        .iter()
        .filter_map(|origin| origin.lifecycle())
        .chain(std::iter::once(spec.transitional))
        .collect()
}

/// The lifecycles a guarded open of `kind` before its node call lands on:
/// the ones it opens from ([`opens_from`]) and its target, where a repeat
/// runs to the node as it does on main, which answers it as done. On any
/// other lifecycle the open writes nothing, and the caller answers from
/// [`admit`] on the row as the refusal reads it. A teardown (stop, delete)
/// runs from more than its graph's origins, so its open isn't guarded.
pub fn guarded_open_from(kind: OperationKind) -> Vec<SandboxLifecycle> {
    let mut lifecycles = opens_from(kind);
    lifecycles.extend(kind.spec().target.lifecycle());
    lifecycles
}

/// Whether `request` may run on a sandbox whose row shows `facts`.
///
/// In order:
///
/// 1. No live row, a `deleting` row, or a delete open: [`Admission::Gone`].
/// 2. The row rests at the operation's target: [`Admission::Done`]. It
///    answers before what's open, as a repeat does on main, which has no
///    lease: the sandbox already is where the request asks.
/// 3. A hold: busy until an operator clears it.
/// 4. Another operation open: busy.
/// 5. A lifecycle the operation opens from ([`opens_from`]): allowed. A
///    delete is allowed on any live row and a stop on any but a legacy
///    `created` one, as on main, since they're how a row the graph can't
///    move (a `failed` one, one stuck converging) comes to rest.
/// 6. A transitional lifecycle nothing guards: busy, converging, unless it
///    settles where the request doesn't run either (a stop's `stopping`,
///    for a pause or a wake), which is [`Admission::Invalid`] now.
/// 7. Anything else: [`Admission::Invalid`].
pub fn admit(request: Request, facts: &Facts) -> Admission {
    let Some(lifecycle) = facts.lifecycle else {
        return Admission::Gone;
    };
    if lifecycle == SandboxLifecycle::Deleting || facts.open == Some(OperationKind::Delete) {
        return Admission::Gone;
    }
    let kind = request.operation(lifecycle);
    if kind.spec().target.lifecycle() == Some(lifecycle) {
        return Admission::Done;
    }
    if facts.held {
        return Admission::Busy(Blocker::Hold);
    }
    if let Some(open) = facts.open {
        return Admission::Busy(Blocker::Operation(open));
    }
    if tears_down_from(kind, lifecycle) || opens_from(kind).contains(&lifecycle) {
        return Admission::Allowed;
    }
    if lifecycle.is_transient() {
        return match converges_to(lifecycle) {
            Some(settled) if !runs_from(request, settled) => Admission::Invalid,
            _ => Admission::Busy(Blocker::Converging(lifecycle)),
        };
    }
    Admission::Invalid
}

/// Whether `kind` is a teardown that runs from `lifecycle` whatever its
/// graph's origins: a delete from any live lifecycle, and a stop from any
/// but a legacy `created` row, which has no runtime to stop. Both run from
/// anywhere on main, and they're how a row the graph can't move (a
/// `failed` one, or one stuck converging) comes to rest.
fn tears_down_from(kind: OperationKind, lifecycle: SandboxLifecycle) -> bool {
    match kind {
        OperationKind::Delete => true,
        OperationKind::Stop => lifecycle != SandboxLifecycle::Created,
        OperationKind::Create
        | OperationKind::Start
        | OperationKind::Suspend
        | OperationKind::Restore
        | OperationKind::Resume
        | OperationKind::Pause => false,
    }
}

/// Where a row in `lifecycle`, the transitional lifecycle of an operation
/// in the graph, settles when that operation completes: its target. `None`
/// for a transitional lifecycle no operation in the graph owns (a
/// checkpoint's, which returns the row to the lifecycle it left).
fn converges_to(lifecycle: SandboxLifecycle) -> Option<SandboxLifecycle> {
    OperationKind::ALL
        .iter()
        .map(|kind| kind.spec())
        .find(|spec| spec.transitional == lifecycle)
        .and_then(|spec| spec.target.lifecycle())
}

/// Whether `request` is done or allowed on a row resting in `lifecycle`.
fn runs_from(request: Request, lifecycle: SandboxLifecycle) -> bool {
    matches!(
        admit(request, &Facts::resting(lifecycle)),
        Admission::Allowed | Admission::Done
    )
}

/// A request that uses the sandbox without moving its lifecycle, or a
/// snapshot, which moves it and returns it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Access {
    /// A command or a process in the guest.
    Exec,
    /// A connect: the E2B connect and the guest daemon's access.
    Connect,
    /// A file read or write in the guest.
    Files,
    /// A port exposure.
    Ports,
    /// A checkpoint or a rollback: takes a snapshot of the guest or puts
    /// one back.
    Snapshot,
}

impl Access {
    pub const ALL: &'static [Self] = &[
        Self::Exec,
        Self::Connect,
        Self::Files,
        Self::Ports,
        Self::Snapshot,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Exec => "exec",
            Self::Connect => "connect",
            Self::Files => "files",
            Self::Ports => "ports",
            Self::Snapshot => "snapshot",
        }
    }

    /// Whether the access runs on a paused sandbox in place, without a
    /// wake: a snapshot works on a paused guest as it is.
    const fn runs_paused(self) -> bool {
        matches!(self, Self::Snapshot)
    }

    /// Whether the access may wake the sandbox to run: every one but a
    /// snapshot, which works on what's resident.
    const fn wakes(self) -> bool {
        !matches!(self, Self::Snapshot)
    }
}

/// [`admit_access`]'s answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessAdmission {
    /// The guest runs where the access needs it.
    Allowed,
    /// The access runs once a wake of this kind brings the sandbox up from
    /// where it rests or is landing (a pause or a suspend in flight); the
    /// wake is admitted as [`Request::Wake`] is, and the surface's wake
    /// policy decides whether it may wake at all.
    Wake(OperationKind),
    /// An operation that brings the sandbox up is in flight (a start, a
    /// resume, a restore), or a start the guest is still settling from: a
    /// retry runs once it lands. Carries the lifecycle, since a restore can
    /// still roll back.
    Converging(SandboxLifecycle),
    /// An operation the access neither waits for nor wakes from moves the
    /// row (a create, a stop, a checkpoint, or for an access that doesn't
    /// wake a pause or a suspend): the surface's own path answers.
    Transitioning(SandboxLifecycle),
    /// The sandbox rests where the access can't run and no operation brings
    /// it up on its own: stopped, failed or quarantined (and suspended, for
    /// an access that doesn't wake). The surface's own path answers (a
    /// stopped sandbox's dormant start, say, or its not-running refusal).
    AtRest(SandboxLifecycle),
    /// A legacy `created` row: a create that never finished, which no
    /// access may bring up.
    Invalid,
    Gone,
}

/// The per-state table of what an access answers on a sandbox whose row
/// shows `facts`. Only the lifecycle, a start still settling and an
/// accepted delete decide it: an access doesn't open an operation, so an
/// open one or a hold doesn't refuse it here (a wake it needs is admitted,
/// and refused, as a wake).
pub fn admit_access(access: Access, facts: &Facts) -> AccessAdmission {
    use SandboxLifecycle as L;
    let Some(lifecycle) = facts.lifecycle else {
        return AccessAdmission::Gone;
    };
    if lifecycle == L::Deleting || facts.open == Some(OperationKind::Delete) {
        return AccessAdmission::Gone;
    }
    match lifecycle {
        L::Started if facts.settling => AccessAdmission::Converging(lifecycle),
        L::Started => AccessAdmission::Allowed,
        L::Paused if access.runs_paused() => AccessAdmission::Allowed,
        L::Pausing | L::Paused if access.wakes() => AccessAdmission::Wake(OperationKind::Resume),
        L::Suspending | L::Suspended if access.wakes() => {
            AccessAdmission::Wake(OperationKind::Restore)
        }
        L::Starting | L::Resuming | L::Restoring => AccessAdmission::Converging(lifecycle),
        L::Created => AccessAdmission::Invalid,
        L::Creating | L::Pausing | L::Suspending | L::Stopping | L::Checkpointing => {
            AccessAdmission::Transitioning(lifecycle)
        }
        L::Paused | L::Suspended | L::Stopped | L::Quarantined | L::Failed => {
            AccessAdmission::AtRest(lifecycle)
        }
        L::Deleting => AccessAdmission::Gone,
    }
}
