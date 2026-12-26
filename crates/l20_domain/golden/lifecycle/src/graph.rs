//! Lifecycle operations as directed graphs of sub-operations.
//!
//! A high-level operation such as suspend sets off sub-operations on several
//! state machines: the sandbox row, the execution on the node, the local and
//! durable artifacts, the network slot, port exposure and facet delivery. Each
//! sub-operation drives one machine to one target, depends on earlier ones,
//! and declares what happens when it fails. The declaration is the point: a
//! failure policy lives on the edge, never in a sweeper that improvises one.
//!
//! [`OperationKind::spec`] returns each operation's [`OperationSpec`]: the
//! golden states it may start from, the transitional lifecycle the row holds
//! while it runs, the golden state it ends in, and its [`Step`]s.
//! [`OperationSpec::validate`] checks the structural rules every graph must
//! keep; the crate's tests run it over every operation.

use std::fmt;
use std::str::FromStr;

use pplx_space_sandbox_model::SandboxLifecycle;

/// A steady, known-good sandbox state. Every operation starts in one and ends
/// in one. [`GoldenState::Absent`] is the graph's name for no row, never a
/// stored lifecycle: a create starts there, and a delete, or a create's
/// rollback, ends there by deleting the row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GoldenState {
    Created,
    Started,
    Paused,
    Suspended,
    Stopped,
    Absent,
}

impl GoldenState {
    pub const ALL: &'static [Self] = &[
        Self::Created,
        Self::Started,
        Self::Paused,
        Self::Suspended,
        Self::Stopped,
        Self::Absent,
    ];

    /// The stored lifecycle that names this state, or `None` for
    /// [`GoldenState::Absent`], which has no row.
    pub const fn lifecycle(self) -> Option<SandboxLifecycle> {
        match self {
            Self::Created => Some(SandboxLifecycle::Created),
            Self::Started => Some(SandboxLifecycle::Started),
            Self::Paused => Some(SandboxLifecycle::Paused),
            Self::Suspended => Some(SandboxLifecycle::Suspended),
            Self::Stopped => Some(SandboxLifecycle::Stopped),
            Self::Absent => None,
        }
    }

    /// The golden state a stored lifecycle names, if it names one.
    pub const fn from_lifecycle(lifecycle: SandboxLifecycle) -> Option<Self> {
        match lifecycle {
            SandboxLifecycle::Created => Some(Self::Created),
            SandboxLifecycle::Started => Some(Self::Started),
            SandboxLifecycle::Paused => Some(Self::Paused),
            SandboxLifecycle::Suspended => Some(Self::Suspended),
            SandboxLifecycle::Stopped => Some(Self::Stopped),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Started => "started",
            Self::Paused => "paused",
            Self::Suspended => "suspended",
            Self::Stopped => "stopped",
            Self::Absent => "absent",
        }
    }
}

impl fmt::Display for GoldenState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A lifecycle operation that holds the lease while it runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OperationKind {
    /// Creates a sandbox where no row exists: the only operation whose
    /// origin is [`GoldenState::Absent`]. The statement that inserts the row
    /// opens it.
    Create,
    Start,
    Suspend,
    Restore,
    Resume,
    Pause,
    Stop,
    Delete,
}

impl OperationKind {
    pub const ALL: &'static [Self] = &[
        Self::Create,
        Self::Start,
        Self::Suspend,
        Self::Restore,
        Self::Resume,
        Self::Pause,
        Self::Stop,
        Self::Delete,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Create => "create",
            Self::Start => "start",
            Self::Suspend => "suspend",
            Self::Restore => "restore",
            Self::Resume => "resume",
            Self::Pause => "pause",
            Self::Stop => "stop",
            Self::Delete => "delete",
        }
    }

    /// The operation a `wake` resolves to from a stored lifecycle: wake
    /// accepts any valid start, resume or restore path. `None` when the
    /// sandbox is already started or the lifecycle has no wake path, so no
    /// operation opens.
    pub const fn for_wake(lifecycle: SandboxLifecycle) -> Option<Self> {
        match lifecycle {
            SandboxLifecycle::Created | SandboxLifecycle::Stopped => Some(Self::Start),
            SandboxLifecycle::Suspended => Some(Self::Restore),
            SandboxLifecycle::Paused => Some(Self::Resume),
            _ => None,
        }
    }

    /// The operation's graph and states.
    pub fn spec(self) -> &'static OperationSpec {
        match self {
            Self::Create => &CREATE,
            Self::Start => &START,
            Self::Suspend => &SUSPEND,
            Self::Restore => &RESTORE,
            Self::Resume => &RESUME,
            Self::Pause => &PAUSE,
            Self::Stop => &STOP,
            Self::Delete => &DELETE,
        }
    }
}

impl fmt::Display for OperationKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unknown lifecycle operation {0:?}")]
pub struct UnknownOperationKind(pub String);

impl FromStr for OperationKind {
    type Err = UnknownOperationKind;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .iter()
            .copied()
            .find(|kind| kind.as_str() == value)
            .ok_or_else(|| UnknownOperationKind(value.to_owned()))
    }
}

/// The state machine a sub-operation drives.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Machine {
    /// The control-plane sandbox row: desired state and lifecycle.
    Sandbox,
    /// The execution on its node: VM, pod and runtime.
    Execution,
    /// Local and durable snapshot artifacts.
    Artifact,
    NetworkSlot,
    PortExposure,
    /// Desired-state facets delivered to the node, such as auto-lifecycle.
    Facets,
}

/// How a step's parent waits on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Dependency {
    /// The operation can't advance past this step until it lands.
    Hard,
    /// Runs in parallel with its siblings; only their joint completion
    /// matters.
    Independent,
    /// The operation may report its user-visible state before this step
    /// lands, but the sandbox stays converging, not golden, until it does.
    AsyncWithDeadline,
}

/// What a failed step does. Declared per step, never improvised.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FailurePolicy {
    /// Retry until the operation's deadline.
    Retry,
    /// Undo completed steps and return to the origin state.
    Compensate,
    /// Accept a weaker state that is still legal, such as an only-copy local
    /// artifact that stays pinned.
    Degrade,
    /// Stop and hold the exact cell for an operator.
    Hold,
}

/// One sub-operation of an operation graph.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Step {
    pub id: &'static str,
    pub machine: Machine,
    /// The machine's target state, as that machine names it.
    pub target: &'static str,
    /// Steps that must land first.
    pub after: &'static [&'static str],
    pub dependency: Dependency,
    pub on_failure: FailurePolicy,
}

/// An operation's states and graph.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OperationSpec {
    pub kind: OperationKind,
    /// The golden states the operation may open from.
    pub origins: &'static [GoldenState],
    /// The lifecycle the row holds while the operation runs.
    pub transitional: SandboxLifecycle,
    pub target: GoldenState,
    pub steps: &'static [Step],
}

/// A structural rule an operation graph breaks.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum GraphError {
    #[error("{0}: has no steps")]
    Empty(OperationKind),
    #[error("{0}: the first step must open the sandbox machine with a compensating hard edge")]
    FirstStepNotOpen(OperationKind),
    #[error("{0}: step {1} is declared twice")]
    DuplicateStep(OperationKind, &'static str),
    #[error("{0}: step {1} depends on {2}, which is not an earlier step")]
    UnknownOrLaterDependency(OperationKind, &'static str, &'static str),
    #[error("{0}: step {1} has no dependency, but only the first step may be a root")]
    ExtraRoot(OperationKind, &'static str),
    #[error("{0}: hard or independent step {1} waits on asynchronous step {2}")]
    UserVisibleWaitsOnAsync(OperationKind, &'static str, &'static str),
    #[error("{0}: transitional lifecycle {1} is not a transient lifecycle")]
    TransitionalNotTransient(OperationKind, SandboxLifecycle),
    #[error("{0}: has no origin, or its target {1} is also an origin")]
    BadOriginTarget(OperationKind, GoldenState),
    #[error("{0}: only create starts at absent (no row), and create starts nowhere else")]
    AbsentOrigin(OperationKind),
}

impl OperationSpec {
    /// Checks the rules every graph keeps:
    ///
    /// - the first step opens the sandbox machine, on a hard edge that
    ///   compensates, so an operation that fails before doing anything else
    ///   can always return to its origin;
    /// - step ids are unique, and every dependency names an earlier step, so
    ///   the declaration order is a topological order and the graph is
    ///   acyclic;
    /// - only the first step is a root, so every step is reachable from it;
    /// - no hard or independent step waits on an asynchronous one, so the
    ///   user-visible state never waits on a background step;
    /// - the transitional lifecycle is transient, and the target is not an
    ///   origin;
    /// - [`GoldenState::Absent`] (no row) is an origin of create alone, and
    ///   create's only one: no other operation can open on a row that doesn't
    ///   exist, and a create that could open on an existing row would
    ///   overwrite it.
    pub fn validate(&self) -> Result<(), GraphError> {
        let kind = self.kind;
        let Some(first) = self.steps.first() else {
            return Err(GraphError::Empty(kind));
        };
        if first.machine != Machine::Sandbox
            || !first.after.is_empty()
            || first.dependency != Dependency::Hard
            || first.on_failure != FailurePolicy::Compensate
        {
            return Err(GraphError::FirstStepNotOpen(kind));
        }
        for (index, step) in self.steps.iter().enumerate() {
            let earlier = self.steps.get(..index).unwrap_or_default();
            if earlier.iter().any(|other| other.id == step.id) {
                return Err(GraphError::DuplicateStep(kind, step.id));
            }
            if index > 0 && step.after.is_empty() {
                return Err(GraphError::ExtraRoot(kind, step.id));
            }
            for dependency in step.after {
                let Some(parent) = earlier.iter().find(|other| other.id == *dependency) else {
                    return Err(GraphError::UnknownOrLaterDependency(
                        kind, step.id, dependency,
                    ));
                };
                if step.dependency != Dependency::AsyncWithDeadline
                    && parent.dependency == Dependency::AsyncWithDeadline
                {
                    return Err(GraphError::UserVisibleWaitsOnAsync(
                        kind, step.id, parent.id,
                    ));
                }
            }
        }
        if !self.transitional.is_transient() {
            return Err(GraphError::TransitionalNotTransient(
                kind,
                self.transitional,
            ));
        }
        if self.origins.is_empty() || self.origins.contains(&self.target) {
            return Err(GraphError::BadOriginTarget(kind, self.target));
        }
        let from_absent = self.origins.contains(&GoldenState::Absent);
        let only_absent = self.origins == [GoldenState::Absent];
        if from_absent != (kind == OperationKind::Create) || (from_absent && !only_absent) {
            return Err(GraphError::AbsentOrigin(kind));
        }
        Ok(())
    }

    /// Whether the operation may open from this stored lifecycle.
    pub fn opens_from(&self, lifecycle: SandboxLifecycle) -> bool {
        GoldenState::from_lifecycle(lifecycle).is_some_and(|state| self.origins.contains(&state))
    }

    /// Whether an expired operation whose facts still show its origin may be
    /// rolled back to it. True when the opening step compensates, which
    /// [`OperationSpec::validate`] requires of every graph; a graph that
    /// declared otherwise would hold instead.
    pub fn rolls_back(&self) -> bool {
        self.steps
            .first()
            .is_some_and(|step| step.on_failure == FailurePolicy::Compensate)
    }

    /// Whether rolling the operation back means deleting the sandbox: one
    /// that opened where no row existed has no state to return to, so its
    /// compensation deletes the row and tears down the pod, through delete's
    /// teardown and finalization. It runs once: a teardown that fails or
    /// outlasts its deadline holds the row for an operator, never moving it
    /// back to creating and never deleting a row a pod may still back.
    pub fn rolls_back_through_delete(&self) -> bool {
        self.rolls_back() && self.origins.contains(&GoldenState::Absent)
    }

    /// Whether the steps after the opening one include asynchronous work, so
    /// the user-visible end state comes before the golden one.
    pub fn has_async_tail(&self) -> bool {
        self.steps
            .iter()
            .any(|step| step.dependency == Dependency::AsyncWithDeadline)
    }
}

const fn step(
    id: &'static str,
    machine: Machine,
    target: &'static str,
    after: &'static [&'static str],
    dependency: Dependency,
    on_failure: FailurePolicy,
) -> Step {
    Step {
        id,
        machine,
        target,
        after,
        dependency,
        on_failure,
    }
}

use Dependency::{AsyncWithDeadline as Async, Hard, Independent};
use FailurePolicy::{Compensate, Degrade, Hold, Retry};

const ACTIVE_ORIGINS: &[GoldenState] = &[GoldenState::Started, GoldenState::Paused];

static SUSPEND: OperationSpec = OperationSpec {
    kind: OperationKind::Suspend,
    origins: ACTIVE_ORIGINS,
    transitional: SandboxLifecycle::Suspending,
    target: GoldenState::Suspended,
    steps: &[
        step(
            "open",
            Machine::Sandbox,
            "desired=suspended",
            &[],
            Hard,
            Compensate,
        ),
        step(
            "quiesce",
            Machine::Execution,
            "paused",
            &["open"],
            Hard,
            Compensate,
        ),
        step(
            "capture",
            Machine::Artifact,
            "local",
            &["quiesce"],
            Hard,
            Compensate,
        ),
        step(
            "release",
            Machine::Execution,
            "released",
            &["capture"],
            Hard,
            Retry,
        ),
        step(
            "slot",
            Machine::NetworkSlot,
            "released",
            &["release"],
            Independent,
            Retry,
        ),
        step(
            "exposure",
            Machine::PortExposure,
            "torn-down",
            &["release"],
            Independent,
            Retry,
        ),
        step(
            "upload",
            Machine::Artifact,
            "durable",
            &["capture"],
            Async,
            Degrade,
        ),
        step(
            "register",
            Machine::Artifact,
            "registered",
            &["upload"],
            Async,
            Retry,
        ),
        step(
            "facets",
            Machine::Facets,
            "suspended",
            &["release"],
            Async,
            Retry,
        ),
    ],
};

static RESTORE: OperationSpec = OperationSpec {
    kind: OperationKind::Restore,
    origins: &[GoldenState::Suspended],
    transitional: SandboxLifecycle::Restoring,
    target: GoldenState::Started,
    steps: &[
        step(
            "open",
            Machine::Sandbox,
            "desired=started",
            &[],
            Hard,
            Compensate,
        ),
        step(
            "slot",
            Machine::NetworkSlot,
            "bound",
            &["open"],
            Hard,
            Compensate,
        ),
        step("fetch", Machine::Artifact, "local", &["open"], Hard, Retry),
        step(
            "boot",
            Machine::Execution,
            "running",
            &["slot", "fetch"],
            Hard,
            Compensate,
        ),
        step(
            "exposure",
            Machine::PortExposure,
            "armed",
            &["boot"],
            Independent,
            Retry,
        ),
        step(
            "facets",
            Machine::Facets,
            "started",
            &["boot"],
            Async,
            Retry,
        ),
    ],
};

/// A plain create. The insert opens it (the row is born `creating` with the
/// operation open), claim and placement write under its epoch, and the
/// finalize that moves the row to `started` closes it. On any failure, the
/// API's own or the reconciler's takeover of an expired create, the rollback
/// deletes the row and tears down the pod through delete's teardown
/// ([`OperationSpec::rolls_back_through_delete`]); a teardown that fails
/// quarantines the row instead.
/// Pooled and restoring creates aren't this operation: they open `resume` and
/// `restore`.
static CREATE: OperationSpec = OperationSpec {
    kind: OperationKind::Create,
    origins: &[GoldenState::Absent],
    transitional: SandboxLifecycle::Creating,
    target: GoldenState::Started,
    steps: &[
        step("open", Machine::Sandbox, "creating", &[], Hard, Compensate),
        step(
            "claim",
            Machine::Execution,
            "claimed",
            &["open"],
            Hard,
            Compensate,
        ),
        step(
            "boot",
            Machine::Execution,
            "running",
            &["claim"],
            Hard,
            Compensate,
        ),
        step(
            "placement",
            Machine::Sandbox,
            "on_node",
            &["boot"],
            Hard,
            Compensate,
        ),
        step(
            "exposure",
            Machine::PortExposure,
            "armed",
            &["boot"],
            Independent,
            Retry,
        ),
        step(
            "facets",
            Machine::Facets,
            "started",
            &["boot"],
            Async,
            Retry,
        ),
    ],
};

static START: OperationSpec = OperationSpec {
    kind: OperationKind::Start,
    origins: &[GoldenState::Created, GoldenState::Stopped],
    transitional: SandboxLifecycle::Starting,
    target: GoldenState::Started,
    steps: &[
        step(
            "open",
            Machine::Sandbox,
            "desired=started",
            &[],
            Hard,
            Compensate,
        ),
        step(
            "slot",
            Machine::NetworkSlot,
            "bound",
            &["open"],
            Hard,
            Compensate,
        ),
        step(
            "boot",
            Machine::Execution,
            "running",
            &["slot"],
            Hard,
            Compensate,
        ),
        step(
            "exposure",
            Machine::PortExposure,
            "armed",
            &["boot"],
            Independent,
            Retry,
        ),
        step(
            "facets",
            Machine::Facets,
            "started",
            &["boot"],
            Async,
            Retry,
        ),
    ],
};

static RESUME: OperationSpec = OperationSpec {
    kind: OperationKind::Resume,
    origins: &[GoldenState::Paused],
    transitional: SandboxLifecycle::Resuming,
    target: GoldenState::Started,
    steps: &[
        step(
            "open",
            Machine::Sandbox,
            "desired=started",
            &[],
            Hard,
            Compensate,
        ),
        step(
            "resume",
            Machine::Execution,
            "running",
            &["open"],
            Hard,
            Compensate,
        ),
        step(
            "facets",
            Machine::Facets,
            "started",
            &["resume"],
            Async,
            Retry,
        ),
    ],
};

static PAUSE: OperationSpec = OperationSpec {
    kind: OperationKind::Pause,
    origins: &[GoldenState::Started],
    transitional: SandboxLifecycle::Pausing,
    target: GoldenState::Paused,
    steps: &[
        step(
            "open",
            Machine::Sandbox,
            "desired=paused",
            &[],
            Hard,
            Compensate,
        ),
        step(
            "pause",
            Machine::Execution,
            "paused",
            &["open"],
            Hard,
            Compensate,
        ),
        step(
            "facets",
            Machine::Facets,
            "paused",
            &["pause"],
            Async,
            Retry,
        ),
    ],
};

static STOP: OperationSpec = OperationSpec {
    kind: OperationKind::Stop,
    origins: ACTIVE_ORIGINS,
    transitional: SandboxLifecycle::Stopping,
    target: GoldenState::Stopped,
    steps: &[
        step(
            "open",
            Machine::Sandbox,
            "desired=stopped",
            &[],
            Hard,
            Compensate,
        ),
        step(
            "halt",
            Machine::Execution,
            "stopped",
            &["open"],
            Hard,
            Retry,
        ),
        step(
            "disk",
            Machine::Artifact,
            "local-disk",
            &["halt"],
            Hard,
            Degrade,
        ),
        step(
            "slot",
            Machine::NetworkSlot,
            "released",
            &["halt"],
            Independent,
            Retry,
        ),
        step(
            "exposure",
            Machine::PortExposure,
            "torn-down",
            &["halt"],
            Independent,
            Retry,
        ),
        step(
            "facets",
            Machine::Facets,
            "stopped",
            &["halt"],
            Async,
            Retry,
        ),
    ],
};

static DELETE: OperationSpec = OperationSpec {
    kind: OperationKind::Delete,
    origins: &[
        GoldenState::Created,
        GoldenState::Started,
        GoldenState::Paused,
        GoldenState::Suspended,
        GoldenState::Stopped,
    ],
    transitional: SandboxLifecycle::Deleting,
    target: GoldenState::Absent,
    steps: &[
        step("open", Machine::Sandbox, "deleting", &[], Hard, Compensate),
        step(
            "teardown",
            Machine::Execution,
            "absent",
            &["open"],
            Hard,
            Retry,
        ),
        step(
            "slot",
            Machine::NetworkSlot,
            "released",
            &["teardown"],
            Independent,
            Retry,
        ),
        step(
            "exposure",
            Machine::PortExposure,
            "torn-down",
            &["teardown"],
            Independent,
            Retry,
        ),
        step(
            "artifacts",
            Machine::Artifact,
            "deleted",
            &["teardown"],
            Hard,
            Retry,
        ),
        step(
            "finalize",
            Machine::Sandbox,
            "absent",
            &["artifacts", "slot", "exposure"],
            Hard,
            Hold,
        ),
    ],
};
