//! The golden-state classifier.
//!
//! [`classify`] maps a sandbox's [`Facts`] to one [`Cell`]:
//!
//! - [`Cell::Golden`]: the row names a steady state, the node's report
//!   agrees, no operation is open and no hold is set;
//! - [`Cell::Converging`]: a legal, bounded deviation: an open operation
//!   within its deadline, node-report lag within its bound, or a transitional
//!   row an actor outside the lease wrote, within its bound;
//! - [`Cell::Problem`]: anything else, with the one [`Repair`] that owns it.
//!
//! Every problem cell maps to exactly one repair: a convergent action under a
//! taken-over epoch ([`Repair::Converge`], [`Repair::RollBack`],
//! [`Repair::RetryDelete`],
//! [`Repair::Quarantine`]) or an operator hold ([`Repair::OperatorHold`]).
//! Unknown facts never produce an action, only a hold.

use std::time::Duration;

use pplx_space_sandbox_model::SandboxLifecycle;
use time::OffsetDateTime;

use crate::graph::{GoldenState, OperationKind};
use crate::lease::{Epoch, LeaseView, OpenOperation};

/// What the control-plane row says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredFact {
    Live(SandboxLifecycle),
    /// The terminal delete tombstone.
    Tombstone,
    /// Text no lifecycle parses from.
    Unknown(String),
}

/// What the node last reported.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObservedFact {
    /// No node reports the sandbox.
    Absent,
    Reported(SandboxLifecycle),
    Unknown(String),
    /// A report from a node other than the sandbox's current placement (the
    /// source of a cross-node move, say), any report once the sandbox has
    /// no placement, or, for an expired operation, a report older than its
    /// deadline (which may predate the operation's effect). It's evidence of
    /// nothing about the placed runtime, so it never agrees with a state,
    /// and an expired operation waits for a fresh report from the current
    /// placement, up to the lag bound, before a repair reads it.
    Stale,
}

impl ObservedFact {
    /// Parses a node-reported status; `None` is [`ObservedFact::Absent`].
    pub fn parse(status: Option<&str>) -> Self {
        match status {
            None => Self::Absent,
            Some(text) => match text.trim().to_ascii_lowercase().parse() {
                Ok(lifecycle) => Self::Reported(lifecycle),
                Err(_) => Self::Unknown(text.to_owned()),
            },
        }
    }
}

/// One sandbox's facts across the layers the prototype reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Facts {
    pub stored: StoredFact,
    pub lifecycle_changed_at: OffsetDateTime,
    pub observed: ObservedFact,
    /// `None` when no actor ever opened an operation on the sandbox.
    pub lease: Option<LeaseView>,
}

/// How long each legal deviation may last.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bounds {
    /// How long a node report may disagree with a steady row after its last
    /// lifecycle change.
    pub lag: Duration,
    /// How long a transitional row that no lease guards may stand.
    pub untracked_transition: Duration,
}

impl Default for Bounds {
    fn default() -> Self {
        Self {
            lag: Duration::from_secs(60),
            untracked_transition: Duration::from_secs(600),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Cell {
    Golden(GoldenState),
    Converging(Converging),
    Problem(Problem),
}

impl Cell {
    /// A short, stable label for census counts and logs.
    pub fn label(&self) -> &'static str {
        match self {
            Self::Golden(_) => "golden",
            Self::Converging(_) => "converging",
            Self::Problem(_) => "problem",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Converging {
    Operation {
        kind: OperationKind,
        epoch: Epoch,
        deadline: OffsetDateTime,
    },
    Lag {
        state: GoldenState,
        until: OffsetDateTime,
    },
    UntrackedTransition {
        lifecycle: SandboxLifecycle,
        until: OffsetDateTime,
    },
    /// An expired operation whose only node report is [`ObservedFact::Stale`]:
    /// no repair until the current placement reports, or `until`.
    AwaitingReport {
        kind: OperationKind,
        epoch: Epoch,
        until: OffsetDateTime,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Problem {
    pub kind: ProblemKind,
    pub repair: Repair,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProblemKind {
    OperationExpired {
        kind: OperationKind,
        epoch: Epoch,
        deadline: OffsetDateTime,
    },
    Diverged {
        stored: GoldenState,
        observed: ObservedFact,
    },
    StuckTransition(SandboxLifecycle),
    TerminalLifecycle(SandboxLifecycle),
    Held(String),
    UnknownFact(String),
}

/// The one owned repair for a problem cell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Repair {
    /// Take the expired operation over from `epoch`, then close it as
    /// converged while the row still holds `to`.
    Converge { epoch: Epoch, to: GoldenState },
    /// Take the expired operation over from `epoch`, then close it as never
    /// applied while the row still holds `to`.
    RollBack { epoch: Epoch, to: GoldenState },
    /// Take the expired delete over from `epoch` and run its teardown and
    /// finalization again: its mark is durable, so the row only moves on to
    /// being deleted. A delete still failing past its retry window is
    /// quarantined.
    RetryDelete { epoch: Epoch },
    /// Take the expired create over from `epoch`, mark its `creating` row
    /// `deleting`, and run delete's teardown and finalization once, which
    /// deletes the row and tears down the pod: an unfinished create holds
    /// nothing a user owns yet, so its rollback is the delete its graph names
    /// ([`crate::graph::OperationSpec::rolls_back_through_delete`]). A
    /// teardown that fails or outlasts its deadline quarantines the row.
    DiscardCreate { epoch: Epoch },
    /// Take the expired operation over from `epoch`, then close it and set a
    /// hold for an operator.
    Quarantine { epoch: Epoch },
    /// No automatic action: an operator, or the owner of an existing
    /// mechanism, owns the cell.
    OperatorHold,
}

impl Repair {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Converge { .. } => "converge",
            Self::RollBack { .. } => "roll_back",
            Self::RetryDelete { .. } => "retry_delete",
            Self::DiscardCreate { .. } => "discard_create",
            Self::Quarantine { .. } => "quarantine",
            Self::OperatorHold => "operator_hold",
        }
    }
}

/// Whether a node report agrees with a steady state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Agreement {
    Agrees,
    Disagrees,
    Unknown,
}

/// Whether `observed` agrees with `state`. A state that releases the
/// execution (suspended, stopped, created, absent) agrees with no report as
/// well as with its own; a running state needs its own report.
pub fn node_agrees(state: GoldenState, observed: &ObservedFact) -> Agreement {
    let reported = match observed {
        ObservedFact::Unknown(_) => return Agreement::Unknown,
        ObservedFact::Stale => return Agreement::Disagrees,
        ObservedFact::Absent => None,
        ObservedFact::Reported(lifecycle) => Some(*lifecycle),
    };
    let agrees = match (state, reported) {
        (GoldenState::Started | GoldenState::Paused, None) => false,
        (GoldenState::Absent, None) => true,
        (GoldenState::Absent, Some(_)) => false,
        (_, None) => true,
        (state, Some(lifecycle)) => state.lifecycle() == Some(lifecycle),
    };
    if agrees {
        Agreement::Agrees
    } else {
        Agreement::Disagrees
    }
}

fn after(at: OffsetDateTime, bound: Duration) -> OffsetDateTime {
    let bound = time::Duration::try_from(bound).unwrap_or(time::Duration::MAX);
    at.saturating_add(bound)
}

/// Whether the row already holds the golden `state` and the node agrees.
///
/// A transitional row is never enough, in either direction. Moving it
/// forward would skip the operation's last steps (a suspend's committed
/// snapshot is only evidenced by the owner's final write), and moving it back
/// can undo durable side effects the row doesn't show (a suspend's artifact
/// committed while the row still says `suspending`, a restore's source
/// window). Only the operation's owner, or its existing compensation, knows
/// those, so a transitional row quarantines.
fn rests_at(state: GoldenState, facts: &Facts) -> bool {
    matches!(facts.stored, StoredFact::Live(stored) if state.lifecycle() == Some(stored))
        && node_agrees(state, &facts.observed) == Agreement::Agrees
}

/// The repair for an operation past its deadline, decided by its graph.
///
/// A converge or a roll back doesn't write the sandbox row; both only
/// finalize the lease.
///
/// - The row and the node rest at the target (the owner finished but never
///   closed): converge. A delete's target has no row, and only the delete's
///   owner finalizes one, so a delete never converges here.
/// - They still rest at the origin (nothing happened, or the owner's own
///   compensation already ran) and the graph's opening step compensates: roll
///   back.
/// - A create whose row is still `creating`: its graph rolls back through
///   delete, so discard it. Its teardown reads no report, as a marked
///   delete's doesn't: it removes whatever runs.
/// - A delete whose row is `deleting`: its mark is durable and its teardown
///   steps retry, so retry the teardown and finalization (the reconciler
///   quarantines one still failing past its retry window).
/// - Otherwise, including every other transitional row: quarantine.
pub fn decide_expired(open: &OpenOperation, facts: &Facts) -> Repair {
    let spec = open.kind.spec();
    let epoch = open.epoch;
    if spec.target != GoldenState::Absent && rests_at(spec.target, facts) {
        return Repair::Converge {
            epoch,
            to: spec.target,
        };
    }
    if let Some(origin) = GoldenState::from_lifecycle(open.origin)
        && spec.rolls_back()
        && rests_at(origin, facts)
    {
        return Repair::RollBack { epoch, to: origin };
    }
    if spec.rolls_back_through_delete() && facts.stored == StoredFact::Live(spec.transitional) {
        return Repair::DiscardCreate { epoch };
    }
    if open.kind == OperationKind::Delete
        && facts.stored == StoredFact::Live(SandboxLifecycle::Deleting)
    {
        return Repair::RetryDelete { epoch };
    }
    Repair::Quarantine { epoch }
}

fn hold(kind: ProblemKind) -> Cell {
    Cell::Problem(Problem {
        kind,
        repair: Repair::OperatorHold,
    })
}

/// Classifies one sandbox at `now`.
pub fn classify(facts: &Facts, now: OffsetDateTime, bounds: Bounds) -> Cell {
    if let Some(lease) = &facts.lease {
        if let Some(reason) = &lease.hold {
            return hold(ProblemKind::Held(reason.clone()));
        }
        if let Some(open) = &lease.open {
            if now <= open.deadline {
                return Cell::Converging(Converging::Operation {
                    kind: open.kind,
                    epoch: open.epoch,
                    deadline: open.deadline,
                });
            }
            let until = after(open.deadline, bounds.lag);
            if facts.observed == ObservedFact::Stale && now <= until {
                return Cell::Converging(Converging::AwaitingReport {
                    kind: open.kind,
                    epoch: open.epoch,
                    until,
                });
            }
            return Cell::Problem(Problem {
                kind: ProblemKind::OperationExpired {
                    kind: open.kind,
                    epoch: open.epoch,
                    deadline: open.deadline,
                },
                repair: decide_expired(open, facts),
            });
        }
    }
    let state = match &facts.stored {
        StoredFact::Tombstone => GoldenState::Absent,
        StoredFact::Unknown(text) => return hold(ProblemKind::UnknownFact(text.clone())),
        StoredFact::Live(lifecycle) => match GoldenState::from_lifecycle(*lifecycle) {
            Some(state) => state,
            None => return classify_unguarded(*lifecycle, facts, now, bounds),
        },
    };
    match node_agrees(state, &facts.observed) {
        Agreement::Agrees => Cell::Golden(state),
        Agreement::Unknown => hold(ProblemKind::UnknownFact(format!("{:?}", facts.observed))),
        Agreement::Disagrees => {
            let until = after(facts.lifecycle_changed_at, bounds.lag);
            if now <= until {
                Cell::Converging(Converging::Lag { state, until })
            } else {
                hold(ProblemKind::Diverged {
                    stored: state,
                    observed: facts.observed.clone(),
                })
            }
        }
    }
}

/// A non-golden row with no open operation: a transition no lease guards
/// (legal for a bounded time while the actors that predate the lease
/// finish), or a terminal lifecycle.
fn classify_unguarded(
    lifecycle: SandboxLifecycle,
    facts: &Facts,
    now: OffsetDateTime,
    bounds: Bounds,
) -> Cell {
    if lifecycle.is_transient() {
        let until = after(facts.lifecycle_changed_at, bounds.untracked_transition);
        return if now <= until {
            Cell::Converging(Converging::UntrackedTransition { lifecycle, until })
        } else {
            hold(ProblemKind::StuckTransition(lifecycle))
        };
    }
    hold(ProblemKind::TerminalLifecycle(lifecycle))
}
