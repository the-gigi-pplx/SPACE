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
    /// converged, writing the row to `to` if it still holds the
    /// transitional lifecycle.
    Converge { epoch: Epoch, to: GoldenState },
    /// Take the expired operation over from `epoch`, then close it as never
    /// applied, writing the row back to `to` if it holds the transitional
    /// lifecycle.
    RollBack { epoch: Epoch, to: GoldenState },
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

/// Whether the facts show `state` landed: the row holds `state` or the
/// operation's transitional lifecycle (the row write may trail the node),
/// and the node agrees.
fn facts_show(state: GoldenState, transitional: SandboxLifecycle, facts: &Facts) -> bool {
    let StoredFact::Live(stored) = facts.stored else {
        return false;
    };
    let row_ok = stored == transitional || state.lifecycle() == Some(stored);
    row_ok && node_agrees(state, &facts.observed) == Agreement::Agrees
}

/// Whether the operation's own finalization landed: the row already holds
/// `target` and the node agrees. A transitional row isn't enough: the
/// operation's last steps (a suspend's committed snapshot, say) are only
/// evidenced by the owner's final row write, so converging from a
/// transitional row would skip them.
fn landed(target: GoldenState, facts: &Facts) -> bool {
    matches!(facts.stored, StoredFact::Live(stored) if target.lifecycle() == Some(stored))
        && node_agrees(target, &facts.observed) == Agreement::Agrees
}

/// The repair for an operation past its deadline, decided by its graph.
///
/// - The target landed (the row and the node both show it): converge, which
///   finalizes the lease. A delete's target has no row, and only the delete's
///   owner finalizes one, so a delete never converges here.
/// - The origin still stands and the graph's opening step compensates: roll
///   back to it.
/// - Otherwise: quarantine.
pub fn decide_expired(open: &OpenOperation, facts: &Facts) -> Repair {
    let spec = open.kind.spec();
    let epoch = open.epoch;
    if spec.target != GoldenState::Absent && landed(spec.target, facts) {
        return Repair::Converge {
            epoch,
            to: spec.target,
        };
    }
    if let Some(origin) = GoldenState::from_lifecycle(open.origin)
        && spec.rolls_back()
        && facts_show(origin, spec.transitional, facts)
    {
        return Repair::RollBack { epoch, to: origin };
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
