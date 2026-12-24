//! Which lifecycle changes the aggregate's operations explain.
//!
//! The shadow follower sees legacy writers move `sandboxes.lifecycle` and
//! asks, for each move, whether some sequence of document transitions could
//! have made it. The answer sorts the legacy writers' edges into the ones the
//! aggregate models and the ones a migration would have to give an
//! operation of their own.

use pplx_space_sandbox_model::SandboxLifecycle;

use crate::document::{OperationKind, StoredLifecycle};

/// How the aggregate explains a lifecycle change `from -> to`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum EdgeKind {
    /// One document transition makes it: opening an operation, completing
    /// or failing one.
    Direct,
    /// Two transitions make it through a transient lifecycle the observer
    /// didn't see, such as `started -> stopped` through `stopping`.
    Skipped,
    /// A repair the aggregate allows only to a reconciler: into or out of
    /// an operator hold (`quarantined`, which no operation produces), or a
    /// settled lifecycle a crash left behind.
    Repair,
    /// A chain of transitions (repairs included) makes it through a settled
    /// lifecycle the observer didn't see, such as `starting -> stopping` through
    /// `started`. Polling snapshots can miss settled states as well as
    /// transient ones.
    Missed,
    /// No transition sequence the aggregate allows makes it.
    Illegal,
}

impl EdgeKind {
    /// The kind's snake_case name, for logs and metric labels.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::Skipped => "skipped",
            Self::Repair => "repair",
            Self::Missed => "missed",
            Self::Illegal => "illegal",
        }
    }
}

/// Whether one document transition moves the lifecycle from `from` to `to`.
pub fn is_direct(from: StoredLifecycle, to: StoredLifecycle) -> bool {
    if from == to {
        return true;
    }
    let opens = OperationKind::all()
        .iter()
        .any(|kind| kind.opens_from(from) && to == StoredLifecycle::Live(kind.transient()));
    if opens {
        return true;
    }
    let StoredLifecycle::Live(from_live) = from else {
        return false;
    };
    match OperationKind::of_transient(from_live) {
        // An open operation completes to its target, fails, or reverts.
        Some(kind) => {
            to == kind.target()
                || to == StoredLifecycle::Live(SandboxLifecycle::Failed)
                || kind.reverts_to() == Some(to)
        }
        None => false,
    }
}

/// Whether a reconciler's repair moves the lifecycle from `from` to `to`:
/// placing or releasing an operator hold, or failing or suspending a
/// settled sandbox whose runtime is gone. No operation quarantines, so
/// every move into `quarantined` is a repair, reported as unexplained.
pub fn is_repair(from: StoredLifecycle, to: StoredLifecycle) -> bool {
    use SandboxLifecycle as L;
    let (StoredLifecycle::Live(from), StoredLifecycle::Live(to)) = (from, to) else {
        return false;
    };
    if to == L::Quarantined {
        return from != L::Quarantined;
    }
    match from {
        L::Failed | L::Quarantined => matches!(to, L::Suspended | L::Stopped | L::Started),
        L::Started | L::Paused => matches!(to, L::Failed | L::Suspended | L::Stopped),
        _ => false,
    }
}

/// How the aggregate explains the change `from -> to`.
pub fn classify_edge(from: StoredLifecycle, to: StoredLifecycle) -> EdgeKind {
    if is_direct(from, to) {
        return EdgeKind::Direct;
    }
    let through_transient = StoredLifecycle::all()
        .filter(|mid| mid.is_transient())
        .any(|mid| is_direct(from, mid) && is_direct(mid, to));
    if through_transient {
        return EdgeKind::Skipped;
    }
    if is_repair(from, to) {
        return EdgeKind::Repair;
    }
    if reachable(from, to) {
        return EdgeKind::Missed;
    }
    EdgeKind::Illegal
}

/// Whether some chain of document transitions and repairs moves the
/// lifecycle from `from` to `to`.
fn reachable(from: StoredLifecycle, to: StoredLifecycle) -> bool {
    let mut seen = vec![from];
    let mut frontier = vec![from];
    while let Some(at) = frontier.pop() {
        for next in StoredLifecycle::all() {
            if !seen.contains(&next) && (is_direct(at, next) || is_repair(at, next)) {
                if next == to {
                    return true;
                }
                seen.push(next);
                frontier.push(next);
            }
        }
    }
    false
}

#[cfg(test)]
mod tests;
