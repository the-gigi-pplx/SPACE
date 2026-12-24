//! The golden-state cell a document is in, derived from the document alone.

use std::time::Duration;

use time::OffsetDateTime;

use crate::document::{
    DesiredState, DocumentVersion, OperationKind, SandboxDocument, StoredLifecycle,
};

/// Where a sandbox stands against its owner's desire.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Classification {
    /// Settled in the lifecycle its owner asked for, with no operation open.
    Golden,
    /// An operation is open and still inside its deadline.
    Converging {
        kind: OperationKind,
        epoch: DocumentVersion,
        deadline: OffsetDateTime,
    },
    /// Neither: the cell names what's wrong.
    Problem(ProblemCell),
}

impl Classification {
    /// The cell's snake_case name, for logs and metric labels.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Golden => "golden",
            Self::Converging { .. } => "converging",
            Self::Problem(cell) => cell.as_str(),
        }
    }
}

/// A named way a document falls short of golden.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProblemCell {
    /// An operation is open past its deadline.
    OperationOverdue {
        kind: OperationKind,
        epoch: DocumentVersion,
        overdue: Duration,
    },
    /// The lifecycle is transient but no operation is open: no writer owns
    /// finishing the move. A document only [`crate::apply`] wrote never gets
    /// here; a hand-edited or partly migrated one can.
    TransientWithoutOperation { lifecycle: StoredLifecycle },
    /// Settled, with no operation open, somewhere other than the owner asked
    /// for, and nothing is moving it.
    DesiredNotReached {
        desired: DesiredState,
        lifecycle: StoredLifecycle,
    },
    /// `failed` or `quarantined`: only an operator or a delete moves it.
    OperatorHold {
        lifecycle: StoredLifecycle,
        desired: DesiredState,
    },
    /// A schema this code doesn't read: held, never guessed at.
    UnknownSchema { schema: u32 },
}

impl ProblemCell {
    /// The cell's snake_case name, for logs and metric labels.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OperationOverdue { .. } => "operation_overdue",
            Self::TransientWithoutOperation { .. } => "transient_without_operation",
            Self::DesiredNotReached { .. } => "desired_not_reached",
            Self::OperatorHold { .. } => "operator_hold",
            Self::UnknownSchema { .. } => "unknown_schema",
        }
    }
}

/// The cell `doc` is in at `now`.
pub fn classify(doc: &SandboxDocument, now: OffsetDateTime) -> Classification {
    if doc.schema != SandboxDocument::SCHEMA {
        return Classification::Problem(ProblemCell::UnknownSchema { schema: doc.schema });
    }
    if doc.lifecycle.is_hold() {
        return Classification::Problem(ProblemCell::OperatorHold {
            lifecycle: doc.lifecycle,
            desired: doc.desired,
        });
    }
    if let Some(op) = &doc.operation {
        if now <= op.deadline {
            return Classification::Converging {
                kind: op.kind,
                epoch: op.epoch,
                deadline: op.deadline,
            };
        }
        let overdue = Duration::try_from(now - op.deadline).unwrap_or(Duration::ZERO);
        return Classification::Problem(ProblemCell::OperationOverdue {
            kind: op.kind,
            epoch: op.epoch,
            overdue,
        });
    }
    if doc.lifecycle.is_transient() {
        return Classification::Problem(ProblemCell::TransientWithoutOperation {
            lifecycle: doc.lifecycle,
        });
    }
    if doc.desired.lifecycle() == doc.lifecycle {
        return Classification::Golden;
    }
    Classification::Problem(ProblemCell::DesiredNotReached {
        desired: doc.desired,
        lifecycle: doc.lifecycle,
    })
}

#[cfg(test)]
mod tests;
