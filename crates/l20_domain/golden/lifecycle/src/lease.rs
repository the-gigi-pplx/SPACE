//! The lifecycle lease's vocabulary: the fencing epoch, the open operation it
//! guards, and how an operation ended.
//!
//! The lease is the operation, not a separate lock. Opening an operation is
//! one conditional write that bumps the sandbox's [`Epoch`] and records the
//! [`OpenOperation`]; closing it is a write that matches that epoch. An actor
//! that still holds an older epoch, because its operation expired and another
//! actor superseded it, can't close or extend anything: its writes match no
//! row.

use std::fmt;
use std::str::FromStr;

use pplx_space_sandbox_model::SandboxLifecycle;
use time::OffsetDateTime;

use crate::graph::OperationKind;

/// A sandbox's monotonic fencing epoch. Every opened operation and every
/// takeover bumps it, so a larger epoch always supersedes a smaller one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Epoch(i64);

impl Epoch {
    pub const fn new(value: i64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> i64 {
        self.0
    }

    /// The epoch the next conditional write on this lease produces.
    pub const fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }
}

impl fmt::Display for Epoch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// The operation a lease currently guards.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenOperation {
    pub kind: OperationKind,
    /// The epoch the current owner holds. A takeover bumps it without
    /// changing the kind, so the operation's origin and target stay known.
    pub epoch: Epoch,
    /// Who holds it: the actor that opened the operation, or the reconciler
    /// after a takeover.
    pub owner: String,
    /// The stored lifecycle the operation opened from.
    pub origin: SandboxLifecycle,
    pub opened_at: OffsetDateTime,
    pub deadline: OffsetDateTime,
    /// A suspend recorded its capture under this epoch: the node holds a
    /// local copy that may be the only one until the suspend is durable.
    pub captured: bool,
}

/// A sandbox's lease as the classifier sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseView {
    pub epoch: Epoch,
    pub open: Option<OpenOperation>,
    /// Set by a quarantine hold: an operator owns the cell, and no operation
    /// may open until the hold is cleared.
    pub hold: Option<String>,
}

/// How an operation ended. Stored as the lease's last outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Outcome {
    /// The opening actor finished and closed it under its own epoch.
    Completed,
    /// The opening actor's call failed; the actor closed it under its own
    /// epoch.
    Failed,
    /// The reconciler took an expired operation over and found the target
    /// state reached.
    Converged,
    /// The reconciler took an expired operation over and found the origin
    /// state still standing, so it closed the operation as never applied.
    RolledBack,
    /// The reconciler took an expired operation over, found neither state,
    /// and handed the cell to an operator.
    Quarantined,
}

impl Outcome {
    pub const ALL: &'static [Self] = &[
        Self::Completed,
        Self::Failed,
        Self::Converged,
        Self::RolledBack,
        Self::Quarantined,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Converged => "converged",
            Self::RolledBack => "rolled_back",
            Self::Quarantined => "quarantined",
        }
    }
}

impl fmt::Display for Outcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unknown lease outcome {0:?}")]
pub struct UnknownOutcome(pub String);

impl FromStr for Outcome {
    type Err = UnknownOutcome;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .iter()
            .copied()
            .find(|outcome| outcome.as_str() == value)
            .ok_or_else(|| UnknownOutcome(value.to_owned()))
    }
}

/// Why a lease write matched nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LeaseRefusal {
    /// Another operation is open; the caller must not run.
    #[error("operation {kind} is open at epoch {epoch}")]
    Busy { kind: OperationKind, epoch: Epoch },
    /// An operator hold blocks every new operation.
    #[error("the sandbox is held for an operator")]
    Held,
    /// The caller's epoch is no longer current: another actor superseded it.
    #[error("epoch {presented} is stale; the lease is at {current}")]
    Stale { presented: Epoch, current: Epoch },
    /// A takeover found the operation still within its deadline.
    #[error("the operation at epoch {epoch} hasn't expired")]
    NotExpired { epoch: Epoch },
}

/// A reference model of one sandbox's lease: the semantics the store's
/// conditional writes implement, as plain state transitions.
///
/// The store's tests replay schedules against both and compare, and this
/// crate's tests check the protocol's invariants on it under random
/// interleavings.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LeaseModel {
    pub epoch: i64,
    /// The open operation's kind, epoch and deadline.
    pub open: Option<(OperationKind, Epoch, OffsetDateTime)>,
    pub held: bool,
}

impl LeaseModel {
    /// Opens `kind`: refused while an operation is open or a hold is set,
    /// otherwise bumps the epoch and returns it.
    pub fn acquire(
        &mut self,
        kind: OperationKind,
        deadline: OffsetDateTime,
    ) -> Result<Epoch, LeaseRefusal> {
        if let Some((open, epoch, _)) = self.open {
            return Err(LeaseRefusal::Busy { kind: open, epoch });
        }
        if self.held {
            return Err(LeaseRefusal::Held);
        }
        self.epoch = self.epoch.saturating_add(1);
        let epoch = Epoch::new(self.epoch);
        self.open = Some((kind, epoch, deadline));
        Ok(epoch)
    }

    fn current(&self, presented: Epoch) -> Result<(), LeaseRefusal> {
        match self.open {
            Some((_, epoch, _)) if epoch == presented => Ok(()),
            _ => Err(LeaseRefusal::Stale {
                presented,
                current: Epoch::new(self.epoch),
            }),
        }
    }

    /// Closes the open operation, only under its current epoch.
    pub fn close(&mut self, presented: Epoch) -> Result<(), LeaseRefusal> {
        self.current(presented)?;
        self.open = None;
        Ok(())
    }

    /// Closes the open operation under its current epoch and sets a hold.
    pub fn quarantine(&mut self, presented: Epoch) -> Result<(), LeaseRefusal> {
        self.close(presented)?;
        self.held = true;
        Ok(())
    }

    /// Supersedes an expired operation: bumps the epoch, keeps the kind, and
    /// gives the new owner `deadline`. Only from the epoch the caller read.
    pub fn take_over(
        &mut self,
        expected: Epoch,
        now: OffsetDateTime,
        deadline: OffsetDateTime,
    ) -> Result<Epoch, LeaseRefusal> {
        self.current(expected)?;
        let Some((kind, _, old_deadline)) = self.open else {
            return Err(LeaseRefusal::Stale {
                presented: expected,
                current: Epoch::new(self.epoch),
            });
        };
        if now <= old_deadline {
            return Err(LeaseRefusal::NotExpired { epoch: expected });
        }
        self.epoch = self.epoch.saturating_add(1);
        let epoch = Epoch::new(self.epoch);
        self.open = Some((kind, epoch, deadline));
        Ok(epoch)
    }
}
