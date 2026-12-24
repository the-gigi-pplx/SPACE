//! The sandbox document and its parts.

use std::fmt;
use std::str::FromStr;
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::SandboxLifecycle;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use time::OffsetDateTime;
use uuid::Uuid;

/// A document's version. The first write stores version 1 and every later
/// write stores the version it read plus one, so a version names exactly one
/// write. An operation's epoch is the version of the write that opened it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DocumentVersion(u64);

impl DocumentVersion {
    /// The version a document's first write stores.
    pub const FIRST: Self = Self(1);

    /// The version `raw` names, or `None` for zero, which no write stores.
    pub const fn new(raw: u64) -> Option<Self> {
        if raw == 0 { None } else { Some(Self(raw)) }
    }

    /// The version as a number.
    pub const fn get(self) -> u64 {
        self.0
    }

    /// The version the next write after this one stores.
    #[must_use]
    pub const fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }
}

impl fmt::Display for DocumentVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "v{}", self.0)
    }
}

/// A document as read, with the version that write stored.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Versioned {
    pub version: DocumentVersion,
    pub document: SandboxDocument,
}

/// Where a sandbox is: a lifecycle `sandboxes.lifecycle` can hold, including
/// the `deleted` tombstone. Serialized as the column's string form.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum StoredLifecycle {
    Live(SandboxLifecycle),
    Deleted,
}

impl StoredLifecycle {
    /// Every value, live lifecycles in declaration order and then the
    /// tombstone.
    pub fn all() -> impl Iterator<Item = Self> {
        SandboxLifecycle::all()
            .iter()
            .copied()
            .map(Self::Live)
            .chain(std::iter::once(Self::Deleted))
    }

    /// The column's string form.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Live(lifecycle) => lifecycle.as_str(),
            Self::Deleted => "deleted",
        }
    }

    /// Whether an operation is in progress in this lifecycle.
    pub const fn is_transient(self) -> bool {
        match self {
            Self::Live(lifecycle) => lifecycle.is_transient(),
            Self::Deleted => false,
        }
    }

    /// Whether only an operator or a delete moves a sandbox out of it.
    pub const fn is_hold(self) -> bool {
        matches!(
            self,
            Self::Live(SandboxLifecycle::Failed | SandboxLifecycle::Quarantined)
        )
    }
}

impl fmt::Display for StoredLifecycle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A string that names no [`StoredLifecycle`].
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[error("unknown stored lifecycle '{value}'")]
pub struct StoredLifecycleParseError {
    pub value: String,
}

impl FromStr for StoredLifecycle {
    type Err = StoredLifecycleParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value == "deleted" {
            return Ok(Self::Deleted);
        }
        SandboxLifecycle::from_str(value)
            .map(Self::Live)
            .map_err(|_| StoredLifecycleParseError {
                value: value.to_owned(),
            })
    }
}

impl Serialize for StoredLifecycle {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for StoredLifecycle {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::from_str(&raw).map_err(serde::de::Error::custom)
    }
}

/// What the sandbox's owner last asked for. A sandbox whose settled
/// lifecycle matches it, with no operation open, is golden.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DesiredState {
    Created,
    Started,
    Paused,
    Suspended,
    Stopped,
    Deleted,
}

impl DesiredState {
    /// The settled lifecycle that satisfies this desire.
    pub const fn lifecycle(self) -> StoredLifecycle {
        match self {
            Self::Created => StoredLifecycle::Live(SandboxLifecycle::Created),
            Self::Started => StoredLifecycle::Live(SandboxLifecycle::Started),
            Self::Paused => StoredLifecycle::Live(SandboxLifecycle::Paused),
            Self::Suspended => StoredLifecycle::Live(SandboxLifecycle::Suspended),
            Self::Stopped => StoredLifecycle::Live(SandboxLifecycle::Stopped),
            Self::Deleted => StoredLifecycle::Deleted,
        }
    }

    /// The desire a settled lifecycle satisfies, or `None` for a transient
    /// lifecycle or an operator hold, which satisfy none.
    pub const fn satisfied_by(lifecycle: StoredLifecycle) -> Option<Self> {
        match lifecycle {
            StoredLifecycle::Live(SandboxLifecycle::Created) => Some(Self::Created),
            StoredLifecycle::Live(SandboxLifecycle::Started) => Some(Self::Started),
            StoredLifecycle::Live(SandboxLifecycle::Paused) => Some(Self::Paused),
            StoredLifecycle::Live(SandboxLifecycle::Suspended) => Some(Self::Suspended),
            StoredLifecycle::Live(SandboxLifecycle::Stopped) => Some(Self::Stopped),
            StoredLifecycle::Deleted => Some(Self::Deleted),
            StoredLifecycle::Live(_) => None,
        }
    }
}

/// A lifecycle operation: a move from a settled lifecycle, through one
/// transient lifecycle, to another settled one.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationKind {
    Create,
    Start,
    Stop,
    Pause,
    Resume,
    Suspend,
    Restore,
    Checkpoint,
    Delete,
}

impl OperationKind {
    /// Every kind, in declaration order.
    pub const fn all() -> &'static [Self] {
        &[
            Self::Create,
            Self::Start,
            Self::Stop,
            Self::Pause,
            Self::Resume,
            Self::Suspend,
            Self::Restore,
            Self::Checkpoint,
            Self::Delete,
        ]
    }

    /// The transient lifecycle the sandbox is in while the operation is open.
    pub const fn transient(self) -> SandboxLifecycle {
        match self {
            Self::Create => SandboxLifecycle::Creating,
            Self::Start => SandboxLifecycle::Starting,
            Self::Stop => SandboxLifecycle::Stopping,
            Self::Pause => SandboxLifecycle::Pausing,
            Self::Resume => SandboxLifecycle::Resuming,
            Self::Suspend => SandboxLifecycle::Suspending,
            Self::Restore => SandboxLifecycle::Restoring,
            Self::Checkpoint => SandboxLifecycle::Checkpointing,
            Self::Delete => SandboxLifecycle::Deleting,
        }
    }

    /// The operation a transient lifecycle belongs to; `None` for a settled
    /// lifecycle or an operator hold.
    pub const fn of_transient(lifecycle: SandboxLifecycle) -> Option<Self> {
        match lifecycle {
            SandboxLifecycle::Creating => Some(Self::Create),
            SandboxLifecycle::Starting => Some(Self::Start),
            SandboxLifecycle::Stopping => Some(Self::Stop),
            SandboxLifecycle::Pausing => Some(Self::Pause),
            SandboxLifecycle::Resuming => Some(Self::Resume),
            SandboxLifecycle::Suspending => Some(Self::Suspend),
            SandboxLifecycle::Restoring => Some(Self::Restore),
            SandboxLifecycle::Checkpointing => Some(Self::Checkpoint),
            SandboxLifecycle::Deleting => Some(Self::Delete),
            _ => None,
        }
    }

    /// The settled lifecycle a completed operation leaves the sandbox in.
    pub const fn target(self) -> StoredLifecycle {
        match self {
            Self::Create => StoredLifecycle::Live(SandboxLifecycle::Created),
            Self::Start | Self::Resume | Self::Restore | Self::Checkpoint => {
                StoredLifecycle::Live(SandboxLifecycle::Started)
            }
            Self::Stop => StoredLifecycle::Live(SandboxLifecycle::Stopped),
            Self::Pause => StoredLifecycle::Live(SandboxLifecycle::Paused),
            Self::Suspend => StoredLifecycle::Live(SandboxLifecycle::Suspended),
            Self::Delete => StoredLifecycle::Deleted,
        }
    }

    /// What opening the operation records as the owner's desire.
    pub const fn desired(self) -> DesiredState {
        match self {
            Self::Create => DesiredState::Created,
            Self::Start | Self::Resume | Self::Restore | Self::Checkpoint => DesiredState::Started,
            Self::Stop => DesiredState::Stopped,
            Self::Pause => DesiredState::Paused,
            Self::Suspend => DesiredState::Suspended,
            Self::Delete => DesiredState::Deleted,
        }
    }

    /// Whether the operation may open from `from`. Create opens only a new
    /// document ([`crate::transition::Command::Create`]); Delete opens from
    /// any live lifecycle, superseding an open operation.
    pub const fn opens_from(self, from: StoredLifecycle) -> bool {
        use SandboxLifecycle as L;
        let StoredLifecycle::Live(from) = from else {
            return false;
        };
        match self {
            Self::Create => false,
            Self::Start => matches!(from, L::Created | L::Stopped),
            Self::Stop => matches!(from, L::Started | L::Paused),
            Self::Pause => matches!(from, L::Started),
            Self::Resume => matches!(from, L::Paused),
            Self::Suspend => matches!(from, L::Started | L::Paused),
            Self::Restore => matches!(from, L::Suspended),
            Self::Checkpoint => matches!(from, L::Started),
            Self::Delete => true,
        }
    }

    /// Where completing the operation leaves the sandbox's node.
    pub const fn node_after(self) -> NodeAfter {
        match self {
            Self::Create | Self::Start | Self::Resume | Self::Restore => NodeAfter::Placed,
            Self::Stop | Self::Pause | Self::Checkpoint => NodeAfter::Kept,
            Self::Suspend | Self::Delete => NodeAfter::Cleared,
        }
    }

    /// The settled lifecycle giving up the operation returns the sandbox to,
    /// for a kind that opens from exactly one; `None` for one that opens
    /// from several (a revert couldn't tell which) or that has nothing to
    /// return to.
    pub const fn reverts_to(self) -> Option<StoredLifecycle> {
        match self {
            Self::Restore => Some(StoredLifecycle::Live(SandboxLifecycle::Suspended)),
            Self::Resume => Some(StoredLifecycle::Live(SandboxLifecycle::Paused)),
            Self::Pause | Self::Checkpoint => {
                Some(StoredLifecycle::Live(SandboxLifecycle::Started))
            }
            Self::Create | Self::Start | Self::Stop | Self::Suspend | Self::Delete => None,
        }
    }

    /// How long an operation of this kind may stay open before the document
    /// classifies as a problem. Prototype values, not measured ones.
    pub const fn default_deadline(self) -> Duration {
        match self {
            Self::Create | Self::Start => Duration::from_secs(120),
            Self::Stop | Self::Pause | Self::Resume => Duration::from_secs(60),
            Self::Suspend | Self::Restore | Self::Checkpoint | Self::Delete => {
                Duration::from_secs(300)
            }
        }
    }

    /// The kind's snake_case name, as serialized.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Create => "create",
            Self::Start => "start",
            Self::Stop => "stop",
            Self::Pause => "pause",
            Self::Resume => "resume",
            Self::Suspend => "suspend",
            Self::Restore => "restore",
            Self::Checkpoint => "checkpoint",
            Self::Delete => "delete",
        }
    }
}

/// Where a completed operation leaves the sandbox's node.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NodeAfter {
    /// On the node the completion reports, else the one it had.
    Placed,
    /// On the node it had: a paused VM, a stopped disk or a checkpointed
    /// sandbox stays resident.
    Kept,
    /// Off any node: a suspended sandbox lives in its snapshot.
    Cleared,
}

impl fmt::Display for OperationKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Who opened an operation, for logs and the census.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Actor {
    /// The owner, through the public API.
    User,
    /// The idle auto-lifecycle reconciler.
    IdleLifecycle,
    /// A node drain.
    Drain,
    /// A repair reconciler.
    Reconciler,
    /// The shadow follower, mirroring a legacy writer it cannot name.
    Shadow,
}

/// The one operation that may be moving the sandbox.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct OpenOperation {
    pub kind: OperationKind,
    /// The version of the write that opened it. Completing or failing the
    /// operation names it; a document whose operation carries another epoch
    /// refuses the write.
    pub epoch: DocumentVersion,
    pub actor: Actor,
    #[serde(with = "unix_micros")]
    pub opened_at: OffsetDateTime,
    #[serde(with = "unix_micros")]
    pub deadline: OffsetDateTime,
    /// Who holds the operation when it was claimed as a lease
    /// ([`crate::Command::Claim`]): only that holder may settle, release or
    /// revert it, and a claim past the deadline takes it over with a new
    /// holder. `None` for an operation any writer of its kind may settle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<Uuid>,
}

/// The sandbox aggregate.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SandboxDocument {
    /// The document's schema; [`SandboxDocument::SCHEMA`] for documents this
    /// code writes. A reader that meets a newer schema holds the sandbox
    /// rather than guessing ([`crate::ProblemCell::UnknownSchema`]).
    pub schema: u32,
    pub desired: DesiredState,
    pub lifecycle: StoredLifecycle,
    /// The node the sandbox runs on, when it runs on one.
    pub node: Option<NodeId>,
    pub operation: Option<OpenOperation>,
    /// When the lifecycle last changed.
    #[serde(with = "unix_micros")]
    pub lifecycle_changed_at: OffsetDateTime,
    /// The generation of the newest execution (the sandbox's runtime
    /// incarnation) the document recorded: the epoch of the operation that
    /// created it ([`SandboxDocument::next_execution_generation`]). `None`
    /// before the first, and in a document an older build wrote, which
    /// keeps the field when it rewrites the document.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_generation: Option<u64>,
}

impl SandboxDocument {
    /// The schema this code reads and writes.
    ///
    /// Compatibility rule: a new optional top-level field may ship under the
    /// same schema (older writers keep it; the store merges top-level keys).
    /// Any other change, a field inside a nested object included, bumps the
    /// schema, and older code holds documents in the new schema untouched.
    /// One exception, while this is a prototype with no older reader
    /// deployed: the operation's optional `owner`. Older code that rewrites
    /// the operation drops it, and the owner's settle is then refused, so
    /// the exception fails closed.
    pub const SCHEMA: u32 = 1;

    /// The generation a new execution takes when the write recording it
    /// stores `own_write`, given `recorded`, the highest generation the
    /// sandbox's execution rows hold (`None` for none).
    ///
    /// One clock: a new execution's generation is the epoch of the open
    /// operation that creates it (a restore, resume, start or create), or,
    /// with nothing open (a started sandbox's recovery), `own_write`. It
    /// never goes below one past `recorded` or past the document's own
    /// record, so it can't go backwards for a sandbox whose executions an
    /// older build numbered one by one, and a second execution in one
    /// operation (a reset claim) takes the next one up. A sandbox's first
    /// execution is 1, the creating write's version, which the generation-1
    /// rules (a fresh pod, the node's teardown protocol) read as "first".
    pub fn next_execution_generation(
        &self,
        own_write: DocumentVersion,
        recorded: Option<u64>,
    ) -> u64 {
        if recorded.is_none() && self.execution_generation.is_none() {
            return 1;
        }
        let anchor = self
            .operation
            .as_ref()
            .map_or(own_write, |op| op.epoch)
            .get();
        [recorded, self.execution_generation]
            .into_iter()
            .flatten()
            .map(|generation| generation.saturating_add(1))
            .fold(anchor, u64::max)
    }
}

/// `at` truncated to the microsecond, the precision a document stores and
/// Postgres `timestamptz` keeps. Every timestamp the transitions write goes
/// through this, so a document compares equal to itself after a round trip
/// through the store, and two source timestamps Postgres tells apart stay
/// apart.
pub fn to_document_precision(at: OffsetDateTime) -> OffsetDateTime {
    at - time::Duration::nanoseconds(i64::from(at.nanosecond() % 1_000))
}

/// `OffsetDateTime` as integer microseconds since the Unix epoch, which
/// `jsonb` stores exactly and Postgres can index or compare without parsing.
pub(crate) mod unix_micros {
    use serde::{Deserialize, Deserializer, Serializer};
    use time::OffsetDateTime;

    pub(crate) fn serialize<S: Serializer>(
        at: &OffsetDateTime,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let micros = at.unix_timestamp_nanos() / 1_000;
        let micros = i64::try_from(micros).map_err(serde::ser::Error::custom)?;
        serializer.serialize_i64(micros)
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<OffsetDateTime, D::Error> {
        let micros = i64::deserialize(deserializer)?;
        OffsetDateTime::from_unix_timestamp_nanos(i128::from(micros) * 1_000)
            .map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests;
