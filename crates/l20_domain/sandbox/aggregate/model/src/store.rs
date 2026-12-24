//! Where documents live, and the read-decide-write loop over it.
//!
//! [`SandboxDocumentStore`] is the whole storage contract: create a document
//! at version 1, read it with its version, and replace it only if its version
//! is still the one read. A backend needs nothing else, so any store with a
//! conditional write (a Postgres row, a key-value store's CAS, an object
//! store's conditional put) can hold the aggregate.

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::{Mutex, PoisonError};

use pplx_space_sandbox_model::SandboxId;
use time::OffsetDateTime;

use crate::document::{DocumentVersion, SandboxDocument, Versioned};
use crate::transition::{Command, ObservedEdge, Outcome, Refusal, apply};

/// What [`SandboxDocumentStore::create`] did.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CreateOutcome {
    /// Stored at [`DocumentVersion::FIRST`].
    Created,
    /// A document already exists for the sandbox; it is left as it is.
    Exists(Versioned),
}

/// What [`SandboxDocumentStore::compare_and_set`] did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CasOutcome {
    /// Stored at this version, the expected one plus one.
    Written(DocumentVersion),
    /// The stored version isn't the expected one (`current`), or there is
    /// no document (`None`). Nothing was written.
    Stale { current: Option<DocumentVersion> },
}

/// A store of sandbox documents, keyed by sandbox.
pub trait SandboxDocumentStore: Sync {
    type Error: std::error::Error + Send + Sync + 'static;

    /// Store `document` at version 1 unless the sandbox has one.
    fn create(
        &self,
        id: SandboxId,
        document: &SandboxDocument,
    ) -> impl Future<Output = Result<CreateOutcome, Self::Error>> + Send;

    /// The sandbox's document and its version, or `None`.
    fn load(
        &self,
        id: SandboxId,
    ) -> impl Future<Output = Result<Option<Versioned>, Self::Error>> + Send;

    /// Replace the sandbox's document with `document` if its version is
    /// still `expected`.
    fn compare_and_set(
        &self,
        id: SandboxId,
        expected: DocumentVersion,
        document: &SandboxDocument,
    ) -> impl Future<Output = Result<CasOutcome, Self::Error>> + Send;
}

/// What [`drive`] did. Every variant carries how many compare-and-sets it
/// lost before the outcome.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DriveOutcome {
    Written {
        version: DocumentVersion,
        document: SandboxDocument,
        edge: Option<ObservedEdge>,
        conflicts: u32,
    },
    Unchanged {
        version: DocumentVersion,
        conflicts: u32,
    },
    /// The command doesn't apply to the document at `version`. After a lost
    /// compare-and-set this is the stale writer's answer: re-decided on the
    /// fresh document, its command no longer applies.
    Refused {
        refusal: Refusal,
        version: DocumentVersion,
        conflicts: u32,
    },
}

/// Why [`drive`] stopped without an outcome.
#[derive(Debug, thiserror::Error)]
pub enum DriveError<E: std::error::Error + 'static> {
    #[error("no document for sandbox {0}")]
    Missing(SandboxId),
    #[error("lost {attempts} compare-and-sets in a row")]
    Exhausted { attempts: u32 },
    /// An observation can't be retried blindly: replayed on a newer
    /// document it could overwrite a newer observation. Observers re-read
    /// their source after each load instead, as the shadow follower does.
    #[error("observations aren't driven; re-read the source after each load")]
    Observation,
    #[error(transparent)]
    Store(E),
}

/// Read the sandbox's document, apply `command` and write the result back by
/// compare-and-set, re-reading and re-applying after each lost
/// compare-and-set, at most `max_attempts` times.
///
/// # Errors
///
/// [`DriveError::Missing`] when the sandbox has no document,
/// [`DriveError::Exhausted`] after `max_attempts` lost compare-and-sets,
/// [`DriveError::Observation`] for a [`Command::Observe`], and the store's
/// error.
pub async fn drive<S: SandboxDocumentStore>(
    store: &S,
    id: SandboxId,
    command: &Command,
    now: OffsetDateTime,
    max_attempts: u32,
) -> Result<DriveOutcome, DriveError<S::Error>> {
    if matches!(command, Command::Observe { .. }) {
        return Err(DriveError::Observation);
    }
    let mut conflicts = 0;
    while conflicts < max_attempts {
        let current = store
            .load(id)
            .await
            .map_err(DriveError::Store)?
            .ok_or(DriveError::Missing(id))?;
        let (document, edge) = match apply(&current, command, now) {
            Ok(Outcome::Write { document, edge }) => (document, edge),
            Ok(Outcome::Unchanged) => {
                return Ok(DriveOutcome::Unchanged {
                    version: current.version,
                    conflicts,
                });
            }
            Err(refusal) => {
                return Ok(DriveOutcome::Refused {
                    refusal,
                    version: current.version,
                    conflicts,
                });
            }
        };
        match store
            .compare_and_set(id, current.version, &document)
            .await
            .map_err(DriveError::Store)?
        {
            CasOutcome::Written(version) => {
                return Ok(DriveOutcome::Written {
                    version,
                    document,
                    edge,
                    conflicts,
                });
            }
            CasOutcome::Stale { current: Some(_) } => conflicts += 1,
            CasOutcome::Stale { current: None } => return Err(DriveError::Missing(id)),
        }
    }
    Err(DriveError::Exhausted {
        attempts: max_attempts,
    })
}

/// Documents in process memory, for tests and examples.
#[derive(Debug, Default)]
pub struct MemoryDocumentStore {
    documents: Mutex<HashMap<SandboxId, Versioned>>,
}

impl MemoryDocumentStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn with<T>(&self, f: impl FnOnce(&mut HashMap<SandboxId, Versioned>) -> T) -> T {
        let mut documents = self
            .documents
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        f(&mut documents)
    }
}

impl SandboxDocumentStore for MemoryDocumentStore {
    type Error = Infallible;

    async fn create(
        &self,
        id: SandboxId,
        document: &SandboxDocument,
    ) -> Result<CreateOutcome, Infallible> {
        Ok(self.with(|documents| match documents.get(&id) {
            Some(existing) => CreateOutcome::Exists(existing.clone()),
            None => {
                documents.insert(
                    id,
                    Versioned {
                        version: DocumentVersion::FIRST,
                        document: document.clone(),
                    },
                );
                CreateOutcome::Created
            }
        }))
    }

    async fn load(&self, id: SandboxId) -> Result<Option<Versioned>, Infallible> {
        Ok(self.with(|documents| documents.get(&id).cloned()))
    }

    async fn compare_and_set(
        &self,
        id: SandboxId,
        expected: DocumentVersion,
        document: &SandboxDocument,
    ) -> Result<CasOutcome, Infallible> {
        Ok(self.with(|documents| match documents.get_mut(&id) {
            Some(stored) if stored.version == expected => {
                stored.version = expected.next();
                stored.document = document.clone();
                CasOutcome::Written(stored.version)
            }
            Some(stored) => CasOutcome::Stale {
                current: Some(stored.version),
            },
            None => CasOutcome::Stale { current: None },
        }))
    }
}

#[cfg(test)]
mod tests;
