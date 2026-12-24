//! The sandbox as one versioned document: a prototype of the "sandbox
//! aggregate" architecture (`docs/transmuter/c2-sandbox-aggregate/README.md`).
//!
//! A [`SandboxDocument`] holds everything that decides a sandbox's lifecycle:
//! what its owner asked for ([`DesiredState`]), where it is
//! ([`StoredLifecycle`] and its node) and the one operation that may be moving
//! it ([`OpenOperation`]). The store keeps one row per sandbox with a
//! [`DocumentVersion`] that every write bumps, and writes only by
//! compare-and-set on that version ([`SandboxDocumentStore`]).
//!
//! The version is also the fencing epoch. An operation opened by the write
//! that produced version `n` carries epoch `n`; completing it is a write that
//! names that epoch. Any later write that keeps the operation open (an
//! observation) re-stamps it with that write's version, and one that closes
//! or supersedes it drops it, so once anything else has written the document
//! the completion is refused by [`transition::apply`] even when it retries on the
//! fresh version, so there is no separate lease token to keep in step.
//!
//! [`classify`] derives the golden-state cell from the document alone:
//! golden, converging until a deadline, or a named problem.
//!
//! Nothing here does I/O. The Postgres backend lives in
//! `pplx-space-sandbox-aggregate-store`; [`store::MemoryDocumentStore`] is the
//! in-process backend the tests here race against.

pub mod classify;
pub mod document;
pub mod lifecycle_graph;
pub mod store;
pub mod transition;

#[cfg(test)]
mod test_util;

pub use classify::{Classification, ProblemCell, classify};
pub use document::{
    Actor, DesiredState, DocumentVersion, NodeAfter, OpenOperation, OperationKind, SandboxDocument,
    StoredLifecycle, Versioned, to_document_precision,
};
pub use lifecycle_graph::EdgeKind;
pub use store::{
    CasOutcome, CreateOutcome, DriveError, DriveOutcome, MemoryDocumentStore, SandboxDocumentStore,
    drive,
};
pub use transition::{Command, Outcome, Refusal, apply};
