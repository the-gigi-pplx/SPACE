//! Golden lifecycle: one model for a sandbox's known-good states, the
//! operations that move it between them, and who may perform each one.
//!
//! This crate is the pure half of a prototype that joins two ideas:
//!
//! - **Golden states.** A sandbox is golden when every layer that records it
//!   agrees on a steady state and no operation is open. Two deviations are
//!   legal for a bounded time: an open operation within its deadline, and
//!   eventual-consistency lag while a node report catches up. Everything else
//!   is a problem, and every problem cell maps to exactly one repair.
//! - **One lifecycle lease with a fencing epoch.** Every lifecycle operation
//!   opens through one conditional write that bumps a per-sandbox epoch. A
//!   write that carries an older epoch is stale and is rejected.
//!
//! The modules:
//!
//! - [`graph`]: each operation as a directed graph of sub-operations, with
//!   its origin and target golden states, dependency kinds and failure
//!   policies, plus the graph's structural checks;
//! - [`classify`]: the classifier from a sandbox's facts to
//!   [`classify::Cell`] (golden, converging or problem) and, for a problem,
//!   its one [`classify::Repair`];
//! - [`lease`]: the lease vocabulary the store and the actors share;
//! - [`admission`]: the admission gate, which answers whether a request may
//!   run from the graph's origins and targets and the row's facts.
//!
//! Nothing here does I/O. Callers pass the current time in.

pub mod admission;
pub mod classify;
pub mod graph;
pub mod lease;

#[cfg(test)]
mod tests;
