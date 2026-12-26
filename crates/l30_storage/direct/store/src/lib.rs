//! The Direct substrate's control-plane tables: `node_direct`, a Direct
//! node's registry row beside its `nodes` row, and each Direct sandbox's
//! current route identity, kept on its `sandbox_execution` row
//! ([`route_identities`]).
//!
//! The Direct substrate (`src/lib.rs` in `pplx-space-substrate-direct`)
//! runs the statements that write a route identity through these verbs; its
//! reads that only join the execution row onto `sandboxes` are
//! `pplx-space-sandbox-store`'s, in its `direct` module. The admin node
//! registry writes `node_direct` through [`nodes`], in the transactions
//! `pplx-space-direct-coordinator` runs with the node's `nodes` row; every
//! read of `node_direct` joins it onto a table another store owns, so none
//! is here. Each verb runs on the transaction, connection or pool its caller
//! passes, so it composes into the caller's open transaction: most take any
//! executor, and [`route_identities::store_unless_newer`] and
//! [`route_identities::accept_receipt`] take a transaction or connection
//! and refuse a pool. The caller keeps everything around them: the
//! transactions and their order, the decoding of what a verb returns and
//! the mapping of its errors.
//!
//! A guarded write that matches no row returns `false` or `None`, whether
//! another writer won or the row never met the guard; the caller decides what
//! that means. A route-identity write locks the `sandboxes` row
//! `FOR NO KEY UPDATE` and then writes the `sandbox_execution` row, the
//! order every execution writer takes; the locks are held until the
//! caller's transaction ends.

pub mod nodes;
pub mod route_identities;

#[cfg(test)]
mod tests;
