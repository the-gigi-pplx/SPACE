//! The startup release-order gate ([`crate::release_order`]).

use pplx_space_metrics_emit::{counter, tag};

/// One poll of a starting replica that is still held, tagged by its service
/// and why: `older_peer`, `older_controller`, `newer_api`, `rollback_work`,
/// `database_restarted`, `confirming` (between the two clean reads)
/// or `read_failed`.
pub fn held(service: &str, reason: &'static str) {
    counter(
        "release_order.held",
        1,
        &[tag("service", service), tag("reason", reason)],
    );
}
