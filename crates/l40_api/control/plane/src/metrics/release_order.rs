//! The startup release-order gate ([`crate::release_order`]).

use pplx_space_metrics_emit::{counter, tag};

/// One poll of a starting replica that is still held, tagged by its service
/// and why: `older_peer`, `no_current_controller`, `older_controller`,
/// `newer_api`, `rollback_work`, `below_floor`, `floor_unrecorded`,
/// `fencing` (once the floor is enforced, waiting out pod creations
/// admitted before it), `confirming` (between the two clean reads) or
/// `read_failed`.
pub fn held(service: &str, reason: &'static str) {
    counter(
        "release_order.held",
        1,
        &[tag("service", service), tag("reason", reason)],
    );
}
