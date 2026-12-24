//! The worker's half of the golden-lifecycle fence
//! (`docs/transmuter/c1-golden-lifecycle`): a floor per sandbox on the lease
//! epochs its lifecycle RPCs carry.
//!
//! A control plane running a lifecycle operation fenced at an epoch sends it
//! as `pplx_space_fencing_token::GRPC_METADATA_KEY` (`<sandbox>:<epoch>`).
//! The floor is the highest epoch this process has admitted for the sandbox;
//! a call below it is from an operation a takeover or a newer operation
//! superseded, and it's refused with `FAILED_PRECONDITION` before it runs.
//!
//! It's an admission check, not a fence at the mutation point, and it only
//! knows what calls have told it:
//!
//! - The floor is in memory, so a restart forgets it, and the first call
//!   after one is admitted whatever its epoch.
//! - A stale call that arrives before any newer one is admitted; the
//!   database fence is what refuses its writes.
//! - A call already admitted runs to completion even if a newer one arrives
//!   meanwhile.
//! - A call with no token (the prototype off or in shadow, a background
//!   caller, an older control plane) is admitted and leaves the floor alone.
//!   So is one whose token names another sandbox or doesn't parse.

use std::collections::HashMap;
use std::sync::Mutex;

use pplx_space_fencing_token::{GRPC_METADATA_KEY, Token};
use tonic::Status;
use tonic::metadata::MetadataMap;
use uuid::Uuid;

#[derive(Debug, Default)]
pub(crate) struct EpochFloors {
    floors: Mutex<HashMap<Uuid, u64>>,
}

impl EpochFloors {
    /// Admits `method` on `sandbox_id` under the token `metadata` carries, or
    /// refuses a token below the sandbox's floor. An admitted token raises
    /// the floor to it.
    pub(crate) fn admit(
        &self,
        method: &str,
        sandbox_id: &str,
        metadata: &MetadataMap,
    ) -> Result<(), Status> {
        let Some(token) = token_for(sandbox_id, metadata) else {
            return Ok(());
        };
        let mut floors = self
            .floors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let floor = floors.entry(token.key).or_insert(token.value);
        if token.value < *floor {
            tracing::warn!(
                sandbox_id,
                method,
                epoch = token.value,
                floor = *floor,
                "golden lifecycle: refused a call from a superseded operation"
            );
            return Err(Status::failed_precondition(format!(
                "sandbox {sandbox_id}: lifecycle epoch {} is superseded by {floor}",
                token.value
            )));
        }
        *floor = token.value;
        Ok(())
    }

    /// Drops the sandbox's floor once it's deleted here.
    pub(crate) fn forget(&self, sandbox_id: &str) {
        if let Ok(key) = Uuid::parse_str(sandbox_id.trim()) {
            self.floors
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&key);
        }
    }
}

/// The token `metadata` carries for `sandbox_id`, if any.
fn token_for(sandbox_id: &str, metadata: &MetadataMap) -> Option<Token> {
    let token = Token::parse(metadata.get(GRPC_METADATA_KEY)?.to_str().ok()?)?;
    let key = Uuid::parse_str(sandbox_id.trim()).ok()?;
    (token.key == key).then_some(token)
}

#[cfg(test)]
mod tests;
