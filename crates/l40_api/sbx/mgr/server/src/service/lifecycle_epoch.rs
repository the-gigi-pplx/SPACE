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
//! - A call with no token (a pause or a resume, a background caller, an
//!   older control plane) is admitted and leaves the floor alone.
//!   So is one whose token names another sandbox or doesn't parse.
//! - The handler authorizes the peer after admission, so an admitted call
//!   only holds the floor while it runs, and commits its epoch when it ends
//!   unless the handler refused it as unauthenticated or unauthorized
//!   ([`EpochFloors::settle`]). A refused caller never moves the floor
//!   authorized calls set, whatever overlapped it; a stale call that arrives
//!   while a refused one is still running is refused.
//! - A floor lives [`FLOOR_TTL`] past its sandbox's last fenced call's
//!   admission (and while any is running), which
//!   outlasts a lifecycle operation's default deadline, whatever ended the
//!   sandbox's stay here (a delete, an eviction, a move to another worker).
//!   Idle floors are dropped in an amortized sweep, so the map stays bounded
//!   by the sandboxes fenced recently.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use pplx_space_fencing_token::{GRPC_METADATA_KEY, Token};
use tonic::metadata::MetadataMap;
use tonic::{Code, Status};
use uuid::Uuid;

/// How long a floor outlives its sandbox's last fenced call.
pub(crate) const FLOOR_TTL: Duration = Duration::from_secs(15 * 60);

/// The fewest floors a sweep waits for.
const SWEEP_AT_LEAST: usize = 1024;

/// A sandbox's floor: the highest epoch an authorized call reached, and the
/// epochs of calls still running, which the handler may yet refuse.
#[derive(Debug)]
struct Floor {
    committed: Option<u64>,
    pending: Vec<u64>,
    last_call: Instant,
}

impl Floor {
    /// The epoch a new call must reach: in-flight calls count, so a stale
    /// call can't slip in while a newer one runs.
    fn epoch(&self) -> u64 {
        self.pending
            .iter()
            .copied()
            .chain(self.committed)
            .max()
            .unwrap_or(0)
    }

    fn live(&self, now: Instant) -> bool {
        !self.pending.is_empty() || now.saturating_duration_since(self.last_call) < FLOOR_TTL
    }
}

#[derive(Debug)]
struct Floors {
    by_sandbox: HashMap<Uuid, Floor>,
    /// The size at which the next insert sweeps idle floors: twice the size
    /// the last sweep left, so sweeping is amortized constant per insert.
    sweep_at: usize,
}

impl Default for Floors {
    fn default() -> Self {
        Self {
            by_sandbox: HashMap::new(),
            sweep_at: SWEEP_AT_LEAST,
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct EpochFloors {
    floors: Mutex<Floors>,
}

/// A call [`EpochFloors::admit`] let through, pending until it ends. It
/// commits its epoch to the floor when it ends, unless
/// [`EpochFloors::settle`] saw the handler refuse the caller itself; a call
/// cancelled mid-run commits too, since it may have reached the runtime.
#[derive(Debug)]
pub(crate) struct Admission<'a> {
    floors: &'a EpochFloors,
    pending: Option<(Uuid, u64)>,
    commit: bool,
}

impl Drop for Admission<'_> {
    fn drop(&mut self) {
        let Some((key, epoch)) = self.pending.take() else {
            return;
        };
        let mut floors = self.floors.lock();
        let Some(floor) = floors.by_sandbox.get_mut(&key) else {
            return;
        };
        if let Some(at) = floor.pending.iter().position(|pending| *pending == epoch) {
            floor.pending.swap_remove(at);
        }
        if self.commit {
            floor.committed = floor.committed.max(Some(epoch));
        } else if floor.committed.is_none() && floor.pending.is_empty() {
            floors.by_sandbox.remove(&key);
        }
    }
}

impl EpochFloors {
    /// Admits `method` on `sandbox_id` under the token `metadata` carries, or
    /// refuses a token below the sandbox's floor. An admitted token holds the
    /// floor at least at its epoch while it runs.
    pub(crate) fn admit(
        &self,
        method: &str,
        sandbox_id: &str,
        metadata: &MetadataMap,
    ) -> Result<Admission<'_>, Status> {
        self.admit_at(method, sandbox_id, metadata, Instant::now())
    }

    fn admit_at(
        &self,
        method: &str,
        sandbox_id: &str,
        metadata: &MetadataMap,
        now: Instant,
    ) -> Result<Admission<'_>, Status> {
        let Some(token) = token_for(sandbox_id, metadata) else {
            return Ok(Admission {
                floors: self,
                pending: None,
                commit: true,
            });
        };
        let mut floors = self.lock();
        let floors = &mut *floors;
        match floors.by_sandbox.get_mut(&token.key) {
            Some(floor) if floor.live(now) => {
                let at_least = floor.epoch();
                if token.value < at_least {
                    tracing::warn!(
                        sandbox_id,
                        method,
                        epoch = token.value,
                        floor = at_least,
                        "golden lifecycle: refused a call from a superseded operation"
                    );
                    return Err(Status::failed_precondition(format!(
                        "sandbox {sandbox_id}: lifecycle epoch {} is superseded by {at_least}",
                        token.value
                    )));
                }
                floor.pending.push(token.value);
                floor.last_call = now;
            }
            _ => {
                if floors.by_sandbox.len() >= floors.sweep_at {
                    floors.by_sandbox.retain(|_, floor| floor.live(now));
                    floors.sweep_at = (floors.by_sandbox.len() * 2).max(SWEEP_AT_LEAST);
                }
                floors.by_sandbox.insert(
                    token.key,
                    Floor {
                        committed: None,
                        pending: vec![token.value],
                        last_call: now,
                    },
                );
            }
        }
        Ok(Admission {
            floors: self,
            pending: Some((token.key, token.value)),
            commit: true,
        })
    }

    /// Ends `admission` with the handler's `result`. A call the handler
    /// refused before acting leaves the floor where the calls that acted put
    /// it, whatever ran alongside it: one it didn't authorize
    /// (`UNAUTHENTICATED`, `PERMISSION_DENIED`) and one it turned down on
    /// validation (`INVALID_ARGUMENT`, `FAILED_PRECONDITION`, `NOT_FOUND`),
    /// in whichever order the handler checks them. Any other
    /// result, a failure included, may have reached the runtime, so it
    /// commits.
    pub(crate) fn settle<R>(&self, mut admission: Admission<'_>, result: &Result<R, Status>) {
        admission.commit = !matches!(
            result,
            Err(status) if refused_before_acting(status.code())
        );
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Floors> {
        self.floors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Whether a handler answers `code` only for a call it turned down before
/// acting on the runtime.
fn refused_before_acting(code: Code) -> bool {
    matches!(
        code,
        Code::Unauthenticated
            | Code::PermissionDenied
            | Code::InvalidArgument
            | Code::FailedPrecondition
            | Code::NotFound
    )
}

/// The token `metadata` carries for `sandbox_id`, if any. One at
/// [`pplx_space_fencing_token::UNHELD`] reads as none: it names no claim.
fn token_for(sandbox_id: &str, metadata: &MetadataMap) -> Option<Token> {
    let token = Token::parse(metadata.get(GRPC_METADATA_KEY)?.to_str().ok()?)?;
    let key = Uuid::parse_str(sandbox_id.trim()).ok()?;
    (token.key == key && token.value != pplx_space_fencing_token::UNHELD).then_some(token)
}

#[cfg(test)]
mod tests;
