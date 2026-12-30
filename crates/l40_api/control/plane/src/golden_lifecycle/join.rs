//! A wake that joins an open one ([`super::joins`]): it waits for that one
//! to close, and answers without running again once the row reached
//! `started` under the same key ([`answered_by_winner`]).

use std::time::Duration;

use super::*;

/// What a wake that joined an open one found when that one closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Joined {
    /// The row reached `started` with no operation open and no hold: the
    /// wake has nothing left to do, and answers without running.
    Started,
    /// The joined operation closed short of `started` (it failed or was
    /// rolled back), another one opened, or a hold landed: the wake tries
    /// for the lease again, and the lease decides.
    Retry,
    /// The row is gone; the wake reports its own not-found.
    Gone,
    /// The joined operation stayed open past the wait.
    TimedOut,
}

pub(super) const JOIN_POLL_FIRST: Duration = Duration::from_millis(50);
pub(super) const JOIN_POLL_MAX: Duration = Duration::from_millis(250);
/// What a join keeps back from its last sleep for the read that follows it,
/// so a wake that lands just before the deadline still answers the joiner.
pub(super) const JOIN_READ_RESERVE: Duration = Duration::from_millis(20);

#[cfg(test)]
pub(crate) static JOINING: std::sync::Mutex<Vec<SandboxId>> = std::sync::Mutex::new(Vec::new());

/// Waits until the operation open at `epoch` closes, or `until`. Polls with
/// a backoff from 50ms to 250ms: a restore takes about a second, so twenty
/// joiners cost about eighty one-row reads a second while it runs. The last
/// sleep is cut to the time left, less a reserve for one more read, and every
/// read is bounded by `until`.
/// [`answered_by_winner`] for a winner that already closed: the lease
/// keeps the key it opened with, bound to its epoch, though not its kind,
/// so a closed operation answers a wake that opened with the same key (the
/// same action, blocking or not) if [`join`] at its epoch sees it start the
/// sandbox. A later open answers nothing; a background write's bump since
/// opens nothing and leaves the answer standing.
pub(super) async fn answered_by_closed_winner(
    db: &Db,
    sandbox_id: SandboxId,
    key: Option<&str>,
    until: tokio::time::Instant,
) -> bool {
    let Some(key) = key else {
        return false;
    };
    let Ok(Ok(Some((epoch, Some(closed_key))))) =
        tokio::time::timeout_at(until, lease::closed_join(db, sandbox_id)).await
    else {
        return false;
    };
    if closed_key != key {
        return false;
    }
    let started = matches!(
        join(db, sandbox_id, epoch, until).await,
        Ok(Joined::Started)
    );
    if started {
        tracing::info!(
            %sandbox_id, epoch = epoch.get(),
            "golden lifecycle: a refused wake answered by the same wake, which closed first"
        );
    }
    started
}

/// Whether the operation that won the open over a wake that already ran
/// did that wake's work: it's still open, it's the same wake with the same
/// join key (the rule a waiting caller joins by, [`joins`]), and [`join`]
/// at its epoch sees it start the sandbox. A winner that already closed
/// answers as [`answered_by_closed_winner`] says; a different operation
/// leaves the refusal standing.
pub(super) async fn answered_by_winner(
    db: &Db,
    sandbox_id: SandboxId,
    kind: OperationKind,
    key: Option<&str>,
    until: tokio::time::Instant,
) -> bool {
    let (open, epoch, open_key) =
        match tokio::time::timeout_at(until, lease::peek(db, sandbox_id)).await {
            Ok(Ok(lease::Peeked::Refused(Acquired::Busy {
                kind: open,
                epoch,
                join: open_key,
            }))) => (open, epoch, open_key),
            Ok(Ok(lease::Peeked::Free)) => {
                return answered_by_closed_winner(db, sandbox_id, key, until).await;
            }
            _ => return false,
        };
    if !joins(kind, open, key, open_key.as_deref()) {
        return false;
    }
    let started = matches!(
        join(db, sandbox_id, epoch, until).await,
        Ok(Joined::Started)
    );
    if started {
        tracing::info!(
            %sandbox_id, epoch = epoch.get(),
            "golden lifecycle: a refused wake answered by the operation that won the open"
        );
    }
    started
}

pub(super) async fn join(
    db: &Db,
    sandbox_id: SandboxId,
    epoch: Epoch,
    until: tokio::time::Instant,
) -> Result<Joined, lease::LeaseError> {
    use pplx_space_golden_lifecycle::classify::StoredFact;
    #[cfg(test)]
    JOINING.lock().expect("joining").push(sandbox_id);
    let mut poll = JOIN_POLL_FIRST;
    loop {
        let Ok(read) = tokio::time::timeout_at(until, lease::facts_of(db, sandbox_id)).await else {
            return Ok(Joined::TimedOut);
        };
        let Some(facts) = read? else {
            return Ok(Joined::Gone);
        };
        let Some(view) = facts.lease else {
            return Ok(Joined::Retry);
        };
        if view.epoch == epoch && view.open.is_some() {
            let left = until
                .saturating_duration_since(tokio::time::Instant::now())
                .saturating_sub(JOIN_READ_RESERVE);
            if left.is_zero() {
                return Ok(Joined::TimedOut);
            }
            tokio::time::sleep(poll.min(left)).await;
            poll = (poll * 2).min(JOIN_POLL_MAX);
            continue;
        }
        return Ok(match facts.stored {
            // A row that's `started` only answers the joiner if the
            // operation that closed last succeeded: a failed recovery of a
            // sandbox that was already `started` leaves it `started` with
            // the runtime still down, so the joiner runs its own.
            StoredFact::Live(SandboxLifecycle::Started)
                if view.open.is_none() && view.hold.is_none() =>
            {
                // Only the joined operation's own success answers: if
                // another one opened since, the joiner goes back to the
                // lease. A background write's bump since (the node's
                // activation receipt lands right after a restore closes)
                // opens nothing, so the joined operation still answers.
                let Ok(outcome) =
                    tokio::time::timeout_at(until, lease::last_outcome(db, sandbox_id)).await
                else {
                    return Ok(Joined::TimedOut);
                };
                match outcome? {
                    Some((Some(at), Some(Outcome::Completed | Outcome::Converged)))
                        if at == epoch =>
                    {
                        Joined::Started
                    }
                    _ => Joined::Retry,
                }
            }
            StoredFact::Tombstone => Joined::Gone,
            StoredFact::Live(_) | StoredFact::Unknown(_) => Joined::Retry,
        });
    }
}
