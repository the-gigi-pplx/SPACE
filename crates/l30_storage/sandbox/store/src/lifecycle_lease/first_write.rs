//! A [`deferred`](super::deferred) scope's open inside its first write's own
//! `UPDATE` of the sandbox row: the open's columns join that statement's
//! `SET` and its guard joins the `WHERE`, so the open costs no statement of
//! its own. [`super::open_pending`] stays for a first write that isn't an
//! update of the sandbox row, and for a scope whose open already ran.
//!
//! The statement binds the open first, `$1` to `$7` ([`FirstOpen::bind`]),
//! and its own parameters from `$8`:
//!
//! * [`open_set!`](crate::open_set) is the `SET` items that open, with
//!   [`open_epoch!`](crate::open_epoch) the epoch they open at (other `SET`
//!   items see the old row, so one that needs the new epoch repeats it);
//! * [`open_guard!`](crate::open_guard) is the `WHERE` test the open lands
//!   under: no operation open, no hold, a known lifecycle, and the caller's
//!   own deadline not passed;
//! * [`OPEN_RETURNING`] is the `RETURNING` items [`FirstOpen::resolve`]
//!   reads.
//!
//! The guard is on the row the update locks, so Postgres rechecks it on the
//! newest version after a lock wait, the way a standalone open's update
//! does. A standalone open ([`super::acquire`]) also refuses as contended
//! when the epoch moved between its snapshot read and the lock, to report
//! the origin it read; this one records the origin from the row version it
//! writes, so it has no such check and lands on what an operation that
//! opened and closed in between left.

use pplx_space_golden_lifecycle::lease::Epoch;
use pplx_space_postgres_pool::{Conn, Db, DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use sqlx::postgres::PgArguments;
use sqlx::query::QueryAs;

use super::{
    Acquired, Deferral, DeferredState, LeaseError, OPEN_CONTENDED_RETRIES, Peeked, PeekedRow,
    PendingOpen, deferral, fence_unheld, known_lifecycles, peek_lifecycle, refuse, secs,
};

/// The epoch the open in [`open_set!`](crate::open_set) takes on sandbox
/// row `$row`: one bumped past the floor
/// ([`epoch_floor!`](crate::epoch_floor)), for every attempt, a retry of
/// the same key included ([`crate::lifecycle_lease::acquire`]).
#[macro_export]
macro_rules! open_epoch {
    ($row:literal) => {
        $crate::epoch_floor!($row)
    };
}

/// The `SET` items that open the pending operation on sandbox row `$row`
/// ([`FirstOpen::bind`]'s `$1` to `$5`), dropping a run of failures that
/// ended ([`failing_run_open!`](crate::failing_run_open)) as a standalone
/// open does. `$row` reads
/// `lifecycle`, `last_outcome_at` and `failing_run`.
#[macro_export]
macro_rules! open_set {
    ($row:literal) => {
        concat!(
            "lifecycle_epoch = ",
            $crate::open_epoch!($row),
            ", op_key_epoch = ",
            $crate::open_epoch!($row),
            ", op_kind = $1, op_owner = $2, op_origin = ",
            $row,
            ".lifecycle, op_opened_at = clock_timestamp(), \
             op_deadline = clock_timestamp() + make_interval(secs => $3::DOUBLE PRECISION), \
             op_key = $4, op_join = $5, ",
            $crate::failing_run_open!($row, "$1", "$3::DOUBLE PRECISION")
        )
    };
}

/// The `WHERE` test the open in [`open_set!`](crate::open_set) lands under,
/// on sandbox row `$row` ([`FirstOpen::bind`]'s `$6` and `$7`).
#[macro_export]
macro_rules! open_guard {
    ($row:literal) => {
        concat!(
            "(",
            $row,
            ".op_kind IS NULL AND ",
            $row,
            ".hold_reason IS NULL AND ",
            $row,
            ".lifecycle = ANY($6::TEXT[]) AND ($7::DOUBLE PRECISION IS NULL \
             OR clock_timestamp() < statement_timestamp() + make_interval(secs => $7::DOUBLE PRECISION)))"
        )
    };
}

/// The `WHERE` test that the open's key (`$4`) isn't a superseded
/// suspend's ([`Acquired::Superseded`]), on sandbox row `$row`, which reads
/// `op_superseded_keys`. It joins [`open_guard!`](crate::open_guard) in a
/// suspend's fused open and in [`open_alone`], which a suspend that opens
/// before its node call takes; a miss on it is refused as
/// [`Acquired::Superseded`] ([`FirstOpen::resolve_in`]).
#[macro_export]
macro_rules! open_unsuperseded {
    ($row:literal) => {
        concat!(
            "NOT COALESCE($4::TEXT = ANY(",
            $row,
            ".op_superseded_keys), FALSE)"
        )
    };
}

/// The `RETURNING` items [`FirstOpen::resolve`] reads, over the updated row:
/// the epoch it opened at and the transaction it ran in.
#[macro_export]
macro_rules! open_returning {
    ($row:literal) => {
        concat!(
            $row,
            ".lifecycle_epoch AS opened_epoch, pg_current_xact_id_if_assigned()::text AS opened_in"
        )
    };
}

/// [`open_returning!`](crate::open_returning) over the unaliased table.
pub const OPEN_RETURNING: &str = crate::open_returning!("sandboxes");

/// A pending open taken for a first write that opens it in its own
/// statement ([`take`]).
#[derive(Debug)]
pub struct FirstOpen {
    deferral: std::sync::Arc<Deferral>,
    /// `Some` until it resolves; dropped unresolved (the write failed or
    /// its future was dropped), it's pending again.
    open: Option<PendingOpen>,
    known: Vec<String>,
    tries: u32,
}

impl Drop for FirstOpen {
    fn drop(&mut self) {
        if let Some(open) = self.open.take() {
            *self.deferral.state() = DeferredState::Pending(open);
        }
    }
}

/// What a fused first write's open did ([`FirstOpen::resolve`]).
#[derive(Debug)]
pub enum Resolved {
    /// The open landed with the write, at the epoch now in scope.
    Opened,
    /// The row isn't one the write lands on (gone, or outside the
    /// lifecycles it lands from): nothing opened. A claim's scope is fenced
    /// at an epoch no lease holds, so its later writes match nothing; a
    /// later opening write tries again.
    Missed,
    /// Free on the read after the miss: an operation opened and closed
    /// while the write waited. Run the write again with the same open.
    Retry(FirstOpen),
}

/// Takes the pending open of the [`deferred`](super::deferred) scope for
/// `sandbox_id`, if it's still to come, for a first write that opens it in
/// its own statement. `None`: no scope, nothing pending, or the gate is gone
/// (then the scope is refused): the caller takes its usual path, which
/// opens with [`super::open_pending`] where that's still needed and raises a
/// refusal.
pub fn take(sandbox_id: SandboxId) -> Option<FirstOpen> {
    let deferral = deferral(sandbox_id)?;
    let open = {
        let mut state = deferral.state();
        match std::mem::replace(&mut *state, DeferredState::Opening) {
            DeferredState::Pending(_)
                if deferral.ended.load(std::sync::atomic::Ordering::SeqCst) =>
            {
                *state = DeferredState::Refused(None);
                return None;
            }
            // An open under the retry bound opens on its own
            // ([`super::open_pending`]), the statement that binds the bound,
            // and so does a supersede, whose statement is its own.
            DeferredState::Pending(open) if open.retry_bound.is_some() || open.supersede => {
                *state = DeferredState::Pending(open);
                return None;
            }
            // `Opening` while the write runs; a dropped or failed write
            // leaves it pending for the next one ([`FirstOpen`]'s drop).
            DeferredState::Pending(open) => open,
            other => {
                *state = other;
                return None;
            }
        }
    };
    Some(FirstOpen {
        deferral,
        open: Some(open),
        known: known_lifecycles(),
        tries: 0,
    })
}

impl FirstOpen {
    /// Binds the open's `$1` to `$7`: kind, owner, deadline (seconds), key,
    /// join, the known lifecycles, and the seconds left before the caller's
    /// own deadline (`NULL` for none).
    pub fn bind<'q, O>(
        &'q self,
        query: QueryAs<'q, sqlx::Postgres, O, PgArguments>,
    ) -> QueryAs<'q, sqlx::Postgres, O, PgArguments> {
        let open = self.pending();
        let open_by = open.open_by.map(|by| {
            by.saturating_duration_since(std::time::Instant::now())
                .as_secs_f64()
        });
        query
            .bind(open.kind.as_str())
            .bind(open.owner.as_str())
            .bind(secs(open.deadline))
            .bind(open.key.as_deref())
            .bind(open.join.as_deref())
            .bind(&self.known)
            .bind(open_by)
    }

    /// Resolves the scope from the fused write's result, run in the
    /// caller's transaction `conn`: `opened`, the
    /// [`open_returning!`](crate::open_returning) items when it updated the
    /// row. A miss reads the row once (only then) to tell a refusal, which
    /// fails with the lease's typed busy result ([`super::is_busy`]), from a
    /// row the write doesn't land on. `from`: the lifecycles the write lands from, for a
    /// claim; `None` for a write that lands from any.
    pub async fn resolve_in<C>(
        self,
        conn: &mut C,
        sandbox_id: SandboxId,
        opened: Result<Option<(i64, Option<String>)>, DbError>,
        from: Option<&[&str]>,
    ) -> Result<Resolved, DbError>
    where
        for<'a> &'a mut C: Executor<'a>,
    {
        let missed = match self.landed(sandbox_id, opened)? {
            Ok(resolved) => return Ok(resolved),
            Err(missed) => missed,
        };
        let peeked = peek_lifecycle(&mut *conn, sandbox_id).await;
        match missed.classify(sandbox_id, peeked, from)? {
            Miss::Resolved(resolved) => Ok(resolved),
            Miss::Refuse => refuse(sandbox_id),
        }
    }

    /// [`Self::resolve_in`] for a fused write that ran as a statement of its
    /// own on `conn` ([`Db::acquire`], taken before [`Self::bind`] so the
    /// deadline it binds isn't spent waiting for a connection). That
    /// statement committed when it returned, so the open records no
    /// transaction for its later writes to check.
    pub async fn resolve_on(
        self,
        conn: &mut Conn,
        sandbox_id: SandboxId,
        opened: Result<Option<(i64, Option<String>)>, DbError>,
        from: Option<&[&str]>,
    ) -> Result<Resolved, DbError> {
        let opened = opened.map(|row| row.map(|(epoch, _)| (epoch, None)));
        let missed = match self.landed(sandbox_id, opened)? {
            Ok(resolved) => return Ok(resolved),
            Err(missed) => missed,
        };
        let peeked = peek_lifecycle(&mut *conn, sandbox_id).await;
        match missed.classify(sandbox_id, peeked, from)? {
            Miss::Resolved(resolved) => Ok(resolved),
            Miss::Refuse => refuse(sandbox_id),
        }
    }

    /// The open landed (`Ok(Ok)`), or the write missed and `Ok(Err(self))`
    /// is left to classify; a failed write leaves the open pending.
    fn landed(
        mut self,
        sandbox_id: SandboxId,
        opened: Result<Option<(i64, Option<String>)>, DbError>,
    ) -> Result<Result<Resolved, Self>, DbError> {
        let Some((epoch, opened_in)) = opened? else {
            return Ok(Err(self));
        };
        let epoch = Epoch::new(epoch);
        if let Ok(value) = u64::try_from(epoch.get()) {
            pplx_space_fencing_token::set(pplx_space_fencing_token::Token::new(
                sandbox_id.as_uuid(),
                value,
            ));
        }
        let open = self
            .open
            .take()
            .expect("an unresolved open holds its pending open");
        *self.deferral.state() = DeferredState::Opened {
            epoch,
            opened_in,
            open,
        };
        Ok(Ok(Resolved::Opened))
    }

    fn pending(&self) -> &PendingOpen {
        self.open
            .as_ref()
            .expect("an unresolved open holds its pending open")
    }

    /// What a missed write's row, as [`peek_lifecycle`] read it, says.
    fn classify(
        mut self,
        sandbox_id: SandboxId,
        peeked: Result<PeekedRow, LeaseError>,
        from: Option<&[&str]>,
    ) -> Result<Miss, DbError> {
        let PeekedRow {
            peeked,
            lifecycle,
            superseded_keys,
        } = match peeked {
            Ok(peeked) => peeked,
            Err(LeaseError::Db(error)) => return Err(error),
            Err(other) => return Ok(self.refused(Some(Err(other)))),
        };
        let lifecycle = match peeked {
            Peeked::Refused(Acquired::NotFound) => None,
            Peeked::Refused(refusal) => return Ok(self.refused(Some(Ok(refusal)))),
            // A redelivery of a superseded suspend, whatever the row holds
            // now ([`open_unsuperseded!`](crate::open_unsuperseded)).
            Peeked::Free
                if self
                    .pending()
                    .key
                    .as_ref()
                    .is_some_and(|key| superseded_keys.contains(key)) =>
            {
                return Ok(self.refused(Some(Ok(Acquired::Superseded))));
            }
            Peeked::Free => lifecycle,
        };
        let lands = lifecycle.as_deref().is_some_and(|lifecycle| {
            from.is_none_or(|from| from.contains(&lifecycle.trim().to_lowercase().as_str()))
        });
        if !lands {
            if from.is_some() {
                fence_unheld(sandbox_id);
            } else {
                self.open = None;
                *self.deferral.state() = DeferredState::NotFound;
            }
            return Ok(Miss::Resolved(Resolved::Missed));
        }
        if self
            .pending()
            .open_by
            .is_some_and(|by| std::time::Instant::now() >= by)
        {
            self.deferral
                .late
                .store(true, std::sync::atomic::Ordering::SeqCst);
            return Ok(self.refused(None));
        }
        if self.tries < OPEN_CONTENDED_RETRIES {
            self.tries += 1;
            return Ok(Miss::Resolved(Resolved::Retry(self)));
        }
        Ok(self.refused(Some(Ok(Acquired::Contended))))
    }

    fn refused(mut self, refusal: Option<Result<Acquired, LeaseError>>) -> Miss {
        self.open = None;
        *self.deferral.state() = DeferredState::Refused(refusal);
        Miss::Refuse
    }
}

/// [`open_alone`]'s statement: the open and nothing else, `$8` the sandbox
/// and `$9` the lifecycles (lowercase) it opens from, `NULL` for any.
const OPEN_ALONE_SQL: &str = crate::lease_sql!(
    "UPDATE sandboxes s SET ",
    crate::open_set!("s"),
    " WHERE s.id = $8 AND ($9::TEXT[] IS NULL OR LOWER(TRIM(s.lifecycle)) = ANY($9)) AND ",
    crate::open_guard!("s"),
    " AND ",
    crate::open_unsuperseded!("s"),
    " RETURNING ",
    crate::open_returning!("s")
);

/// Opens the pending operation of the [`deferred`](super::deferred) scope
/// for `sandbox_id` as one autocommitted statement on `db`, from
/// `lifecycles` (lowercase) or from any for `None`, as
/// [`super::open_pending_from`] does in a transaction. Returns `false`, having
/// run nothing, for an open [`take`] leaves to that transaction path.
///
/// The statement commits when it returns, so there's no transaction to roll
/// back if the gate ends while it waits: a request cancelled during its
/// open leaves the operation open, as one cancelled during its node call
/// does, for its deadline and the reconciler's takeover. The caller's own
/// deadline is the guard's (`$7`).
pub(super) async fn open_alone(
    db: &Db,
    sandbox_id: SandboxId,
    lifecycles: Option<&[&str]>,
) -> Result<bool, DbError> {
    let Some(mut first) = take(sandbox_id) else {
        return Ok(false);
    };
    // The guard measures the caller's deadline from the statement's start,
    // the seconds left that [`FirstOpen::bind`] reads, so the wait for a
    // connection comes before that read, not inside the statement.
    let mut conn = db.acquire().await?;
    loop {
        let opened = first
            .bind(sqlx::query_as::<_, (i64, Option<String>)>(OPEN_ALONE_SQL))
            .bind(sandbox_id.as_uuid())
            .bind(lifecycles)
            .fetch_optional((&mut conn).into_sqlx())
            .await
            .map_err(DbError::from);
        match first
            .resolve_on(&mut conn, sandbox_id, opened, lifecycles)
            .await?
        {
            Resolved::Opened | Resolved::Missed => return Ok(true),
            Resolved::Retry(again) => first = again,
        }
    }
}

/// What [`FirstOpen::classify`] decided.
enum Miss {
    Resolved(Resolved),
    /// Raise the lease's refusal.
    Refuse,
}
