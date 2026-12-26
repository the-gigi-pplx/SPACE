//! Guarded writes of the Kubernetes substrate's restore claims on
//! `sandboxes`: the user and evacuation restore claims, the markerless
//! re-drive's claim, the owned completion, and the reverts of an abandoned
//! claim. Also the row locks of those paths: the revert's lock on a row still
//! `restoring` under its claim ([`lock_restore_claim`]), and the lock a
//! create-claim cleanup takes to read the epoch it compares
//! ([`lock_restore_epoch`]). And the reads behind them: the evidence the
//! revert decides on under its lock ([`restore_revert_evidence`]), and, of
//! the restore gate, the ownership snapshot a caller reads when a claim
//! matches nothing and the batched observation of user restores in flight.
//!
//! The lifecycle lease is the only restore ownership. A user claim runs
//! inside its restore operation and returns the lease epoch it ran under
//! ([`RestoreClaimRow::restore_epoch`]); the owner's later writes check that
//! epoch ([`epoch_owns!`](crate::epoch_owns)), which every newer operation,
//! takeover and background write bumps past. The evacuation claim is a
//! background write ([`crate::lifecycle_lease::idle_write`]) fenced by the
//! `evacuation_restore_target` marker, and carries no epoch. A memory drop
//! holds a `suspended` row sealed with a suspend operation on its lease
//! (`crate::memory_drop`), which both claims refuse while it's open.
//!
//! The Kubernetes store keeps everything around these statements: the
//! transactions the locks last for, the execution retirement beside the
//! revert, and what it decides from the locks, the evidence and the gate
//! reads. A claim, completion or guarded lock that matches no row is an
//! outcome, not an error.

use std::sync::LazyLock;

use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId, SandboxLifecycle};

use pplx_space_sandbox_portability::{
    fresh_restore_claim_blocked_by_clock, restore_retry_source_agreed,
    restore_retry_suspended_revert_agreed, restore_revert_forfeits_window_agreed,
};
use pplx_space_sandbox_routability::routable_execution_or_non_k8s;
use pplx_space_sql_locator::sql;
use uuid::Uuid;

use crate::lifecycle_lease;

pub(crate) mod claim_handle {
    use pplx_space_postgres_pool::{Db, DbError, Executor, Tx};
    use pplx_space_sandbox_model::SandboxId;
    use sqlx::{Acquire, Postgres};
    use std::pin::Pin;
    pub type ClaimFut<'a> = Pin<Box<dyn Future<Output = Result<ClaimTx<'a>, DbError>> + Send + 'a>>;
    pub enum Inner<'a> {
        Pool(Tx<'a>),
        Sqlx(sqlx::Transaction<'a, Postgres>),
    }
    /// A restore claim's transaction. `top` is whether committing it commits
    /// (a transaction of its own, not a savepoint), and `opened` the
    /// transaction an open that landed in it recorded.
    pub struct ClaimTx<'a> {
        tx: Inner<'a>,
        top: bool,
        opened: Option<(SandboxId, String)>,
    }
    impl<'a> ClaimTx<'a> {
        pub(super) fn new(tx: Inner<'a>, top: bool) -> Self {
            Self {
                tx,
                top,
                opened: None,
            }
        }
        pub fn as_sqlx(&mut self) -> impl sqlx::PgExecutor<'_> {
            match &mut self.tx {
                Inner::Pool(tx) => Executor::into_sqlx(&mut *tx),
                Inner::Sqlx(tx) => Executor::into_sqlx(&mut **tx),
            }
        }
        /// [`crate::lifecycle_lease::open_pending_from`] inside this
        /// transaction.
        pub async fn open_pending_from(
            &mut self,
            sandbox_id: SandboxId,
            lifecycles: &[&str],
        ) -> Result<(), DbError> {
            match &mut self.tx {
                Inner::Pool(tx) => {
                    crate::lifecycle_lease::open_pending_from(tx, sandbox_id, lifecycles).await
                }
                Inner::Sqlx(tx) => {
                    crate::lifecycle_lease::open_pending_from(&mut **tx, sandbox_id, lifecycles)
                        .await
                }
            }
        }
        /// [`crate::lifecycle_lease::first_write::FirstOpen::resolve_in`]
        /// inside this transaction.
        pub async fn resolve_first(
            &mut self,
            first: crate::lifecycle_lease::first_write::FirstOpen,
            sandbox_id: SandboxId,
            opened: Result<Option<(i64, Option<String>)>, DbError>,
            from: Option<&[&str]>,
        ) -> Result<crate::lifecycle_lease::first_write::Resolved, DbError> {
            let resolved = match &mut self.tx {
                Inner::Pool(tx) => first.resolve_in(tx, sandbox_id, opened, from).await,
                Inner::Sqlx(tx) => first.resolve_in(&mut **tx, sandbox_id, opened, from).await,
            }?;
            if matches!(
                resolved,
                crate::lifecycle_lease::first_write::Resolved::Opened
            ) {
                self.opened =
                    crate::lifecycle_lease::fence_xact(sandbox_id).map(|xact| (sandbox_id, xact));
            }
            Ok(resolved)
        }
        /// Commits (`ok`) or rolls back. A commit of a transaction of its
        /// own that an open landed in tells the scope the open committed, so
        /// its later writes don't ask the database.
        pub async fn end(self, ok: bool) -> Result<(), DbError> {
            let Self { tx, top, opened } = self;
            match (tx, ok) {
                (Inner::Pool(tx), true) => tx.commit().await?,
                (Inner::Pool(tx), false) => return tx.rollback().await,
                (Inner::Sqlx(tx), true) => tx.commit().await?,
                (Inner::Sqlx(tx), false) => return Ok(tx.rollback().await?),
            }
            if top && let Some((sandbox_id, xact)) = opened {
                crate::lifecycle_lease::note_open_committed(sandbox_id, &xact);
            }
            Ok(())
        }
    }
    pub trait Sealed<'a>: Send {
        fn begin_claim(self) -> ClaimFut<'a>;
    }
    macro_rules! impl_claim {
        ($v:ident, $m:ident, $top:literal : $($ty:ty),+) => { $(impl<'a> Sealed<'a> for $ty {
            fn begin_claim(self) -> ClaimFut<'a> { Box::pin(async move { Ok(ClaimTx::new(Inner::$v(self.$m().await?), $top)) }) }
        })+ };
    }
    impl_claim!(Sqlx, begin, true: &'a sqlx::PgPool);
    // A connection may already be in a transaction the claim can't see.
    impl_claim!(Sqlx, begin, false: &'a mut sqlx::PgConnection, &'a mut sqlx::Transaction<'_, Postgres>);
    impl_claim!(Pool, begin, true: &'a Db);
    impl_claim!(Pool, savepoint, false: &'a mut Tx<'_>);
}
/// Handle (`&Db`, `&mut Tx`, or test pool/conn/tx) for atomic restore claims.
pub trait RestoreClaimHandle<'a>: claim_handle::Sealed<'a> {}
impl<'a, T: claim_handle::Sealed<'a>> RestoreClaimHandle<'a> for T {}
/// Activity kind whose implicit-wake policy must be checked atomically under
/// the sandbox row lock before taking over restore ownership.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImplicitWakePolicyCheck {
    Access,
    Command,
}

impl ImplicitWakePolicyCheck {
    pub fn allows(self, policy: &pplx_space_auto_lifecycle::AutoLifecyclePolicy) -> bool {
        match self {
            Self::Access => policy.wake_on_access(),
            Self::Command => policy.wake_on_access() || policy.wake_on_command(),
        }
    }
}

/// Check the sandbox's committed `auto_lifecycle_json` under a `FOR UPDATE` row
/// lock before any restore-claim `UPDATE` runs, so a policy denial never clears
/// `evacuation_restore_target` or resets drain retry state.
pub async fn check_implicit_wake_policy_in(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    policy_check: ImplicitWakePolicyCheck,
) -> Result<(), RestoreClaimError> {
    check_implicit_wake_policy_sqlx(executor.into_sqlx(), sandbox_id, policy_check).await
}

async fn check_implicit_wake_policy_sqlx(
    executor: impl sqlx::PgExecutor<'_>,
    sandbox_id: SandboxId,
    policy_check: ImplicitWakePolicyCheck,
) -> Result<(), RestoreClaimError> {
    let row: Option<(
        String,
        sqlx::types::Json<pplx_space_auto_lifecycle::AutoLifecyclePolicy>,
    )> = sqlx::query_as(sql!(
        "SELECT lifecycle, auto_lifecycle_json
           FROM sandboxes
          WHERE id = $1
            FOR UPDATE"
    ))
    .bind(sandbox_id)
    .fetch_optional(executor)
    .await
    .map_err(DbError::from)?;
    if let Some((lifecycle, policy)) = row {
        let lc = lifecycle.trim();
        if (lc.eq_ignore_ascii_case("suspended") || lc.eq_ignore_ascii_case("restoring"))
            && !policy_check.allows(&policy.0)
        {
            return Err(RestoreClaimError::ImplicitWakePolicyDenied { sandbox_id });
        }
    }
    Ok(())
}

/// Why a restore claim returned no outcome.
#[derive(Debug, thiserror::Error)]
pub enum RestoreClaimError {
    #[error("restore claim refused for sandbox {sandbox_id}: capture ahead of database clock")]
    CaptureAheadOfClock { sandbox_id: SandboxId },
    #[error("restore claim refused for sandbox {sandbox_id}: automatic wake is disabled")]
    ImplicitWakePolicyDenied { sandbox_id: SandboxId },
    #[error(transparent)]
    Database(#[from] DbError),
}
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct CaptureAheadDbErr(String);
type DynErr = dyn std::error::Error + Send + Sync + 'static;
impl sqlx::error::DatabaseError for CaptureAheadDbErr {
    fn message(&self) -> &str {
        &self.0
    }
    fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
        Some(std::borrow::Cow::Borrowed("55P03"))
    }
    fn as_error(&self) -> &DynErr {
        self
    }
    fn as_error_mut(&mut self) -> &mut DynErr {
        self
    }
    fn into_error(self: Box<Self>) -> Box<DynErr> {
        self
    }
    fn kind(&self) -> sqlx::error::ErrorKind {
        sqlx::error::ErrorKind::Other
    }
}
impl From<RestoreClaimError> for DbError {
    fn from(err: RestoreClaimError) -> Self {
        match err {
            RestoreClaimError::Database(e) => e,
            e => sqlx::Error::Database(Box::new(CaptureAheadDbErr(e.to_string()))).into(),
        }
    }
}
pub(crate) async fn advance_fresh_restore_claim_cutoff(
    executor: impl sqlx::PgExecutor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), RestoreClaimError> {
    // An admitted sample is already strictly later than every applicable
    // attempt. Write that same sample so the retry window cannot move.
    static ADVANCE: LazyLock<String> = LazyLock::new(|| {
        let blocked = fresh_restore_claim_blocked_by_clock("s", "clock.at");
        sql!(format!(
            "WITH clock AS MATERIALIZED (SELECT clock_timestamp() AS at),
                  checked AS MATERIALIZED (
                      SELECT s.id, clock.at, {blocked} AS blocked
                        FROM sandboxes s CROSS JOIN clock WHERE s.id = $1
                  ), advanced AS (
                      UPDATE sandboxes s SET lifecycle_changed_at = checked.at
                        FROM checked WHERE s.id = checked.id AND NOT checked.blocked
                  )
             SELECT blocked FROM checked"
        ))
    });
    if sqlx::query_scalar(sqlx::AssertSqlSafe(ADVANCE.as_str()))
        .bind(sandbox_id)
        .fetch_optional(executor)
        .await
        .map_err(DbError::from)?
        == Some(true)
    {
        return Err(RestoreClaimError::CaptureAheadOfClock { sandbox_id });
    }
    Ok(())
}
pub(crate) async fn commit_fresh_restore_claim(
    mut tx: claim_handle::ClaimTx<'_>,
    sandbox_id: SandboxId,
) -> Result<(), RestoreClaimError> {
    let res = advance_fresh_restore_claim_cutoff(tx.as_sqlx(), sandbox_id).await;
    tx.end(res.is_ok()).await?;
    res
}

/// What a restore claim returns: the lifecycle the row had before the claim,
/// and the lease epoch the claim ran under (`None` for the evacuation claim,
/// a background write that owns no epoch).
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct RestoreClaimRow {
    pub lifecycle: String,
    pub restore_epoch: Option<i64>,
}

/// The evacuation restore claim: flip a row that carries the node-drain
/// `evacuation_restore_target` marker to `restoring`, atomically on that
/// marker. Writes an **operation step** (the claim). Returns the row's
/// lifecycle before the claim, or `None` when the claim lost.
///
/// Takes a `suspended` or `restoring` row with the marker still set (a
/// `restoring` one is crash recovery after the controller died between this
/// claim and finalize), or a released stopped evacuation: lifecycle
/// `stopped`, marker `'stopped'`, no `active_node_id`, and only when
/// `evacuation_target` is [`SandboxLifecycle::Stopped`]. It's a background
/// write: it lands only while no lifecycle operation is open and no hold is
/// set, and bumps the epoch, so a user restore in flight (or a memory drop's
/// seal) refuses it and a late write of an operation that closed before it is
/// stale. The marker fences it against the next user claim, which clears it.
///
/// A claim from `suspended` advances `lifecycle_changed_at` past any lock wait
/// and is refused, writing nothing, while a capture is stamped ahead of the
/// database clock ([`advance_fresh_restore_claim_cutoff`]). A claim from
/// `stopped` does neither: its restore loads the ready disk artifact the row
/// pins ([`crate::restore_source::stopped_evacuation_restore_source`]) and
/// reads no cutoff, so another snapshot's timestamp can't hold it back.
///
/// Refuses a `suspended` row pinned to a disk, as [`claim_user_restore`] does.
pub async fn claim_evacuation_restore_checked(
    executor: impl RestoreClaimHandle<'_>,
    sandbox_id: SandboxId,
    evacuation_target: Option<SandboxLifecycle>,
) -> Result<Option<RestoreClaimRow>, RestoreClaimError> {
    let mut tx = executor.begin_claim().await?;
    let updated = sqlx::query_as::<_, RestoreClaimRow>(crate::lease_sql!(
        "WITH candidate AS (
                     SELECT id, lifecycle
                       FROM sandboxes
                      WHERE id = $1
                        AND (
                          LOWER(TRIM(lifecycle)) IN ('suspended', 'restoring')
                          OR (
                            LOWER(TRIM(lifecycle)) = 'stopped'
                            AND evacuation_restore_target = 'stopped'
                            AND active_node_id IS NULL
                            AND $2::text = 'stopped'
                          )
                        )
                        AND evacuation_restore_target IS NOT NULL
                        AND NOT (
                          LOWER(TRIM(lifecycle)) = 'suspended'
                          AND current_local_artifact_kind IS NOT DISTINCT FROM 'disk'
                        )
                        AND (
                          SELECT 1
                            FROM sandbox_runtime_upgrade_dispatches d
                           WHERE d.sandbox_id = sandboxes.id
                             AND d.settled_at IS NULL
                        ) IS NULL
                        AND ",
        crate::idle_fence!("sandboxes"),
        "
                      FOR UPDATE
                 ),
                 updated AS (
                     UPDATE sandboxes s
                        SET lifecycle = 'restoring', ",
        crate::idle_bump!("s"),
        "
                       FROM candidate c
                     WHERE s.id = c.id
                      RETURNING s.id, c.lifecycle
                 )
                 SELECT u.lifecycle, NULL::bigint AS restore_epoch FROM updated u"
    ))
    .bind(sandbox_id)
    .bind(evacuation_target.map(SandboxLifecycle::as_str))
    .fetch_optional(tx.as_sqlx())
    .await
    .map_err(DbError::from)?;
    // Only a claim from `suspended` opens a retry window, so only it advances
    // the cutoff and can be refused. A `restoring` re-drive keeps the cutoff
    // it has, and a stopped evacuation never reads one.
    if let Some(row) = &updated
        && row.lifecycle.trim().eq_ignore_ascii_case("suspended")
    {
        commit_fresh_restore_claim(tx, sandbox_id).await?;
    } else {
        tx.end(true).await?;
    }
    Ok(updated)
}

/// Delegates to [`claim_evacuation_restore_checked`].
pub async fn claim_evacuation_restore(
    exec: impl RestoreClaimHandle<'_>,
    id: SandboxId,
    target: Option<SandboxLifecycle>,
) -> Result<Option<RestoreClaimRow>, DbError> {
    Ok(claim_evacuation_restore_checked(exec, id, target).await?)
}

/// The user restore claim: flip a `suspended` row, or a markerless
/// `restoring` row, to `restoring` inside the caller's restore operation.
/// Writes an **operation step** (the claim). Returns the row's lifecycle
/// before the claim and the lease epoch it ran under, or `None` when the
/// claim lost.
///
/// The lifecycle lease must allow the caller
/// ([`crate::lifecycle_lease::fence_epoch`]): another operation's epoch, or
/// outside any operation while one is open or a hold is set (a memory drop's
/// seal included), matches nothing. In both cases no active execution in
/// `creating`/`created`/`recovering`/`running` may have been updated within
/// `execution_ownership_ttl_secs`: a superseded owner's detached Kubernetes
/// work holds the row that long. A `restoring` row that still carries the
/// `evacuation_restore_target` marker is a drain restore in flight and
/// matches nothing. The claim clears that marker, so on a marked
/// `suspended` row it is a user takeover: the drain's marker-required claim
/// then loses.
///
/// The claim preserves `lifecycle_changed_at` across
/// `restoring -> restoring` re-drives: restore selection uses it as the
/// immutable boundary between the original source window and artifacts
/// published by a failed restore branch. For a fresh `suspended -> restoring`
/// claim, the lifecycle trigger sets it and [`advance_fresh_restore_claim_cutoff`]
/// advances it past any lock wait on `sandboxes`.
///
/// Refuses a `suspended` row pinned to a disk: a memory drop
/// (`crate::memory_drop`) left it there, and no restore path turns a disk
/// artifact into a running sandbox from `suspended` yet. Readers key the
/// artifact kind on the lifecycle and the node refuses a non-full artifact
/// after downloading it, so claiming would strand the row in `restoring`.
/// The check reads only row columns, so a claim blocked on a concurrent
/// drop's row lock re-evaluates it against the committed pin and loses.
pub async fn claim_user_restore_checked(
    executor: impl RestoreClaimHandle<'_>,
    sandbox_id: SandboxId,
    execution_ownership_ttl_secs: i64,
) -> Result<Option<RestoreClaimRow>, RestoreClaimError> {
    claim_user_restore_checked_with_policy(executor, sandbox_id, execution_ownership_ttl_secs, None)
        .await
}

/// Like [`claim_user_restore_checked`], optionally enforcing an implicit-wake
/// policy check atomically under the same `FOR UPDATE` row lock before mutating
/// the sandbox row.
pub async fn claim_user_restore_checked_with_policy(
    executor: impl RestoreClaimHandle<'_>,
    sandbox_id: SandboxId,
    execution_ownership_ttl_secs: i64,
    policy_check: Option<ImplicitWakePolicyCheck>,
) -> Result<Option<RestoreClaimRow>, RestoreClaimError> {
    let mut tx = executor.begin_claim().await?;
    if let Some(policy_check) = policy_check
        && let Err(err) =
            check_implicit_wake_policy_sqlx(tx.as_sqlx(), sandbox_id, policy_check).await
    {
        tx.end(false).await?;
        return Err(err);
    }
    // A deferred restore opens here, in the claim's own statement, from the
    // lifecycles the claim takes.
    if let Some(mut first) = lifecycle_lease::first_write::take(sandbox_id) {
        let from = ["suspended", "restoring"];
        loop {
            let row = first
                .bind(sqlx::query_as::<_, OpenedRestoreClaim>(
                    sqlx::AssertSqlSafe(OPEN_AND_CLAIM_USER_RESTORE_SQL.as_str()),
                ))
                .bind(sandbox_id)
                .bind(execution_ownership_ttl_secs)
                .fetch_optional(tx.as_sqlx())
                .await
                .map_err(DbError::from);
            let claimed = row.as_ref().ok().and_then(|row| {
                row.as_ref()
                    .filter(|row| row.claimed)
                    .map(|row| RestoreClaimRow {
                        lifecycle: row.lifecycle.clone(),
                        restore_epoch: Some(row.opened_epoch),
                    })
            });
            let opened = row.map(|row| row.map(|row| (row.opened_epoch, row.opened_in)));
            match tx
                .resolve_first(first, sandbox_id, opened, Some(&from))
                .await?
            {
                lifecycle_lease::first_write::Resolved::Opened => {
                    return finish_user_restore_claim(tx, sandbox_id, claimed).await;
                }
                lifecycle_lease::first_write::Resolved::Missed => {
                    return finish_user_restore_claim(tx, sandbox_id, None).await;
                }
                lifecycle_lease::first_write::Resolved::Retry(again) => first = again,
            }
        }
    }
    tx.open_pending_from(sandbox_id, &["suspended", "restoring"])
        .await?;
    let claimed = sqlx::query_as::<_, RestoreClaimRow>(crate::lease_sql!(
        "WITH candidate AS (
                     SELECT id, lifecycle
                       FROM (SELECT sp.*, sx.* FROM sandboxes sp JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) sandboxes
                      WHERE id = $1
                        AND (
                          LOWER(TRIM(lifecycle)) = 'suspended'
                          OR (
                            LOWER(TRIM(lifecycle)) = 'restoring'
                            AND evacuation_restore_target IS NULL
                          )
                        )
                        AND NOT (", pplx_space_sandbox_execution::k8s_execution!("sandboxes"), "
                             AND sandboxes.execution_active
                             AND sandboxes.execution_state IN ('creating', 'created', 'recovering', 'running')
                             AND sandboxes.execution_updated_at >
                                 NOW() - make_interval(secs => $2)
                        )
                        AND NOT (
                          LOWER(TRIM(lifecycle)) = 'suspended'
                          AND current_local_artifact_kind IS NOT DISTINCT FROM 'disk'
                        )
                        AND (
                          SELECT 1
                            FROM sandbox_runtime_upgrade_dispatches d
                           WHERE d.sandbox_id = sandboxes.id
                             AND d.settled_at IS NULL
                        ) IS NULL
                        AND ",
        crate::fence_row!("sandboxes", "$3"),
        "
                      FOR UPDATE
                 ),
                 updated AS (
                     UPDATE sandboxes s
                        SET lifecycle = 'restoring',
                            evacuation_restore_target = NULL
                       FROM candidate c
                      WHERE s.id = c.id
                      RETURNING c.lifecycle, s.lifecycle_epoch
                 )
                 SELECT lifecycle, lifecycle_epoch AS restore_epoch
                   FROM updated"
    ))
    .bind(sandbox_id)
    .bind(execution_ownership_ttl_secs)
    .bind(lifecycle_lease::fence_epoch(sandbox_id))
    .fetch_optional(tx.as_sqlx())
    .await
    .map_err(DbError::from)?;
    finish_user_restore_claim(tx, sandbox_id, claimed).await
}

/// Ends a user restore claim's transaction: a fresh `suspended ->
/// restoring` claim commits through [`commit_fresh_restore_claim`].
async fn finish_user_restore_claim(
    tx: claim_handle::ClaimTx<'_>,
    sandbox_id: SandboxId,
    claimed: Option<RestoreClaimRow>,
) -> Result<Option<RestoreClaimRow>, RestoreClaimError> {
    if let Some(row) = &claimed
        && !row.lifecycle.trim().eq_ignore_ascii_case("restoring")
    {
        commit_fresh_restore_claim(tx, sandbox_id).await?;
    } else {
        tx.end(true).await?;
    }
    Ok(claimed)
}

/// The user restore claim's tests on sandbox row `$row`, besides its
/// lifecycle: no fresh live execution (`$9` the ownership TTL in seconds),
/// no disk-only artifact behind a `suspended` row, no unsettled runtime
/// upgrade dispatch, and no evacuation target on a `restoring` row.
macro_rules! user_restore_claimable {
    ($row:literal) => {
        concat!(
            "(LOWER(TRIM(",
            $row,
            ".lifecycle)) = 'suspended' OR ",
            $row,
            ".evacuation_restore_target IS NULL)
             AND NOT (",
            pplx_space_sandbox_execution::k8s_execution!($row),
            "
                  AND ",
            $row,
            ".execution_active
                  AND ",
            $row,
            ".execution_state IN ('creating', 'created', 'recovering', 'running')
                  AND ",
            $row,
            ".execution_updated_at > NOW() - make_interval(secs => $9))
             AND NOT (LOWER(TRIM(",
            $row,
            ".lifecycle)) = 'suspended'
                  AND ",
            $row,
            ".current_local_artifact_kind IS NOT DISTINCT FROM 'disk')
             AND (SELECT 1 FROM sandbox_runtime_upgrade_dispatches d
                   WHERE d.sandbox_id = ",
            $row,
            ".id AND d.settled_at IS NULL) IS NULL"
        )
    };
}

/// [`claim_user_restore_checked_with_policy`]'s claim when it opens the
/// operation: `$1` to `$7` the open
/// ([`lifecycle_lease::first_write::FirstOpen::bind`]), `$8` the sandbox,
/// `$9` the ownership TTL. It opens on a `suspended` or `restoring` row and
/// claims it only when the claim's own tests hold, read under the row lock
/// the candidate takes (Postgres returns the newest version after a wait).
static OPEN_AND_CLAIM_USER_RESTORE_SQL: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| {
        sql!(concat!(
            "WITH candidate AS (
                 SELECT id, lifecycle, ",
            user_restore_claimable!("sandboxes"),
            " AS claimable
                   FROM (SELECT p.id, p.current_local_artifact_kind, p.evacuation_restore_target,
                                p.lifecycle, x.execution_active, x.execution_pod_name,
                                x.execution_state, x.execution_updated_at
                           FROM sandboxes p
                           JOIN sandbox_execution x ON x.execution_sandbox_id = p.id
                          WHERE p.id = $8
                            AND LOWER(TRIM(p.lifecycle)) IN ('suspended', 'restoring')
                            FOR UPDATE OF p FOR SHARE OF x) sandboxes
             )
             UPDATE sandboxes s
                SET lifecycle = CASE WHEN c.claimable THEN 'restoring' ELSE s.lifecycle END,
                    evacuation_restore_target = CASE
                        WHEN c.claimable THEN NULL ELSE s.evacuation_restore_target
                    END, ",
            crate::open_set!("s"),
            "
               FROM candidate c
              WHERE s.id = c.id
                AND ",
            crate::open_guard!("s"),
            "
          RETURNING ",
            crate::open_returning!("s"),
            ", c.claimable AS claimed, c.lifecycle"
        ))
    });

#[derive(sqlx::FromRow)]
struct OpenedRestoreClaim {
    opened_epoch: i64,
    opened_in: Option<String>,
    claimed: bool,
    lifecycle: String,
}

/// Delegates to [`claim_user_restore_checked`].
pub async fn claim_user_restore(
    exec: impl RestoreClaimHandle<'_>,
    id: SandboxId,
    own_ttl: i64,
) -> Result<Option<RestoreClaimRow>, DbError> {
    Ok(claim_user_restore_checked(exec, id, own_ttl).await?)
}

/// Claim a markerless `restoring` row for a re-drive without moving its
/// lifecycle: lock it inside the caller's restore operation. Writes nothing.
/// Returns the claimed row and the epoch it ran under, or `None` when the row
/// isn't a markerless `restoring` row, an active execution did work within
/// `execution_ownership_ttl_secs`, or the lifecycle lease refuses the caller
/// (another operation's epoch, or outside any operation while one is open or
/// a hold is set).
pub async fn claim_markerless_restoring_lease(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    execution_ownership_ttl_secs: i64,
) -> Result<Option<RestoreClaimRow>, DbError> {
    claim_markerless_restoring_lease_sqlx(
        executor.into_sqlx(),
        sandbox_id,
        execution_ownership_ttl_secs,
    )
    .await
}

async fn claim_markerless_restoring_lease_sqlx(
    executor: impl sqlx::PgExecutor<'_>,
    sandbox_id: SandboxId,
    execution_ownership_ttl_secs: i64,
) -> Result<Option<RestoreClaimRow>, DbError> {
    Ok(sqlx::query_as::<_, RestoreClaimRow>(crate::lease_sql!(
        "SELECT lifecycle, lifecycle_epoch AS restore_epoch
           FROM (SELECT sp.*, sx.* FROM sandboxes sp JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) sandboxes
          WHERE id = $1
            AND LOWER(TRIM(lifecycle)) = 'restoring'
            AND evacuation_restore_target IS NULL
            AND NOT (", pplx_space_sandbox_execution::k8s_execution!("sandboxes"), "
                 AND sandboxes.execution_active
                 AND sandboxes.execution_state IN ('creating', 'created', 'recovering', 'running')
                 AND sandboxes.execution_updated_at > NOW() - make_interval(secs => $2)
            )
            AND (
              SELECT 1
                FROM sandbox_runtime_upgrade_dispatches d
               WHERE d.sandbox_id = sandboxes.id
                 AND d.settled_at IS NULL
            ) IS NULL
            AND ",
        crate::fence_row!("sandboxes", "$3"),
        "
          FOR UPDATE"
    ))
    .bind(sandbox_id)
    .bind(execution_ownership_ttl_secs)
    .bind(lifecycle_lease::fence_epoch(sandbox_id))
    .fetch_optional(executor)
    .await?)
}

/// Like [`claim_markerless_restoring_lease`], optionally enforcing an
/// implicit-wake policy check atomically under the same `FOR UPDATE` row lock
/// before claiming the row.
pub async fn claim_markerless_restoring_lease_with_policy(
    executor: impl RestoreClaimHandle<'_>,
    sandbox_id: SandboxId,
    execution_ownership_ttl_secs: i64,
    policy_check: Option<ImplicitWakePolicyCheck>,
) -> Result<Option<RestoreClaimRow>, RestoreClaimError> {
    let mut tx = executor.begin_claim().await?;
    if let Some(policy_check) = policy_check
        && let Err(err) =
            check_implicit_wake_policy_sqlx(tx.as_sqlx(), sandbox_id, policy_check).await
    {
        tx.end(false).await?;
        return Err(err);
    }
    // A deferred wake opens here, before the claim reads the epoch it
    // returns, so a later open in the same operation can't move it.
    tx.open_pending_from(sandbox_id, &["restoring"]).await?;
    let claimed = claim_markerless_restoring_lease_sqlx(
        tx.as_sqlx(),
        sandbox_id,
        execution_ownership_ttl_secs,
    )
    .await?;
    tx.end(true).await?;
    Ok(claimed)
}

/// Commit `restoring -> started` (and `on_node`) for the restore that
/// claimed the row at `restore_epoch`. Writes an **operation step** (the
/// claim's completion). Returns whether the row moved.
///
/// The row must still be `restoring`, its lease still at that epoch and
/// allowing the caller, with a routable active execution behind it, or a
/// `managed_by` other than Kubernetes ([`routable_execution_or_non_k8s`]).
/// A row a rollback, the sweeper, a suspend or a delete has moved on matches
/// nothing.
pub async fn complete_owned_user_restore(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    restore_epoch: i64,
) -> Result<bool, DbError> {
    let routable = routable_execution_or_non_k8s("sandboxes", "$3");
    let query = format!(
        "UPDATE sandboxes sandboxes_w
                SET lifecycle = 'started', placement = 'on_node'
               FROM (SELECT p.id, p.hold_reason, p.lifecycle, p.lifecycle_epoch, p.managed_by,
                            p.op_kind, x.execution_active, x.execution_pod_ip, x.execution_state
                       FROM sandboxes p
                       JOIN sandbox_execution x ON x.execution_sandbox_id = p.id
                      WHERE p.id = $1
                        FOR NO KEY UPDATE OF p FOR SHARE OF x) sandboxes
              WHERE sandboxes_w.id = sandboxes.id
                AND sandboxes.lifecycle = 'restoring'
                AND {owns}
                AND {routable}
                AND {allows}",
        owns = crate::epoch_owns!("sandboxes", "$2"),
        allows = crate::fence_row!("sandboxes", "$4"),
    );
    let completed = sqlx::query(sqlx::AssertSqlSafe(sql!(query.as_str())))
        .bind(sandbox_id)
        .bind(restore_epoch)
        .bind(SubstrateKind::Kubernetes)
        .bind(lifecycle_lease::fence_epoch(sandbox_id))
        .execute(executor.into_sqlx())
        .await?
        .rows_affected();
    Ok(completed == 1)
}

/// Revert an abandoned restore claim to `suspended` whose execution the
/// caller retired in this transaction: unplace the row and clear
/// `placement_changed_at`. Writes an **operation step** (the claim's
/// compensation).
///
/// No lifecycle or lease predicate of its own; it relies on the caller's row
/// lock, taken on `restoring` (and, when the claim wrote a lease token, on
/// that token), and on the caller's proof that the pre-restore source is still restorable.
/// The caller must pass its open transaction.
pub async fn revert_restore_claim_retiring_placement<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    revert_restore_claim_retiring_placement_preserving_window(tx, sandbox_id, false).await
}

/// Revert an abandoned restore claim with no execution at all to
/// `suspended`, clearing `placement_changed_at`. Writes an **operation step**
/// (the claim's compensation).
///
/// No lifecycle or lease predicate of its own; it relies on the caller's row
/// lock and on the caller's proof that the pre-restore source is still
/// restorable. The caller must pass its open transaction.
pub async fn revert_restore_claim_clearing_placement_clock<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    revert_restore_claim_clearing_placement_clock_preserving_window(tx, sandbox_id, false).await
}

/// Revert an abandoned restore claim's lifecycle to `suspended`, leaving
/// its execution, placement and placement clock as the restore left them.
/// Writes an **operation step** (the claim's compensation).
///
/// No lifecycle or lease predicate of its own; it relies on the caller's row
/// lock. The caller must pass its open transaction.
pub async fn revert_restore_claim_lifecycle<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    revert_restore_claim_lifecycle_preserving_window(tx, sandbox_id, false).await
}

/// Window-preserving variant of [`revert_restore_claim_retiring_placement`].
pub async fn revert_restore_claim_retiring_placement_preserving_window<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    keep_restoring: bool,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    // The fence in the update's own predicate. No row is a refusal or a
    // gone row, which the fence answers as before (`LF001`); a row the
    // fence takes after all (it moved since) gets the update under the lock
    // the fence now holds.
    let q = crate::lease_sql!(
        "UPDATE sandboxes SET lifecycle = CASE WHEN $2 THEN lifecycle ELSE 'suspended' END, placement = 'unplaced', active_node_id = NULL, placement_changed_at = CASE WHEN $2 AND lifecycle_changed_at IS NOT NULL AND placement_changed_at < lifecycle_changed_at THEN placement_changed_at ELSE NULL END WHERE id = $1 AND ",
        crate::fence_row!("sandboxes", "$3")
    );
    let revert = || {
        sqlx::query(q)
            .bind(sandbox_id)
            .bind(keep_restoring)
            .bind(lifecycle_lease::fence_epoch(sandbox_id))
    };
    if revert()
        .execute((&mut *tx).into_sqlx())
        .await?
        .rows_affected()
        == 0
    {
        lifecycle_lease::assert_fence(&mut *tx, sandbox_id).await?;
        revert().execute((&mut *tx).into_sqlx()).await?;
    }
    Ok(())
}

/// Window-preserving variant of [`revert_restore_claim_clearing_placement_clock`].
pub async fn revert_restore_claim_clearing_placement_clock_preserving_window<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    keep_restoring: bool,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    // The fence in the update's own predicate. No row is a refusal or a
    // gone row, which the fence answers as before (`LF001`); a row the
    // fence takes after all (it moved since) gets the update under the lock
    // the fence now holds.
    let q = crate::lease_sql!(
        "UPDATE sandboxes SET lifecycle = CASE WHEN $2 THEN lifecycle ELSE 'suspended' END, placement_changed_at = CASE WHEN $2 AND lifecycle_changed_at IS NOT NULL AND placement_changed_at < lifecycle_changed_at THEN placement_changed_at ELSE NULL END WHERE id = $1 AND ",
        crate::fence_row!("sandboxes", "$3")
    );
    let revert = || {
        sqlx::query(q)
            .bind(sandbox_id)
            .bind(keep_restoring)
            .bind(lifecycle_lease::fence_epoch(sandbox_id))
    };
    if revert()
        .execute((&mut *tx).into_sqlx())
        .await?
        .rows_affected()
        == 0
    {
        lifecycle_lease::assert_fence(&mut *tx, sandbox_id).await?;
        revert().execute((&mut *tx).into_sqlx()).await?;
    }
    Ok(())
}

/// Window-preserving variant of [`revert_restore_claim_lifecycle`]. A row
/// kept `restoring` is re-driven by the next restore operation, which bumps
/// the epoch past this claim's.
pub async fn revert_restore_claim_lifecycle_preserving_window<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    keep_restoring: bool,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    // The fence in the update's own predicate. No row is a refusal or a
    // gone row, which the fence answers as before (`LF001`); a row the
    // fence takes after all (it moved since) gets the update under the lock
    // the fence now holds.
    let q = crate::lease_sql!(
        "UPDATE sandboxes SET lifecycle = CASE WHEN $2 THEN lifecycle ELSE 'suspended' END WHERE id = $1 AND ",
        crate::fence_row!("sandboxes", "$3")
    );
    let revert = || {
        sqlx::query(q)
            .bind(sandbox_id)
            .bind(keep_restoring)
            .bind(lifecycle_lease::fence_epoch(sandbox_id))
    };
    if revert()
        .execute((&mut *tx).into_sqlx())
        .await?
        .rows_affected()
        == 0
    {
        lifecycle_lease::assert_fence(&mut *tx, sandbox_id).await?;
        revert().execute((&mut *tx).into_sqlx()).await?;
    }
    Ok(())
}

/// Lock the sandbox row `FOR UPDATE` while it is still `restoring`, until
/// the caller's transaction ends. With `restore_epoch` the row's lease must
/// still be at that epoch (the claim being reverted still owns it); `None`
/// (the evacuation claim) skips the epoch check. Returns whether the row
/// matched and has no unsettled runtime-upgrade dispatch. A row that already
/// fails the lifecycle guard when the statement reads it is not locked; one
/// that matches it stays locked until the transaction ends even when this
/// returns `false`.
///
/// It locks first and checks the epoch and the dispatches in a second
/// statement, so `READ COMMITTED` reads them as of after the lock. The revert
/// takes it in its own statement first, so its later statements read the
/// snapshots and executions as of after the lock too. The caller must pass
/// its open transaction.
pub async fn lock_restore_claim<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    restore_epoch: Option<i64>,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let locked: Option<bool> = sqlx::query_scalar(sql!(
        "SELECT TRUE
               FROM sandboxes
              WHERE id = $1
                AND lifecycle = 'restoring'
                FOR UPDATE"
    ))
    .bind(sandbox_id)
    .fetch_optional((&mut *tx).into_sqlx())
    .await?;
    if locked.is_none() {
        return Ok(false);
    }
    let owned: bool = sqlx::query_scalar(crate::lease_sql!(
        "SELECT (
             SELECT 1
               FROM sandbox_runtime_upgrade_dispatches d
              WHERE d.sandbox_id = $1
                AND d.settled_at IS NULL
         ) IS NULL
         AND ($2::bigint IS NULL OR ",
        crate::epoch_owns_id!("$1", "$2"),
        ")"
    ))
    .bind(sandbox_id)
    .bind(restore_epoch)
    .fetch_one(tx.into_sqlx())
    .await?;
    Ok(owned)
}

/// Lock the sandbox row `FOR UPDATE` until the caller's transaction ends,
/// and read its lifecycle epoch: `None` when no row exists.
///
/// The caller compares the epoch under the lock, so a cleanup by a superseded
/// owner serializes against the operation that took over, whose acquire
/// updates the row. The caller must pass its open transaction.
pub async fn lock_restore_epoch<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
) -> Result<Option<i64>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_scalar::<_, i64>(sql!(
        "SELECT lifecycle_epoch
           FROM sandboxes
          WHERE id = $1
            FOR UPDATE"
    ))
    .bind(sandbox_id)
    .fetch_optional(tx.into_sqlx())
    .await?)
}

/// What [`restore_revert_evidence`] reads of one row: the active execution
/// the reverted claim created, if one is identifiable (its generation and
/// pod name), whether any active execution exists, whether the pre-restore
/// source is proven restorable once the row is `suspended`, whether reverting
/// to `suspended` would forfeit the pre-claim source window to a post-claim
/// snapshot, and whether the `restoring` retry has a proven source when the row
/// stays `restoring` instead.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreRevertEvidence {
    pub claimed_generation: Option<i64>,
    pub claimed_pod_name: Option<String>,
    pub any_active_execution: bool,
    pub source_proven: bool,
    pub forfeits_window: bool,
    pub forfeits_window_retaining_placement: bool,
    pub retry_source_proven: bool,
}

/// Read the evidence a restore revert decides on, after
/// [`lock_restore_claim`] in the caller's transaction. A plain read: it takes
/// no lock, and a missing row is an error
/// ([`DbErrorKind::NotFound`](pplx_space_postgres_pool::DbErrorKind::NotFound)).
///
/// The claimed execution is an active one created at or after the row's
/// `lifecycle_changed_at` that carries `activation_attempt` (its attempt id
/// and generation) or, with no attempt, any such execution when the claim
/// owns an epoch (`restore_epoch`). Under the caller's row lock no other claim
/// can replace the execution, and `lifecycle_changed_at` still reads this
/// claim's `restoring` transition, so that execution is the one this claim
/// created. Both `source_proven` and `retry_source_proven` require agreement
/// between the timestamp-ordered `K8sStore` selector
/// (`suspend_restore_storage_uri`) and automatic capture-ordered selection
/// before retiring an active execution.
/// The caller must pass its open transaction.
pub async fn restore_revert_evidence<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    restore_epoch: Option<i64>,
    activation_attempt: Option<(SandboxActivationAttemptId, i64)>,
) -> Result<RestoreRevertEvidence, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    /// Built once: every input is a literal or a bind placeholder.
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let susp_proven = restore_retry_suspended_revert_agreed("s", false);
        let susp_retaining = restore_retry_suspended_revert_agreed("s", true);
        let forfeits_window = restore_revert_forfeits_window_agreed("s", false);
        let forfeits_retaining = restore_revert_forfeits_window_agreed("s", true);
        let retry_proven = restore_retry_source_agreed("s");
        sql!(format!(
            "SELECT claimed.generation,
                    claimed.pod_name,
                    ({k8s_s}
                           AND s.execution_active
                    ),
                    proofs.susp_proven,
                    CASE WHEN proofs.susp_proven THEN FALSE ELSE {forfeits_window} END,
                    CASE WHEN proofs.susp_retaining THEN FALSE ELSE {forfeits_retaining} END,
                    proofs.retry_proven
               FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) s
               CROSS JOIN LATERAL (SELECT {susp_proven} AS susp_proven, {susp_retaining} AS susp_retaining, {retry_proven} AS retry_proven) proofs
               LEFT JOIN LATERAL (
                   SELECT s.execution_generation AS generation, s.execution_pod_name AS pod_name
 WHERE {k8s_s}
                      AND s.execution_active
                      AND s.execution_created_at >= s.lifecycle_changed_at
                      AND CASE
                              WHEN $3::uuid IS NOT NULL
                                  THEN s.execution_activation_attempt_id = $3
                                       AND s.execution_generation = $4
                              ELSE $2::bigint IS NOT NULL
                          END
               ) claimed ON TRUE
              WHERE s.id = $1", k8s_s = pplx_space_sandbox_execution::k8s_execution!("s")
        ))
    });
    let (
        claimed_generation,
        claimed_pod_name,
        any_active_execution,
        source_proven,
        forfeits_window,
        forfeits_window_retaining_placement,
        retry_source_proven,
    ): (Option<i64>, Option<String>, bool, bool, bool, bool, bool) =
        sqlx::query_as(sqlx::AssertSqlSafe(QUERY.as_str()))
            .bind(sandbox_id)
            .bind(restore_epoch)
            .bind(activation_attempt.map(|(attempt, _)| attempt))
            .bind(activation_attempt.map(|(_, generation)| generation))
            .fetch_one(tx.into_sqlx())
            .await?;
    Ok(RestoreRevertEvidence {
        claimed_generation,
        claimed_pod_name,
        any_active_execution,
        source_proven,
        forfeits_window,
        forfeits_window_retaining_placement,
        retry_source_proven,
    })
}

/// What [`restore_ownership_snapshot`] reads of one row: its lifecycle and
/// evacuation marker, and the seconds left on another restore operation open
/// on its lease and on its active execution's ownership window, each floored
/// at zero.
#[derive(Debug, Clone, PartialEq)]
pub struct RestoreOwnershipSnapshot {
    pub lifecycle: String,
    pub evacuation_restore_target: Option<String>,
    /// True when `suspended` with a `disk`-only pin.
    pub memory_dropped: bool,
    /// True while `suspended` with a memory drop's seal open on its lease
    /// (`crate::memory_drop::sealed`).
    pub memory_drop_sealed: bool,
    pub lease_remaining_secs: f64,
    pub execution_remaining_secs: f64,
}

/// Read the restore gate of one row, as a caller does after a restore claim
/// matched nothing. `None` when no row exists.
///
/// The lease remainder counts only a restore operation at an epoch other
/// than the caller's ([`lifecycle_lease::fence_epoch`]): the caller's own is
/// no rival. The execution's window counts only an active execution in
/// `creating`, `created`, `recovering` or `running`, and runs
/// `execution_ownership_ttl_secs` past its `updated_at`. A plain read: it
/// takes no lock, and both remainders are against the database's `NOW()`.
pub async fn restore_ownership_snapshot(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    execution_ownership_ttl_secs: i64,
) -> Result<Option<RestoreOwnershipSnapshot>, DbError> {
    let row: Option<(String, Option<String>, bool, bool, f64, f64)> = sqlx::query_as(crate::lease_sql!(
        "SELECT s.lifecycle,
                    s.evacuation_restore_target,
                    COALESCE(LOWER(TRIM(s.lifecycle)) = 'suspended' AND s.current_local_artifact_kind IS NOT DISTINCT FROM 'disk', FALSE),
                    COALESCE(LOWER(TRIM(s.lifecycle)) = 'suspended' AND ",
        crate::sealed_by_drop!("s"),
        ", FALSE),
                    ",
        crate::foreign_op_remaining!("s", "'restore'", "$3"),
        ",
                    GREATEST(
                        CASE
                          WHEN e.state IN ('creating', 'created', 'recovering', 'running')
                          THEN EXTRACT(EPOCH FROM (
                              e.updated_at + make_interval(secs => $2) - NOW()
                          ))
                          ELSE 0.0
                        END,
                        0.0
                    )::float8
               FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) s
               LEFT JOIN LATERAL (SELECT s.execution_state AS state, s.execution_updated_at AS updated_at, s.id AS sandbox_id, s.execution_active AS active WHERE ", pplx_space_sandbox_execution::k8s_execution!("s"), " AND s.execution_active) e ON TRUE
              WHERE s.id = $1"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(execution_ownership_ttl_secs)
    .bind(lifecycle_lease::fence_epoch(sandbox_id))
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(row.map(
        |(
            lifecycle,
            evacuation_restore_target,
            memory_dropped,
            memory_drop_sealed,
            lease_remaining_secs,
            execution_remaining_secs,
        )| RestoreOwnershipSnapshot {
            lifecycle,
            evacuation_restore_target,
            memory_dropped,
            memory_drop_sealed,
            lease_remaining_secs,
            execution_remaining_secs,
        },
    ))
}

/// What [`observe_user_restores`] reads of one row: the
/// [`RestoreOwnershipSnapshot`] fields, and the active execution's
/// generation, state, pod name and pod IP (`host(pod_ip)`), all `None`
/// without one.
#[derive(Debug, Clone, PartialEq)]
pub struct UserRestoreObservationRow {
    pub sandbox_id: SandboxId,
    pub lifecycle: String,
    pub evacuation_restore_target: Option<String>,
    pub memory_dropped: bool,
    pub lease_remaining_secs: f64,
    pub execution_remaining_secs: f64,
    pub generation: Option<i64>,
    pub execution_state: Option<String>,
    pub pod_name: Option<String>,
    pub pod_ip: Option<String>,
}

/// Read the restore gate and active execution of every row in `sandbox_ids`,
/// in one statement, so each row's lifecycle, lease, marker and execution
/// are read together. Rows that don't exist are missing from the result.
///
/// The remainders are as [`restore_ownership_snapshot`] computes them, except
/// that an observer owns no epoch, so every open restore operation counts,
/// and a `suspended` row's open suspend operation (a memory drop's seal)
/// counts too: the row is in flight until the seal ends. A plain read: it
/// takes no lock.
pub async fn observe_user_restores(
    executor: impl Executor<'_>,
    sandbox_ids: &[SandboxId],
    execution_ownership_ttl_secs: i64,
) -> Result<Vec<UserRestoreObservationRow>, DbError> {
    type Row = (
        Uuid,
        String,
        Option<String>,
        bool,
        f64,
        f64,
        Option<i64>,
        Option<String>,
        Option<String>,
        Option<String>,
    );
    let rows = sqlx::query_as::<_, Row>(crate::lease_sql!(
        "SELECT s.id,
                    s.lifecycle,
                    s.evacuation_restore_target,
                    COALESCE(LOWER(TRIM(s.lifecycle)) = 'suspended' AND s.current_local_artifact_kind IS NOT DISTINCT FROM 'disk', FALSE),
                    GREATEST(",
        crate::foreign_op_remaining!("s", "'restore'", "NULL"),
        ", CASE WHEN LOWER(TRIM(s.lifecycle)) = 'suspended' THEN ",
        crate::foreign_op_remaining!("s", "'suspend'", "NULL"),
        " ELSE 0.0 END),
                    GREATEST(
                        CASE
                          WHEN e.state IN ('creating', 'created', 'recovering', 'running')
                          THEN EXTRACT(EPOCH FROM (
                              e.updated_at + make_interval(secs => $2) - NOW()
                          ))
                          ELSE 0.0
                        END,
                        0.0
                    )::float8,
                    e.generation,
                    e.state,
                    e.pod_name,
                    host(e.pod_ip)
               FROM (SELECT sp.*, sx.* FROM sandboxes sp LEFT JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) s
               LEFT JOIN LATERAL (SELECT s.execution_state AS state, s.execution_updated_at AS updated_at, s.execution_generation AS generation, s.execution_pod_name AS pod_name, s.execution_pod_ip AS pod_ip, s.id AS sandbox_id, s.execution_active AS active WHERE ", pplx_space_sandbox_execution::k8s_execution!("s"), " AND s.execution_active) e ON TRUE
              WHERE s.id = ANY($1)"
    ))
    .bind(
        sandbox_ids
            .iter()
            .map(|sandbox_id| sandbox_id.as_uuid())
            .collect::<Vec<_>>(),
    )
    .bind(execution_ownership_ttl_secs)
    .fetch_all(executor.into_sqlx())
    .await?;
    Ok(rows
        .into_iter()
        .map(
            |(
                sandbox_id,
                lifecycle,
                evacuation_restore_target,
                memory_dropped,
                lease_remaining_secs,
                execution_remaining_secs,
                generation,
                execution_state,
                pod_name,
                pod_ip,
            )| UserRestoreObservationRow {
                sandbox_id: SandboxId::from_uuid(sandbox_id),
                lifecycle,
                evacuation_restore_target,
                memory_dropped,
                lease_remaining_secs,
                execution_remaining_secs,
                generation,
                execution_state,
                pod_name,
                pod_ip,
            },
        )
        .collect())
}

#[cfg(test)]
mod tests;
