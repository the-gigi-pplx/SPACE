//! What a request the lease refused reads to answer: see
//! [`refusal_facts`]. And the admission gate's facts from a row
//! ([`admission_facts`]).

use pplx_space_golden_lifecycle::admission;
use pplx_space_postgres_pool::Executor;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle, is_tombstone};
use pplx_space_sql_locator::sql;
use time::OffsetDateTime;

use super::{LeaseColumns, LeaseError};

/// What a refused request needs to answer: the row's stored lifecycle, the
/// open operation and its deadline if one is open, whether a hold is set,
/// and the database's clock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefusalFacts {
    pub lifecycle: String,
    pub op_kind: Option<String>,
    pub op_deadline: Option<OffsetDateTime>,
    pub held: bool,
    pub now: OffsetDateTime,
}

impl RefusalFacts {
    /// What the admission gate reads of the row ([`admission_facts`]).
    pub fn admission(&self) -> Option<admission::Facts> {
        admission_facts(&self.lifecycle, self.op_kind.as_deref(), self.held)
    }
}

/// The row's [`RefusalFacts`]; `None` when there is no row. Read only on a
/// refusal's path.
pub async fn refusal_facts(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<RefusalFacts>, LeaseError> {
    type Row = (
        String,
        Option<String>,
        Option<OffsetDateTime>,
        bool,
        OffsetDateTime,
    );
    let row: Option<Row> = sqlx::query_as(sql!(
        "SELECT lifecycle, op_kind, op_deadline, hold_reason IS NOT NULL, now()
           FROM sandboxes
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(row.map(
        |(lifecycle, op_kind, op_deadline, held, now)| RefusalFacts {
            lifecycle,
            op_kind,
            op_deadline,
            held,
            now,
        },
    ))
}

/// The admission gate's facts from a row's stored `lifecycle`, its open
/// operation's kind and whether a hold is set: a tombstone has no live
/// row. `None` when this release can't read the lifecycle or the kind,
/// which the gate's own read refuses as unreadable.
pub fn admission_facts(
    lifecycle: &str,
    op_kind: Option<&str>,
    held: bool,
) -> Option<admission::Facts> {
    let open = match op_kind {
        Some(kind) => Some(kind.parse().ok()?),
        None => None,
    };
    let lifecycle = lifecycle.trim().to_ascii_lowercase();
    let lifecycle = if is_tombstone(&lifecycle) {
        None
    } else {
        Some(lifecycle.parse::<SandboxLifecycle>().ok()?)
    };
    Some(admission::Facts {
        lifecycle,
        open,
        held,
    })
}

/// [`admission_facts`] from a row the caller already read: its lease
/// columns and stored lifecycle. No statement of its own.
pub fn seen_admission_facts(lease: &LeaseColumns, lifecycle: &str) -> Option<admission::Facts> {
    admission_facts(
        lifecycle,
        lease.op_kind.as_deref(),
        lease.hold_reason.is_some(),
    )
}
