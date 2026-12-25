//! What a request the lease refused reads to answer: see
//! [`refusal_facts`].

use pplx_space_postgres_pool::Executor;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use time::OffsetDateTime;

use super::LeaseError;

/// What a refused request needs to answer: the row's stored lifecycle, the
/// open operation's deadline if one is open, and the database's clock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefusalFacts {
    pub lifecycle: String,
    pub op_deadline: Option<OffsetDateTime>,
    pub now: OffsetDateTime,
}

/// The row's [`RefusalFacts`]; `None` when there is no row. Read only on a
/// refusal's path.
pub async fn refusal_facts(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<RefusalFacts>, LeaseError> {
    let row: Option<(String, Option<OffsetDateTime>, OffsetDateTime)> = sqlx::query_as(sql!(
        "SELECT lifecycle, op_deadline, now()
           FROM sandboxes
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(row.map(|(lifecycle, op_deadline, now)| RefusalFacts {
        lifecycle,
        op_deadline,
        now,
    }))
}
