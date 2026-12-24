//! The store for `sandbox_documents`: the Postgres backend of the sandbox
//! aggregate prototype (`pplx-space-sandbox-aggregate-model`,
//! `docs/transmuter/c2-sandbox-aggregate/README.md`).
//!
//! One row per sandbox: the document as `jsonb` and its version. Verbs are
//! free functions that run in the executor their caller passes, and
//! [`PgDocumentStore`] composes them into the model's
//! [`SandboxDocumentStore`] so the model's [`drive`] loop runs against
//! Postgres unchanged.
//!
//! A row changes only through [`compare_and_set_document`], whose `UPDATE`
//! matches the version the writer read. Under READ COMMITTED, two writers
//! that read the same version both reach the row; the second waits on the
//! first's row lock, re-checks `version` against the committed row and
//! matches nothing. So exactly one write per version commits, without an
//! explicit lock or a retry inside the store.
//!
//! [`drive`]: pplx_space_sandbox_aggregate_model::drive

pub mod feed;

use pplx_space_postgres_pool::{Db, DbError, Executor};
use pplx_space_sandbox_aggregate_model::{
    CasOutcome, CreateOutcome, DocumentVersion, SandboxDocument, SandboxDocumentStore, Versioned,
};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use sqlx::types::{Json, JsonValue};
use uuid::Uuid;

/// Why a verb returned no answer.
#[derive(Debug, thiserror::Error)]
pub enum DocumentStoreError {
    #[error(transparent)]
    Database(#[from] DbError),
    /// A stored row this code can't read as a document.
    #[error("sandbox {sandbox_id}'s document: {source}")]
    Decode {
        sandbox_id: SandboxId,
        #[source]
        source: DocumentDecodeError,
    },
    #[error("encode a sandbox document")]
    Encode(#[source] serde_json::Error),
}

/// Why a stored row isn't a document this code reads.
#[derive(Debug, thiserror::Error)]
pub enum DocumentDecodeError {
    /// The document's `schema` isn't [`SandboxDocument::SCHEMA`], or it has
    /// none. A newer writer's document is held, never guessed at.
    #[error("schema {schema:?} is not {}", SandboxDocument::SCHEMA)]
    UnknownSchema { schema: Option<u64> },
    #[error("malformed document")]
    Malformed(#[source] serde_json::Error),
    /// `version` is below 1; the table's CHECK forbids it.
    #[error("version {0} is below 1")]
    Version(i64),
}

impl DocumentDecodeError {
    /// The decode failure's snake_case name, for logs and metric labels.
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::UnknownSchema { .. } => "unknown_schema",
            Self::Malformed(_) => "malformed",
            Self::Version(_) => "version",
        }
    }
}

/// A stored row: the version and the document, or why the document doesn't
/// decode.
pub type StoredDocument = Result<Versioned, DocumentDecodeError>;

/// Decode one stored row. The document arrives as the text Postgres prints
/// (`doc::text`), not as a driver-decoded JSON value, so JSON this code
/// can't parse (a number past `f64`, nesting past serde's limit) fails this
/// row alone rather than the whole read.
fn decode(version: i64, doc: &str) -> StoredDocument {
    let version = u64::try_from(version)
        .ok()
        .and_then(DocumentVersion::new)
        .ok_or(DocumentDecodeError::Version(version))?;
    let doc: JsonValue = serde_json::from_str(doc).map_err(DocumentDecodeError::Malformed)?;
    let schema = doc.get("schema").and_then(JsonValue::as_u64);
    if schema != Some(u64::from(SandboxDocument::SCHEMA)) {
        return Err(DocumentDecodeError::UnknownSchema { schema });
    }
    let document = serde_json::from_value(doc).map_err(DocumentDecodeError::Malformed)?;
    Ok(Versioned { version, document })
}

fn encode(document: &SandboxDocument) -> Result<JsonValue, DocumentStoreError> {
    serde_json::to_value(document).map_err(DocumentStoreError::Encode)
}

fn version_param(version: DocumentVersion) -> i64 {
    // The table's version is a bigint; a version past i64::MAX would need
    // 2^63 writes to one row.
    i64::try_from(version.get()).unwrap_or(i64::MAX)
}

/// Store `document` at version 1 for `sandbox_id`, unless the sandbox has a
/// document. Returns whether it stored one.
///
/// The insert holds a share lock on the sandbox's row until it commits, so
/// it waits for a writer that changed the row before the document existed
/// (the legacy fence trigger had nothing to bump for it) to end first. A
/// step that reads the new document then reads that writer's row too, and
/// a later writer's change bumps the document. A sandbox with no row still
/// gets its document.
///
/// # Errors
///
/// The database's error, or the document's encoding error.
pub async fn insert_document(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    document: &SandboxDocument,
) -> Result<bool, DocumentStoreError> {
    let doc = encode(document)?;
    let inserted = sqlx::query(sql!(
        "WITH fence AS (
             SELECT 1 FROM sandboxes WHERE id = $1 FOR SHARE
         )
         INSERT INTO sandbox_documents (sandbox_id, version, doc)
         SELECT $1, 1, $2
           FROM (SELECT count(*) FROM fence) AS fenced
         ON CONFLICT (sandbox_id) DO NOTHING"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(Json(doc))
    .execute(executor.into_sqlx())
    .await
    .map_err(DbError::from)?
    .rows_affected();
    Ok(inserted == 1)
}

/// The sandbox's document and its version, or `None` when it has none.
///
/// # Errors
///
/// The database's error, or [`DocumentStoreError::Decode`] for a row this
/// code can't read.
pub async fn document_by_id(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<Versioned>, DocumentStoreError> {
    let row: Option<(i64, String)> = sqlx::query_as(sql!(
        "SELECT version, doc::text FROM sandbox_documents WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id.as_uuid())
    .fetch_optional(executor.into_sqlx())
    .await
    .map_err(DbError::from)?;
    row.map(|(version, doc)| {
        decode(version, &doc).map_err(|source| DocumentStoreError::Decode { sandbox_id, source })
    })
    .transpose()
}

/// The stored version of the sandbox's document, without decoding it.
///
/// # Errors
///
/// The database's error.
pub async fn document_version(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<DocumentVersion>, DocumentStoreError> {
    let version: Option<i64> = sqlx::query_scalar(sql!(
        "SELECT version FROM sandbox_documents WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id.as_uuid())
    .fetch_optional(executor.into_sqlx())
    .await
    .map_err(DbError::from)?;
    Ok(version
        .and_then(|v| u64::try_from(v).ok())
        .and_then(DocumentVersion::new))
}

/// The documents of `sandbox_ids` that exist, each decoded or with why it
/// doesn't decode. In no particular order.
///
/// # Errors
///
/// The database's error.
pub async fn documents_by_ids(
    executor: impl Executor<'_>,
    sandbox_ids: &[SandboxId],
) -> Result<Vec<(SandboxId, StoredDocument)>, DocumentStoreError> {
    let ids: Vec<Uuid> = sandbox_ids.iter().map(|id| id.as_uuid()).collect();
    let rows: Vec<(Uuid, i64, String)> = sqlx::query_as(sql!(
        "SELECT sandbox_id, version, doc::text FROM sandbox_documents WHERE sandbox_id = ANY($1)"
    ))
    .bind(ids)
    .fetch_all(executor.into_sqlx())
    .await
    .map_err(DbError::from)?;
    Ok(rows
        .into_iter()
        .map(|(id, version, doc)| (SandboxId::from_uuid(id), decode(version, &doc)))
        .collect())
}

/// Up to `limit` document sandbox ids after `after` (from the first when
/// `None`), in id order: the follower's walk for documents whose sandbox is
/// gone. Separate statements keep a later page's `sandbox_id > $1` an index
/// range under a generic plan.
///
/// # Errors
///
/// The database's error.
pub async fn document_ids_page(
    executor: impl Executor<'_>,
    after: Option<SandboxId>,
    limit: u32,
) -> Result<Vec<SandboxId>, DocumentStoreError> {
    let ids: Vec<Uuid> = match after {
        None => {
            sqlx::query_scalar(sql!(
                "SELECT sandbox_id FROM sandbox_documents ORDER BY sandbox_id LIMIT $1"
            ))
            .bind(i64::from(limit))
            .fetch_all(executor.into_sqlx())
            .await
        }
        Some(after) => {
            sqlx::query_scalar(sql!(
                "SELECT sandbox_id FROM sandbox_documents
                  WHERE sandbox_id > $1
                  ORDER BY sandbox_id
                  LIMIT $2"
            ))
            .bind(after.as_uuid())
            .bind(i64::from(limit))
            .fetch_all(executor.into_sqlx())
            .await
        }
    }
    .map_err(DbError::from)?;
    Ok(ids.into_iter().map(SandboxId::from_uuid).collect())
}

/// The highest sandbox id with a document, or `None` with none: the end of
/// a walk over [`document_ids_page`] that shouldn't chase documents added
/// while it runs.
///
/// # Errors
///
/// The database's error.
pub async fn document_ids_high_water(
    executor: impl Executor<'_>,
) -> Result<Option<SandboxId>, DocumentStoreError> {
    let id: Option<Uuid> = sqlx::query_scalar(sql!(
        "SELECT sandbox_id FROM sandbox_documents ORDER BY sandbox_id DESC LIMIT 1"
    ))
    .fetch_optional(executor.into_sqlx())
    .await
    .map_err(DbError::from)?;
    Ok(id.map(SandboxId::from_uuid))
}

/// Replace the sandbox's document with `document` at `expected` plus one,
/// if its stored version is still `expected`. Top-level keys this code
/// doesn't know (a newer writer's optional field, same schema) are kept:
/// every known field is always encoded, so the merge only carries the
/// unknown ones over. The merge is shallow, so a field added inside a
/// nested object (the operation, say) needs a schema bump, which this code
/// holds rather than rewrites; see [`SandboxDocument::SCHEMA`]. Returns the new version, or
/// `None` when the stored version is another one or there is no row; then
/// nothing was written.
///
/// # Errors
///
/// The database's error, or the document's encoding error.
pub async fn compare_and_set_document(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    expected: DocumentVersion,
    document: &SandboxDocument,
) -> Result<Option<DocumentVersion>, DocumentStoreError> {
    let doc = encode(document)?;
    let written: Option<i64> = sqlx::query_scalar(sql!(
        "UPDATE sandbox_documents
            SET version = version + 1, doc = doc || $3, updated_at = now()
          WHERE sandbox_id = $1 AND version = $2
         RETURNING version"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(version_param(expected))
    .bind(Json(doc))
    .fetch_optional(executor.into_sqlx())
    .await
    .map_err(DbError::from)?;
    Ok(written
        .and_then(|v| u64::try_from(v).ok())
        .and_then(DocumentVersion::new))
}

/// Delete the documents of `sandbox_ids` that this code can read, for a
/// follower pruning documents whose sandbox row is gone. Returns how many it
/// deleted.
///
/// A document is deleted only when it decodes as the reader decodes it, and
/// only at the version that was decoded. Anything else (a newer schema, a
/// missing or non-numeric one, a schema-1 document with a field this code
/// can't parse) is held: a newer follower may still need it during a
/// mixed-version rollout. A document rewritten after the read is held too,
/// and the next prune decodes it again.
///
/// # Errors
///
/// The database's error.
pub async fn delete_documents(
    db: &Db,
    sandbox_ids: &[SandboxId],
) -> Result<u64, DocumentStoreError> {
    let ids: Vec<Uuid> = sandbox_ids.iter().map(|id| id.as_uuid()).collect();
    let rows: Vec<(Uuid, i64, String)> = sqlx::query_as(sql!(
        "SELECT sandbox_id, version, doc::text
           FROM sandbox_documents
          WHERE sandbox_id = ANY($1)"
    ))
    .bind(ids)
    .fetch_all(db.into_sqlx())
    .await
    .map_err(DbError::from)?;
    let (ids, versions): (Vec<Uuid>, Vec<i64>) = rows
        .into_iter()
        .filter(|(_, version, doc)| decode(*version, doc).is_ok())
        .map(|(id, version, _)| (id, version))
        .unzip();
    if ids.is_empty() {
        return Ok(0);
    }
    Ok(sqlx::query(sql!(
        "DELETE FROM sandbox_documents d
          USING unnest($1::uuid[], $2::bigint[]) AS t(sandbox_id, version)
          WHERE d.sandbox_id = t.sandbox_id AND d.version = t.version"
    ))
    .bind(ids)
    .bind(versions)
    .execute(db.into_sqlx())
    .await
    .map_err(DbError::from)?
    .rows_affected())
}

/// The model's storage contract over the pool: each call runs its verbs
/// as separate statements on [`Db`].
#[derive(Clone, Debug)]
pub struct PgDocumentStore {
    db: Db,
}

impl PgDocumentStore {
    pub fn new(db: Db) -> Self {
        Self { db }
    }

    pub fn db(&self) -> &Db {
        &self.db
    }
}

impl SandboxDocumentStore for PgDocumentStore {
    type Error = DocumentStoreError;

    async fn create(
        &self,
        id: SandboxId,
        document: &SandboxDocument,
    ) -> Result<CreateOutcome, DocumentStoreError> {
        loop {
            if insert_document(&self.db, id, document).await? {
                return Ok(CreateOutcome::Created);
            }
            // The conflicting row committed before the insert returned, so
            // this later statement sees it; only a delete in between hides
            // it, and then the insert goes again.
            if let Some(existing) = document_by_id(&self.db, id).await? {
                return Ok(CreateOutcome::Exists(existing));
            }
        }
    }

    async fn load(&self, id: SandboxId) -> Result<Option<Versioned>, DocumentStoreError> {
        document_by_id(&self.db, id).await
    }

    async fn compare_and_set(
        &self,
        id: SandboxId,
        expected: DocumentVersion,
        document: &SandboxDocument,
    ) -> Result<CasOutcome, DocumentStoreError> {
        if let Some(version) = compare_and_set_document(&self.db, id, expected, document).await? {
            return Ok(CasOutcome::Written(version));
        }
        // Read after the refused update: a version at least as new as the
        // one that refused it.
        let current = document_version(&self.db, id).await?;
        Ok(CasOutcome::Stale { current })
    }
}

#[cfg(test)]
mod tests;
