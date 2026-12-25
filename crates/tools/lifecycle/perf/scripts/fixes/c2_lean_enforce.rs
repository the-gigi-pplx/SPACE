
// Fix prototype (off unless PERF_C2_LEAN=1), appended to the exported C2
// tree's `aggregate_enforce.rs` by `scripts/prepare-trees.py`: the same
// enforced step in fewer round trips.
//
// - `plan` marks the transaction and reads the row and its document in one
//   statement instead of three. One snapshot covers both reads, so a legacy
//   write that commits after it bumps the version the plan holds, and the
//   compare-and-set fails as before. A sandbox with no document falls back
//   to the branch's path, which takes the row lock.
// - `commit` re-reads the row and compare-and-sets the document in one
//   statement, and writes the plan's catch-up and command as one write at
//   the version plus the number of writes. Every top-level field is always
//   encoded, so merging the last write equals merging each in turn. A row
//   whose stored spelling differs from the plan's falls back too.

fn perf_lean() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| std::env::var("PERF_C2_LEAN").as_deref() == Ok("1"))
}

type PerfLeanRow = (
    String,
    String,
    Option<Uuid>,
    OffsetDateTime,
    OffsetDateTime,
    Option<i64>,
    Option<String>,
);

async fn perf_lean_read(
    tx: &mut Tx<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<(Versioned, RowTuple)>, EnforceError> {
    let row: Option<PerfLeanRow> = sqlx::query_as(sql!(
        "SELECT mark.m, s.lifecycle, s.active_node_id, s.lifecycle_changed_at, now(),
                d.version, d.doc::text
           FROM (SELECT set_config($2, 'enforce', TRUE) AS m) AS mark
          CROSS JOIN sandboxes s
           LEFT JOIN sandbox_documents d ON d.sandbox_id = s.id
          WHERE s.id = $1"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(WRITER_SETTING)
    .fetch_optional(Executor::into_sqlx(&mut *tx))
    .await
    .map_err(DbError::from)?;
    let Some((_, lifecycle, node, changed_at, now, Some(version), Some(doc))) = row else {
        return Ok(None);
    };
    let read = pplx_space_sandbox_aggregate_store::perf_decode(version, &doc)
        .map_err(|source| DocumentStoreError::Decode { sandbox_id, source })?;
    Ok(Some((read, (lifecycle, node, changed_at, now))))
}

async fn perf_lean_commit(
    tx: &mut Tx<'_>,
    plan: &mut Plan,
    expected: DocumentVersion,
) -> Result<Option<Versioned>, EnforceError> {
    let sandbox_id = plan.sandbox_id;
    let Some(last) = plan.writes.last() else {
        return Ok(None);
    };
    let doc = serde_json::to_value(last).map_err(DocumentStoreError::Encode)?;
    let writes = i64::try_from(plan.writes.len()).unwrap_or(i64::MAX);
    let expected = i64::try_from(expected.get()).unwrap_or(i64::MAX);
    let row: Option<(String, OffsetDateTime, Option<i64>)> = sqlx::query_as(sql!(
        "WITH r AS (
             SELECT lifecycle, lifecycle_changed_at FROM sandboxes WHERE id = $1
         ),
         w AS (
             UPDATE sandbox_documents d
                SET version = d.version + $4,
                    doc = d.doc || $3 || jsonb_build_object(
                        'lifecycle_changed_at',
                        (extract(epoch FROM r.lifecycle_changed_at) * 1000000)::bigint),
                    updated_at = now()
               FROM r
              WHERE d.sandbox_id = $1 AND d.version = $2 AND r.lifecycle = $5
          RETURNING d.version
         )
         SELECT r.lifecycle, r.lifecycle_changed_at, (SELECT version FROM w) FROM r"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(expected)
    .bind(sqlx::types::Json(doc))
    .bind(writes)
    .bind(plan.to.as_str())
    .fetch_optional(Executor::into_sqlx(&mut *tx))
    .await
    .map_err(DbError::from)?;
    let Some((lifecycle, changed_at, written)) = row else {
        return Err(EnforceError::Missing(sandbox_id));
    };
    let found = stored(sandbox_id, lifecycle.clone())?;
    if found != plan.to {
        return Err(EnforceError::Projection {
            sandbox_id,
            decided: plan.to,
            found,
        });
    }
    if written.is_none() {
        if lifecycle != plan.to.as_str() {
            return Ok(None);
        }
        return Err(EnforceError::Raced(sandbox_id));
    }
    plan.document.document.lifecycle_changed_at = to_document_precision(changed_at);
    Ok(Some(plan.document.clone()))
}
