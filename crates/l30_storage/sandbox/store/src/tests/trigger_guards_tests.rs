//! The `sandboxes` BEFORE UPDATE trigger: one unguarded trigger
//! (`20261226000302_sandboxes_one_before_update_trigger`) whose function runs
//! the five old triggers' bodies, each under its old WHEN guard
//! (`20261226000255_sandboxes_trigger_guards`): `updated_at` compares every
//! column but the bookkeeping ones, and each other block changes the row
//! exactly when its old trigger did.

use super::*;

/// The columns a change to which doesn't advance `updated_at`. A column added
/// to `sandboxes` either goes here or into the trigger's comparison.
const BOOKKEEPING: &[&str] = &[
    "updated_at",
    "last_used_at",
    "last_access_at",
    "last_command_at",
    "next_auto_event_at",
    "lifecycle_epoch",
    "op_kind",
    "op_owner",
    "op_origin",
    "op_opened_at",
    "op_deadline",
    "op_key",
    "op_key_epoch",
    "op_join",
    "last_outcome",
    "last_outcome_at",
    "hold_reason",
    "failing_run",
    "failing_run_vetted",
    "op_captured_epoch",
    "op_superseded_keys",
];

#[tokio::test(flavor = "current_thread")]
async fn updated_at_compares_every_column_but_the_bookkeeping_ones() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let columns: Vec<String> = sqlx::query_scalar(sql!(
        "SELECT attname::TEXT
           FROM pg_attribute
          WHERE attrelid = 'public.sandboxes'::regclass AND attnum > 0 AND NOT attisdropped
          ORDER BY attnum"
    ))
    .fetch_all(&db.pool)
    .await?;
    let triggers: Vec<(String, String)> = sqlx::query_as(sql!(
        "SELECT pg_get_triggerdef(t.oid), p.prosrc
           FROM pg_trigger t JOIN pg_proc p ON p.oid = t.tgfoid
          WHERE t.tgrelid = 'public.sandboxes'::regclass AND NOT t.tgisinternal
            AND (t.tgtype & 19) = 19"
    ))
    .fetch_all(&db.pool)
    .await?;
    // One BEFORE UPDATE row trigger with no WHEN: a WHEN compiles on every
    // statement execution, while the function's plans are cached.
    let [(trigger, body)] = triggers.as_slice() else {
        return Err(format!("sandboxes has one BEFORE UPDATE row trigger: {triggers:?}").into());
    };
    assert!(
        trigger.contains("sandboxes_before_update") && !trigger.to_lowercase().contains(" when "),
        "sandboxes_before_update has no WHEN: {trigger}"
    );
    let referenced = |text: &str, prefix: &str| -> std::collections::BTreeSet<String> {
        text.to_lowercase()
            .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '.'))
            .filter_map(|token| token.strip_prefix(prefix).map(str::to_owned))
            .collect()
    };
    // Only the updated_at comparison counts: the other blocks read columns
    // (lifecycle, say) that the comparison must name on its own.
    let body = body.to_lowercase();
    let comparison = body
        .split_once("if row(")
        .and_then(|(_, rest)| rest.split_once(" then"))
        .map(|(comparison, _)| comparison.to_owned())
        .unwrap_or_default();
    assert!(
        comparison.contains("is distinct from row("),
        "sandboxes_before_update compares a row for updated_at: {body}"
    );
    let (new_side, old_side) = (
        referenced(&comparison, "new."),
        referenced(&comparison, "old."),
    );
    let compared = |column: &str| new_side.contains(column) && old_side.contains(column);
    for column in &columns {
        let bookkeeping = BOOKKEEPING.contains(&column.as_str());
        assert!(
            bookkeeping || compared(column),
            "sandboxes.{column} is neither bookkeeping nor in sandboxes_before_update's \
             comparison; add it to one of them"
        );
        assert!(
            !(bookkeeping && column != "updated_at" && compared(column)),
            "sandboxes.{column} is bookkeeping but sandboxes_before_update compares it"
        );
    }
    for column in BOOKKEEPING {
        assert!(
            columns.iter().any(|c| c == column),
            "BOOKKEEPING names {column}, which sandboxes doesn't have"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn bookkeeping_writes_leave_updated_at_and_the_lifecycle_stamp() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let id = insert_sandbox(&db.pool, Some("trigger-guards"), "started").await?;
    let before = read_updated_at(&db.pool, id).await?;
    let stamp = || async {
        sqlx::query_scalar::<_, time::OffsetDateTime>(sql!(
            "SELECT lifecycle_changed_at FROM sandboxes WHERE id = $1"
        ))
        .bind(id)
        .fetch_one(&db.pool)
        .await
    };
    let changed_before = stamp().await?;

    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle_epoch = lifecycle_epoch + 1, op_kind = 'start', op_owner = 'test',
                op_origin = 'started', op_opened_at = NOW(),
                op_deadline = NOW() + INTERVAL '1 minute', last_outcome = 'opened',
                last_outcome_at = NOW()
          WHERE id = $1"
    ))
    .bind(id)
    .execute(&db.pool)
    .await?;
    assert_eq!(read_updated_at(&db.pool, id).await?, before, "an op open");
    assert_eq!(stamp().await?, changed_before, "an op open");

    // The same lifecycle written again isn't a lifecycle change.
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'started', hold_reason = NULL WHERE id = $1"
    ))
    .bind(id)
    .execute(&db.pool)
    .await?;
    assert_eq!(
        read_updated_at(&db.pool, id).await?,
        before,
        "a rewrite to itself"
    );
    assert_eq!(stamp().await?, changed_before, "a rewrite to itself");

    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'stopped' WHERE id = $1"
    ))
    .bind(id)
    .execute(&db.pool)
    .await?;
    assert!(
        read_updated_at(&db.pool, id).await? > before,
        "a lifecycle change"
    );
    assert!(stamp().await? > changed_before, "a lifecycle change");
    Ok(())
}

/// `updated_at` moves exactly when the update leaves it as it was and changes
/// a compared column: not on an activity stamp, a no-op rewrite or a
/// bookkeeping write, yes on a compared change alone or beside bookkeeping,
/// and a value the update sets itself is kept.
#[tokio::test(flavor = "current_thread")]
async fn updated_at_moves_exactly_on_a_compared_change() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let id = insert_sandbox(&db.pool, Some("updated-at-pin"), "started").await?;
    let write = |statement: &'static str| {
        let pool = db.pool.clone();
        async move {
            sqlx::query(sqlx::AssertSqlSafe(statement))
                .bind(id)
                .execute(&pool)
                .await
        }
    };
    let mut before = read_updated_at(&db.pool, id).await?;

    for (statement, what) in [
        (
            sql!("UPDATE sandboxes SET last_access_at = NOW(), last_used_at = NOW() WHERE id = $1"),
            "an activity stamp",
        ),
        (
            sql!("UPDATE sandboxes SET name = name, metadata = metadata WHERE id = $1"),
            "a no-op rewrite",
        ),
        (
            sql!(
                "UPDATE sandboxes SET lifecycle_epoch = lifecycle_epoch + 1, hold_reason = NULL WHERE id = $1"
            ),
            "a bookkeeping write",
        ),
    ] {
        write(statement).await?;
        assert_eq!(read_updated_at(&db.pool, id).await?, before, "{what}");
    }

    for (statement, what) in [
        (
            sql!("UPDATE sandboxes SET name = 'updated-at-pin-2' WHERE id = $1"),
            "a compared change",
        ),
        (
            sql!(
                "UPDATE sandboxes SET lifecycle_epoch = lifecycle_epoch + 1, name = 'updated-at-pin-b' WHERE id = $1"
            ),
            "a compared change beside bookkeeping",
        ),
    ] {
        write(statement).await?;
        let after = read_updated_at(&db.pool, id).await?;
        assert!(after > before, "{what}");
        before = after;
    }

    write(sql!(
        "UPDATE sandboxes SET name = 'updated-at-pin-3',
                updated_at = TIMESTAMPTZ '2001-02-03 04:05:06+00'
          WHERE id = $1"
    ))
    .await?;
    assert_eq!(
        read_updated_at(&db.pool, id).await?,
        time::OffsetDateTime::from_unix_timestamp(981_173_106)?,
        "an updated_at the update sets is kept"
    );
    Ok(())
}

/// The clearing triggers still clear: the pending-readiness flag and the
/// restore-failure preservation flag on a move out of their lifecycle, the
/// evacuation target on a move out of suspend and restore, and the restore
/// attempt counters whenever there's no target, each stamping `updated_at`.
#[tokio::test(flavor = "current_thread")]
async fn the_clearing_triggers_still_clear() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let id = insert_sandbox(&db.pool, Some("trigger-clears"), "restoring").await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET preserve_local_artifact_on_restore_failure = TRUE,
                evacuation_restore_target = 'started', restore_attempt_count = 2,
                next_restore_attempt_at = NOW()
          WHERE id = $1"
    ))
    .bind(id)
    .execute(&db.pool)
    .await?;
    type Flags = (
        bool,
        bool,
        Option<String>,
        i32,
        Option<time::OffsetDateTime>,
    );
    let flags = || async {
        sqlx::query_as::<_, Flags>(sql!(
            "SELECT command_ready_pending, preserve_local_artifact_on_restore_failure,
                    evacuation_restore_target, restore_attempt_count, next_restore_attempt_at
               FROM sandboxes WHERE id = $1"
        ))
        .bind(id)
        .fetch_one(&db.pool)
        .await
    };
    let (_, preserve, target, attempts, _) = flags().await?;
    assert!(
        preserve && target.is_some() && attempts == 2,
        "set while restoring"
    );

    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'started', command_ready_pending = TRUE WHERE id = $1"
    ))
    .bind(id)
    .execute(&db.pool)
    .await?;
    let (pending, preserve, target, attempts, next) = flags().await?;
    assert!(pending, "started keeps the pending-readiness flag");
    assert!(!preserve, "leaving restoring clears the preservation flag");
    assert_eq!(target, None, "leaving restore clears the evacuation target");
    assert_eq!(
        (attempts, next),
        (0, None),
        "no target clears the attempt counters"
    );

    let before = read_updated_at(&db.pool, id).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'stopped' WHERE id = $1"
    ))
    .bind(id)
    .execute(&db.pool)
    .await?;
    assert!(
        !flags().await?.0,
        "leaving started clears the pending-readiness flag"
    );
    assert!(read_updated_at(&db.pool, id).await? > before);

    // A row whose counters were left set without a target (an insert can
    // leave one so) has them cleared by any update, which stamps it.
    sqlx::query(sql!(
        "UPDATE sandboxes SET restore_attempt_count = 3 WHERE id = $1"
    ))
    .bind(id)
    .execute(&db.pool)
    .await?;
    assert_eq!(flags().await?.3, 0, "no target clears the attempt counter");
    Ok(())
}
