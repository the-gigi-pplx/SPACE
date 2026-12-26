//! The `sandboxes` BEFORE UPDATE triggers' WHEN guards
//! (`20261226000255_sandboxes_trigger_guards`): `updated_at` compares every
//! column but the bookkeeping ones, and each other guard lets its function
//! run exactly when it changes the row.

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
    "execution_generation",
    "execution_active",
    "execution_pod_name",
    "execution_pod_namespace",
    "execution_pod_uid",
    "execution_pod_ip",
    "execution_k8s_node_name",
    "execution_state",
    "execution_created_at",
    "execution_updated_at",
    "execution_terminated_at",
    "execution_activation_attempt_id",
    "execution_activation_attempt_expires_at",
    "execution_activation_attempt_target_state",
    "execution_route_activation_id",
    "execution_pod_materialized_at",
    "execution_runtime_upgrade_operation_id",
    "execution_runtime_upgrade_target_environment_ref",
    "execution_runtime_upgrade_authorization_id",
    "stopped_residue_k8s_node_names",
    "superseded_below_generation",
    "replaced_generations",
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
    let definition: String = sqlx::query_scalar(sql!(
        "SELECT pg_get_triggerdef(oid)
           FROM pg_trigger
          WHERE tgrelid = 'public.sandboxes'::regclass AND tgname = 'sandboxes_set_updated_at'"
    ))
    .fetch_one(&db.pool)
    .await?;
    let definition = definition.to_lowercase();
    // Postgres stores the row comparison expanded into one
    // `new.c IS DISTINCT FROM old.c` per column.
    let compared = |column: &str| {
        definition.contains(&format!("(new.{column} is distinct from old.{column})"))
    };
    for column in &columns {
        let bookkeeping = BOOKKEEPING.contains(&column.as_str());
        assert!(
            bookkeeping || compared(column),
            "sandboxes.{column} is neither bookkeeping nor in sandboxes_set_updated_at's \
             comparison; add it to one of them"
        );
        assert!(
            !(bookkeeping && column != "updated_at" && compared(column)),
            "sandboxes.{column} is bookkeeping but sandboxes_set_updated_at compares it"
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
        "UPDATE sandboxes SET lifecycle = 'started', stopped_residue_k8s_node_names = '{n1}'
          WHERE id = $1"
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
