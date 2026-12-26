//! Characterization of the statements that place and end a create:
//! [`create::record_created_placement`] and
//! [`create::record_created_placement_if_unplaced_creating`], and
//! [`create::finalize_created`], the create's closing write. A failed
//! create's rollback deletes the row through the delete path's own
//! statements and has none here.

use super::*;
use crate::create;

/// `active_node_id`, `placement_changed_at IS NOT NULL`, `lifecycle`,
/// `placement` and `command_ready_pending`, as stored.
type Placement = (Option<NodeId>, bool, String, String, bool);

async fn read_placement(pool: &PgPool, id: Uuid) -> TestResult<Placement> {
    Ok(sqlx::query_as::<_, Placement>(sql!(
        "SELECT active_node_id, placement_changed_at IS NOT NULL, lifecycle, placement,
                command_ready_pending
           FROM sandboxes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

#[tokio::test(flavor = "current_thread")]
async fn record_created_placement_records_the_node_on_any_lifecycle() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };

    // No lifecycle predicate, so a `failed` row is written too.
    for lifecycle in ["creating", "failed"] {
        let id = insert_sandbox(&db.pool, None, lifecycle).await?;
        let (_, changed_at_set, ..) = read_placement(&db.pool, id).await?;
        assert!(
            !changed_at_set,
            "{lifecycle} row starts with no placement change"
        );
        let node = NodeId::new();

        create::record_created_placement(&db.pool, SandboxId::from_uuid(id), node).await?;

        let (active_node_id, changed_at_set, stored_lifecycle, placement, _) =
            read_placement(&db.pool, id).await?;
        assert_eq!(active_node_id, Some(node), "{lifecycle} row's node");
        assert!(
            changed_at_set,
            "{lifecycle} row's placement_changed_at stamped"
        );
        assert_eq!(stored_lifecycle, lifecycle, "lifecycle unchanged");
        assert_eq!(
            placement, "unplaced",
            "{lifecycle} row's placement unchanged"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn finalize_created_records_command_readiness_on_a_creating_row() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };

    for command_ready in [false, true] {
        let id = insert_sandbox(&db.pool, None, "creating").await?;
        let node = NodeId::new();

        let matched = create::finalize_created(
            &db.pool,
            SandboxId::from_uuid(id),
            "started",
            "on_node",
            Some(node),
            command_ready,
        )
        .await?;

        assert!(
            matched,
            "command_ready = {command_ready}: a creating row matches"
        );
        let (active_node_id, _, lifecycle, placement, command_ready_pending) =
            read_placement(&db.pool, id).await?;
        assert_eq!(
            (active_node_id, lifecycle.as_str(), placement.as_str()),
            (Some(node), "started", "on_node"),
            "command_ready = {command_ready}: the reported state"
        );
        assert_eq!(
            command_ready_pending, !command_ready,
            "command_ready = {command_ready}: pending is its inverse"
        );
    }
    Ok(())
}

async fn seed_sbx(pool: &sqlx::PgPool, lifecycle: &str) -> TestResult<(Uuid, SandboxId)> {
    let uuid = insert_sandbox(pool, None, lifecycle).await?;
    Ok((uuid, SandboxId::from_uuid(uuid)))
}

/// Places the row on `node` (or unplaces it) and opens the restoring
/// create's operation at epoch 1, as the create's insert does at its row's
/// first epoch, unless it's already open. Returns the epoch that owns it.
async fn set_restore_lease(pool: &sqlx::PgPool, id: Uuid, node: Option<NodeId>) -> TestResult<i64> {
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = $1, placement = CASE WHEN $1 IS NULL THEN 'unplaced' ELSE 'on_node' END WHERE id = $2"
    ))
    .bind(node)
    .bind(id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle_epoch = GREATEST(lifecycle_epoch, $2), op_kind = 'restore', op_owner = 'create-test',
                op_origin = 'restoring', op_opened_at = NOW(), op_deadline = NOW() + INTERVAL '5 minutes'
          WHERE id = $1 AND op_kind IS NULL"
    ))
    .bind(id)
    .bind(1_i64)
    .execute(pool)
    .await?;
    let epoch = sqlx::query_scalar(sql!("SELECT lifecycle_epoch FROM sandboxes WHERE id = $1"))
        .bind(id)
        .fetch_one(pool)
        .await?;
    Ok(epoch)
}

#[tokio::test(flavor = "current_thread")]
async fn fenced_create_placement_and_finalize_hold_their_node() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;

    let (creating, creating_id) = seed_sbx(pool, "creating").await?;
    let (node_a, node_b) = (NodeId::new(), NodeId::new());
    create::record_created_placement_if_unplaced_creating(pool, creating_id, node_a).await?;
    let (rn, cs, lc, pl, _) = read_placement(pool, creating).await?;
    assert_eq!(
        (rn, cs, lc.as_str(), pl.as_str()),
        (Some(node_a), true, "creating", "unplaced")
    );

    let finalize_on_node = |id: SandboxId, node: NodeId, token: Option<i64>| async move {
        let finalize = create::finalize_created(pool, id, "started", "on_node", Some(node), true);
        match token {
            Some(epoch) => {
                crate::lifecycle_lease::fenced(
                    id,
                    pplx_space_golden_lifecycle::lease::Epoch::new(epoch),
                    finalize,
                )
                .await
            }
            None => finalize.await,
        }
    };
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = $1, placement = 'on_node', placement_changed_at = NOW(), command_ready_pending = TRUE WHERE id = $2"
    ))
    .bind(node_b)
    .bind(creating)
    .execute(pool)
    .await?;
    create::record_created_placement_if_unplaced_creating(pool, creating_id, node_a).await?;
    assert_eq!(read_placement(pool, creating).await?.0, Some(node_b));
    let unpl =
        create::finalize_created(pool, creating_id, "started", "unplaced", None, true).await?;
    assert!(!finalize_on_node(creating_id, node_a, None).await? && !unpl);
    assert!(finalize_on_node(creating_id, node_b, None).await?);
    let (n, ch, lc, pl, pend) = read_placement(pool, creating).await?;
    assert_eq!(
        (n, ch, lc.as_str(), pl.as_str(), pend),
        (Some(node_b), true, "started", "on_node", false)
    );
    assert!(!finalize_on_node(creating_id, node_a, None).await?);
    assert!(finalize_on_node(creating_id, node_b, None).await?);

    let (r_fin, r_fin_id) = seed_sbx(pool, "restoring").await?;
    let fin_tok = set_restore_lease(pool, r_fin, Some(node_b)).await?;
    assert!(!finalize_on_node(r_fin_id, node_a, Some(fin_tok + 1)).await?);
    assert!(finalize_on_node(r_fin_id, node_a, Some(fin_tok)).await?);
    assert_eq!(read_placement(pool, r_fin).await?.0, Some(node_a));
    assert!(!finalize_on_node(r_fin_id, node_b, Some(fin_tok + 1)).await?);

    for lifecycle in ["failed", "quarantined"] {
        let (id, sbx) = seed_sbx(pool, lifecycle).await?;
        create::record_created_placement_if_unplaced_creating(pool, sbx, node_a).await?;
        let (node, changed, lc, ..) = read_placement(pool, id).await?;
        assert_eq!((node, changed, lc.as_str()), (None, false, lifecycle));
    }
    Ok(())
}

/// A restoring create's finalize that waits on a takeover of its operation
/// reads the epoch the takeover left, not its snapshot from before the wait,
/// and doesn't publish over the repair.
#[tokio::test(flavor = "current_thread")]
async fn a_restoring_finalize_that_waits_on_a_takeover_refuses() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = NodeId::new();
    let (id, sandbox_id) = seed_sbx(pool, "restoring").await?;
    let epoch = set_restore_lease(pool, id, Some(node)).await?;

    let mut takeover = pool.begin().await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle_epoch = lifecycle_epoch + 1, op_owner = 'reconciler'
          WHERE id = $1"
    ))
    .bind(id)
    .execute(&mut *takeover)
    .await?;
    let commit = async {
        // Long enough for the finalize to queue on the sandbox row.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        takeover.commit().await
    };
    let (finalized, committed) = tokio::join!(
        crate::lifecycle_lease::fenced(
            sandbox_id,
            pplx_space_golden_lifecycle::lease::Epoch::new(epoch),
            create::finalize_created(pool, sandbox_id, "started", "on_node", Some(node), true),
        ),
        commit
    );
    committed?;
    assert!(!finalized?, "the taken-over create doesn't publish");
    assert_eq!(read_placement(pool, id).await?.2, "restoring");
    Ok(())
}
