//! The execution columns split into `sandbox_execution`, under the lock order
//! every writer follows: the sandbox row first (`FOR NO KEY UPDATE`), then
//! the execution row. A child write at a superseded epoch is refused even
//! when it waited out the bump, a parent statement that reads the child never
//! acts on child values a writer changed under it, and writers of both
//! interleaved never deadlock.

use pplx_space_postgres_pool::Executor;

use super::*;

/// Gives `id` an active `running` execution at generation 1, pod IP unset.
async fn activate(pool: &PgPool, id: SandboxId) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandbox_execution
            SET execution_generation = 1, execution_active = TRUE,
                execution_state = 'running', execution_pod_name = 'space-sbx-g1',
                execution_pod_namespace = 'space', execution_pod_uid = 'uid-g1',
                execution_created_at = NOW(), execution_updated_at = NOW()
          WHERE execution_sandbox_id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

/// A child-only write in the store's shape: lock the sandbox row with the
/// columns the fence reads, then write (and so lock) the execution row only
/// while the fence at `epoch` holds. Returns the rows written.
async fn write_pod_ip(
    executor: impl Executor<'_>,
    id: SandboxId,
    epoch: i64,
    ip: &str,
) -> Result<u64, DbError> {
    Ok(sqlx::query(crate::lease_sql!(
        "UPDATE sandbox_execution sx_w SET execution_pod_ip = $3::INET, execution_updated_at = NOW()
           FROM (SELECT p.id, p.lifecycle_epoch, p.op_kind, p.hold_reason
                   FROM sandboxes p WHERE p.id = $1 FOR NO KEY UPDATE) s
          WHERE sx_w.execution_sandbox_id = s.id AND ",
        crate::fence_row!("s", "$2")
    ))
    .bind(id)
    .bind(epoch)
    .bind(ip)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected())
}

async fn pod_ip(pool: &PgPool, id: SandboxId) -> TestResult<Option<String>> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT host(execution_pod_ip) FROM sandbox_execution WHERE execution_sandbox_id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

/// A parent write that acts only while the execution is active, in the
/// store's shape: the sandbox and execution rows come from the locked
/// derived table, so a wait on the sandbox row rereads both.
async fn touch_if_active(
    executor: impl Executor<'_>,
    id: SandboxId,
) -> Result<Option<SandboxId>, DbError> {
    Ok(sqlx::query_scalar(crate::lease_sql!(
        "UPDATE sandboxes s_w SET last_access_at = NOW() FROM ",
        crate::locked_sandbox!("$1"),
        " s WHERE s_w.id = s.id AND s.execution_active RETURNING s_w.id"
    ))
    .bind(id)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// The same parent write over a plain join, which locks nothing on the
/// execution row: a wait on the sandbox row rechecks only the sandbox row.
async fn touch_if_active_plain_join(
    pool: &PgPool,
    id: SandboxId,
) -> Result<Option<SandboxId>, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "UPDATE sandboxes s_w SET last_access_at = NOW()
           FROM sandbox_execution x
          WHERE x.execution_sandbox_id = s_w.id AND s_w.id = $1 AND x.execution_active
          RETURNING s_w.id"
    ))
    .bind(id)
    .fetch_optional(pool)
    .await?)
}

/// Retires the execution in the store's child-write shape, unfenced.
async fn retire(executor: impl Executor<'_>, id: SandboxId) -> Result<u64, DbError> {
    Ok(sqlx::query(crate::lease_sql!(
        "UPDATE sandbox_execution sx_w
            SET execution_active = FALSE, execution_state = 'replaced',
                execution_terminated_at = NOW(), execution_updated_at = NOW()
           FROM (SELECT p.id FROM sandboxes p WHERE p.id = $1 FOR NO KEY UPDATE) s
          WHERE sx_w.execution_sandbox_id = s.id AND sx_w.execution_active"
    ))
    .bind(id)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected())
}

#[tokio::test]
async fn a_child_write_at_a_superseded_epoch_is_refused_after_waiting_out_the_bump() -> TestResult {
    let Some(db) = fix::try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let pool = db.pool.clone();
    let id = insert_sandbox(&pool, "suspended").await?;
    activate(&pool, id).await?;
    let api = opened(
        &acquire(
            &pool,
            id,
            OperationKind::Restore,
            "api",
            None,
            Duration::ZERO,
        )
        .await?,
    )
    .expect("opens");
    assert_eq!(
        write_pod_ip(&pool, id, api.get(), "10.0.0.1").await?,
        1,
        "the owner's write lands"
    );
    let_deadline_pass().await;

    // A takeover bumps the epoch and holds the sandbox row uncommitted while
    // the superseded owner's child write queues behind it.
    let mut tx = pool.begin().await?;
    let bumper = backend_pid(&mut tx).await?;
    let reconciler = take_over(&mut *tx, id, api, "reconciler", MINUTE)
        .await?
        .expect("takes over the expired restore");
    let racer = {
        let pool = pool.clone();
        tokio::spawn(async move { write_pod_ip(&pool, id, api.get(), "10.0.0.2").await })
    };
    wait_until_blocked_by(&pool, bumper).await?;
    assert!(
        !racer.is_finished(),
        "the stale write waits for the takeover"
    );
    tx.commit().await?;
    assert_eq!(
        racer.await??,
        0,
        "the stale write rechecks the bumped epoch and lands nowhere"
    );
    assert_eq!(
        write_pod_ip(&pool, id, api.get(), "10.0.0.3").await?,
        0,
        "and stays refused"
    );
    assert_eq!(pod_ip(&pool, id).await?.as_deref(), Some("10.0.0.1"));
    assert_eq!(
        write_pod_ip(&pool, id, reconciler.get(), "10.0.0.4").await?,
        1,
        "the new owner writes"
    );
    assert_eq!(pod_ip(&pool, id).await?.as_deref(), Some("10.0.0.4"));
    Ok(())
}

#[tokio::test]
async fn a_child_write_rechecks_the_execution_it_writes_after_a_wait() -> TestResult {
    let Some(db) = fix::try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let pool = db.pool.clone();
    let id = insert_sandbox(&pool, "started").await?;
    activate(&pool, id).await?;

    // The second retire waits on the sandbox row the first holds, then
    // tests the execution row it writes on its newest version: already
    // retired, so it writes nothing.
    let mut tx = pool.begin().await?;
    let writer = backend_pid(&mut tx).await?;
    assert_eq!(retire(&mut *tx, id).await?, 1);
    let second = {
        let pool = pool.clone();
        tokio::spawn(async move { retire(&pool, id).await })
    };
    wait_until_blocked_by(&pool, writer).await?;
    tx.commit().await?;
    assert_eq!(
        second.await??,
        0,
        "the second retire sees the first's write"
    );
    Ok(())
}

#[tokio::test]
async fn a_parent_write_never_acts_on_a_child_value_changed_under_it() -> TestResult {
    let Some(db) = fix::try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let pool = db.pool.clone();

    // Locked derived table: after the wait it rereads the execution row.
    let id = insert_sandbox(&pool, "started").await?;
    activate(&pool, id).await?;
    let mut tx = pool.begin().await?;
    let writer = backend_pid(&mut tx).await?;
    assert_eq!(retire(&mut *tx, id).await?, 1);
    let parent = {
        let pool = pool.clone();
        tokio::spawn(async move { touch_if_active(&pool, id).await })
    };
    wait_until_blocked_by(&pool, writer).await?;
    tx.commit().await?;
    assert_eq!(
        parent.await??,
        None,
        "the parent write sees the retired execution"
    );

    // The epoch floor reads the child the same way: an open that waited out
    // a mint lands past the generation that mint committed.
    let id = insert_sandbox(&pool, "suspended").await?;
    activate(&pool, id).await?;
    let mut tx = pool.begin().await?;
    let minter = backend_pid(&mut tx).await?;
    row_locks::lock_id(&mut *tx, id).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_execution SET execution_generation = 7 WHERE execution_sandbox_id = $1"
    ))
    .bind(id)
    .execute(&mut *tx)
    .await?;
    let open = {
        let pool = pool.clone();
        tokio::spawn(async move {
            acquire(&pool, id, OperationKind::Restore, "api", None, MINUTE).await
        })
    };
    wait_until_blocked_by(&pool, minter).await?;
    tx.commit().await?;
    let epoch = opened(&open.await??).expect("opens");
    assert!(
        epoch.get() > 7,
        "the epoch {} lands past generation 7",
        epoch.get()
    );

    // So does the SQL generation floor the compatibility callers use.
    let id = insert_sandbox(&pool, "suspended").await?;
    activate(&pool, id).await?;
    let mut tx = pool.begin().await?;
    let minter = backend_pid(&mut tx).await?;
    row_locks::lock_id(&mut *tx, id).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_execution SET execution_generation = 9 WHERE execution_sandbox_id = $1"
    ))
    .bind(id)
    .execute(&mut *tx)
    .await?;
    let floor = {
        let pool = pool.clone();
        tokio::spawn(async move {
            sqlx::query_scalar::<_, i64>(sql!("SELECT sandbox_lifecycle_generation_floor($1)"))
                .bind(id)
                .fetch_one(&pool)
                .await
        })
    };
    wait_until_blocked_by(&pool, minter).await?;
    tx.commit().await?;
    let floor = floor.await??;
    assert!(floor > 9, "the SQL floor {floor} lands past generation 9");

    // Contrast: a plain join waits on the same sandbox row but rechecks only
    // that row, so it acts on the execution row as it read it before the wait.
    let id = insert_sandbox(&pool, "started").await?;
    activate(&pool, id).await?;
    let mut tx = pool.begin().await?;
    let writer = backend_pid(&mut tx).await?;
    assert_eq!(retire(&mut *tx, id).await?, 1);
    let parent = {
        let pool = pool.clone();
        tokio::spawn(async move { touch_if_active_plain_join(&pool, id).await })
    };
    wait_until_blocked_by(&pool, writer).await?;
    tx.commit().await?;
    assert_eq!(
        parent.await??,
        Some(id),
        "a plain join acts on the stale execution row, which is why every \
         statement that reads it takes it from the locked derived table"
    );
    Ok(())
}

/// One step of the stress loop: `step % 6` picks a single statement or a
/// two-statement transaction mixing parent and child writes in either order.
async fn stress_step(pool: &PgPool, id: SandboxId, step: usize) -> Result<(), DbError> {
    match step % 6 {
        0 => {
            // Epoch 0 never matches: it takes both locks, then the fence refuses it.
            write_pod_ip(pool, id, 0, "10.1.0.1").await?;
            unfenced_child_write(pool, id).await?;
        }
        1 => {
            touch_if_active(pool, id).await?;
        }
        2 => {
            let mut tx = pool.begin().await?;
            sqlx::query(sql!(
                "UPDATE sandboxes SET last_access_at = NOW() WHERE id = $1"
            ))
            .bind(id)
            .execute(&mut *tx)
            .await?;
            unfenced_child_write(&mut *tx, id).await?;
            tx.commit().await?;
        }
        3 => {
            let mut tx = pool.begin().await?;
            unfenced_child_write(&mut *tx, id).await?;
            touch_if_active(&mut *tx, id).await?;
            tx.commit().await?;
        }
        4 => {
            sqlx::query(crate::lease_sql!(
                "UPDATE sandboxes SET lifecycle_epoch = ",
                crate::epoch_floor!("sandboxes"),
                " WHERE id = $1"
            ))
            .bind(id)
            .execute(pool)
            .await?;
        }
        _ => {
            let mut tx = pool.begin().await?;
            row_locks::lock_id(&mut *tx, id).await?;
            unfenced_child_write(&mut *tx, id).await?;
            sqlx::query(sql!(
                "UPDATE sandboxes SET last_access_at = NOW() WHERE id = $1"
            ))
            .bind(id)
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
        }
    }
    Ok(())
}

async fn unfenced_child_write(executor: impl Executor<'_>, id: SandboxId) -> Result<u64, DbError> {
    Ok(sqlx::query(crate::lease_sql!(
        "UPDATE sandbox_execution sx_w SET execution_updated_at = NOW()
           FROM (SELECT p.id FROM sandboxes p WHERE p.id = $1 FOR NO KEY UPDATE) s
          WHERE sx_w.execution_sandbox_id = s.id"
    ))
    .bind(id)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected())
}

#[tokio::test]
async fn interleaved_parent_and_child_writers_never_deadlock() -> TestResult {
    const WORKERS: usize = 8;
    const STEPS: usize = 60;
    let Some(db) = fix::try_pg_test_db_with_max_connections(WORKERS as u32 + 2).await? else {
        return Ok(());
    };
    let pool = db.pool.clone();
    let id = insert_sandbox(&pool, "started").await?;
    activate(&pool, id).await?;
    let workers: Vec<_> = (0..WORKERS)
        .map(|worker| {
            let pool = pool.clone();
            tokio::spawn(async move {
                for step in 0..STEPS {
                    stress_step(&pool, id, worker + step).await?;
                }
                Ok::<_, DbError>(())
            })
        })
        .collect();
    for worker in workers {
        // Any error fails the test, a deadlock (40P01) included.
        worker.await??;
    }
    let generation: Option<i64> = sqlx::query_scalar(sql!(
        "SELECT execution_generation FROM sandbox_execution WHERE execution_sandbox_id = $1"
    ))
    .bind(id)
    .fetch_one(&pool)
    .await?;
    assert_eq!(generation, Some(1), "the loop writes no generation");
    Ok(())
}
