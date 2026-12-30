//! A deferred operation whose first write is an update of the sandbox row
//! opens in that update ([`lease::first_write`]): the suspend claim, the
//! start's generation mint, the restore claim and the delete intent. Each
//! case checks what landed and how the gate's scope ended.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::http::StatusCode;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_golden_lifecycle::graph::OperationKind;
use pplx_space_golden_lifecycle::lease::Epoch;
use pplx_space_k8s_ids::PodUid;
use pplx_space_postgres_pool::{Db, DbError};
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId, SandboxLifecycle as L};
use pplx_space_sandbox_store::lifecycle_lease::{self as lease, Acquired};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

async fn insert_sandbox(pool: &PgPool, lifecycle: &str) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, managed_by, lifecycle, placement, network_policy_generation
         )
         VALUES ($1, $2, $3, 'space', $4, 'on_node', 1)"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(lifecycle)
    .execute(pool)
    .await?;
    Ok(id)
}

/// Gives `id` a running execution at generation 1 with pod UID `uid-1`.
async fn run_execution(pool: &PgPool, id: SandboxId) -> TestResult<()> {
    sqlx::query(sql!(
        "UPDATE sandbox_execution sx_w SET execution_generation = 1, execution_active = TRUE,
                execution_pod_name = 'pod-1', execution_pod_namespace = 'ns',
                execution_pod_uid = 'uid-1', execution_state = 'running',
                execution_created_at = now(), execution_updated_at = now()
          FROM (SELECT p.*, x.* FROM sandboxes p JOIN sandbox_execution x ON x.execution_sandbox_id = p.id WHERE p.id = $1 FOR NO KEY UPDATE OF p FOR SHARE OF x) sandboxes WHERE sx_w.execution_sandbox_id = sandboxes.id AND id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

/// Epoch, open kind, origin and lifecycle.
async fn row(
    pool: &PgPool,
    id: SandboxId,
) -> TestResult<(i64, Option<String>, Option<String>, String)> {
    Ok(sqlx::query_as(sql!(
        "SELECT lifecycle_epoch, op_kind, op_origin, lifecycle FROM sandboxes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

fn pending(kind: OperationKind) -> lease::PendingOpen {
    lease::PendingOpen {
        kind,
        owner: "first-write".into(),
        key: None,
        deadline: Duration::from_secs(60),
        join: None,
        open_by: None,
        retry_bound: None,
        supersede: false,
    }
}

async fn claim_suspend(db: &Db, id: SandboxId) -> Result<bool, DbError> {
    pplx_space_sandbox_store::suspend::claim_from(
        db,
        id,
        ExecutionGeneration::new(1).expect("generation"),
        &PodUid::parse("uid-1").expect("pod uid"),
        &[L::Started, L::Paused],
    )
    .await
}

fn opened_at(end: &lease::DeferredEnd) -> i64 {
    match end {
        lease::DeferredEnd::Opened { epoch, closed, .. } => {
            assert!(!closed, "{end:?}");
            epoch.get()
        }
        other => panic!("expected an open: {other:?}"),
    }
}

/// A suspend's claim opens the operation and flips the row in one
/// statement, at an epoch past the execution's generation.
#[tokio::test]
async fn a_suspend_claim_opens_and_claims_in_one_statement() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    run_execution(pool, id).await?;
    let (before, ..) = row(pool, id).await?;
    let (claimed, end) = lease::deferred(id, pending(OperationKind::Suspend), async {
        let claimed = claim_suspend(&db, id).await;
        (claimed, lease::fence_epoch(id))
    })
    .await;
    let (claimed, fenced) = claimed;
    assert!(claimed?, "the claim flipped the row");
    let epoch = opened_at(&end);
    assert_eq!(
        fenced,
        Some(epoch),
        "the scope is fenced at the opened epoch"
    );
    assert!(
        epoch > before && epoch > 1,
        "{epoch} past {before} and generation 1"
    );
    assert_eq!(
        row(pool, id).await?,
        (
            epoch,
            Some("suspend".into()),
            Some("started".into()),
            "suspending".into()
        )
    );
    Ok(())
}

/// A retried suspend that finds the row already `suspending` opens on it
/// and claims nothing: the caller continues the claim it made before.
#[tokio::test]
async fn a_retried_suspend_opens_on_a_suspending_row_without_claiming() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "suspending").await?;
    run_execution(pool, id).await?;
    let (claimed, end) =
        lease::deferred(id, pending(OperationKind::Suspend), claim_suspend(&db, id)).await;
    assert!(!claimed?, "nothing flipped");
    let epoch = opened_at(&end);
    assert_eq!(
        row(pool, id).await?,
        (
            epoch,
            Some("suspend".into()),
            Some("suspending".into()),
            "suspending".into()
        )
    );
    Ok(())
}

/// A started row whose execution isn't the one the claim names opens the
/// operation (the suspend holds the lease) and flips nothing, as the open
/// and the claim did as two statements.
#[tokio::test]
async fn a_suspend_claim_of_another_execution_opens_without_claiming() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    run_execution(pool, id).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_execution sx_w SET execution_pod_uid = 'uid-2' FROM (SELECT p.*, x.* FROM sandboxes p JOIN sandbox_execution x ON x.execution_sandbox_id = p.id WHERE p.id = $1 FOR NO KEY UPDATE OF p FOR SHARE OF x) sandboxes WHERE sx_w.execution_sandbox_id = sandboxes.id AND id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    let (claimed, end) =
        lease::deferred(id, pending(OperationKind::Suspend), claim_suspend(&db, id)).await;
    assert!(!claimed?, "nothing flipped");
    let epoch = opened_at(&end);
    assert_eq!(row(pool, id).await?.3, "started");
    assert_eq!(row(pool, id).await?.0, epoch);
    Ok(())
}

/// A row in a lifecycle the claim doesn't take opens nothing and isn't
/// written.
#[tokio::test]
async fn a_suspend_claim_of_a_stopped_row_opens_nothing() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "stopped").await?;
    let before = row(pool, id).await?;
    let (claimed, end) =
        lease::deferred(id, pending(OperationKind::Suspend), claim_suspend(&db, id)).await;
    assert!(!claimed?, "nothing flipped");
    assert!(matches!(end, lease::DeferredEnd::Unopened), "{end:?}");
    assert_eq!(row(pool, id).await?, before);
    Ok(())
}

/// Another operation open refuses the claim with the lease's refusal, and
/// the gate learns who holds it.
#[tokio::test]
async fn a_suspend_claim_refuses_while_another_operation_is_open() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    run_execution(pool, id).await?;
    let Acquired::Opened { epoch: held, .. } = lease::acquire(
        &db,
        id,
        OperationKind::Stop,
        "other",
        None,
        Duration::from_secs(60),
    )
    .await?
    else {
        panic!("the other operation opens");
    };
    let (claimed, end) =
        lease::deferred(id, pending(OperationKind::Suspend), claim_suspend(&db, id)).await;
    assert!(
        claimed.as_ref().is_err_and(lease::is_fence_refusal),
        "{claimed:?}"
    );
    assert!(
        matches!(
            end,
            lease::DeferredEnd::Refused(Ok(Acquired::Busy {
                kind: OperationKind::Stop,
                epoch,
                ..
            })) if epoch == held
        ),
        "{end:?}"
    );
    assert_eq!(
        row(pool, id).await?,
        (
            held.get(),
            Some("stop".into()),
            Some("started".into()),
            "started".into()
        )
    );
    Ok(())
}

/// A start's generation mint opens the operation in the update that
/// returns the generation; a sandbox's first execution is still 1.
#[tokio::test]
async fn a_start_mint_opens_in_the_update_that_returns_its_generation() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let first = insert_sandbox(pool, "stopped").await?;
    let again = insert_sandbox(pool, "stopped").await?;
    sqlx::query(sql!(
        "UPDATE sandbox_execution sx_w SET execution_generation = 3, execution_active = FALSE,
                execution_pod_name = 'pod-3', execution_pod_namespace = 'ns',
                execution_state = 'terminated',
                execution_created_at = now(), execution_updated_at = now()
          FROM (SELECT p.*, x.* FROM sandboxes p JOIN sandbox_execution x ON x.execution_sandbox_id = p.id WHERE p.id = $1 FOR NO KEY UPDATE OF p FOR SHARE OF x) sandboxes WHERE sx_w.execution_sandbox_id = sandboxes.id AND id = $1"
    ))
    .bind(again)
    .execute(pool)
    .await?;
    for (id, expect_first) in [(first, true), (again, false)] {
        let (minted, end) = lease::deferred(id, pending(OperationKind::Start), async {
            let mut tx = db.begin().await?;
            let generation =
                pplx_space_sandbox_store::k8s_executions::claim::mint_generation(&mut tx, id)
                    .await?;
            tx.commit().await?;
            Ok::<_, DbError>(generation)
        })
        .await;
        let minted = minted?;
        let epoch = opened_at(&end);
        if expect_first {
            assert_eq!(minted, 1, "a first execution is generation 1");
        } else {
            assert!(epoch > 3, "the epoch jumped past generation 3: {epoch}");
            assert_eq!(minted, epoch, "the generation is the epoch that mints it");
        }
        assert_eq!(row(pool, id).await?.1.as_deref(), Some("start"));
    }
    Ok(())
}

/// A start's claim opens the operation, mints the generation and claims the
/// `creating` execution in one update: the generation is the epoch that mints
/// it (a first execution is still 1), and an already active execution keeps
/// the open but claims nothing.
#[tokio::test]
async fn a_start_claim_opens_mints_and_claims_in_one_update() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let first = insert_sandbox(pool, "stopped").await?;
    let again = insert_sandbox(pool, "stopped").await?;
    let active = insert_sandbox(pool, "stopped").await?;
    for (id, live) in [(again, false), (active, true)] {
        sqlx::query(sql!(
            "UPDATE sandbox_execution sx_w SET execution_generation = 3, execution_active = $2,
                    execution_pod_name = 'pod-3', execution_pod_namespace = 'ns',
                    execution_state = CASE WHEN $2 THEN 'running' ELSE 'terminated' END,
                    execution_created_at = now(), execution_updated_at = now()
              FROM (SELECT p.*, x.* FROM sandboxes p JOIN sandbox_execution x ON x.execution_sandbox_id = p.id WHERE p.id = $1 FOR NO KEY UPDATE OF p FOR SHARE OF x) sandboxes WHERE sx_w.execution_sandbox_id = sandboxes.id AND id = $1"
        ))
        .bind(id)
        .bind(live)
        .execute(pool)
        .await?;
    }
    for (id, expect) in [(first, Some(1)), (again, None), (active, Some(0))] {
        let (claimed, end) = lease::deferred(id, pending(OperationKind::Start), async {
            let mut tx = db.begin().await?;
            let claimed = pplx_space_sandbox_store::k8s_executions::claim::claim_creating(
                &mut tx, id, "pod-g", "ns",
            )
            .await?;
            tx.commit().await?;
            Ok::<_, DbError>(claimed)
        })
        .await;
        let claimed = claimed?;
        let epoch = opened_at(&end);
        assert_eq!(row(pool, id).await?.1.as_deref(), Some("start"));
        match expect {
            Some(0) => {
                assert_eq!(claimed, None, "an active execution claims nothing");
                let (generation, state): (i64, String) = sqlx::query_as(sql!(
                    "SELECT execution_generation, execution_state FROM (SELECT sp.*, sx.* FROM sandboxes sp JOIN sandbox_execution sx ON sx.execution_sandbox_id = sp.id) sandboxes WHERE id = $1"
                ))
                .bind(id)
                .fetch_one(pool)
                .await?;
                assert_eq!((generation, state.as_str()), (3, "running"));
            }
            expect => {
                let claimed = claimed.expect("the claim took the row");
                let generation = expect.unwrap_or(epoch);
                if expect.is_none() {
                    assert!(epoch > 3, "the epoch jumped past generation 3: {epoch}");
                }
                assert_eq!(claimed.generation, generation);
                assert_eq!(claimed.pod_name, format!("pod-g{generation}"));
                assert_eq!(claimed.state, "creating");
            }
        }
    }
    Ok(())
}

/// A user restore's claim opens the operation in the claim's own update.
#[tokio::test]
async fn a_restore_claim_opens_in_its_own_update() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "suspended").await?;
    let (claimed, end) = lease::deferred(id, pending(OperationKind::Restore), async {
        pplx_space_sandbox_store::restore_lease::claim_user_restore_checked(&db, id, 60).await
    })
    .await;
    let claimed = claimed.map_err(|error| format!("{error:?}"))?;
    let epoch = opened_at(&end);
    let claimed = claimed.expect("the claim took the row");
    assert_eq!(claimed.lifecycle, "suspended");
    assert_eq!(claimed.restore_epoch, Some(epoch));
    assert_eq!(
        row(pool, id).await?,
        (
            epoch,
            Some("restore".into()),
            Some("suspended".into()),
            "restoring".into()
        )
    );
    Ok(())
}

/// A delete's intent opens the operation in the update that writes
/// `deleting`.
#[tokio::test]
async fn a_delete_intent_opens_in_its_own_update() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    let (marked, end) = lease::deferred(id, pending(OperationKind::Delete), async {
        let mut tx = db.begin().await?;
        pplx_space_sandbox_store::delete::mark_deleting(&mut tx, id).await?;
        tx.commit().await
    })
    .await;
    marked?;
    let epoch = opened_at(&end);
    assert_eq!(
        row(pool, id).await?,
        (
            epoch,
            Some("delete".into()),
            Some("started".into()),
            "deleting".into()
        )
    );
    Ok(())
}

/// Under an epoch the lease has moved past, the delete intent and the row
/// delete raise the lease's refusal from their row counts, and a gone row
/// is no refusal.
#[tokio::test]
async fn a_delete_under_a_stale_epoch_raises_the_refusal() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let id = insert_sandbox(pool, "started").await?;
    let (marked, _) = lease::fenced_closing(id, Epoch::new(99), async {
        let mut tx = db.begin().await?;
        let marked = pplx_space_sandbox_store::delete::mark_deleting(&mut tx, id).await;
        tx.rollback().await?;
        Ok::<_, DbError>(marked)
    })
    .await;
    let marked = marked?;
    assert!(
        marked.as_ref().is_err_and(lease::is_fence_refusal),
        "{marked:?}"
    );
    assert_eq!(row(pool, id).await?.3, "started");
    let gone = SandboxId::new();
    let (marked, _) = lease::fenced_closing(gone, Epoch::new(99), async {
        let mut tx = db.begin().await?;
        let marked = pplx_space_sandbox_store::delete::mark_deleting(&mut tx, gone).await;
        tx.rollback().await?;
        Ok::<_, DbError>(marked)
    })
    .await;
    marked??;
    Ok(())
}

/// The gate's first check answers from the lease columns of a row the
/// caller read, as a fresh read would.
#[test]
fn the_gates_first_check_answers_from_the_callers_row() {
    let id = SandboxId::new();
    let free = lease::LeaseColumns {
        epoch: 4,
        ..lease::LeaseColumns::default()
    };
    assert!(matches!(
        lease::peeked_from(id, &free, "started"),
        Ok(lease::Peeked::Free)
    ));
    let busy = lease::LeaseColumns {
        epoch: 4,
        op_kind: Some("restore".into()),
        op_join: Some("wake".into()),
        hold_reason: None,
    };
    assert!(matches!(
        lease::peeked_from(id, &busy, "restoring"),
        Ok(lease::Peeked::Refused(Acquired::Busy {
            kind: OperationKind::Restore,
            join: Some(ref join),
            ..
        })) if join == "wake"
    ));
    let held = lease::LeaseColumns {
        epoch: 4,
        hold_reason: Some("quarantine".into()),
        ..lease::LeaseColumns::default()
    };
    assert!(matches!(
        lease::peeked_from(id, &held, "started"),
        Ok(lease::Peeked::Refused(Acquired::Held { .. }))
    ));
    assert!(matches!(
        lease::peeked_from(id, &free, "deleted"),
        Ok(lease::Peeked::Refused(Acquired::NotFound))
    ));
}

/// A pause or a resume whose caller read a row with another operation open
/// or a hold set is refused before its node call, as its result write would
/// be refused after it.
#[tokio::test]
async fn a_pause_or_a_resume_is_refused_before_its_node_call_by_the_callers_row() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &test_db.pool;
    let db = Db::from(pool.clone());
    let open = insert_sandbox(pool, "started").await?;
    assert!(matches!(
        lease::acquire(
            &db,
            open,
            OperationKind::Suspend,
            "other",
            None,
            Duration::from_secs(60)
        )
        .await?,
        Acquired::Opened { .. }
    ));
    let held = insert_sandbox(pool, "started").await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET hold_reason = 'operator' WHERE id = $1"
    ))
    .bind(held)
    .execute(pool)
    .await?;
    for (id, supersede) in [(open, false), (open, true), (held, false), (held, true)] {
        let gate = super::supersede_tests::gate(supersede);
        let (epoch, op_kind, hold_reason): (i64, Option<String>, Option<String>) = sqlx::query_as(
            sql!("SELECT lifecycle_epoch, op_kind, hold_reason FROM sandboxes WHERE id = $1"),
        )
        .bind(id)
        .fetch_one(pool)
        .await?;
        let columns = lease::LeaseColumns {
            epoch,
            op_kind,
            op_join: None,
            hold_reason,
        };
        for kind in [OperationKind::Pause, OperationKind::Resume] {
            let ran = Arc::new(AtomicBool::new(false));
            let ran_op = Arc::clone(&ran);
            let refused = gate
                .guard_seen(
                    &db,
                    id,
                    Some((&columns, "started")),
                    Some(kind),
                    async move {
                        ran_op.store(true, Ordering::SeqCst);
                        Ok(())
                    },
                )
                .await
                .expect_err("refused");
            assert!(!ran.load(Ordering::SeqCst), "{kind:?}: the node call ran");
            // A wake refused by an open suspend answers retry-shortly with
            // the supersede off, as before it, and gets the typed busy
            // answer with it on.
            if (id, kind, supersede) == (open, OperationKind::Resume, false) {
                assert_eq!(
                    refused.status(),
                    StatusCode::SERVICE_UNAVAILABLE,
                    "{kind:?}"
                );
                assert!(refused.is_refused_behind_lifecycle_operation(), "{kind:?}");
            } else {
                assert_eq!(refused.status(), StatusCode::CONFLICT, "{kind:?}");
            }
            if (id, kind, supersede) == (open, OperationKind::Resume, true) {
                assert!(refused.retry_after_header().is_some(), "{kind:?}");
            }
        }
        assert_eq!(row(pool, id).await?.3, "started", "nothing landed");
    }
    Ok(())
}
