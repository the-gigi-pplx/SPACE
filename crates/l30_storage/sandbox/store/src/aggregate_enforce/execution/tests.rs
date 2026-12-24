use pplx_space_postgres_pool::{Db, Executor};
use pplx_space_sandbox_aggregate_model::SandboxDocument;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle as L};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::{Minted, mint, record};
use crate::aggregate_enforce::tests::{
    create, document, live, row_lifecycle, set_lifecycle, test_db,
};
use crate::k8s_executions::claim::{insert_creating_claim, mint_generation};
use crate::restore_lease;

/// How a claim mints its generation: an old build's `MAX + 1`, or enforce
/// mode's clock.
#[derive(Clone, Copy, Debug)]
enum Minter {
    Legacy,
    Enforced,
}

/// Claim `id`'s next execution as `insert_active_execution_claim_in` does,
/// under the row lock, retiring the active one first. Returns its
/// generation.
async fn claim_execution(handle: &Db, id: SandboxId, minter: Minter) -> TestResult<i64> {
    let mut tx = handle.begin().await?;
    sqlx::query(sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(id.as_uuid())
        .execute(Executor::into_sqlx(&mut tx))
        .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET active = FALSE, state = 'replaced'
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(id.as_uuid())
    .execute(Executor::into_sqlx(&mut tx))
    .await?;
    let minted = match minter {
        Minter::Legacy => Minted::Legacy(mint_generation(&mut tx, id).await?),
        Minter::Enforced => mint(&mut tx, id).await?,
    };
    let generation = minted.generation();
    let inserted = insert_creating_claim(
        &mut tx,
        id,
        generation,
        &format!("space-sbx-{}-g{generation}", id.as_uuid().simple()),
        "space-sandboxes",
    )
    .await?
    .is_some();
    assert!(inserted, "{minter:?} claim at {generation}");
    record(&mut tx, minted, inserted).await?;
    // The claim leaves the transaction unmarked: the trigger fences its
    // later lifecycle writes again.
    let mark: Option<String> = sqlx::query_scalar(sql!("SELECT current_setting($1, TRUE)"))
        .bind(super::super::WRITER_SETTING)
        .fetch_one(Executor::into_sqlx(&mut tx))
        .await?;
    assert_eq!(mark.as_deref().unwrap_or(""), "", "{minter:?}");
    tx.commit().await?;
    Ok(generation)
}

/// Retire `id`'s active execution, as a suspend leaves it.
async fn retire_active(pool: &PgPool, id: SandboxId) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET active = FALSE, state = 'replaced'
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(id.as_uuid())
    .execute(pool)
    .await?;
    Ok(())
}

/// Make `id`'s active execution routable: running, with a pod.
async fn run_active(pool: &PgPool, id: SandboxId) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET state = 'running', pod_uid = $2, pod_ip = '10.0.0.7'
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(id.as_uuid())
    .bind(Uuid::now_v7().to_string())
    .execute(pool)
    .await?;
    Ok(())
}

async fn recorded(pool: &PgPool, id: SandboxId) -> TestResult<Option<u64>> {
    Ok(document(pool, id).await?.document.execution_generation)
}

fn open_epoch(doc: &SandboxDocument) -> i64 {
    let epoch = doc.operation.as_ref().expect("an open operation").epoch;
    i64::try_from(epoch.get()).expect("fits")
}

#[tokio::test(flavor = "current_thread")]
async fn generations_stay_monotonic_across_legacy_and_enforced_minters() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let id = create(pool, "suspended").await?;

    // An old build's executions, and an enforced claim with no document
    // yet: all `MAX + 1`, from 1.
    assert_eq!(claim_execution(&handle, id, Minter::Legacy).await?, 1);
    assert_eq!(claim_execution(&handle, id, Minter::Legacy).await?, 2);
    assert_eq!(claim_execution(&handle, id, Minter::Enforced).await?, 3);

    retire_active(pool, id).await?;
    // An enforced restore opens at a low epoch: the rows dominate, so the
    // generation doesn't go back.
    let owner = Uuid::now_v7();
    restore_lease::claim_user_restore_enforced(&handle, id, 60, owner, 30, None)
        .await?
        .expect("claimed");
    let epoch = open_epoch(&document(pool, id).await?.document);
    assert!(epoch < 4, "epoch {epoch}");
    assert_eq!(claim_execution(&handle, id, Minter::Enforced).await?, 4);
    assert_eq!(recorded(pool, id).await?, Some(4));
    run_active(pool, id).await?;
    assert!(
        restore_lease::complete_owned_user_restore_enforced(&handle, id, owner, Some(4)).await?
    );

    // Legacy lifecycle writes bump the document's version through the
    // trigger, so the next operation opens well past the generations.
    for lifecycle in ["suspending", "suspended", "suspending", "suspended"] {
        set_lifecycle(pool, id, lifecycle).await?;
    }
    retire_active(pool, id).await?;
    let owner = Uuid::now_v7();
    restore_lease::claim_user_restore_enforced(&handle, id, 60, owner, 30, None)
        .await?
        .expect("claimed");
    let epoch = open_epoch(&document(pool, id).await?.document);
    assert!(epoch > 5, "epoch {epoch}");
    // One clock: the execution takes the epoch that creates it.
    assert_eq!(claim_execution(&handle, id, Minter::Enforced).await?, epoch);
    assert_eq!(recorded(pool, id).await?, Some(epoch.unsigned_abs()));
    // An old build's claim after it (a mixed-version rollout or a rollback)
    // takes one past it, and the next enforced claim in the same operation
    // (a reset) one past that: never backwards.
    assert_eq!(
        claim_execution(&handle, id, Minter::Legacy).await?,
        epoch + 1
    );
    assert_eq!(
        claim_execution(&handle, id, Minter::Enforced).await?,
        epoch + 2
    );
    assert_eq!(recorded(pool, id).await?, Some(epoch.unsigned_abs() + 2));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_restore_completion_naming_a_superseded_execution_is_refused() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let id = create(pool, "suspended").await?;
    let owner = Uuid::now_v7();
    restore_lease::claim_user_restore_enforced(&handle, id, 60, owner, 30, None)
        .await?
        .expect("claimed");
    let first = claim_execution(&handle, id, Minter::Enforced).await?;
    assert_eq!(first, 1, "a sandbox's first execution");
    // A reset claim supersedes it within the same restore.
    let second = claim_execution(&handle, id, Minter::Enforced).await?;
    assert!(second > first);
    run_active(pool, id).await?;
    let before = document(pool, id).await?;

    // The superseded execution's completion carries the restore's epoch
    // and lease but an older generation: refused, writing nothing.
    assert!(
        !restore_lease::complete_owned_user_restore_enforced(&handle, id, owner, Some(first))
            .await?
    );
    assert_eq!(row_lifecycle(pool, id).await?, "restoring");
    assert_eq!(document(pool, id).await?.version, before.version);

    assert!(
        restore_lease::complete_owned_user_restore_enforced(&handle, id, owner, Some(second))
            .await?
    );
    assert_eq!(row_lifecycle(pool, id).await?, "started");
    let done = document(pool, id).await?;
    assert_eq!(done.document.lifecycle, live(L::Started));
    assert_eq!(done.document.operation, None);
    assert_eq!(
        done.document.execution_generation,
        Some(second.unsigned_abs())
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_restore_completion_after_a_legacy_replacement_is_refused() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let id = create(pool, "suspended").await?;
    let owner = Uuid::now_v7();
    restore_lease::claim_user_restore_enforced(&handle, id, 60, owner, 30, None)
        .await?
        .expect("claimed");
    let enforced = claim_execution(&handle, id, Minter::Enforced).await?;
    // An old build replaces it under the same lease; the document doesn't
    // see the new execution.
    let replaced = claim_execution(&handle, id, Minter::Legacy).await?;
    assert_eq!(replaced, enforced + 1);
    assert_eq!(recorded(pool, id).await?, Some(enforced.unsigned_abs()));
    run_active(pool, id).await?;

    // The replaced execution's completion passes the document's check, but
    // its execution is no longer the active one.
    assert!(
        !restore_lease::complete_owned_user_restore_enforced(&handle, id, owner, Some(enforced))
            .await?
    );
    assert_eq!(row_lifecycle(pool, id).await?, "restoring");
    // The replacement's completes, and the document catches up to it.
    assert!(
        restore_lease::complete_owned_user_restore_enforced(&handle, id, owner, Some(replaced))
            .await?
    );
    assert_eq!(row_lifecycle(pool, id).await?, "started");
    assert_eq!(recorded(pool, id).await?, Some(replaced.unsigned_abs()));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_newer_schemas_document_falls_back_to_the_legacy_minter_untouched() -> TestResult {
    let Some(db) = test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let handle = Db::from(pool.clone());
    let id = create(pool, "started").await?;
    assert_eq!(claim_execution(&handle, id, Minter::Legacy).await?, 1);
    let newer = serde_json::json!({ "schema": 2, "execution_generation": 40 });
    sqlx::query(sql!(
        "INSERT INTO sandbox_documents (sandbox_id, version, doc) VALUES ($1, 7, $2)"
    ))
    .bind(id.as_uuid())
    .bind(&newer)
    .execute(pool)
    .await?;

    assert_eq!(claim_execution(&handle, id, Minter::Enforced).await?, 2);
    let (version, doc): (i64, serde_json::Value) = sqlx::query_as(sql!(
        "SELECT version, doc FROM sandbox_documents WHERE sandbox_id = $1"
    ))
    .bind(id.as_uuid())
    .fetch_one(pool)
    .await?;
    assert_eq!((version, doc), (7, newer));
    Ok(())
}
