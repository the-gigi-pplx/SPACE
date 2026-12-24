//! Each test races real Postgres writers on one row: the version is the only
//! thing that orders them.

use std::collections::HashMap;
use std::sync::Arc;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::pg_test_db_with_max_connections;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_aggregate_model::{
    Actor, Command, DriveOutcome, OperationKind, Outcome, Refusal, StoredLifecycle, apply, drive,
};
use pplx_space_sandbox_model::SandboxLifecycle;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use time::OffsetDateTime;
use tokio::sync::Barrier;

use super::*;

const ATTEMPTS: u32 = 64;

fn now() -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(1_800_000_000).expect("in range")
}

fn begin(kind: OperationKind, actor: Actor) -> Command {
    Command::Begin {
        kind,
        actor,
        deadline: None,
    }
}

async fn started(store: &PgDocumentStore) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    let doc = SandboxDocument::observed(
        StoredLifecycle::Live(SandboxLifecycle::Started),
        Some(NodeId::new()),
        now(),
    );
    assert_eq!(store.create(id, &doc).await?, CreateOutcome::Created);
    Ok(id)
}

async fn db(max_connections: u32) -> TestResult<(pplx_space_db_test_fixtures::TestDb, Db)> {
    let test_db = pg_test_db_with_max_connections(max_connections).await?;
    let db = Db::from(test_db.pool.clone());
    Ok((test_db, db))
}

#[tokio::test(flavor = "current_thread")]
async fn a_document_round_trips_and_is_created_once() -> TestResult {
    let (_guard, db) = db(2).await?;
    let store = PgDocumentStore::new(db);
    let id = started(&store).await?;
    let stored = store.load(id).await?.expect("stored");
    assert_eq!(stored.version, DocumentVersion::FIRST);
    assert_eq!(
        stored.document.lifecycle,
        StoredLifecycle::Live(SandboxLifecycle::Started)
    );
    let other = SandboxDocument::creating(Actor::User, now());
    assert_eq!(
        store.create(id, &other).await?,
        CreateOutcome::Exists(stored.clone())
    );
    assert!(!insert_document(store.db(), id, &other).await?);
    assert_eq!(store.load(SandboxId::new()).await?, None);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_stale_version_writer_is_rejected_with_the_current_version() -> TestResult {
    let (_guard, db) = db(2).await?;
    let store = PgDocumentStore::new(db);
    let id = started(&store).await?;
    let read = store.load(id).await?.expect("stored");
    let decide = |kind| match apply(&read, &begin(kind, Actor::User), now()) {
        Ok(Outcome::Write { document, .. }) => document,
        other => panic!("{kind} opens from started: {other:?}"),
    };
    let stop = decide(OperationKind::Stop);
    let suspend = decide(OperationKind::Suspend);
    assert_eq!(
        store.compare_and_set(id, read.version, &stop).await?,
        CasOutcome::Written(read.version.next())
    );
    assert_eq!(
        store.compare_and_set(id, read.version, &suspend).await?,
        CasOutcome::Stale {
            current: Some(read.version.next())
        }
    );
    let stored = store.load(id).await?.expect("stored");
    assert_eq!(stored.document, stop);
    assert_eq!(
        store
            .compare_and_set(SandboxId::new(), read.version, &suspend)
            .await?,
        CasOutcome::Stale { current: None }
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_compare_and_sets_on_one_version_commit_once() -> TestResult {
    const WRITERS: usize = 12;
    let (_guard, db) = db(u32::try_from(WRITERS)?).await?;
    let store = PgDocumentStore::new(db);
    let id = started(&store).await?;
    let read = store.load(id).await?.expect("stored");
    let barrier = Arc::new(Barrier::new(WRITERS));
    let mut tasks = Vec::new();
    for i in 0..WRITERS {
        let kinds = [
            OperationKind::Stop,
            OperationKind::Suspend,
            OperationKind::Pause,
            OperationKind::Checkpoint,
        ];
        let kind = kinds[i % kinds.len()];
        let Ok(Outcome::Write { document, .. }) = apply(&read, &begin(kind, Actor::User), now())
        else {
            panic!("{kind} opens from started");
        };
        let (store, barrier, expected) = (store.clone(), Arc::clone(&barrier), read.version);
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            compare_and_set_document(store.db(), id, expected, &document).await
        }));
    }
    let mut written = Vec::new();
    for task in tasks {
        if let Some(version) = task.await?? {
            written.push(version);
        }
    }
    assert_eq!(written, vec![read.version.next()]);
    assert_eq!(
        document_version(store.db(), id).await?,
        Some(read.version.next())
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_actors_open_exactly_one_operation() -> TestResult {
    let actors = [
        (OperationKind::Stop, Actor::User),
        (OperationKind::Suspend, Actor::IdleLifecycle),
        (OperationKind::Suspend, Actor::Drain),
        (OperationKind::Pause, Actor::User),
        (OperationKind::Checkpoint, Actor::Reconciler),
        (OperationKind::Stop, Actor::Drain),
        (OperationKind::Suspend, Actor::User),
        (OperationKind::Pause, Actor::Reconciler),
    ];
    let (_guard, db) = db(u32::try_from(actors.len())?).await?;
    let store = PgDocumentStore::new(db);
    let id = started(&store).await?;
    let barrier = Arc::new(Barrier::new(actors.len()));
    let mut tasks = Vec::new();
    for (kind, actor) in actors {
        let (store, barrier) = (store.clone(), Arc::clone(&barrier));
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            drive(&store, id, &begin(kind, actor), now(), ATTEMPTS).await
        }));
    }
    let mut outcomes = Vec::new();
    for task in tasks {
        outcomes.push(task.await??);
    }
    let winners: Vec<_> = outcomes
        .iter()
        .filter_map(|o| match o {
            DriveOutcome::Written { document, .. } => document.operation.clone(),
            _ => None,
        })
        .collect();
    assert_eq!(winners.len(), 1, "{outcomes:?}");
    let winner = &winners[0];
    for outcome in &outcomes {
        if let DriveOutcome::Refused { refusal, .. } = outcome {
            assert_eq!(
                *refusal,
                Refusal::Busy {
                    open: winner.kind,
                    epoch: winner.epoch,
                }
            );
        }
    }
    let stored = store.load(id).await?.expect("stored");
    assert_eq!(stored.version, DocumentVersion::FIRST.next());
    assert_eq!(stored.document.operation.as_ref(), Some(winner));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_superseded_operation_cannot_complete() -> TestResult {
    let (_guard, db) = db(2).await?;
    let store = PgDocumentStore::new(db);
    let id = started(&store).await?;
    let DriveOutcome::Written { document, .. } = drive(
        &store,
        id,
        &begin(OperationKind::Suspend, Actor::IdleLifecycle),
        now(),
        ATTEMPTS,
    )
    .await?
    else {
        panic!("suspend opens");
    };
    let suspend_epoch = document.operation.expect("open").epoch;
    let DriveOutcome::Written { document, .. } = drive(
        &store,
        id,
        &begin(OperationKind::Delete, Actor::User),
        now(),
        ATTEMPTS,
    )
    .await?
    else {
        panic!("delete supersedes");
    };
    let delete_epoch = document.operation.expect("open").epoch;
    let late = drive(
        &store,
        id,
        &Command::Complete {
            epoch: suspend_epoch,
            node: None,
            execution: None,
        },
        now(),
        ATTEMPTS,
    )
    .await?;
    assert!(
        matches!(
            late,
            DriveOutcome::Refused {
                refusal: Refusal::StaleEpoch { named, open },
                ..
            } if named == suspend_epoch && open == Some(delete_epoch)
        ),
        "{late:?}"
    );
    let finished = drive(
        &store,
        id,
        &Command::Complete {
            epoch: delete_epoch,
            node: None,
            execution: None,
        },
        now(),
        ATTEMPTS,
    )
    .await?;
    assert!(
        matches!(finished, DriveOutcome::Written { .. }),
        "{finished:?}"
    );
    let stored = store.load(id).await?.expect("stored");
    assert_eq!(stored.document.lifecycle, StoredLifecycle::Deleted);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_newer_schema_is_held_not_guessed_at() -> TestResult {
    let (guard, db) = db(2).await?;
    let id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandbox_documents (sandbox_id, version, doc)
         VALUES ($1, 3, '{\"schema\": 2, \"lifecycle\": \"hibernated\"}')"
    ))
    .bind(id.as_uuid())
    .execute(&guard.pool)
    .await?;
    let err = document_by_id(&db, id).await.expect_err("undecodable");
    assert!(
        matches!(
            err,
            DocumentStoreError::Decode {
                source: DocumentDecodeError::UnknownSchema { schema: Some(2) },
                ..
            }
        ),
        "{err:?}"
    );
    let rows = documents_by_ids(&db, &[id, SandboxId::new()]).await?;
    assert_eq!(rows.len(), 1);
    assert!(matches!(
        rows[0].1,
        Err(DocumentDecodeError::UnknownSchema { schema: Some(2) })
    ));
    // The version still reads, so a newer writer's row is never overwritten
    // by mistake: a compare-and-set needs the version and a document.
    assert_eq!(document_version(&db, id).await?, DocumentVersion::new(3));
    // Pruning holds it too, and every other schema the reader refuses.
    let mut held = vec![id];
    for doc in [
        r#"{"schema": 0}"#,
        r#"{"schema": 1.0}"#,
        r#"{"schema": null}"#,
        r#"{"schema": "1"}"#,
        r#"{"lifecycle": "deleted"}"#,
        // Schema 1, but not a document this code can read.
        r#"{"schema": 1}"#,
        r#"{"schema": 1, "n": 1e400}"#,
    ] {
        let other = SandboxId::new();
        sqlx::query(sql!(
            "INSERT INTO sandbox_documents (sandbox_id, version, doc)
             VALUES ($1, 1, $2::jsonb)"
        ))
        .bind(other.as_uuid())
        .bind(doc)
        .execute(&guard.pool)
        .await?;
        held.push(other);
    }
    assert_eq!(delete_documents(&db, &held).await?, 0);
    assert_eq!(document_version(&db, id).await?, DocumentVersion::new(3));
    assert_eq!(documents_by_ids(&db, &held).await?.len(), held.len());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn document_ids_page_in_order_and_delete_removes_them() -> TestResult {
    let (_guard, db) = db(2).await?;
    let store = PgDocumentStore::new(db);
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(started(&store).await?);
    }
    ids.sort();
    let first = document_ids_page(store.db(), None, 2).await?;
    assert_eq!(first, ids[..2]);
    let rest = document_ids_page(store.db(), Some(ids[1]), 2).await?;
    assert_eq!(rest, ids[2..]);
    assert_eq!(delete_documents(store.db(), &ids[..1]).await?, 1);
    assert_eq!(store.load(ids[0]).await?, None);
    assert_eq!(document_ids_page(store.db(), None, 5).await?, ids[1..]);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_rewrite_keeps_fields_a_newer_writer_added() -> TestResult {
    let (guard, db) = db(2).await?;
    let store = PgDocumentStore::new(db);
    let id = started(&store).await?;
    // A newer writer, same schema, adds an optional top-level field.
    sqlx::query(sql!(
        "UPDATE sandbox_documents SET doc = doc || '{\"future\": 7}' WHERE sandbox_id = $1"
    ))
    .bind(id.as_uuid())
    .execute(&guard.pool)
    .await?;
    let read = store.load(id).await?.expect("decodes, ignoring the field");
    let written = drive(
        &store,
        id,
        &begin(OperationKind::Suspend, Actor::User),
        now(),
        4,
    )
    .await?;
    assert!(
        matches!(written, DriveOutcome::Written { .. }),
        "{written:?}"
    );
    let (future, lifecycle): (Option<i64>, Option<String>) = sqlx::query_as(sql!(
        "SELECT (doc ->> 'future')::bigint, doc ->> 'lifecycle'
           FROM sandbox_documents WHERE sandbox_id = $1"
    ))
    .bind(id.as_uuid())
    .fetch_one(&guard.pool)
    .await?;
    assert_eq!(future, Some(7));
    assert_eq!(lifecycle.as_deref(), Some("suspending"));
    assert_ne!(store.load(id).await?, Some(read));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn json_this_code_cannot_parse_fails_only_its_row() -> TestResult {
    let (guard, db) = db(2).await?;
    let store = PgDocumentStore::new(db.clone());
    let fine = started(&store).await?;
    let odd = SandboxId::new();
    // Valid JSONB, but past what serde_json parses as a number.
    sqlx::query(sql!(
        "INSERT INTO sandbox_documents (sandbox_id, version, doc)
         VALUES ($1, 1, '{\"schema\": 2, \"n\": 1e400}')"
    ))
    .bind(odd.as_uuid())
    .execute(&guard.pool)
    .await?;
    let rows: HashMap<SandboxId, StoredDocument> = documents_by_ids(&db, &[fine, odd])
        .await?
        .into_iter()
        .collect();
    assert!(rows[&fine].is_ok(), "{rows:?}");
    assert!(
        matches!(rows[&odd], Err(DocumentDecodeError::Malformed(_))),
        "{rows:?}"
    );
    let err = document_by_id(&db, odd).await.expect_err("undecodable");
    assert!(matches!(err, DocumentStoreError::Decode { .. }), "{err:?}");
    Ok(())
}
