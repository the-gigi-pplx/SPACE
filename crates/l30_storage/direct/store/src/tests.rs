//! Route-identity verbs against Postgres.

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, TestDbResult, insert_suspended_sandbox, pg_test_db,
};
use pplx_space_node_model::NodeManagedBy;
use pplx_space_sandbox_model::{
    ExecutionGeneration, RouteGeneration, SandboxActivationAttemptId, SandboxId,
    SandboxRouteIdentity,
};
use pplx_space_sql_locator::sql;
use sqlx::PgPool;
use uuid::Uuid;

use crate::route_identities::{self, RouteIdentityRow};

async fn sandbox(pool: &PgPool) -> TestDbResult<SandboxId> {
    insert_suspended_sandbox(
        pool,
        OrgId::from_uuid(SEED_ORG_ID),
        UserId::from_uuid(SEED_USER_ID),
    )
    .await
}

/// A Direct route identity; `attempt` orders activation attempts as UUIDs.
fn identity(
    sandbox_id: SandboxId,
    route_generation: u64,
    node_id: NodeId,
    execution_generation: i64,
    attempt: u128,
) -> SandboxRouteIdentity {
    SandboxRouteIdentity::try_new(
        sandbox_id,
        RouteGeneration::new(route_generation).expect("positive route generation"),
        node_id,
        NodeManagedBy::Space,
        ExecutionGeneration::new(execution_generation).expect("positive execution generation"),
        SandboxActivationAttemptId::from_uuid(Uuid::from_u128(attempt)),
        None,
    )
    .expect("a Direct identity has no pod UID")
}

/// The row [`route_identities::get`] reads back for `identity`: its one
/// generation is the higher of the two.
fn row(identity: &SandboxRouteIdentity) -> RouteIdentityRow {
    let route = i64::try_from(identity.route_generation().get()).expect("test generation fits i64");
    let generation = route.max(identity.execution_generation().get());
    RouteIdentityRow {
        route_generation: generation,
        current_node_id: identity.current_node_id().as_uuid(),
        substrate_kind: identity.substrate_kind().as_str().to_string(),
        execution_generation: generation,
        activation_attempt_id: identity.activation_attempt_id().as_uuid(),
        pod_uid: None,
    }
}

/// Runs [`route_identities::store_unless_newer`] in a transaction of its own
/// and commits it.
async fn store(pool: &PgPool, identity: &SandboxRouteIdentity) -> TestDbResult<bool> {
    let mut tx = pool.begin().await?;
    let stored = route_identities::store_unless_newer(&mut *tx, identity).await?;
    tx.commit().await?;
    Ok(stored)
}

/// Runs [`route_identities::accept_receipt`] in a transaction of its own and
/// commits it.
async fn accept(pool: &PgPool, identity: &SandboxRouteIdentity) -> TestDbResult<bool> {
    let mut tx = pool.begin().await?;
    let accepted = route_identities::accept_receipt(&mut *tx, identity).await?;
    tx.commit().await?;
    Ok(accepted)
}

/// The sandbox's execution row as `(generation, active, node)`.
async fn execution(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestDbResult<(Option<i64>, bool, Option<Uuid>)> {
    Ok(sqlx::query_as(sql!(
        "SELECT execution_generation, execution_active, execution_node_id
           FROM sandbox_execution
          WHERE execution_sandbox_id = $1"
    ))
    .bind(sandbox_id.as_uuid())
    .fetch_one(pool)
    .await?)
}

async fn set_active_node(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestDbResult<()> {
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = $2 WHERE id = $1"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(node_id.as_uuid())
    .execute(pool)
    .await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn route_identity_reads_back_and_retires_keeping_its_generation() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let sandbox_id = sandbox(pool).await?;
    let node_id = NodeId::new();
    let stored = identity(sandbox_id, 3, node_id, 3, 1);

    assert_eq!(route_identities::get(pool, sandbox_id).await?, None);
    assert!(accept(pool, &stored).await?);
    assert_eq!(
        route_identities::get(pool, sandbox_id).await?,
        Some(row(&stored))
    );
    assert_eq!(
        execution(pool, sandbox_id).await?,
        (Some(3), true, Some(node_id.as_uuid()))
    );

    route_identities::delete(pool, sandbox_id).await?;
    assert_eq!(route_identities::get(pool, sandbox_id).await?, None);
    assert_eq!(
        execution(pool, sandbox_id).await?,
        (Some(3), false, None),
        "clearing the route retires the execution and keeps its generation"
    );
    // A second delete finds nothing and is not an error.
    route_identities::delete(pool, sandbox_id).await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn the_two_generations_are_stored_as_one() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let sandbox_id = sandbox(pool).await?;
    let skewed = identity(sandbox_id, 4, NodeId::new(), 6, 1);
    assert!(store(pool, &skewed).await?);
    let stored = route_identities::get(pool, sandbox_id)
        .await?
        .expect("stored");
    assert_eq!(
        (stored.route_generation, stored.execution_generation),
        (6, 6),
        "the higher of the two"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn store_unless_newer_refuses_a_lower_generation() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let sandbox_id = sandbox(pool).await?;
    let node_id = NodeId::new();
    let stored = identity(sandbox_id, 5, node_id, 5, 1);
    assert!(store(pool, &stored).await?);

    // Losing case: a lower generation matches no row.
    let older = identity(sandbox_id, 4, NodeId::new(), 4, 2);
    assert!(!store(pool, &older).await?);
    assert_eq!(
        route_identities::get(pool, sandbox_id).await?,
        Some(row(&stored)),
        "a refused write leaves the stored route"
    );

    // An equal generation isn't newer, so it replaces it, on any node.
    let moved = identity(sandbox_id, 5, NodeId::new(), 5, 0);
    assert!(store(pool, &moved).await?);
    assert_eq!(
        route_identities::get(pool, sandbox_id).await?,
        Some(row(&moved))
    );

    // With the route retired there's no stored route, so any generation lands.
    route_identities::delete(pool, sandbox_id).await?;
    assert!(store(pool, &older).await?);
    assert_eq!(
        route_identities::get(pool, sandbox_id).await?,
        Some(row(&older))
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn accept_receipt_refuses_a_stale_receipt_on_the_routed_node() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let sandbox_id = sandbox(pool).await?;
    let node_id = NodeId::new();
    let stored = identity(sandbox_id, 3, node_id, 3, 5);
    assert!(accept(pool, &stored).await?);
    set_active_node(pool, sandbox_id, node_id).await?;

    // Losing cases on the stored route's node, while the row is active there.
    for (stale, case) in [
        (identity(sandbox_id, 2, node_id, 2, 6), "lower generation"),
        (
            identity(sandbox_id, 3, node_id, 3, 4),
            "same generation, earlier activation attempt",
        ),
    ] {
        assert!(
            !accept(pool, &stale).await?,
            "refuses a receipt with a {case}"
        );
        assert_eq!(
            route_identities::get(pool, sandbox_id).await?,
            Some(row(&stored)),
            "a refused receipt with a {case} leaves the stored route"
        );
    }

    let same_attempt = identity(sandbox_id, 3, node_id, 3, 5);
    assert!(accept(pool, &same_attempt).await?);
    let newer_execution = identity(sandbox_id, 4, node_id, 4, 1);
    assert!(accept(pool, &newer_execution).await?);
    assert_eq!(
        route_identities::get(pool, sandbox_id).await?,
        Some(row(&newer_execution))
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn accept_receipt_moves_the_route_only_to_the_sandboxes_active_node() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let sandbox_id = sandbox(pool).await?;
    let stored = identity(sandbox_id, 3, NodeId::new(), 3, 1);
    assert!(accept(pool, &stored).await?);

    // Losing case: another node, while the row names none, is refused even
    // with a newer generation.
    let other_node = NodeId::new();
    let moved = identity(sandbox_id, 1, other_node, 1, 0);
    let newer_elsewhere = identity(sandbox_id, 9, other_node, 9, 9);
    assert!(!accept(pool, &newer_elsewhere).await?);
    assert_eq!(
        route_identities::get(pool, sandbox_id).await?,
        Some(row(&stored))
    );

    // Once the row is active there, the receipt moves the route whatever its
    // generation.
    set_active_node(pool, sandbox_id, other_node).await?;
    assert!(accept(pool, &moved).await?);
    assert_eq!(
        route_identities::get(pool, sandbox_id).await?,
        Some(row(&moved))
    );
    Ok(())
}

/// A Kubernetes sandbox's execution row has a pod, and no route-identity
/// verb writes it or reads it as a route.
#[tokio::test(flavor = "current_thread")]
async fn a_kubernetes_execution_is_never_a_route() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let sandbox_id = sandbox(pool).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_execution
            SET execution_generation = 1, execution_active = TRUE, execution_state = 'running',
                execution_pod_name = 'pod-1', execution_pod_namespace = 'ns',
                execution_created_at = NOW(), execution_updated_at = NOW()
          WHERE execution_sandbox_id = $1"
    ))
    .bind(sandbox_id.as_uuid())
    .execute(pool)
    .await?;
    let node_id = NodeId::new();
    set_active_node(pool, sandbox_id, node_id).await?;
    let route = identity(sandbox_id, 2, node_id, 2, 1);
    assert!(!store(pool, &route).await?);
    assert!(!accept(pool, &route).await?);
    route_identities::delete(pool, sandbox_id).await?;
    assert_eq!(route_identities::get(pool, sandbox_id).await?, None);
    assert_eq!(
        execution(pool, sandbox_id).await?,
        (Some(1), true, None),
        "the pod's execution is untouched"
    );
    Ok(())
}
