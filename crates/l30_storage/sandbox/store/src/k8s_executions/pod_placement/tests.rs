//! The pod placement writes change the row only while their guard holds, and
//! a row that fails any part of it stays as it was.

use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::{claim_pod_materialization, record_confirmed_pod_ip, refresh_selected_route_pod_ip};

async fn insert_sandbox(pool: &PgPool) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes
            (id, user_id, org_id, managed_by, lifecycle, network_policy_generation)
         VALUES ($1, $2::UUID, $3::UUID, $4, 'started', 1)"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Kubernetes)
    .execute(pool)
    .await?;
    Ok(id)
}

/// Generation `generation` of `sandbox_id`, named `pod-<sandbox>-<generation>`,
/// tracking `pod_uid` at `10.1.0.7` under `route_activation_id`, last updated
/// an hour ago.
async fn insert_execution(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
    state: &str,
    active: bool,
    pod_uid: Option<&str>,
    route_activation_id: Option<SandboxActivationAttemptId>,
) -> TestResult {
    sqlx::query(pplx_space_sql_locator::sql_concat!("UPDATE sandbox_execution
            SET execution_generation = $2,
                execution_pod_name = 'pod-' || $1::TEXT || '-' || $2::TEXT,
                execution_pod_namespace = 'sandboxes',
                execution_pod_uid = $3,
                execution_pod_ip = '10.1.0.7',
                execution_state = $4,
                execution_active = $5,
                execution_route_activation_id = $6,
                execution_updated_at = NOW() - INTERVAL '1 hour',
                execution_k8s_node_name = NULL,
                execution_created_at = NOW(),
                execution_terminated_at = NULL,
                execution_activation_attempt_id = NULL,
                execution_activation_attempt_expires_at = NULL,
                execution_activation_attempt_target_state = NULL,
                execution_pod_materialized_at = NULL,
                execution_runtime_upgrade_operation_id = NULL,
                execution_runtime_upgrade_target_environment_ref = NULL,
                execution_runtime_upgrade_authorization_id = NULL, ", crate::execution_replacement_set!("TRUE"), "
            WHERE execution_sandbox_id = $1 AND (execution_generation IS NULL OR execution_generation < ($2))"))
    .bind(sandbox_id)
    .bind(generation)
    .bind(pod_uid)
    .bind(state)
    .bind(active)
    .bind(route_activation_id)
    .execute(pool)
    .await?;
    Ok(())
}

fn pod_name(sandbox_id: SandboxId, generation: i64) -> String {
    format!("pod-{sandbox_id}-{generation}")
}

/// `(state, pod_uid, host(pod_ip), pod_materialized_at IS NOT NULL,
/// updated_at)` of one execution.
type ExecutionColumns = (
    String,
    Option<String>,
    Option<String>,
    bool,
    time::OffsetDateTime,
);

async fn read_execution(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
) -> TestResult<ExecutionColumns> {
    Ok(sqlx::query_as::<_, ExecutionColumns>(sql!(
        "SELECT execution_state, execution_pod_uid, host(execution_pod_ip), execution_pod_materialized_at IS NOT NULL, execution_updated_at
           FROM sandbox_execution
          WHERE execution_pod_name IS NOT NULL AND (execution_sandbox_id = $1 AND execution_generation = $2)"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .fetch_one(pool)
    .await?)
}

/// The execution child row's tuple version: a write that changes nothing still
/// moves it.
async fn row_version(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<String> {
    Ok(sqlx::query_scalar::<_, String>(sql!(
        "SELECT xmin::TEXT FROM sandbox_execution WHERE execution_sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?)
}

/// Whether `sandbox_id` holds no execution at `generation`: its row keeps only
/// the current one.
async fn no_execution(pool: &PgPool, sandbox_id: SandboxId, generation: i64) -> TestResult<bool> {
    Ok(sqlx::query_scalar::<_, bool>(sql!(
        "SELECT NOT EXISTS (
             SELECT 1 FROM sandbox_execution WHERE execution_pod_name IS NOT NULL AND (execution_sandbox_id = $1 AND execution_generation = $2)
         )"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .fetch_one(pool)
    .await?)
}

#[tokio::test(flavor = "current_thread")]
async fn refresh_selected_route_pod_ip_writes_only_under_the_whole_route() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let route = SandboxActivationAttemptId::new();
    let other_route = SandboxActivationAttemptId::new();

    let sandbox = insert_sandbox(pool).await?;
    insert_execution(
        pool,
        sandbox,
        1,
        "forgotten",
        false,
        Some("uid-old"),
        Some(route),
    )
    .await?;
    insert_execution(
        pool,
        sandbox,
        2,
        "created",
        true,
        Some("uid-a"),
        Some(route),
    )
    .await?;
    let before = read_execution(pool, sandbox, 2).await?;
    let name = pod_name(sandbox, 2);

    // Each part of the route that no longer owns the row: another
    // generation (a retired one), pod, route or UID.
    for (generation, pod, route_id, uid) in [
        (1, pod_name(sandbox, 1), route, "uid-old"),
        (3, name.clone(), route, "uid-a"),
        (2, "pod-other".to_string(), route, "uid-a"),
        (2, name.clone(), other_route, "uid-a"),
        (2, name.clone(), route, "uid-b"),
    ] {
        assert!(
            !refresh_selected_route_pod_ip(
                pool, sandbox, generation, &pod, route_id, uid, "10.1.0.9"
            )
            .await?
        );
    }
    assert_eq!(read_execution(pool, sandbox, 2).await?, before);
    assert!(
        no_execution(pool, sandbox, 1).await?,
        "generation 1 was replaced"
    );

    // The whole route: a `created` row becomes `running` at the new address.
    assert!(
        refresh_selected_route_pod_ip(pool, sandbox, 2, &name, route, "uid-a", "10.1.0.9").await?
    );
    let (state, pod_uid, pod_ip, _, updated_at) = read_execution(pool, sandbox, 2).await?;
    assert_eq!(state, "running");
    assert_eq!(pod_uid.as_deref(), Some("uid-a"));
    assert_eq!(pod_ip.as_deref(), Some("10.1.0.9"));
    assert!(updated_at > before.4);

    // The same address on a `running` row matches without a write.
    let version = row_version(pool, sandbox).await?;
    assert!(
        refresh_selected_route_pod_ip(pool, sandbox, 2, &name, route, "uid-a", "10.1.0.9").await?
    );
    assert_eq!(read_execution(pool, sandbox, 2).await?.4, updated_at);
    assert_eq!(row_version(pool, sandbox).await?, version);

    // A new address on a `running` row is written, and moves `updated_at`.
    assert!(
        refresh_selected_route_pod_ip(pool, sandbox, 2, &name, route, "uid-a", "10.1.0.11").await?
    );
    let (state, _, pod_ip, _, moved) = read_execution(pool, sandbox, 2).await?;
    assert_eq!(
        (state.as_str(), pod_ip.as_deref()),
        ("running", Some("10.1.0.11"))
    );
    assert!(moved > updated_at);

    // Before a route is published, the activation attempt is the route.
    let unpublished = insert_sandbox(pool).await?;
    insert_execution(pool, unpublished, 1, "created", true, Some("uid-c"), None).await?;
    let attempt = SandboxActivationAttemptId::new();
    sqlx::query(sql!(
        "UPDATE sandbox_execution SET execution_activation_attempt_id = $2 WHERE execution_pod_name IS NOT NULL AND (execution_sandbox_id = $1)"
    ))
    .bind(unpublished)
    .bind(attempt)
    .execute(pool)
    .await?;
    let name = pod_name(unpublished, 1);
    assert!(
        !refresh_selected_route_pod_ip(pool, unpublished, 1, &name, route, "uid-c", "10.1.0.9")
            .await?
    );
    assert!(
        refresh_selected_route_pod_ip(pool, unpublished, 1, &name, attempt, "uid-c", "10.1.0.9")
            .await?
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn record_confirmed_pod_ip_takes_only_an_unaddressed_created_row_of_the_pod() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;

    let sandbox = insert_sandbox(pool).await?;
    insert_execution(pool, sandbox, 1, "forgotten", false, Some("uid-old"), None).await?;
    insert_execution(pool, sandbox, 2, "created", true, Some("uid-a"), None).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_execution SET execution_pod_ip = NULL
          WHERE execution_pod_name IS NOT NULL AND (execution_sandbox_id = $1 AND execution_generation = 2)"
    ))
    .bind(sandbox)
    .execute(pool)
    .await?;
    let before = read_execution(pool, sandbox, 2).await?;

    // A retired generation, one that was never minted, and another pod.
    for (generation, uid) in [(1, "uid-old"), (3, "uid-a"), (2, "uid-b")] {
        assert!(!record_confirmed_pod_ip(pool, sandbox, generation, uid, "10.1.0.9").await?);
    }
    assert!(
        no_execution(pool, sandbox, 1).await?,
        "generation 1 was replaced"
    );
    assert_eq!(read_execution(pool, sandbox, 2).await?, before);

    // The unaddressed `created` row of the pod becomes `running` there.
    assert!(record_confirmed_pod_ip(pool, sandbox, 2, "uid-a", "10.1.0.9").await?);
    let (state, pod_uid, pod_ip, _, updated_at) = read_execution(pool, sandbox, 2).await?;
    assert_eq!(state, "running");
    assert_eq!(pod_uid.as_deref(), Some("uid-a"));
    assert_eq!(pod_ip.as_deref(), Some("10.1.0.9"));
    assert!(updated_at > before.4);

    // The `running` row that records the address matches without a write;
    // another address does not.
    let version = row_version(pool, sandbox).await?;
    assert!(record_confirmed_pod_ip(pool, sandbox, 2, "uid-a", "10.1.0.9").await?);
    let running = read_execution(pool, sandbox, 2).await?;
    assert_eq!(running.4, updated_at);
    assert_eq!(row_version(pool, sandbox).await?, version);
    assert!(!record_confirmed_pod_ip(pool, sandbox, 2, "uid-a", "10.1.0.10").await?);
    assert_eq!(read_execution(pool, sandbox, 2).await?, running);

    // A `created` row that already records an address, and a row in any
    // other state, such as `recovering`, with or without an address, are
    // left as they are.
    let addressed = insert_sandbox(pool).await?;
    insert_execution(pool, addressed, 1, "created", true, Some("uid-c"), None).await?;
    let recovering = insert_sandbox(pool).await?;
    insert_execution(pool, recovering, 1, "recovering", true, Some("uid-d"), None).await?;
    let unaddressed_recovering = insert_sandbox(pool).await?;
    insert_execution(
        pool,
        unaddressed_recovering,
        1,
        "recovering",
        true,
        Some("uid-e"),
        None,
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_execution SET execution_pod_ip = NULL
          WHERE execution_pod_name IS NOT NULL AND (execution_sandbox_id = $1 AND execution_generation = 1)"
    ))
    .bind(unaddressed_recovering)
    .execute(pool)
    .await?;
    let addressed_before = read_execution(pool, addressed, 1).await?;
    let recovering_before = read_execution(pool, recovering, 1).await?;
    let unaddressed_recovering_before = read_execution(pool, unaddressed_recovering, 1).await?;
    assert!(!record_confirmed_pod_ip(pool, addressed, 1, "uid-c", "10.1.0.7").await?);
    assert!(!record_confirmed_pod_ip(pool, recovering, 1, "uid-d", "10.1.0.7").await?);
    assert!(!record_confirmed_pod_ip(pool, unaddressed_recovering, 1, "uid-e", "10.1.0.7").await?);
    assert_eq!(read_execution(pool, addressed, 1).await?, addressed_before);
    assert_eq!(
        read_execution(pool, recovering, 1).await?,
        recovering_before
    );
    assert_eq!(
        read_execution(pool, unaddressed_recovering, 1).await?,
        unaddressed_recovering_before
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn claim_pod_materialization_claims_only_the_active_generation() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;

    let sandbox = insert_sandbox(pool).await?;
    insert_execution(pool, sandbox, 1, "forgotten", false, Some("uid-old"), None).await?;
    insert_execution(pool, sandbox, 2, "running", true, Some("uid-a"), None).await?;
    let before = read_execution(pool, sandbox, 2).await?;

    // A retired generation, and one that was never minted.
    let mut tx = pool.begin().await?;
    assert!(!claim_pod_materialization(&mut *tx, sandbox, 1, None).await?);
    assert!(!claim_pod_materialization(&mut *tx, sandbox, 3, None).await?);
    tx.commit().await?;
    assert!(
        no_execution(pool, sandbox, 1).await?,
        "generation 1 was replaced"
    );
    assert_eq!(read_execution(pool, sandbox, 2).await?, before);

    let mut tx = pool.begin().await?;
    assert!(claim_pod_materialization(&mut *tx, sandbox, 2, None).await?);
    tx.commit().await?;
    let (state, pod_uid, pod_ip, materialized, updated_at) =
        read_execution(pool, sandbox, 2).await?;
    assert_eq!(state, "creating");
    assert_eq!((pod_uid, pod_ip), (None, None));
    assert!(materialized, "the cleared UID leaves its stamp");
    assert!(updated_at > before.4);
    macro_rules! step { [$($t:tt)*] => { $($t)* }; }
    step![macro_rules! ok { [$($e:expr);+ $(;)?] => { $(assert!($e);)+ }; } type Id = Option<SandboxActivationAttemptId>; type AttRow = (Id, Option<time::OffsetDateTime>, Option<String>); let mut tx = pool.begin().await?; assert!(claim_pod_materialization(&mut *tx, sandbox, 2, None).await?); tx.commit().await?; assert!(read_execution(pool, sandbox, 2).await?.4 > updated_at); let (r_sql, s_sql) = (sql!("SELECT execution_activation_attempt_id, execution_activation_attempt_expires_at, execution_activation_attempt_target_state FROM sandbox_execution WHERE execution_pod_name IS NOT NULL AND (execution_sandbox_id = $1 AND execution_generation = 1)"), sql!("UPDATE sandbox_execution SET execution_activation_attempt_id = $2, execution_activation_attempt_expires_at = clock_timestamp() + ($3 * INTERVAL '1s'), execution_activation_attempt_target_state = CASE WHEN $2 IS NULL THEN NULL ELSE 'started' END WHERE execution_pod_name IS NOT NULL AND (execution_sandbox_id = $1 AND execution_generation = 1)")); let (claim_tx, read_att, set_att) = (|s: SandboxId, r: Id| async move { let mut tx = pool.begin().await?; let ok = claim_pod_materialization(&mut *tx, s, 1, r).await?; tx.commit().await.map(|()| ok) }, |s: SandboxId| sqlx::query_as::<_, AttRow>(r_sql).bind(s).fetch_one(pool), |s, id: Id, sc: f64| sqlx::query(s_sql).bind(s).bind(id).bind(sc).execute(pool)); let (s, att, su, ld) = (insert_sandbox(pool).await?, SandboxActivationAttemptId::new(), insert_sandbox(pool).await?, insert_sandbox(pool).await?); insert_execution(pool, s, 1, "creating", true, None, Some(att)).await?; set_att(s, Some(att), 300.0).await?; let (exp, b_sup, st) = (read_att(s).await?, read_execution(pool, s, 1).await?, Some("started".into())); ok![exp.0 == Some(att); exp.1.is_some(); exp.2 == st; claim_tx(s, Some(att)).await?; read_att(s).await? == exp; claim_tx(s, None).await?; read_att(s).await? == exp; !claim_tx(s, Some(SandboxActivationAttemptId::new())).await?; read_att(s).await? == exp; read_execution(pool, s, 1).await?.1 == b_sup.1]; insert_execution(pool, su, 1, "creating", true, None, None).await?; set_att(su, Some(att), -1.0).await?; let (orig_exp, newer) = (read_att(su).await?.1, SandboxActivationAttemptId::new_after(att).expect("uuid space")); ok![orig_exp.is_some(); claim_tx(su, None).await?; read_att(su).await? == (Some(att), orig_exp, st.clone())]; for (held, keep) in [(Some(att), false), (None, false), (Some(newer), true)] { let sbx = insert_sandbox(pool).await?; insert_execution(pool, sbx, 1, "running", true, Some("uid-r"), Some(att)).await?; set_att(sbx, held, -1.0).await?; let want = if keep { (held, read_att(sbx).await?.1, st.clone()) } else { Default::default() }; ok![claim_tx(sbx, None).await?; read_att(sbx).await? == want]; } insert_execution(pool, ld, 1, "creating", true, Some("\t\n"), Some(att)).await?; let (ws, mut tx, dl) = (crate::k8s_executions::active_execution(pool, ld, 300).await?.unwrap(), pool.begin().await?, std::time::Instant::now() + std::time::Duration::from_secs(2)); sqlx::query(sql!("UPDATE sandbox_execution SET execution_pod_uid = 'uid-b', execution_activation_attempt_id = $2, execution_activation_attempt_target_state = 'started', execution_activation_attempt_expires_at = NOW() + INTERVAL '15 milliseconds' WHERE execution_pod_name IS NOT NULL AND (execution_sandbox_id = $1 AND execution_generation = 1)")).bind(ld).bind(att).execute(&mut *tx).await?; let wait_q = sql!("SELECT NOW() < execution_activation_attempt_expires_at, clock_timestamp() >= execution_activation_attempt_expires_at, execution_activation_attempt_id = $2 AND execution_activation_attempt_target_state = 'started' FROM sandbox_execution WHERE execution_pod_name IS NOT NULL AND (execution_sandbox_id = $1 AND execution_generation = 1)"); let live = loop { let (l, past, sd): (bool, bool, bool) = sqlx::query_as(wait_q).bind(ld).bind(att).fetch_one(&mut *tx).await?; assert!(sd && (past || std::time::Instant::now() < dl)); if past { break l; } tokio::time::sleep(std::time::Duration::from_millis(2)).await; }; ok![ws.pod_uid.is_none(); !ws.pod_materialized; live; claim_pod_materialization(&mut *tx, ld, 1, None).await?]; tx.commit().await?; assert_eq!(sqlx::query_as::<_, (Id, Option<String>, bool, bool)>(sql!("SELECT execution_activation_attempt_id, execution_activation_attempt_target_state, execution_activation_attempt_expires_at <= execution_updated_at, execution_pod_materialized_at = execution_updated_at FROM sandbox_execution WHERE execution_pod_name IS NOT NULL AND (execution_sandbox_id = $1 AND execution_generation = 1)")).bind(ld).fetch_one(pool).await?, (None, None, true, true));];

    // A `recovering` row keeps its state; one that never had a pod gets no
    // stamp.
    let recovering = insert_sandbox(pool).await?;
    insert_execution(pool, recovering, 1, "recovering", true, None, None).await?;
    let mut tx = pool.begin().await?;
    assert!(claim_pod_materialization(&mut *tx, recovering, 1, None).await?);
    tx.commit().await?;
    let (state, _, _, materialized, _) = read_execution(pool, recovering, 1).await?;
    assert_eq!(state, "recovering");
    assert!(!materialized);
    Ok(())
}
