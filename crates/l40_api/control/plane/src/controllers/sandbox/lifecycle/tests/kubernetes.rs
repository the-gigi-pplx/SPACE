//! The tests in the parent module whose path differs by substrate, run
//! against the Kubernetes substrate. Each test is the twin of the direct test
//! of the same name and keeps its assertions; its doc says whether the
//! outcome differs.

use crate::test_support::kubernetes::{
    RouteIdentity, insert_kubernetes_worker_node, insert_live_execution, kubernetes,
    substrate_over_pods,
};

use super::*;
use pplx_space_node_registration_store::drain_v2::{
    drain_v2_columns, finish_v2_cancel, start_v2_drain,
};
use pplx_space_node_registration_store::drain_write::{DrainColumnsUpdate, update_drain_columns};
use pplx_space_node_test_fixtures::{insert_ready_worker_node, ready_worker_node_uid};

async fn insert_stopped_sandbox(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    insert_pooled_sandbox(pool, sandbox_id, "k8s", None, None, Some(Settle::Stopped)).await
}

/// Same outcome as on direct. The Kubernetes teardown before the finalize
/// finds no execution to retire, so the delete reaches the same finalize
/// retry loop, and its exhausted budget is a retryable contention 503.
#[tokio::test(flavor = "current_thread")]
async fn exhausting_the_finalize_retry_budget_stays_retryable() -> TestResult {
    use crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store;

    let db = pg_test_db_with_max_connections(3).await?;
    let sandbox_id = SandboxId::new();
    insert_stopped_sandbox(&db.pool, sandbox_id).await?;
    sqlx::query(sql!(
        "CREATE FUNCTION fail_finalize_with_contention_for_test()
         RETURNS trigger
         LANGUAGE plpgsql
         AS $$
         BEGIN
             RAISE EXCEPTION USING
                 ERRCODE = '55P03',
                 MESSAGE = 'injected sustained finalize contention';
         END;
         $$"
    ))
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "CREATE TRIGGER fail_finalize_with_contention_for_test
         BEFORE DELETE ON sandboxes
         FOR EACH ROW
         EXECUTE FUNCTION fail_finalize_with_contention_for_test()"
    ))
    .execute(&db.pool)
    .await?;

    let sandbox = crate::controllers::sandbox::fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .expect("sandbox row exists");
    let make_substrate = || kubernetes(substrate_with_store(db.pool.clone()));
    let admission = crate::cluster_admission::ClusterSandboxAdmission::with_config(
        make_substrate(),
        crate::cluster_admission::ClusterSandboxAdmissionConfig {
            enabled: false,
            ..crate::test_support::enabled_config()
        },
        pplx_space_feature_flags::FeatureFlagClient::disabled(),
    );
    let controller = SandboxController::with_cluster_admission(make_substrate(), admission);
    let error = controller
        .delete_control_plane(&Db::from(db.pool.clone()), sandbox_id, Some(&sandbox))
        .await
        .expect_err("every finalize attempt must fail");

    assert_eq!(
        error.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "an exhausted retry budget is not a 500"
    );
    assert!(
        error.is_lock_contention(),
        "the exhausted error must keep its contention identity so the public \
         and ECW translators do not re-label it as a fleet condition"
    );
    Ok(())
}

/// Same outcome as on direct: the pre-check is shared and runs before the
/// substrate. Once the lock is released, the retry clears it and, unlike the
/// direct test, which accepts any error but contention, completes the
/// delete: the Kubernetes teardown finds no execution to retire, and the
/// finalize deletes the row.
#[tokio::test(flavor = "current_thread")]
async fn a_contended_delete_precheck_stays_retryable() -> TestResult {
    use crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store;

    let db = pg_test_db_with_max_connections(3).await?;
    let sandbox_id = SandboxId::new();
    insert_stopped_sandbox(&db.pool, sandbox_id).await?;
    let sandbox = crate::controllers::sandbox::fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .expect("sandbox row exists");

    // The role-level `lock_timeout`, applied here per session so the
    // pre-check aborts instead of blocking until the lock is released.
    let bounded = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect_with(
            db.database_url
                .parse::<sqlx::postgres::PgConnectOptions>()?
                .options([("lock_timeout", "250ms")]),
        )
        .await?;

    let mut blocker = db.pool.begin().await?;
    sqlx::query(sql!("LOCK TABLE snapshots IN ACCESS EXCLUSIVE MODE"))
        .execute(&mut *blocker)
        .await?;

    let controller = SandboxController::new(kubernetes(substrate_with_store(bounded.clone())));
    let error = controller
        .delete_control_plane(&Db::from(bounded.clone()), sandbox_id, Some(&sandbox))
        .await
        .expect_err("the pre-check cannot read snapshots while DDL holds the table");

    blocker.rollback().await?;

    assert_eq!(
        error.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "a pre-flight that wrote nothing is retryable, not an internal failure"
    );
    assert!(
        error.is_lock_contention(),
        "the error must carry the contention identity"
    );

    controller
        .delete_control_plane(&Db::from(bounded.clone()), sandbox_id, Some(&sandbox))
        .await
        .map_err(|error| format!("the retry must clear the pre-check and delete: {error}"))?;
    assert!(
        crate::controllers::sandbox::fetch_sandbox(&db.pool, sandbox_id)
            .await?
            .is_none(),
        "the retry's teardown and finalize delete the row"
    );

    Ok(())
}

/// Same outcome as on direct, with the runtime client resolved from the
/// active execution's pod instead of the `node_direct` endpoint.
#[tokio::test(flavor = "current_thread")]
async fn resume_uses_resolved_runtime_without_async_observation() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let node = insert_kubernetes_worker_node(&db.pool).await?;
    for (generation, supported) in [(Some(1), true), (None, true), (Some(1), false)] {
        let id = SandboxId::new();
        let builder = pplx_space_node_api_sim::SimWorkerHarness::builder(
            crate::test_support::kubernetes::WORKER_NODE,
        )
        .with_internal_api();
        let worker = if supported {
            builder
        } else {
            builder.without_activation_policy_support()
        }
        .start()
        .await?;
        insert_pooled_sandbox(&db.pool, id, "k8s", Some(node), None, None).await?;
        let pod = insert_live_execution(&db.pool, id, RouteIdentity::Published)
            .await?
            .pod;
        let mut record = pplx_space_node_api_sim::SandboxRecord::new_creating(
            id.to_string(),
            "seed".into(),
            "fc".into(),
            "test".into(),
            None,
            false,
        );
        record.status = "paused".into();
        record.execution_generation = generation;
        worker.state().insert_new(record).await?;
        let (substrate, _) = substrate_over_pods(&db.pool, worker.port(), vec![pod])?;
        let controller = SandboxController::new(kubernetes(substrate));
        let mut client = controller
            .substrate()
            .runtime_client(
                id,
                crate::controllers::substrate::RecoveryCharge::exempt_for_tests(),
            )
            .await?;
        let request = controller
            .lifecycle
            .resume_request_with_current_policy(
                &Db::from(db.pool.clone()),
                id,
                &mut client,
                crate::controllers::substrate::ActivationOptions {
                    blocking: true,
                    ready_timeout: std::time::Duration::from_secs(5),
                },
            )
            .await;
        if !supported {
            assert_eq!(
                request.unwrap_err().status(),
                axum::http::StatusCode::SERVICE_UNAVAILABLE
            );
            assert_eq!(worker.state().get(&id.to_string()).await?.status, "paused");
            continue;
        }
        let request = request?;
        assert_eq!(request.expected_execution_generation, generation);
        client.resume_sandbox(request).await?;
        assert_eq!(worker.state().get(&id.to_string()).await?.status, "running");
        if generation.is_some() {
            // A worker can roll back to paused while the control row stays started.
            assert!(settle(&db.pool, id, Settle::Started).await?);
            worker.state().set_status(&id.to_string(), "paused").await?;
            let row = crate::controllers::sandbox::fetch_sandbox(&db.pool, id)
                .await?
                .ok_or("missing resident")?;
            assert_eq!(row.lifecycle, "started");
            // Both callers observed the pause before the first resume.
            for _ in 0..2 {
                controller
                    .resume_paused_in_place(
                        &Db::from(db.pool.clone()),
                        &row,
                        SandboxApiMetricIdentity::ecw("connect"),
                        ActivationClient::Native,
                        crate::controllers::sandbox::IfResidentGone::Wake,
                        true,
                        std::time::Instant::now(),
                    )
                    .await?;
            }
            assert_eq!(worker.state().get(&id.to_string()).await?.status, "running");
            assert!(worker.state().wakes(&id.to_string()).await.is_empty());
        }
    }
    Ok(())
}

/// Only a cold create reads the slot check. A start or wake of a `stopped`
/// sandbox may be bound to the node its disk is on, a `created` one may
/// already have a pod, and a restore may reuse one, so on a full cluster with
/// the check on, every action and implicit wake is still admitted.
#[tokio::test(flavor = "current_thread")]
async fn actions_and_implicit_wakes_are_not_slot_checked() -> TestResult {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://unused@localhost/unused")
        .expect("lazy pool builds without connecting");
    let admission = std::sync::Arc::new(
        crate::test_support::kubernetes::full_cluster_slot_check_admission(&pool),
    );
    admission
        .admit_cold_create()
        .await
        .expect_err("the fixture's cluster is full");
    let controller = SandboxController::with_cluster_admission(
        kubernetes(
            crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store(
                pool.clone(),
            ),
        ),
        crate::test_support::kubernetes::full_cluster_slot_check_admission(&pool),
    );
    let attribution = crate::controllers::substrate::ActivationAttribution::native();
    for action in [SandboxAction::Start, SandboxAction::Wake] {
        for lifecycle in [
            None,
            Some(SandboxLifecycle::Created),
            Some(SandboxLifecycle::Stopped),
            Some(SandboxLifecycle::Suspended),
        ] {
            controller
                .lifecycle
                .admit_action_cluster_activation(action, lifecycle, SandboxId::new(), &attribution)
                .await
                .unwrap_or_else(|error| panic!("{action:?} from {lifecycle:?}: {error:?}"));
        }
    }
    for lifecycle in ["created", "stopped", "suspended"] {
        let sandbox =
            crate::controllers::substrate::kubernetes::test_fixtures::test_sandbox_with_lifecycle(
                lifecycle,
            );
        super::charge_implicit_activation(Some(&admission), &sandbox)
            .await
            .unwrap_or_else(|error| panic!("implicit wake from {lifecycle}: {error:?}"));
    }

    let backlog_admission =
        std::sync::Arc::new(crate::test_support::kubernetes::unscheduled_backlog_admission(&pool));
    assert_eq!(
        backlog_admission
            .admit_cold_create()
            .await
            .expect_err("the fixture's unscheduled-pod backlog is at the ceiling")
            .kind(),
        crate::controllers::substrate::ActivationRejectionKind::UnscheduledPodBacklog,
    );
    let backlog_controller = SandboxController::with_cluster_admission(
        kubernetes(
            crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store(
                pool.clone(),
            ),
        ),
        crate::test_support::kubernetes::unscheduled_backlog_admission(&pool),
    );
    for action in [SandboxAction::Start, SandboxAction::Wake] {
        for lifecycle in [
            None,
            Some(SandboxLifecycle::Created),
            Some(SandboxLifecycle::Stopped),
            Some(SandboxLifecycle::Suspended),
        ] {
            backlog_controller
                .lifecycle
                .admit_action_cluster_activation(action, lifecycle, SandboxId::new(), &attribution)
                .await
                .unwrap_or_else(|error| panic!("backlog {action:?} from {lifecycle:?}: {error:?}"));
        }
    }
    for lifecycle in ["created", "stopped", "suspended"] {
        let sandbox =
            crate::controllers::substrate::kubernetes::test_fixtures::test_sandbox_with_lifecycle(
                lifecycle,
            );
        super::charge_implicit_activation(Some(&backlog_admission), &sandbox)
            .await
            .unwrap_or_else(|error| panic!("backlog implicit wake from {lifecycle}: {error:?}"));
    }
    Ok(())
}

/// A create discarded after a confirmed teardown stops counting against
/// its client's live cap at once, as a deleted sandbox does, rather than
/// holding the slot until its pending member lapses.
#[tokio::test(flavor = "current_thread")]
async fn a_discarded_create_stops_counting_against_the_live_cap() -> TestResult {
    use crate::controllers::substrate::kubernetes::test_fixtures::{
        inert_kubernetes_client, substrate_with_store,
    };
    let Some((_node, redis_url)) = pplx_space_db_test_fixtures::try_redis_url().await? else {
        return Ok(());
    };
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let cap = crate::client_live_cap::ClientLiveCap::for_tests(
        Substrate::from_kubernetes(
            crate::controllers::substrate::kubernetes::KubernetesSubstrate::with_seeded_caches(
                pool.clone(),
                inert_kubernetes_client(),
                1,
                Vec::new(),
            ),
        ),
        &redis_url,
        "alpha",
        std::num::NonZeroU64::new(1).expect("nonzero"),
        std::time::Duration::from_secs(30),
    );
    let controller = SandboxController::with_cluster_admission(
        kubernetes(substrate_with_store(pool.clone())),
        crate::cluster_admission::ClusterSandboxAdmission::with_config(
            kubernetes(substrate_with_store(pool.clone())),
            crate::test_support::enabled_config(),
            pplx_space_feature_flags::FeatureFlagClient::disabled(),
        )
        .with_live_cap(cap.clone()),
    );
    let alpha = pplx_space_accounts::ClientId::parse("alpha")?;
    let created = SandboxId::new();
    cap.reserve(&alpha, created)
        .await
        .map_err(|refusal| refusal.message)?
        .expect("admitted under the cap")
        .keep();
    cap.precheck(&alpha, SandboxId::new())
        .await
        .expect_err("the created sandbox counts");

    pplx_space_sandbox_test_fixtures::matrix::kubernetes_row_for_finalize(
        &pool, created, "creating", None, None,
    )
    .await?;
    controller
        .discard_create(&Db::from(pool.clone()), created)
        .await?;
    assert!(
        pplx_space_substrate::fetch_sandbox(&Db::from(pool.clone()), created)
            .await?
            .is_none(),
        "the discard deletes the row"
    );
    cap.precheck(&alpha, SandboxId::new())
        .await
        .expect("the rolled-back create no longer counts");
    Ok(())
}

/// No direct twin: Direct records a node rather than an execution. A
/// create whose substrate call failed but left an active execution, as
/// Kubernetes does when it can't confirm a Kueue timeout's delete, isn't
/// torn down by its own request: the request's discard refuses, the row
/// stays `creating` with the create's operation open, and the reconciler's
/// takeover discards it after the deadline, as main leaves such a row to
/// its reconcilers. The request leaves the operation open: its gate closes
/// nothing.
#[tokio::test(flavor = "current_thread")]
async fn a_failed_create_leaves_a_kept_execution_to_the_reconciler() -> TestResult {
    let (removed, released, before, after) = discard_a_kept_execution(false).await?;
    assert!(!removed, "a kept execution isn't discarded by the request");
    assert!(released, "the create stays open for the reconciler");
    assert_eq!(
        after, before,
        "the row stays creating with its create open, at the same epoch"
    );
    Ok(())
}

/// No direct twin: as above, for a fork restored as a new sandbox, whose
/// insert opened a `restore`. Its operation isn't left open for the
/// reconciler: the gate closes the `restore` as failed, as before H, and the
/// restore's own repairs take the row from there.
#[tokio::test(flavor = "current_thread")]
async fn a_failed_restoring_create_is_closed_by_its_gate() -> TestResult {
    let (removed, released, before, after) = discard_a_kept_execution(true).await?;
    assert!(!removed, "a kept execution isn't discarded by the request");
    assert!(!released, "the gate still closes the failed restore");
    assert_eq!(after, before, "the discard itself writes nothing");
    Ok(())
}

type LifecycleOpEpoch = (String, Option<String>, i64);

/// A create (`restoring`: a restoring create) whose failed substrate call
/// kept an active execution, discarded by its request in the create's
/// scope: whether the row went away, whether the scope was released for the
/// reconciler, and the row's lifecycle, operation and epoch before and after.
async fn discard_a_kept_execution(
    restoring: bool,
) -> TestResult<(bool, bool, LifecycleOpEpoch, LifecycleOpEpoch)> {
    use crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store;

    let db = pg_test_db_with_max_connections(3).await?;
    let id = SandboxId::new();
    let (lifecycle, kind) = if restoring {
        ("restoring", "restore")
    } else {
        ("creating", "create")
    };
    pplx_space_sandbox_test_fixtures::matrix::kubernetes_row_for_finalize(
        &db.pool, id, lifecycle, None, None,
    )
    .await?;
    insert_live_execution(&db.pool, id, RouteIdentity::Published).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET op_kind = $2, op_owner = $2 || ':' || id::text, op_origin = $3,
                op_opened_at = now(), op_deadline = now() + INTERVAL '5 minutes'
          WHERE id = $1"
    ))
    .bind(id)
    .bind(kind)
    .bind(lifecycle)
    .execute(&db.pool)
    .await?;
    let read = || async {
        sqlx::query_as::<_, LifecycleOpEpoch>(sql!(
            "SELECT lifecycle, op_kind, lifecycle_epoch FROM sandboxes WHERE id = $1"
        ))
        .bind(id)
        .fetch_one(&db.pool)
        .await
    };
    let before = read().await?;

    let make_substrate = || kubernetes(substrate_with_store(db.pool.clone()));
    let admission = crate::cluster_admission::ClusterSandboxAdmission::with_config(
        make_substrate(),
        crate::cluster_admission::ClusterSandboxAdmissionConfig {
            enabled: false,
            ..crate::test_support::enabled_config()
        },
        pplx_space_feature_flags::FeatureFlagClient::disabled(),
    );
    let controller = SandboxController::with_cluster_admission(make_substrate(), admission);
    let (removed, _, released) = pplx_space_sandbox_store::lifecycle_lease::inserting(
        id,
        controller.discard_failed_create(
            &Db::from(db.pool.clone()),
            id,
            None,
            CreateDiscard::FailedSubstrateCall,
            restoring,
        ),
    )
    .await;
    Ok((removed, released, before, read().await?))
}

/// No direct twin: the v2 admin route drains only Kubernetes nodes. A stop
/// or kill of a sandbox whose node has a v2 drain recorded is refused at the
/// action's entry, with the drain's retryable 503 and `Retry-After`,
/// before its `*_requested` event, so an operation retrying the refused stop
/// leaves no orphaned event. A rollback without restart is refused the same
/// way, before any runtime call. The gate follows the node's persisted drain:
/// this controller reads no drain v2 switch. Once the node has no drain, the
/// stop goes on to its runtime as before, emitting its requested event.
#[tokio::test(flavor = "current_thread")]
async fn a_stop_under_a_v2_drain_is_refused_before_its_requested_event() -> TestResult {
    use axum::response::IntoResponse as _;
    use tracing_subscriber::layer::SubscriberExt as _;

    let db = pg_test_db_with_max_connections(3).await?;
    let node_id = pplx_space_accounts::NodeId::new();
    insert_ready_worker_node(&db.pool, node_id).await?;
    let node_uid = ready_worker_node_uid(node_id);
    // A v2 drain as the admin route starts one: `draining` with its start
    // stamped, then the v2 columns, holding for no time.
    if !update_drain_columns(
        &db.pool,
        node_id,
        DrainColumnsUpdate {
            phase: Some("draining"),
            set_started_at: true,
            clear_started_at: false,
            terminate_decrement_capacity: None,
            drain_mode: None,
        },
    )
    .await?
    {
        return Err("the registered node takes the drain".into());
    }
    start_v2_drain(&mut *db.pool.acquire().await?, node_id, 0).await?;
    let generation = drain_v2_columns(&db.pool, node_id)
        .await?
        .and_then(|columns| columns.status)
        .ok_or("the v2 drain records its status")?
        .generation;
    let sandbox_id = SandboxId::new();
    let network_policy = serde_json::to_value(NetworkPolicyV1::default())?;
    insert_pooled_sandbox(
        &db.pool,
        sandbox_id,
        "k8s",
        Some(node_id),
        Some(&network_policy),
        Some(Settle::Started),
    )
    .await?;
    let sandbox = crate::controllers::sandbox::fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .expect("sandbox row exists");
    let controller = SandboxController::new(kubernetes(
        crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store(
            db.pool.clone(),
        ),
    ));
    let pool_db = Db::from(db.pool.clone());
    let act = |action: SandboxAction| {
        controller.action(
            &pool_db,
            sandbox_id,
            Some(&sandbox),
            crate::metrics::sandbox::api::SandboxApiMetricIdentity::native(action.as_str()),
            action,
            None,
            crate::controllers::substrate::ActivationClient::Native,
        )
    };

    for (action, requested) in [
        (SandboxAction::Stop, "stop_requested"),
        (SandboxAction::Kill, "kill_requested"),
    ] {
        let capture = SandboxEventCapture::default();
        let guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
        let refused = act(action)
            .await
            .expect_err("a stop under a v2 drain is refused");
        drop(guard);
        assert!(
            refused.to_string().contains("under a v2 node drain"),
            "{action}: {refused}"
        );
        let response = refused.into_response();
        assert_eq!(
            response.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "{action}"
        );
        assert!(
            response
                .headers()
                .contains_key(axum::http::header::RETRY_AFTER),
            "{action}"
        );
        let emitted = capture.types.lock().unwrap().clone();
        assert!(
            !emitted.iter().any(|event_type| event_type == requested),
            "{action}: a refused stop emits no {requested}; saw {emitted:?}"
        );
    }

    let refused = controller
        .rollback(
            &Db::from(db.pool.clone()),
            &sandbox,
            sandbox_id,
            "d-snap".to_owned(),
            false,
        )
        .await
        .expect_err("a rollback without restart under a v2 drain is refused");
    assert!(
        refused.to_string().contains("under a v2 node drain"),
        "{refused}"
    );
    assert_eq!(
        refused.into_response().status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE
    );

    // The node's drain gone, the stop goes on to the runtime.
    if !update_drain_columns(
        &db.pool,
        node_id,
        DrainColumnsUpdate {
            phase: None,
            set_started_at: false,
            clear_started_at: false,
            terminate_decrement_capacity: None,
            drain_mode: None,
        },
    )
    .await?
    {
        return Err("the v2 node takes the undrain".into());
    }
    if !finish_v2_cancel(
        &db.pool,
        node_id,
        i64::try_from(generation)?,
        Some(&node_uid),
    )
    .await?
    {
        return Err("the undrained v2 node finishes its cancel".into());
    }
    let capture = SandboxEventCapture::default();
    let guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let answer = act(SandboxAction::Stop).await;
    drop(guard);
    if let Err(err) = &answer {
        assert!(
            !err.to_string().contains("node drain"),
            "an undrained node's stop isn't refused by a drain: {err}"
        );
    }
    let emitted = capture.types.lock().unwrap().clone();
    assert!(
        emitted
            .iter()
            .any(|event_type| event_type == "stop_requested"),
        "{emitted:?}"
    );
    Ok(())
}
