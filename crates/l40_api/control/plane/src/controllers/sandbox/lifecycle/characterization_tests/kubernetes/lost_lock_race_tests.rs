//! A lost lock race on the route publication after a legacy resident's Wake,
//! which has no Direct twin: Direct publishes no route after a node
//! acknowledged a Wake.
//!
//! The race is injected as the `55P03` a statement that loses a lock race
//! under `lock_timeout` raises, by a trigger that refuses the first few route
//! publications; a sequence counts every publication tried, refused or not.
//! The simulated worker records each Wake with the transition it answered, so
//! the tests count the Wake RPCs an action sent and the activations they
//! caused.

use pplx_space_sandbox_model::SandboxActivationAttemptId;
use pplx_space_sbx_mgr_client::proto::WakeTransition;

use super::*;
use crate::controllers::substrate::kubernetes::test_fixtures::ACKNOWLEDGED_ROUTE_PUBLISH_TRIES;

/// Refuse the first `refusals` publications of a route on an execution with
/// none, which a legacy resident's activation makes once the node
/// acknowledged its Wake, with `55P03`.
async fn refuse_first_route_publications(pool: &PgPool, refusals: u32) -> TestResult {
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql!(format!(
        "CREATE SEQUENCE test_route_publications;
         CREATE FUNCTION test_route_publication_refusal() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
             -- A sequence keeps its count when the refused update rolls back.
             IF nextval('test_route_publications') <= {refusals} THEN
                 RAISE EXCEPTION USING ERRCODE = '55P03',
                     MESSAGE = 'injected lost lock race';
             END IF;
             RETURN NEW;
         END $$;
         CREATE TRIGGER test_route_publication_refusal
         BEFORE UPDATE OF execution_route_activation_id ON sandbox_execution
         FOR EACH ROW
         WHEN (OLD.execution_route_activation_id IS NULL
               AND NEW.execution_route_activation_id IS NOT NULL)
         EXECUTE FUNCTION test_route_publication_refusal();"
    ))))
    .execute(pool)
    .await?;
    Ok(())
}

/// How many route publications were tried, refused or not.
async fn route_publications(pool: &PgPool) -> TestResult<i64> {
    let (last_value, is_called): (i64, bool) = sqlx::query_as(sql!(
        "SELECT last_value, is_called FROM test_route_publications"
    ))
    .fetch_one(pool)
    .await?;
    Ok(if is_called { last_value } else { 0 })
}

/// The active execution's `(activation_attempt_id, route_activation_id)`.
async fn activation_fence(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<(
    Option<SandboxActivationAttemptId>,
    Option<SandboxActivationAttemptId>,
)> {
    let execution = pplx_space_sandbox_store::k8s_executions::active_execution(pool, sandbox_id, 0)
        .await?
        .ok_or("the sandbox has no active execution")?;
    Ok((
        execution.activation_attempt_id,
        execution.route_activation_id,
    ))
}

fn wake_body(sandbox_id: SandboxId) -> serde_json::Value {
    serde_json::json!({
        "ok": true,
        "action": "wake",
        "sandbox_id": sandbox_id.to_string(),
    })
}

/// A paused sandbox whose live execution predates route identities, resident
/// on the simulated worker: its wake resumes it and publishes the route once
/// the node acknowledged the Wake.
struct PausedLegacyResident {
    _db: pplx_space_db_test_fixtures::TestDb,
    worker: SimWorkerHarness,
    controller: SandboxController,
    sandbox_id: SandboxId,
}

impl PausedLegacyResident {
    async fn start(route_publication_refusals: u32) -> TestResult<Self> {
        let db = pg_test_db_with_max_connections(4).await?;
        let pool = &db.pool;
        let (worker, node_id) = start_kubernetes_sim_worker(pool).await?;
        let sandbox_id = SandboxId::new();
        seed_sandbox(pool, sandbox_id, "k8s", "paused", Placed::OnNode(node_id)).await?;
        let LiveExecution {
            pod,
            route_activation_id,
        } = insert_live_execution(pool, sandbox_id, RouteIdentity::Legacy).await?;
        insert_kubernetes_resident(worker.state(), sandbox_id, "paused", route_activation_id)
            .await?;
        refuse_first_route_publications(pool, route_publication_refusals).await?;
        let (controller, _) = controller_over_pods(pool, &worker, vec![pod])?;
        Ok(Self {
            _db: db,
            worker,
            controller,
            sandbox_id,
        })
    }

    fn pool(&self) -> &PgPool {
        &self._db.pool
    }

    async fn wake(&self) -> TestResult<Result<serde_json::Value, ControllerError>> {
        let sandbox = tracked(self.pool(), self.sandbox_id).await?;
        bounded(
            "wake",
            run_action(
                &self.controller,
                self.pool(),
                self.sandbox_id,
                Some(&sandbox),
                SandboxAction::Wake,
                None,
            ),
        )
        .await
    }

    async fn wakes(&self) -> Vec<Option<WakeTransition>> {
        self.worker
            .state()
            .wakes(&self.sandbox_id.to_string())
            .await
    }

    /// The activation attempt the resident adopted from the Wakes it was
    /// sent.
    async fn resident_attempt(&self) -> TestResult<Option<SandboxActivationAttemptId>> {
        Ok(self
            .worker
            .state()
            .get(&self.sandbox_id.to_string())
            .await?
            .activation_attempt_id
            .map(|id| id.parse())
            .transpose()?)
    }
}

/// A route publication that loses a lock race fewer times than it tries is
/// retried in place: the wake succeeds with one Wake RPC and one resume, and
/// the route published is the attempt the node acknowledged.
#[tokio::test(flavor = "current_thread")]
async fn a_route_publication_race_within_the_tries_is_absorbed_without_another_wake() -> TestResult
{
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let refusals = ACKNOWLEDGED_ROUTE_PUBLISH_TRIES - 1;
    let fixture = PausedLegacyResident::start(refusals).await?;
    let pool = fixture.pool();

    let body = fixture.wake().await??;

    assert_eq!(body, wake_body(fixture.sandbox_id));
    assert_eq!(
        route_publications(pool).await?,
        i64::from(refusals) + 1,
        "every refused try and the one that landed"
    );
    assert_eq!(fixture.wakes().await, [Some(WakeTransition::Resume)]);
    let (_, route) = activation_fence(pool, fixture.sandbox_id).await?;
    assert!(route.is_some(), "the route must be published");
    assert_eq!(route, fixture.resident_attempt().await?);
    assert_eq!(
        row(pool, fixture.sandbox_id).await?,
        Some(Row::new("started", "on_node"))
    );
    Ok(())
}

/// A route publication that loses the race on every try answers the wake with
/// the retryable 503 and leaves the sandbox resumed but the route unpublished
/// and the attempt held. The client's retry joins that attempt, sends the
/// same Wake, which the resumed resident answers `Noop`, and publishes the
/// route: two Wake RPCs, one activation, and the wake succeeds.
#[tokio::test(flavor = "current_thread")]
async fn an_exhausted_route_publication_race_answers_503_and_its_retry_converges() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let tries = ACKNOWLEDGED_ROUTE_PUBLISH_TRIES;
    let fixture = PausedLegacyResident::start(tries).await?;
    let pool = fixture.pool();

    let error = fixture
        .wake()
        .await?
        .expect_err("a route that is never published must fail the wake");
    assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE, "{error:?}");
    assert!(error.is_lock_contention(), "{error:?}");
    assert_eq!(
        error.retry_after_header(),
        Some(Duration::from_secs(1)),
        "{error:?}"
    );
    assert_eq!(route_publications(pool).await?, i64::from(tries));
    assert_eq!(fixture.wakes().await, [Some(WakeTransition::Resume)]);
    let (attempt, route) = activation_fence(pool, fixture.sandbox_id).await?;
    assert!(
        attempt.is_some(),
        "the landed Wake's attempt must stay held"
    );
    assert_eq!(route, None);
    assert_eq!(
        row(pool, fixture.sandbox_id).await?,
        Some(Row::new("paused", "on_node"))
    );

    let body = fixture.wake().await??;

    assert_eq!(body, wake_body(fixture.sandbox_id));
    assert_eq!(route_publications(pool).await?, i64::from(tries) + 1);
    assert_eq!(
        fixture.wakes().await,
        [Some(WakeTransition::Resume), Some(WakeTransition::Noop)],
        "the retry repeats the Wake and activates nothing"
    );
    assert_eq!(
        activation_fence(pool, fixture.sandbox_id).await?,
        (attempt, attempt),
        "the retry joins the held attempt and publishes it as the route"
    );
    assert_eq!(fixture.resident_attempt().await?, attempt);
    assert_eq!(
        row(pool, fixture.sandbox_id).await?,
        Some(Row::new("started", "on_node"))
    );
    Ok(())
}
