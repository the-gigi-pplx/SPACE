//! `adopt_live_execution` against the real Postgres fixture: the guard that
//! places a row with no active node back on the node still running its
//! execution, one conjunct at a time.
//!
//! The wake-level tests in `idle_suspended` reach this adoption through a
//! worker's record; these call it directly, so they can also set up a
//! missing route, another substrate's row and a row that
//! already has an active node.

use super::*;

/// The Postgres `sandboxes` columns the adoption writes or fences on.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Row {
    lifecycle: String,
    placement: String,
    active_node_id: Option<NodeId>,
    target_node_id: Option<NodeId>,
    restore_operation_open: bool,
}

async fn row(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<Row> {
    let record = stored_sandbox(pool, sandbox_id).await?;
    Ok(Row {
        lifecycle: record.lifecycle,
        placement: record.placement,
        active_node_id: record.active_node_id,
        target_node_id: record.target_node_id,
        restore_operation_open: lease_state(pool, sandbox_id).await?.1.is_some(),
    })
}

/// The row as the adoption reads it, before the call.
#[derive(Debug, Clone, Copy)]
enum Seed {
    /// `suspended`, no active node, no lease.
    Suspended,
    /// `restoring` after its restore's operation ended and the lease moved on.
    ExpiredToken,
    /// `restoring` under a live lease.
    LiveLease,
    /// `suspended`, already placed on the other worker.
    ActiveOnOther,
    /// `suspended`, but Kubernetes' row.
    Kubernetes,
    /// Read `suspended`, now `deleting`.
    MovedToDeleting,
}

impl Seed {
    fn read_lifecycle(self) -> SandboxLifecycle {
        match self {
            Self::ExpiredToken | Self::LiveLease => SandboxLifecycle::Restoring,
            Self::Suspended | Self::ActiveOnOther | Self::Kubernetes | Self::MovedToDeleting => {
                SandboxLifecycle::Suspended
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum RouteOn {
    Source,
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Expect {
    /// Placed on the source node, in this lifecycle.
    Adopted(&'static str),
    Refused,
}

#[derive(Debug, Clone, Copy)]
struct Case {
    label: &'static str,
    seed: Seed,
    /// The route identity's node and execution generation; `None` for no row.
    route: Option<(RouteOn, i64)>,
    /// The lifecycle epoch, the last reserved generation, set after the
    /// lease is seeded.
    epoch: i64,
    started: bool,
    expect: Expect,
}

/// The execution the node reports in every case.
const GENERATION: i64 = 2;

const CASES: &[Case] = &[
    Case {
        label: "every conjunct holds",
        seed: Seed::Suspended,
        route: Some((RouteOn::Source, 1)),
        epoch: 2,
        started: false,
        expect: Expect::Adopted("suspended"),
    },
    Case {
        label: "a started record at the route identity",
        seed: Seed::Suspended,
        route: Some((RouteOn::Source, 2)),
        epoch: 2,
        started: true,
        expect: Expect::Adopted("started"),
    },
    Case {
        label: "a started record ahead of the route identity",
        seed: Seed::Suspended,
        route: Some((RouteOn::Source, 1)),
        epoch: 2,
        started: true,
        expect: Expect::Adopted("suspended"),
    },
    Case {
        label: "route identity on the other node",
        seed: Seed::Suspended,
        route: Some((RouteOn::Other, 1)),
        epoch: 2,
        started: false,
        expect: Expect::Refused,
    },
    Case {
        label: "route identity newer than the record",
        seed: Seed::Suspended,
        route: Some((RouteOn::Source, 3)),
        epoch: 3,
        started: false,
        expect: Expect::Refused,
    },
    Case {
        label: "last reservation below the record",
        seed: Seed::Suspended,
        route: Some((RouteOn::Source, 1)),
        epoch: 1,
        started: false,
        expect: Expect::Refused,
    },
    Case {
        label: "no route identity",
        seed: Seed::Suspended,
        route: None,
        epoch: 2,
        started: false,
        expect: Expect::Refused,
    },
    Case {
        label: "another substrate's row",
        seed: Seed::Kubernetes,
        route: Some((RouteOn::Source, 1)),
        epoch: 2,
        started: false,
        expect: Expect::Refused,
    },
    Case {
        label: "row already has an active node",
        seed: Seed::ActiveOnOther,
        route: Some((RouteOn::Source, 1)),
        epoch: 2,
        started: false,
        expect: Expect::Refused,
    },
    Case {
        label: "row left the lifecycle the caller read",
        seed: Seed::MovedToDeleting,
        route: Some((RouteOn::Source, 1)),
        epoch: 2,
        started: false,
        expect: Expect::Refused,
    },
    Case {
        label: "live restore lease, one generation",
        seed: Seed::LiveLease,
        route: Some((RouteOn::Source, 2)),
        epoch: 2,
        started: false,
        expect: Expect::Refused,
    },
    Case {
        label: "token held, route identity behind the record",
        seed: Seed::ExpiredToken,
        route: Some((RouteOn::Source, 1)),
        epoch: 2,
        started: false,
        expect: Expect::Refused,
    },
    Case {
        label: "token held, reservation past the record",
        seed: Seed::ExpiredToken,
        route: Some((RouteOn::Source, 2)),
        epoch: 3,
        started: false,
        expect: Expect::Refused,
    },
    Case {
        label: "token held, one generation",
        seed: Seed::ExpiredToken,
        route: Some((RouteOn::Source, 2)),
        epoch: 2,
        started: false,
        expect: Expect::Adopted("restoring"),
    },
    Case {
        label: "token held, one generation, started",
        seed: Seed::ExpiredToken,
        route: Some((RouteOn::Source, 2)),
        epoch: 2,
        started: true,
        expect: Expect::Adopted("started"),
    },
];

async fn insert_route_identity(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    execution_generation: i64,
) -> TestResult {
    seed_route_identity(
        pool,
        sandbox_id,
        node_id,
        u64::try_from(execution_generation)?,
        execution_generation,
        SandboxActivationAttemptId::new().as_uuid(),
    )
    .await
}

/// Seeds `case`'s row on `source` and returns it as seeded.
async fn seed(
    pool: &PgPool,
    case: &Case,
    sandbox_id: SandboxId,
    source: NodeId,
    other: NodeId,
) -> TestResult<Row> {
    let managed_by = match case.seed {
        Seed::Kubernetes => SubstrateKind::Kubernetes,
        Seed::Suspended
        | Seed::ExpiredToken
        | Seed::LiveLease
        | Seed::ActiveOnOther
        | Seed::MovedToDeleting => SubstrateKind::Space,
    };
    insert_suspended_sandbox(pool, sandbox_id, Some(source), managed_by).await?;
    if let Some((route_on, generation)) = case.route {
        let node = match route_on {
            RouteOn::Source => source,
            RouteOn::Other => other,
        };
        insert_route_identity(pool, sandbox_id, node, generation).await?;
    }
    match case.seed {
        Seed::ExpiredToken => {
            let epoch = claim_restore_lease(pool, sandbox_id).await?;
            expire_restore_lease(pool, sandbox_id, epoch).await?;
        }
        Seed::LiveLease => {
            claim_restore_under_operation(pool, sandbox_id, 60 * 60).await?;
        }
        Seed::ActiveOnOther => place_released_restore(pool, sandbox_id, other).await?,
        Seed::MovedToDeleting => {
            pplx_space_sandbox_store::delete::mark_deleting(
                &mut *pool.acquire().await?,
                sandbox_id,
            )
            .await?;
        }
        Seed::Suspended | Seed::Kubernetes => {}
    }
    // The epoch is set last: an open of the seeded lease moves it past the
    // seeded route.
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle_epoch = $2 WHERE id = $1"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(case.epoch)
    .execute(pool)
    .await?;
    row(pool, sandbox_id).await
}

/// Each conjunct falsified alone refuses the adoption and leaves the row as
/// it was; with all of them true the row is placed on the node, `started`
/// only when the record is started at the route identity's execution. A row
/// that holds a restore-lease token is adopted only when the route identity,
/// the record and the last reservation are one generation.
#[tokio::test(flavor = "current_thread")]
async fn adoption_places_the_row_only_when_every_conjunct_holds() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let source_id = NodeId::new();
    let other_id = NodeId::new();
    insert_ready_worker(&fixture.pool, source_id, "http://127.0.0.1:1", "9.0.0").await?;
    insert_ready_worker(&fixture.pool, other_id, "http://127.0.0.1:2", "9.0.0").await?;
    let source = fixture.substrate.direct_node_by_id(source_id).await?;

    let mut mismatches = Vec::new();
    for case in CASES {
        let sandbox_id = SandboxId::new();
        let seeded = seed(&fixture.pool, case, sandbox_id, source_id, other_id).await?;
        let placed_on = fixture
            .substrate
            .adopt_live_execution(
                sandbox_id,
                case.seed.read_lifecycle(),
                &source,
                GENERATION,
                case.started,
            )
            .await?
            .map(|node| node.id);
        let after = row(&fixture.pool, sandbox_id).await?;
        let (expected_row, expected_node) = match case.expect {
            Expect::Adopted(lifecycle) => (
                Row {
                    lifecycle: lifecycle.to_owned(),
                    placement: "on_node".to_owned(),
                    active_node_id: Some(source_id),
                    target_node_id: Some(source_id),
                    // The adoption leaves the lifecycle lease as it was.
                    restore_operation_open: seeded.restore_operation_open,
                },
                Some(source_id),
            ),
            Expect::Refused => (seeded.clone(), seeded.active_node_id),
        };
        if (after.clone(), placed_on) != (expected_row.clone(), expected_node) {
            mismatches.push(format!(
                "{}: expected {expected_row:?} on {expected_node:?}, got {after:?} on {placed_on:?}",
                case.label
            ));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// The adoption locks the row and its execution row, the order every route
/// writer takes them in, so it waits out an uncommitted route write and then
/// decides on the committed version.
#[tokio::test(flavor = "current_thread")]
async fn adoption_waits_out_a_route_writer() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let source_id = NodeId::new();
    let other_id = NodeId::new();
    insert_ready_worker(&fixture.pool, source_id, "http://127.0.0.1:1", "9.0.0").await?;
    insert_ready_worker(&fixture.pool, other_id, "http://127.0.0.1:2", "9.0.0").await?;
    let source = fixture.substrate.direct_node_by_id(source_id).await?;
    let sandbox_id = SandboxId::new();
    let case = &CASES[0];
    seed(&fixture.pool, case, sandbox_id, source_id, other_id).await?;

    // An uncommitted write that would refuse the adoption if it committed.
    let mut holder = fixture.pool.begin().await?;
    let holder_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *holder)
        .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_execution SET execution_node_id = $2 WHERE execution_sandbox_id = $1"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(other_id)
    .execute(&mut *holder)
    .await?;

    let adoption = {
        let substrate = fixture.substrate.clone();
        let lifecycle = case.seed.read_lifecycle();
        let started = case.started;
        tokio::spawn(async move {
            substrate
                .adopt_live_execution(sandbox_id, lifecycle, &source, GENERATION, started)
                .await
        })
    };
    let blocked = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let waiting: bool = sqlx::query_scalar(sql!(
                "SELECT EXISTS (
                     SELECT 1 FROM pg_stat_activity WHERE $1 = ANY (pg_blocking_pids(pid))
                 )"
            ))
            .bind(holder_pid)
            .fetch_one(&fixture.pool)
            .await?;
            if waiting {
                return TestResult::Ok(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    blocked.map_err(|_| "the adoption must wait on the route writer's row lock")??;
    holder.rollback().await?;
    let placed_on = adoption.await??.map(|node| node.id);
    assert_eq!(placed_on, Some(source_id));
    assert_eq!(
        row(&fixture.pool, sandbox_id).await?.active_node_id,
        Some(source_id)
    );
    Ok(())
}

/// A row another restore owns under a live lease fails the guard in the
/// adoption's snapshot, so the adoption returns no row without waiting on
/// that owner's row lock, as the joined `UPDATE` it replaced did, and Wake
/// can still report the restore in flight.
#[tokio::test(flavor = "current_thread")]
async fn adoption_does_not_wait_on_a_sandbox_another_restore_owns() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let source_id = NodeId::new();
    let other_id = NodeId::new();
    insert_ready_worker(&fixture.pool, source_id, "http://127.0.0.1:1", "9.0.0").await?;
    insert_ready_worker(&fixture.pool, other_id, "http://127.0.0.1:2", "9.0.0").await?;
    let source = fixture.substrate.direct_node_by_id(source_id).await?;
    let sandbox_id = SandboxId::new();
    let case = CASES
        .iter()
        .find(|case| matches!(case.seed, Seed::LiveLease))
        .expect("the guard matrix seeds a live lease");
    let seeded = seed(&fixture.pool, case, sandbox_id, source_id, other_id).await?;

    let mut holder = fixture.pool.begin().await?;
    sqlx::query(sql!("SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(sandbox_id.as_uuid())
        .fetch_one(&mut *holder)
        .await?;

    let adopted = tokio::time::timeout(
        Duration::from_secs(5),
        fixture.substrate.adopt_live_execution(
            sandbox_id,
            case.seed.read_lifecycle(),
            &source,
            GENERATION,
            case.started,
        ),
    )
    .await;
    holder.rollback().await?;
    let placed_on = adopted
        .expect("the adoption must not wait on the restore owner's row lock")?
        .map(|node| node.id);
    assert_eq!(placed_on, None);
    assert_eq!(row(&fixture.pool, sandbox_id).await?, seeded);
    Ok(())
}
