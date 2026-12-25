use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use std::time::Duration;

use pplx_space_golden_lifecycle::graph::OperationKind;
use pplx_space_golden_lifecycle::lease::{Epoch, Outcome};

use super::{
    ActionStamp, stamp_action_lifecycle, stamp_pooled_post_wake, stamp_started_after_start,
};
use crate::lifecycle_lease::{self, Acquired};

/// The lifecycles another writer owns, which a stamp writes over only when
/// they're among its own states.
const CROSS_INTENT: [&str; 9] = [
    "deleting",
    "stopping",
    "stopped",
    "suspending",
    "suspended",
    "restoring",
    "failed",
    "quarantined",
    "deleted",
];

/// Each stamp with the lifecycles it writes over outside an operation,
/// among [`CROSS_INTENT`] and the running ones. Inside its operation a start
/// writes over `suspended` only when the operation opened from it and the
/// row hasn't changed since (see
/// [`inside_its_operation_a_start_writes_over_the_suspended_row_it_opened_from`]);
/// every other set is the same inside.
const OWN_STATES: [(ActionStamp, &[&str]); 5] = [
    (
        ActionStamp::Start,
        &["created", "started", "stopped", "suspended", "restoring"],
    ),
    (ActionStamp::Resume, &["paused", "started"]),
    (ActionStamp::Pause, &["started", "paused"]),
    (
        ActionStamp::Stop,
        &["started", "paused", "stopped", "restoring"],
    ),
    (ActionStamp::Suspend, &["started", "paused", "suspended"]),
];

fn kind_of(stamp: ActionStamp) -> OperationKind {
    match stamp {
        ActionStamp::Start => OperationKind::Start,
        ActionStamp::Resume => OperationKind::Resume,
        ActionStamp::Pause => OperationKind::Pause,
        ActionStamp::Stop => OperationKind::Stop,
        ActionStamp::Suspend => OperationKind::Suspend,
    }
}

async fn set_lifecycle(pool: &PgPool, id: SandboxId, lifecycle: &str) -> TestResult {
    sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
        .bind(id)
        .bind(lifecycle)
        .execute(pool)
        .await?;
    Ok(())
}

async fn insert_sandbox(pool: &PgPool, lifecycle: &str) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes
            (id, user_id, org_id, managed_by, lifecycle, placement, template_id,
             network_policy_generation)
         VALUES ($1, $2, $3, $4, $5, 'unplaced', 'tmpl-action-stamp-test', 1)"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Space)
    .bind(lifecycle)
    .execute(pool)
    .await?;
    Ok(id)
}

async fn read_row(pool: &PgPool, id: SandboxId) -> TestResult<(String, String)> {
    Ok(sqlx::query_as(sql!(
        "SELECT lifecycle, placement FROM sandboxes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

/// Each of `own` with `true` (stamped), then each cross-intent lifecycle not
/// in `own` with `false` (refused).
fn expected_cases(own: &[&'static str]) -> Vec<(&'static str, bool)> {
    let refused = CROSS_INTENT
        .into_iter()
        .filter(|lifecycle| !own.contains(lifecycle));
    own.iter()
        .map(|lifecycle| (*lifecycle, true))
        .chain(refused.map(|lifecycle| (lifecycle, false)))
        .collect()
}

#[tokio::test(flavor = "current_thread")]
async fn outside_an_operation_each_stamp_writes_its_own_states_and_refuses_another_intents()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let mut mismatches = Vec::new();
    for (stamp, own) in OWN_STATES {
        for (lifecycle, stamps) in expected_cases(own) {
            let id = insert_sandbox(pool, lifecycle).await?;
            let written = stamp_action_lifecycle(pool, id, stamp).await?;
            let (after, _) = read_row(pool, id).await?;
            let expected = if stamps {
                stamp.lifecycle().as_str()
            } else {
                lifecycle
            };
            if written != stamps || after != expected {
                mismatches.push(format!(
                    "{stamp:?} from {lifecycle}: written {written}, row now {after}"
                ));
            }
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// The start's own stamp, which also places the row, follows the same sets
/// as [`stamp_action_lifecycle`] with [`ActionStamp::Start`].
#[tokio::test(flavor = "current_thread")]
async fn the_started_stamp_writes_a_starts_own_states_and_refuses_another_intents() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let mut mismatches = Vec::new();
    for (stamp, own) in OWN_STATES {
        if stamp != ActionStamp::Start {
            continue;
        }
        for (lifecycle, stamps) in expected_cases(own) {
            let id = insert_sandbox(pool, lifecycle).await?;
            let written = stamp_started_after_start(pool, id).await?;
            let after = read_row(pool, id).await?;
            let expected = if stamps {
                ("started".to_owned(), "on_node".to_owned())
            } else {
                (lifecycle.to_owned(), "unplaced".to_owned())
            };
            if written != stamps || after != expected {
                mismatches.push(format!(
                    "start from {lifecycle}: written {written}, row now {after:?}"
                ));
            }
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// The pooled create's post-wake stamp writes over every running lifecycle, matched case- and whitespace-insensitively, and leaves every other
/// stored value, its placement, node and placement clock untouched.
#[tokio::test(flavor = "current_thread")]
async fn the_pooled_post_wake_stamp_writes_a_resumes_states_and_refuses_the_rest() -> TestResult {
    const CASES: &[(&str, bool)] = &[
        ("created", true),
        ("creating", true),
        ("starting", true),
        ("started", true),
        ("pausing", true),
        ("paused", true),
        ("resuming", true),
        ("checkpointing", true),
        (" Paused ", true),
        ("STARTED", true),
        ("stopped", false),
        ("restoring", false),
        ("failed", false),
        ("quarantined", false),
        ("deleting", false),
        ("suspending", false),
        ("suspended", false),
        ("stopping", false),
        ("deleted", false),
        ("bogus", false),
    ];
    type Row = (String, String, Option<NodeId>, bool);
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let earlier_node = NodeId::new();
    let mut mismatches = Vec::new();
    for &(lifecycle, stamps) in CASES {
        for node in [Some(NodeId::new()), None] {
            let id = insert_sandbox(pool, lifecycle).await?;
            sqlx::query(sql!(
                "UPDATE sandboxes
                    SET active_node_id = $1,
                        placement_changed_at = NOW() - INTERVAL '1 hour'
                  WHERE id = $2"
            ))
            .bind(earlier_node)
            .bind(id)
            .execute(pool)
            .await?;
            let written = stamp_pooled_post_wake(pool, id, node).await?;
            let after: Row = sqlx::query_as(sql!(
                "SELECT lifecycle, placement, active_node_id,
                        placement_changed_at > NOW() - INTERVAL '1 minute'
                   FROM sandboxes
                  WHERE id = $1"
            ))
            .bind(id)
            .fetch_one(pool)
            .await?;
            let expected: Row = if stamps {
                ("started".to_owned(), "on_node".to_owned(), node, true)
            } else {
                (
                    lifecycle.to_owned(),
                    "unplaced".to_owned(),
                    Some(earlier_node),
                    false,
                )
            };
            if written != stamps || after != expected {
                mismatches.push(format!(
                    "from {lifecycle:?} to {node:?}: written {written}, row now {after:?}"
                ));
            }
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

async fn open(pool: &PgPool, id: SandboxId, kind: OperationKind) -> TestResult<Epoch> {
    match lifecycle_lease::acquire(pool, id, kind, "test", None, Duration::from_secs(60)).await? {
        Acquired::Opened { epoch, .. } => Ok(epoch),
        other => Err(format!("acquire: {other:?}").into()),
    }
}

/// Inside its operation a stamp writes over the row the operation left, and
/// closes the operation in the same statement.
#[tokio::test(flavor = "current_thread")]
async fn inside_its_operation_a_stamp_writes_and_closes_the_lease() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for (stamp, kind, from) in [
        (ActionStamp::Stop, OperationKind::Stop, "starting"),
        (ActionStamp::Suspend, OperationKind::Suspend, "started"),
        (ActionStamp::Start, OperationKind::Start, "stopped"),
    ] {
        let id = insert_sandbox(pool, from).await?;
        let epoch = open(pool, id, kind).await?;
        let (written, closed) =
            lifecycle_lease::fenced_closing(id, epoch, stamp_action_lifecycle(pool, id, stamp))
                .await;
        assert!(written?, "{stamp:?} from {from}");
        assert!(closed, "{stamp:?} reports its close");
        assert_eq!(read_row(pool, id).await?.0, stamp.lifecycle().as_str());
        let lease = lifecycle_lease::read(pool, id).await?.expect("lease");
        assert_eq!(lease.epoch, epoch);
        assert!(lease.open.is_none(), "{stamp:?} closed the operation");
    }
    let id = insert_sandbox(pool, "stopped").await?;
    let epoch = open(pool, id, OperationKind::Start).await?;
    let (written, closed) =
        lifecycle_lease::fenced_closing(id, epoch, stamp_started_after_start(pool, id)).await;
    assert!(written? && closed);
    assert_eq!(
        read_row(pool, id).await?,
        ("started".to_owned(), "on_node".to_owned())
    );
    Ok(())
}

/// Inside its operation a stamp still refuses every lifecycle outside its
/// own states, as a writer outside the lease (a sweeper, a quarantine, a
/// drain, an idle delete) leaves it, including a `suspended` a start's
/// operation didn't open from. The refused stamp keeps the operation open,
/// for the reconciler to repair.
#[tokio::test(flavor = "current_thread")]
async fn inside_its_operation_a_stamp_refuses_a_writer_outside_the_lease() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let mut mismatches = Vec::new();
    for (stamp, own) in OWN_STATES {
        if matches!(stamp, ActionStamp::Pause | ActionStamp::Resume) {
            continue; // Neither opens an operation.
        }
        let refused = CROSS_INTENT
            .into_iter()
            .filter(|l| !own.contains(l) || (stamp == ActionStamp::Start && *l == "suspended"));
        for left in refused {
            let id = insert_sandbox(pool, "started").await?;
            let epoch = open(pool, id, kind_of(stamp)).await?;
            // The background writer lands outside the lease.
            set_lifecycle(pool, id, left).await?;
            let (written, closed) =
                lifecycle_lease::fenced_closing(id, epoch, stamp_action_lifecycle(pool, id, stamp))
                    .await;
            let open_after = lifecycle_lease::read(pool, id)
                .await?
                .expect("lease")
                .open
                .is_some();
            if written? || closed || !open_after || read_row(pool, id).await?.0 != left {
                mismatches.push(format!("{stamp:?} over {left}"));
            }
            if stamp == ActionStamp::Start {
                let (written, _) =
                    lifecycle_lease::fenced_closing(id, epoch, stamp_started_after_start(pool, id))
                        .await;
                if written? {
                    mismatches.push(format!("started-after-start over {left}"));
                }
            }
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// A Direct start cold-boots a `suspended` row without claiming
/// `restoring`, so inside its operation a start writes over the `suspended`
/// row it opened from. Once the row has moved since (a drain's evacuation
/// went `suspending` and back to `suspended`), that `suspended` is newer
/// than the start and keeps the row. Outside an operation a start writes
/// over `suspended`.
#[tokio::test(flavor = "current_thread")]
async fn inside_its_operation_a_start_writes_over_the_suspended_row_it_opened_from() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for placed in [false, true] {
        let stamp = |id| async move {
            if placed {
                stamp_started_after_start(pool, id).await
            } else {
                stamp_action_lifecycle(pool, id, ActionStamp::Start).await
            }
        };
        let id = insert_sandbox(pool, "suspended").await?;
        let epoch = open(pool, id, OperationKind::Start).await?;
        let (written, closed) = lifecycle_lease::fenced_closing(id, epoch, stamp(id)).await;
        assert!(
            written? && closed,
            "placed {placed}: the start's own origin"
        );
        assert_eq!(read_row(pool, id).await?.0, "started");

        let id = insert_sandbox(pool, "suspended").await?;
        let epoch = open(pool, id, OperationKind::Start).await?;
        set_lifecycle(pool, id, "suspending").await?;
        set_lifecycle(pool, id, "suspended").await?;
        let (written, closed) = lifecycle_lease::fenced_closing(id, epoch, stamp(id)).await;
        assert!(!written? && !closed, "placed {placed}: a newer suspend");
        assert_eq!(read_row(pool, id).await?.0, "suspended");

        // Outside an operation there's no origin to tell, so a start writes
        // over `suspended` as main's Direct start did.
        let id = insert_sandbox(pool, "suspended").await?;
        assert!(stamp(id).await?, "placed {placed}: outside an operation");
    }
    Ok(())
}

/// A stamp under a stale epoch, or one outside any operation while another
/// is open, matches nothing and leaves the open operation alone.
#[tokio::test(flavor = "current_thread")]
async fn a_stale_or_unfenced_stamp_loses_to_the_open_operation() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "started").await?;
    let stale = open(pool, id, OperationKind::Stop).await?;
    assert!(lifecycle_lease::close(pool, id, stale, Outcome::Failed).await?);
    let current = open(pool, id, OperationKind::Suspend).await?;
    let (written, closed) = lifecycle_lease::fenced_closing(
        id,
        stale,
        stamp_action_lifecycle(pool, id, ActionStamp::Stop),
    )
    .await;
    assert!(!written? && !closed);
    assert!(!stamp_action_lifecycle(pool, id, ActionStamp::Pause).await?);
    assert!(!stamp_pooled_post_wake(pool, id, None).await?);
    assert_eq!(read_row(pool, id).await?.0, "started");
    let lease = lifecycle_lease::read(pool, id).await?.expect("lease");
    assert_eq!(lease.epoch, current);
    assert!(lease.open.is_some());
    Ok(())
}
