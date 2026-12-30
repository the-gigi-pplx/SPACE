use pplx_space_db_test_fixtures::try_raw_pg_test_db_with_max_connections;
use pplx_space_test_env::TestResult;
use sqlx::ConnectOptions as _;
use sqlx::postgres::PgConnectOptions;

use super::*;
use crate::Db;

fn session(service: &str, level: u32) -> Session {
    Session {
        service: service.to_owned(),
        level,
    }
}

#[test]
fn a_stamped_name_carries_this_release_level() {
    assert_eq!(stamped("space-api"), format!("space-api@{READER_LEVEL}"));
    assert_eq!(
        Session::parse(&stamped("space-api")),
        session("space-api", READER_LEVEL)
    );
}

#[test]
fn a_bare_or_unparsable_name_is_the_unstamped_level() {
    assert_eq!(Session::parse("space-api"), session("space-api", 1));
    assert_eq!(Session::parse("space-api@"), session("space-api@", 1));
    assert_eq!(Session::parse("space-api@x"), session("space-api@x", 1));
    assert_eq!(Session::parse("@3"), session("@3", 1));
    assert_eq!(
        Session::parse("space-cluster-controller@3"),
        session(CLUSTER_CONTROLLER, 3)
    );
    assert!(Session::parse("space-cluster-controller").is_cluster_controller());
}

#[test]
fn only_the_pair_services_count() {
    for name in [
        "space-api@2",
        "space-admin-api",
        "space-cluster-api@3",
        "space-cluster-api-visibility@3",
        "space-cluster-controller@3",
    ] {
        assert!(Session::parse(name).is_pair_service(), "{name}");
    }
    for name in [
        "space-template-manager@3",
        "space-node-manager",
        "space-api2@3",
        "space-cluster-apis",
    ] {
        assert!(!Session::parse(name).is_pair_service(), "{name}");
    }
}

/// `pg_stat_activity` lists each open pair service's stamp once, and none
/// of another database, of another service or of a name outside SPACE.
#[tokio::test]
async fn sessions_list_each_space_stamp_on_this_database() -> TestResult {
    let Some(test_db) = try_raw_pg_test_db_with_max_connections(2).await? else {
        return Ok(());
    };
    let base: PgConnectOptions = test_db.database_url.parse()?;
    let mut held = Vec::new();
    for name in [
        "space-api",
        "space-api@3",
        "space-api@3",
        "space-template-manager@1",
        "other-tool",
    ] {
        held.push(base.clone().application_name(name).connect().await?);
    }
    let sessions = space_sessions(&Db::from(test_db.pool.clone())).await?;
    assert_eq!(
        sessions,
        vec![session("space-api", 1), session("space-api", 3)]
    );
    drop(held);
    Ok(())
}
