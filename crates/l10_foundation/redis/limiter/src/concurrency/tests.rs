use testcontainers::ContainerAsync;
use testcontainers_modules::redis::Redis;
use uuid::Uuid;

use super::*;
use pplx_space_db_test_fixtures::try_redis_url;

use pplx_space_test_env::TestResult;

/// The prefix of every key these tests use; each key's uuid suffix keeps
/// tests and runs apart on a shared test Redis.
const TEST_KEY_PREFIX: &str = "test:concurrency";

const HOLD: Duration = Duration::from_secs(60);
const KEY_TTL: Duration = Duration::from_secs(120);

async fn try_store() -> TestResult<Option<(Option<ContainerAsync<Redis>>, RedisConcurrencyStore)>> {
    match try_redis_url().await? {
        Some((node, url)) => Ok(Some((node, RedisConcurrencyStore::from_url(&url)?))),
        None => Ok(None),
    }
}

fn unique_key() -> String {
    format!("{TEST_KEY_PREFIX}:{}", Uuid::now_v7())
}

#[tokio::test]
async fn store_admits_up_to_cap_then_reports_over_cap() -> TestResult {
    let Some((_node, store)) = try_store().await? else {
        return Ok(());
    };
    let key = unique_key();

    let a = store
        .acquire(&key, 2, HOLD, KEY_TTL, &Uuid::now_v7().to_string(), false)
        .await?;
    assert!(a.added && !a.over_cap && a.count == 1);
    let b = store
        .acquire(&key, 2, HOLD, KEY_TTL, &Uuid::now_v7().to_string(), false)
        .await?;
    assert!(b.added && !b.over_cap && b.count == 2);
    let c = store
        .acquire(&key, 2, HOLD, KEY_TTL, &Uuid::now_v7().to_string(), false)
        .await?;
    assert!(!c.added && c.over_cap, "third acquire must be rejected");
    Ok(())
}

#[tokio::test]
async fn store_force_admits_over_cap_for_observe_mode() -> TestResult {
    let Some((_node, store)) = try_store().await? else {
        return Ok(());
    };
    let key = unique_key();

    store
        .acquire(&key, 1, HOLD, KEY_TTL, &Uuid::now_v7().to_string(), false)
        .await?;
    let forced = store
        .acquire(&key, 1, HOLD, KEY_TTL, &Uuid::now_v7().to_string(), true)
        .await?;
    assert!(forced.added && forced.over_cap && forced.count == 2);
    Ok(())
}

#[tokio::test]
async fn store_release_frees_a_slot() -> TestResult {
    let Some((_node, store)) = try_store().await? else {
        return Ok(());
    };
    let key = unique_key();
    let member = Uuid::now_v7().to_string();

    store
        .acquire(&key, 1, HOLD, KEY_TTL, &member, false)
        .await?;
    let blocked = store
        .acquire(&key, 1, HOLD, KEY_TTL, &Uuid::now_v7().to_string(), false)
        .await?;
    assert!(!blocked.added);

    store.release(&key, &member).await?;
    let after = store
        .acquire(&key, 1, HOLD, KEY_TTL, &Uuid::now_v7().to_string(), false)
        .await?;
    assert!(after.added && after.count == 1);
    Ok(())
}

#[tokio::test]
async fn store_reclaims_expired_slots() -> TestResult {
    let Some((_node, store)) = try_store().await? else {
        return Ok(());
    };
    let key = unique_key();

    store
        .acquire(
            &key,
            1,
            Duration::from_secs(1),
            KEY_TTL,
            &Uuid::now_v7().to_string(),
            false,
        )
        .await?;
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let after = store
        .acquire(
            &key,
            1,
            Duration::from_secs(1),
            KEY_TTL,
            &Uuid::now_v7().to_string(),
            false,
        )
        .await?;
    assert!(
        after.added && after.count == 1,
        "expired slot must be reclaimed"
    );
    Ok(())
}

#[tokio::test]
async fn concurrent_acquires_cannot_overspend_the_cap() -> TestResult {
    let Some((_node, store)) = try_store().await? else {
        return Ok(());
    };
    let key = unique_key();
    let cap = 5;

    let mut handles = Vec::new();
    for _ in 0..50 {
        let store = store.clone();
        let key = key.clone();
        handles.push(tokio::spawn(async move {
            store
                .acquire(&key, cap, HOLD, KEY_TTL, &Uuid::now_v7().to_string(), false)
                .await
                .map(|o| o.added)
        }));
    }
    let mut admitted = 0;
    for handle in handles {
        if handle.await?? {
            admitted += 1;
        }
    }
    assert_eq!(
        admitted, cap,
        "exactly `cap` of the racing acquires may win"
    );
    Ok(())
}

#[tokio::test]
async fn a_shorter_key_ttl_never_expires_a_longer_held_slot() -> TestResult {
    let Some((_node, store)) = try_store().await? else {
        return Ok(());
    };
    let key = unique_key();
    let long = Duration::from_secs(600);
    store
        .acquire(&key, 2, long, long, &Uuid::now_v7().to_string(), false)
        .await?;
    // A short-hold acquisition on the same key may not shorten its expiry.
    let short = Duration::from_secs(2);
    store
        .acquire(&key, 2, short, short, &Uuid::now_v7().to_string(), false)
        .await?;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let after = store
        .acquire(&key, 1, HOLD, KEY_TTL, &Uuid::now_v7().to_string(), false)
        .await?;
    assert!(
        after.over_cap && !after.added && after.count == 1,
        "the long-held slot must survive the short key TTL"
    );
    Ok(())
}

#[tokio::test]
async fn an_equal_key_ttl_within_the_same_second_extends_the_key() -> TestResult {
    let Some((_node, store)) = try_store().await? else {
        return Ok(());
    };
    let key = unique_key();
    let ttl = Duration::from_secs(2);
    store
        .acquire(&key, 2, ttl, ttl, &Uuid::now_v7().to_string(), false)
        .await?;
    // `TTL` still rounds to 2 s here; the key must be extended anyway.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let before = key_pttl(&store, &key).await?;
    store
        .acquire(&key, 2, ttl, ttl, &Uuid::now_v7().to_string(), false)
        .await?;
    let after = key_pttl(&store, &key).await?;
    // Time only shortens a key that wasn't extended, so a longer one was,
    // however late either read runs.
    assert!(
        after > before,
        "the second acquire must extend the key: {before} ms, then {after} ms"
    );
    Ok(())
}

/// The key's remaining lifetime in milliseconds, as Redis reports it.
async fn key_pttl(store: &RedisConcurrencyStore, key: &str) -> TestResult<i64> {
    let mut conn = store.pool.get().await?;
    Ok(redis::cmd("PTTL")
        .arg(key)
        .query_async::<i64>(&mut conn)
        .await?)
}
