//! Integration tests for the Redis-backed store.
//!
//! These require a reachable Redis instance and are therefore gated behind the
//! `redis-integration-tests` feature so that the default `cargo test` run needs
//! no external services. They are additionally marked `#[ignore]` as a second
//! guard.
//!
//! Run them with a live Redis like so:
//!
//! ```text
//! docker run --rm -p 6379:6379 redis:7-alpine
//! RATEKEEPER_TEST_REDIS_URL=redis://127.0.0.1:6379 \
//!     cargo test --features redis-integration-tests -- --ignored
//! ```
//!
//! Each test uses a unique key namespace so repeated runs do not interfere.

#![cfg(feature = "redis-integration-tests")]

use ratekeeper::store::{RedisStore, Store};
use ratekeeper::Quota;
use std::time::Duration;

fn redis_url() -> String {
    std::env::var("RATEKEEPER_TEST_REDIS_URL")
        .unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned())
}

fn unique_key(name: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("test:{name}:{nanos}")
}

#[tokio::test]
#[ignore = "requires a live Redis; run with --features redis-integration-tests --ignored"]
async fn redis_burst_then_limit() {
    let store = RedisStore::connect(&redis_url())
        .await
        .expect("connect to redis");
    let quota = Quota::new(5, Duration::from_secs(10));
    let key = unique_key("burst");
    let now = Duration::from_secs(2_000_000_000);

    for i in 0..5 {
        let d = store.check_at(&key, &quota, 1, now).await.unwrap();
        assert!(d.allowed, "request {i} should be allowed");
    }
    let d = store.check_at(&key, &quota, 1, now).await.unwrap();
    assert!(!d.allowed, "sixth request should be limited");
    assert!(d.retry_after > Duration::ZERO);
}

#[tokio::test]
#[ignore = "requires a live Redis; run with --features redis-integration-tests --ignored"]
async fn redis_refills_over_time() {
    let store = RedisStore::connect(&redis_url())
        .await
        .expect("connect to redis");
    let quota = Quota::new(5, Duration::from_secs(1));
    let key = unique_key("refill");
    let t0 = Duration::from_secs(2_000_000_100);

    for _ in 0..5 {
        assert!(store.check_at(&key, &quota, 1, t0).await.unwrap().allowed);
    }
    assert!(!store.check_at(&key, &quota, 1, t0).await.unwrap().allowed);

    // 5 per second => one unit every 200ms.
    let later = t0 + Duration::from_millis(200);
    assert!(
        store
            .check_at(&key, &quota, 1, later)
            .await
            .unwrap()
            .allowed
    );
}

#[tokio::test]
#[ignore = "requires a live Redis; run with --features redis-integration-tests --ignored"]
async fn redis_and_memory_agree() {
    use ratekeeper::store::MemoryStore;

    let redis = RedisStore::connect(&redis_url())
        .await
        .expect("connect to redis");
    let memory = MemoryStore::new();
    let quota = Quota::new(7, Duration::from_secs(3));
    let rkey = unique_key("agree");
    let mkey = "agree-mem";
    let mut now = Duration::from_secs(2_000_000_200);

    // Drive both stores with an identical sequence of timed requests and assert
    // the admission decisions match exactly.
    for step in 0..20u64 {
        now += Duration::from_millis(100);
        let cost = if step % 5 == 0 { 2 } else { 1 };
        let r = redis.check_at(&rkey, &quota, cost, now).await.unwrap();
        let m = memory.check_at(mkey, &quota, cost, now).await.unwrap();
        assert_eq!(
            r.allowed, m.allowed,
            "step {step}: redis and memory disagree on admission"
        );
    }
}
