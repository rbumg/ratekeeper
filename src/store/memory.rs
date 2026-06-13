//! In-process [`Store`] backed by a sharded concurrent map.
//!
//! This store is appropriate when a single process owns the entire key space.
//! It holds each key's theoretical arrival time (TAT) in a [`DashMap`] and
//! serializes the read-modify-write per key with a short critical section, so
//! concurrent tasks within the process cannot over-admit.

use super::Store;
use crate::error::Result;
use crate::gcra::{decide, Decision, Quota};
use async_trait::async_trait;
use dashmap::DashMap;
use std::time::Duration;

/// A single-process rate-limit store.
///
/// State is kept entirely in memory and is lost on restart, which is the
/// correct trade-off when limits do not need to survive a process or be shared
/// across instances. For multi-instance deployments use the Redis store.
#[derive(Debug, Default)]
pub struct MemoryStore {
    /// Maps a key to its theoretical arrival time, in nanoseconds since the
    /// store epoch.
    state: DashMap<String, u128>,
}

impl MemoryStore {
    /// Creates an empty store.
    pub fn new() -> Self {
        Self {
            state: DashMap::new(),
        }
    }

    /// Returns the number of keys currently tracked. Primarily useful for tests
    /// and introspection; entries are not eagerly evicted.
    pub fn len(&self) -> usize {
        self.state.len()
    }

    /// Returns whether the store tracks no keys.
    pub fn is_empty(&self) -> bool {
        self.state.is_empty()
    }

    /// Removes keys whose bucket has fully drained as of `now`, i.e. whose
    /// stored TAT lies at or before `now`. Such keys carry no state and can be
    /// dropped to bound memory. Returns the number of keys removed.
    pub fn evict_drained(&self, now: Duration) -> usize {
        let now_nanos = now.as_nanos();
        let before = self.state.len();
        self.state.retain(|_, &mut tat| tat > now_nanos);
        before - self.state.len()
    }
}

#[async_trait]
impl Store for MemoryStore {
    async fn check_at(
        &self,
        key: &str,
        quota: &Quota,
        cost: u64,
        now: Duration,
    ) -> Result<Decision> {
        let now_nanos = now.as_nanos();

        // Hold the per-key entry lock across the read-modify-write so that two
        // concurrent tasks contending for the same key cannot both read the old
        // TAT and both admit. DashMap's `entry` gives us that per-shard lock.
        let mut entry = self.state.entry(key.to_owned()).or_insert(now_nanos);
        let current_tat = *entry.value();

        let decision = decide(quota, cost, Some(current_tat), now_nanos);
        if decision.allowed {
            *entry.value_mut() = decision.new_tat_nanos;
        }
        Ok(decision)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Store;

    fn quota() -> Quota {
        Quota::new(5, Duration::from_secs(1))
    }

    #[tokio::test]
    async fn admits_a_burst_then_limits() {
        let store = MemoryStore::new();
        let q = quota();
        let t0 = Duration::from_secs(1_000);

        for i in 0..5 {
            let d = store.check_at("user:1", &q, 1, t0).await.unwrap();
            assert!(d.allowed, "request {i} should be allowed");
        }
        let d = store.check_at("user:1", &q, 1, t0).await.unwrap();
        assert!(!d.allowed, "sixth request should be limited");
        assert!(d.retry_after > Duration::ZERO);
    }

    #[tokio::test]
    async fn separate_keys_have_independent_budgets() {
        let store = MemoryStore::new();
        let q = quota();
        let t0 = Duration::from_secs(1_000);

        for _ in 0..5 {
            assert!(store.check_at("a", &q, 1, t0).await.unwrap().allowed);
        }
        // Key "a" is exhausted, but "b" still has a full budget.
        assert!(!store.check_at("a", &q, 1, t0).await.unwrap().allowed);
        assert!(store.check_at("b", &q, 1, t0).await.unwrap().allowed);
    }

    #[tokio::test]
    async fn refills_as_time_advances() {
        let store = MemoryStore::new();
        let q = quota();
        let t0 = Duration::from_secs(1_000);

        for _ in 0..5 {
            assert!(store.check_at("k", &q, 1, t0).await.unwrap().allowed);
        }
        assert!(!store.check_at("k", &q, 1, t0).await.unwrap().allowed);

        // 5 per second => one unit every 200ms.
        let later = t0 + Duration::from_millis(200);
        assert!(store.check_at("k", &q, 1, later).await.unwrap().allowed);
    }

    #[tokio::test]
    async fn rejected_request_does_not_consume_budget() {
        let store = MemoryStore::new();
        let q = Quota::new(1, Duration::from_secs(10));
        let t0 = Duration::from_secs(1_000);

        assert!(store.check_at("k", &q, 1, t0).await.unwrap().allowed);
        // Two rejections in a row must both report the same retry_after,
        // proving the state was not advanced by the rejection.
        let r1 = store.check_at("k", &q, 1, t0).await.unwrap();
        let r2 = store.check_at("k", &q, 1, t0).await.unwrap();
        assert!(!r1.allowed && !r2.allowed);
        assert_eq!(r1.retry_after, r2.retry_after);
    }

    #[tokio::test]
    async fn evict_drained_removes_only_empty_buckets() {
        let store = MemoryStore::new();
        let q = quota();
        let t0 = Duration::from_secs(1_000);

        // Spend one unit on "fresh" (its TAT is now in the future).
        assert!(store.check_at("fresh", &q, 1, t0).await.unwrap().allowed);
        // "old" was touched long ago and has fully drained by t0.
        let long_ago = Duration::from_secs(1);
        assert!(
            store
                .check_at("old", &q, 1, long_ago)
                .await
                .unwrap()
                .allowed
        );

        assert_eq!(store.len(), 2);
        let removed = store.evict_drained(t0);
        assert_eq!(removed, 1);
        assert_eq!(store.len(), 1);
    }
}
