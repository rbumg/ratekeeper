//! Storage backends for limiter state.
//!
//! A [`Store`] owns the per-key theoretical arrival time (TAT) and is
//! responsible for applying the GCRA decision atomically with respect to
//! concurrent callers. The [`MemoryStore`] does this within a single process;
//! the [`RedisStore`] does it across processes by executing the algorithm
//! inside Redis via a Lua script.

mod memory;
mod redis_store;

pub use memory::MemoryStore;
pub use redis_store::RedisStore;

use crate::error::Result;
use crate::gcra::{Decision, Quota};
use async_trait::async_trait;
use std::time::Duration;

/// A backend capable of applying a GCRA decision for a key atomically.
///
/// Implementations must guarantee that the read of the stored TAT, the GCRA
/// computation, and the conditional write of the new TAT happen as one
/// indivisible operation. Without that guarantee two concurrent callers could
/// both observe the same starting state and over-admit.
#[async_trait]
pub trait Store: Send + Sync {
    /// Applies a rate-limit decision for `key` under `quota`, charging `cost`
    /// units against the bucket.
    ///
    /// `now` is the current time relative to the store's epoch. Callers that
    /// want fully reproducible behavior (for example, tests) should pass a
    /// controlled clock value via [`Store::check_at`]; [`Store::check`] uses
    /// the wall clock.
    async fn check_at(
        &self,
        key: &str,
        quota: &Quota,
        cost: u64,
        now: Duration,
    ) -> Result<Decision>;

    /// Convenience wrapper around [`Store::check_at`] that reads the current
    /// wall-clock time. The epoch is the Unix epoch; it only needs to be
    /// consistent across calls comparing against a given key's stored TAT.
    async fn check(&self, key: &str, quota: &Quota, cost: u64) -> Result<Decision> {
        self.check_at(key, quota, cost, now_since_epoch()).await
    }
}

/// Returns the current time as a [`Duration`] since the Unix epoch.
///
/// GCRA only requires a reference that increases consistently across the calls
/// comparing against a given key's stored TAT. The Unix epoch is used so that
/// the in-memory and Redis stores share a comparable time base.
pub(crate) fn now_since_epoch() -> Duration {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
}
