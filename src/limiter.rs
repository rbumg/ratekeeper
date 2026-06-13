//! The [`Limiter`] trait and a [`StoreLimiter`] that adapts any [`Store`].

use crate::error::{Error, Result};
use crate::gcra::{Decision, Quota};
use crate::store::Store;
use async_trait::async_trait;
use std::sync::Arc;
use std::time::Duration;

/// A rate limiter: given a key and a quota, decide whether a request is
/// admitted and report when it could next succeed.
///
/// This is the primary abstraction library consumers depend on. The concrete
/// backend (in-memory or Redis) is hidden behind it.
#[async_trait]
pub trait Limiter: Send + Sync {
    /// Charges `cost` units against `key` under the given `limit` per
    /// `period`, and returns the [`Decision`].
    ///
    /// Returns [`Error::InvalidQuota`] if `limit` or `period` is zero.
    async fn check(&self, key: &str, limit: u64, period: Duration, cost: u64) -> Result<Decision>;
}

/// A [`Limiter`] backed by any [`Store`].
///
/// This adapter performs quota validation and then delegates the atomic GCRA
/// decision to the store. It is cheap to clone when wrapped in an [`Arc`].
#[derive(Clone)]
pub struct StoreLimiter<S> {
    store: Arc<S>,
}

impl<S> StoreLimiter<S> {
    /// Wraps a store in a limiter.
    pub fn new(store: S) -> Self {
        Self {
            store: Arc::new(store),
        }
    }

    /// Wraps an already-shared store.
    pub fn from_arc(store: Arc<S>) -> Self {
        Self { store }
    }

    /// Borrows the underlying store.
    pub fn store(&self) -> &S {
        &self.store
    }
}

#[async_trait]
impl<S> Limiter for StoreLimiter<S>
where
    S: Store,
{
    async fn check(&self, key: &str, limit: u64, period: Duration, cost: u64) -> Result<Decision> {
        let quota = Quota::try_new(limit, period).ok_or(Error::InvalidQuota)?;
        self.store.check(key, &quota, cost).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::MemoryStore;

    #[tokio::test]
    async fn invalid_quota_is_rejected() {
        let limiter = StoreLimiter::new(MemoryStore::new());
        let err = limiter
            .check("k", 0, Duration::from_secs(1), 1)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidQuota));
    }

    #[tokio::test]
    async fn delegates_decisions_to_the_store() {
        let limiter = StoreLimiter::new(MemoryStore::new());
        let d = limiter
            .check("k", 3, Duration::from_secs(1), 1)
            .await
            .unwrap();
        assert!(d.allowed);
        assert_eq!(d.remaining, 2);
    }
}
