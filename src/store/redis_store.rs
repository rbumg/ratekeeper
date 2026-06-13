//! Distributed [`Store`] backed by Redis.
//!
//! State and the GCRA decision both live in Redis: the embedded Lua script in
//! `gcra.lua` performs the read-modify-write of the theoretical arrival time as
//! one atomic operation. That atomicity is what lets many service instances
//! share a single, correct limit — there is no read-then-write race because the
//! whole decision executes inside Redis.

use super::Store;
use crate::error::{Error, Result};
use crate::gcra::{Decision, Quota};
use async_trait::async_trait;
use redis::aio::ConnectionManager;
use redis::Script;
use std::time::Duration;

/// The GCRA Lua script, embedded at compile time. Redis caches it by SHA after
/// the first execution, so subsequent calls send only the digest.
const GCRA_SCRIPT: &str = include_str!("gcra.lua");

/// A Redis-backed rate-limit store.
///
/// Clones share the same underlying multiplexed connection and are cheap; the
/// store is intended to be constructed once and shared across request handlers.
#[derive(Clone)]
pub struct RedisStore {
    manager: ConnectionManager,
    script: Script,
    /// Prefix applied to every key so the limiter's keys are namespaced within
    /// a shared Redis instance.
    prefix: String,
}

impl RedisStore {
    /// Connects to Redis at `url` (for example `redis://127.0.0.1:6379`) and
    /// returns a ready store. The connection manager transparently reconnects
    /// if the link drops.
    pub async fn connect(url: &str) -> Result<Self> {
        Self::connect_with_prefix(url, "ratekeeper:").await
    }

    /// Like [`RedisStore::connect`] but with an explicit key prefix.
    pub async fn connect_with_prefix(url: &str, prefix: &str) -> Result<Self> {
        let client = redis::Client::open(url).map_err(|e| Error::Store(e.to_string()))?;
        let manager = ConnectionManager::new(client)
            .await
            .map_err(|e| Error::Store(e.to_string()))?;
        Ok(Self {
            manager,
            script: Script::new(GCRA_SCRIPT),
            prefix: prefix.to_owned(),
        })
    }

    fn namespaced(&self, key: &str) -> String {
        format!("{}{}", self.prefix, key)
    }
}

#[async_trait]
impl Store for RedisStore {
    async fn check_at(
        &self,
        key: &str,
        quota: &Quota,
        cost: u64,
        now: Duration,
    ) -> Result<Decision> {
        let interval = quota.emission_interval_nanos();
        let tolerance = quota.tolerance_nanos();
        let cost = cost.max(1);
        let now_nanos = now.as_nanos();

        let mut conn = self.manager.clone();

        // All numeric arguments are passed as decimal strings and returned the
        // same way, because GCRA works in nanoseconds and those values exceed
        // the 53-bit integer range Redis Lua can represent exactly as numbers.
        let raw: Vec<String> = self
            .script
            .key(self.namespaced(key))
            .arg(interval.to_string())
            .arg(tolerance.to_string())
            .arg(cost.to_string())
            .arg(now_nanos.to_string())
            .invoke_async(&mut conn)
            .await
            .map_err(|e| Error::Store(e.to_string()))?;

        parse_decision(&raw)
    }
}

/// Parses the 5-element reply from the Lua script into a [`Decision`].
fn parse_decision(raw: &[String]) -> Result<Decision> {
    if raw.len() != 5 {
        return Err(Error::Store(format!(
            "unexpected script reply arity: {}",
            raw.len()
        )));
    }
    let field = |i: usize| -> Result<u128> {
        raw[i]
            .parse::<u128>()
            .map_err(|e| Error::Store(format!("malformed script reply at index {i}: {e}")))
    };

    let allowed = field(0)? != 0;
    let new_tat_nanos = field(1)?;
    let remaining = field(2)?.min(u128::from(u64::MAX)) as u64;
    let retry_after = nanos_to_duration(field(3)?);
    let reset_after = nanos_to_duration(field(4)?);

    Ok(Decision {
        allowed,
        new_tat_nanos,
        remaining,
        retry_after,
        reset_after,
    })
}

fn nanos_to_duration(nanos: u128) -> Duration {
    Duration::from_nanos(nanos.min(u128::from(u64::MAX)) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_decision_reads_allowed_reply() {
        let raw = vec![
            "1".to_string(),
            "1000000000".to_string(),
            "9".to_string(),
            "0".to_string(),
            "100000000".to_string(),
        ];
        let d = parse_decision(&raw).unwrap();
        assert!(d.allowed);
        assert_eq!(d.new_tat_nanos, 1_000_000_000);
        assert_eq!(d.remaining, 9);
        assert_eq!(d.retry_after, Duration::ZERO);
        assert_eq!(d.reset_after, Duration::from_millis(100));
    }

    #[test]
    fn parse_decision_reads_limited_reply() {
        let raw = vec![
            "0".to_string(),
            "5000000000".to_string(),
            "0".to_string(),
            "200000000".to_string(),
            "1000000000".to_string(),
        ];
        let d = parse_decision(&raw).unwrap();
        assert!(!d.allowed);
        assert_eq!(d.retry_after, Duration::from_millis(200));
        assert_eq!(d.reset_after, Duration::from_secs(1));
    }

    #[test]
    fn parse_decision_rejects_bad_arity() {
        let raw = vec!["1".to_string()];
        assert!(parse_decision(&raw).is_err());
    }
}
