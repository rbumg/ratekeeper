//! A pure, deterministic implementation of the Generic Cell Rate Algorithm
//! (GCRA).
//!
//! GCRA is a leaky-bucket variant that represents a rate limit using a single
//! scalar of state per key: the "theoretical arrival time" (TAT). The TAT is
//! the earliest wall-clock time at which the bucket would be completely empty
//! if no further requests arrived. Comparing the TAT against the current time
//! yields a constant-time, allocation-free admission decision that captures
//! both a sustained rate and a burst allowance without storing a window of
//! timestamps.
//!
//! The functions here take the current time as an explicit parameter so that
//! the algorithm is a pure function of its inputs. This makes every decision
//! reproducible and unit-testable without sleeping or touching a real clock.

use std::time::Duration;

/// A configured rate limit: `limit` units are permitted per `period`.
///
/// The limit is converted into two derived quantities used by GCRA:
///
/// * the *emission interval* — the time that must elapse to "earn" one unit of
///   cost at the sustained rate (`period / limit`);
/// * the *burst tolerance* — how far ahead of the sustained schedule a caller
///   may get, expressed in time. A full bucket allows `limit` units to be
///   spent instantaneously.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Quota {
    limit: u64,
    period: Duration,
}

impl Quota {
    /// Creates a quota of `limit` units per `period`.
    ///
    /// Both `limit` and `period` must be non-zero; otherwise the rate is
    /// undefined. Callers that accept untrusted input should validate before
    /// constructing a quota — see [`Quota::try_new`].
    ///
    /// # Panics
    ///
    /// Panics if `limit == 0` or `period.is_zero()`.
    pub fn new(limit: u64, period: Duration) -> Self {
        Self::try_new(limit, period).expect("quota limit and period must be non-zero")
    }

    /// Fallible constructor. Returns `None` when `limit` is zero or `period` is
    /// zero, which would make the emission interval undefined.
    pub fn try_new(limit: u64, period: Duration) -> Option<Self> {
        if limit == 0 || period.is_zero() {
            return None;
        }
        Some(Self { limit, period })
    }

    /// The configured number of units per period.
    pub fn limit(&self) -> u64 {
        self.limit
    }

    /// The configured period.
    pub fn period(&self) -> Duration {
        self.period
    }

    /// The emission interval: the time cost of a single unit at the sustained
    /// rate. Computed in nanoseconds to avoid accumulating rounding error
    /// across the period.
    pub(crate) fn emission_interval_nanos(&self) -> u128 {
        self.period.as_nanos() / u128::from(self.limit)
    }

    /// The burst tolerance in nanoseconds: the maximum amount of time a caller
    /// may run ahead of the sustained schedule. Equivalently, the time-width of
    /// a full bucket.
    pub(crate) fn tolerance_nanos(&self) -> u128 {
        self.emission_interval_nanos() * u128::from(self.limit)
    }
}

/// The outcome of a GCRA admission decision, plus the state needed to persist
/// it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decision {
    /// Whether the request was admitted.
    pub allowed: bool,
    /// The new theoretical arrival time, in nanoseconds since the same epoch as
    /// the `now_nanos` passed to [`decide`]. Stores must persist this value
    /// only when `allowed` is true; a rejected request does not consume state.
    pub new_tat_nanos: u128,
    /// Estimated number of additional whole units that could be admitted right
    /// now, after accounting for this request.
    pub remaining: u64,
    /// If rejected, how long the caller should wait before the same request
    /// would succeed. Zero when `allowed` is true.
    pub retry_after: Duration,
    /// How long until the bucket fully drains back to empty (the limit is
    /// completely reset). For an allowed request this reflects the post-request
    /// state; for a rejected one it reflects the unchanged state.
    pub reset_after: Duration,
}

/// Applies the GCRA to a single request and returns the resulting decision.
///
/// * `quota` — the configured rate.
/// * `cost` — the number of units this request consumes (the common case is
///   `1`; larger values let one call account for a heavier operation).
/// * `tat_nanos` — the stored theoretical arrival time for the key, or `None`
///   if the key has never been seen.
/// * `now_nanos` — the current time, in nanoseconds since an arbitrary but
///   fixed epoch. The same epoch must be used for the stored TAT.
///
/// The function is pure: identical inputs always yield an identical decision.
pub fn decide(quota: &Quota, cost: u64, tat_nanos: Option<u128>, now_nanos: u128) -> Decision {
    let interval = quota.emission_interval_nanos();
    let tolerance = quota.tolerance_nanos();

    // The increment is the time cost of this request. A zero-cost request is
    // treated as cost 1 so that it cannot bypass the limiter entirely.
    let increment = interval.saturating_mul(u128::from(cost.max(1)));

    // The theoretical arrival time before this request. If the key is new, or
    // the stored TAT lies in the past, the bucket is empty and the effective
    // starting point is `now`.
    let tat = tat_nanos.unwrap_or(now_nanos).max(now_nanos);

    // The new TAT this request would produce if admitted.
    let new_tat = tat.saturating_add(increment);

    // The earliest time at which this request may be admitted. Admission is
    // allowed once `now` has caught up to within `tolerance` of the new TAT.
    let allow_at = new_tat.saturating_sub(tolerance);

    if now_nanos < allow_at {
        // Rejected: the bucket does not have room for `cost` units yet.
        let retry_after =
            Duration::from_nanos((allow_at - now_nanos).min(u128::from(u64::MAX)) as u64);
        let reset_after = duration_until_drained(tat, now_nanos);
        let remaining = remaining_units(tat, now_nanos, interval, tolerance);
        Decision {
            allowed: false,
            new_tat_nanos: tat,
            remaining,
            retry_after,
            reset_after,
        }
    } else {
        // Admitted: advance the TAT by the request's cost.
        let reset_after = duration_until_drained(new_tat, now_nanos);
        let remaining = remaining_units(new_tat, now_nanos, interval, tolerance);
        Decision {
            allowed: true,
            new_tat_nanos: new_tat,
            remaining,
            retry_after: Duration::ZERO,
            reset_after,
        }
    }
}

/// Time until the bucket described by `tat` fully drains relative to `now`.
fn duration_until_drained(tat: u128, now: u128) -> Duration {
    let remaining_nanos = tat.saturating_sub(now);
    Duration::from_nanos(remaining_nanos.min(u128::from(u64::MAX)) as u64)
}

/// Estimates how many additional whole units of cost the bucket can admit
/// immediately, given a theoretical arrival time of `tat`.
///
/// The amount of free space in the bucket is `tolerance - (tat - now)`, clamped
/// at zero; dividing by the emission interval converts that time budget into a
/// count of units.
fn remaining_units(tat: u128, now: u128, interval: u128, tolerance: u128) -> u64 {
    if interval == 0 {
        return 0;
    }
    let used = tat.saturating_sub(now);
    let free = tolerance.saturating_sub(used);
    (free / interval).min(u128::from(u64::MAX)) as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND_NANOS: u128 = 1_000_000_000;

    fn quota_10_per_sec() -> Quota {
        Quota::new(10, Duration::from_secs(1))
    }

    #[test]
    fn try_new_rejects_zero_limit_or_period() {
        assert!(Quota::try_new(0, Duration::from_secs(1)).is_none());
        assert!(Quota::try_new(10, Duration::ZERO).is_none());
        assert!(Quota::try_new(10, Duration::from_secs(1)).is_some());
    }

    #[test]
    fn first_request_on_new_key_is_allowed() {
        let q = quota_10_per_sec();
        let d = decide(&q, 1, None, 0);
        assert!(d.allowed);
        assert_eq!(d.retry_after, Duration::ZERO);
        // After spending one unit, nine remain in a bucket of ten.
        assert_eq!(d.remaining, 9);
    }

    #[test]
    fn burst_up_to_limit_is_allowed_then_rejected() {
        let q = quota_10_per_sec();
        let mut tat: Option<u128> = None;
        let now = 0;

        // Ten requests at the same instant should all be admitted.
        for i in 0..10 {
            let d = decide(&q, 1, tat, now);
            assert!(d.allowed, "request {i} should be allowed");
            tat = Some(d.new_tat_nanos);
        }
        // Remaining should reach zero on the last admitted request.
        let last = decide(&q, 1, tat, now);
        assert!(!last.allowed, "11th request in the burst must be rejected");
        // State is unchanged by a rejection.
        assert_eq!(last.new_tat_nanos, tat.unwrap());
    }

    #[test]
    fn remaining_decrements_across_a_burst() {
        let q = quota_10_per_sec();
        let mut tat: Option<u128> = None;
        let now = 0;
        let mut seen = Vec::new();
        for _ in 0..10 {
            let d = decide(&q, 1, tat, now);
            assert!(d.allowed);
            seen.push(d.remaining);
            tat = Some(d.new_tat_nanos);
        }
        assert_eq!(seen, vec![9, 8, 7, 6, 5, 4, 3, 2, 1, 0]);
    }

    #[test]
    fn refill_over_time_admits_again() {
        let q = quota_10_per_sec();
        // Exhaust the bucket at t=0.
        let mut tat: Option<u128> = None;
        for _ in 0..10 {
            let d = decide(&q, 1, tat, 0);
            assert!(d.allowed);
            tat = Some(d.new_tat_nanos);
        }
        // Immediately after, rejected.
        assert!(!decide(&q, 1, tat, 0).allowed);

        // One emission interval is 100ms for 10/sec. After 100ms exactly one
        // unit has refilled.
        let one_interval = q.emission_interval_nanos();
        assert_eq!(one_interval, SECOND_NANOS / 10);
        let d = decide(&q, 1, tat, one_interval);
        assert!(d.allowed, "one unit should refill after one interval");

        // After a full period, the bucket is full again and a fresh burst of
        // ten succeeds.
        let mut tat2 = tat;
        for i in 0..10 {
            let d = decide(&q, 1, tat2, SECOND_NANOS * 2);
            assert!(d.allowed, "post-refill request {i} should be allowed");
            tat2 = Some(d.new_tat_nanos);
        }
    }

    #[test]
    fn retry_after_is_one_interval_when_one_unit_over() {
        let q = quota_10_per_sec();
        // Spend the whole bucket.
        let mut tat: Option<u128> = None;
        for _ in 0..10 {
            tat = Some(decide(&q, 1, tat, 0).new_tat_nanos);
        }
        let rejected = decide(&q, 1, tat, 0);
        assert!(!rejected.allowed);
        // The next single unit becomes available one emission interval later.
        let interval = Duration::from_nanos(q.emission_interval_nanos() as u64);
        assert_eq!(rejected.retry_after, interval);
    }

    #[test]
    fn reset_after_reflects_full_drain_time() {
        let q = quota_10_per_sec();
        // Spend the whole bucket at t=0.
        let mut tat: Option<u128> = None;
        let mut last = None;
        for _ in 0..10 {
            let d = decide(&q, 1, tat, 0);
            tat = Some(d.new_tat_nanos);
            last = Some(d);
        }
        // A fully spent 10/sec bucket drains completely after one period.
        assert_eq!(last.unwrap().reset_after, Duration::from_secs(1));
        // remaining is zero at full.
        assert_eq!(last.unwrap().remaining, 0);
    }

    #[test]
    fn cost_greater_than_one_consumes_proportionally() {
        let q = quota_10_per_sec();
        // A single request of cost 10 should drain the whole bucket.
        let d = decide(&q, 10, None, 0);
        assert!(d.allowed);
        assert_eq!(d.remaining, 0);
        assert_eq!(d.reset_after, Duration::from_secs(1));

        // A follow-up of cost 1 at the same instant is rejected.
        let d2 = decide(&q, 1, Some(d.new_tat_nanos), 0);
        assert!(!d2.allowed);
    }

    #[test]
    fn cost_exceeding_full_bucket_is_rejected_on_empty() {
        let q = quota_10_per_sec();
        // Cost 11 can never fit in a bucket of size 10, even when empty.
        let d = decide(&q, 11, None, 0);
        assert!(!d.allowed);
        // And it leaves state untouched (new key => tat stays at now).
        assert_eq!(d.new_tat_nanos, 0);
    }

    #[test]
    fn cost_two_then_blocks_until_two_intervals_pass() {
        let q = quota_10_per_sec();
        // Fill to the brim with one cost-10 request.
        let d = decide(&q, 10, None, 0);
        assert!(d.allowed);
        let tat = Some(d.new_tat_nanos);
        // A cost-2 request needs two intervals of headroom.
        let interval = q.emission_interval_nanos();
        // Just before two intervals: rejected.
        assert!(!decide(&q, 2, tat, 2 * interval - 1).allowed);
        // At exactly two intervals: allowed.
        assert!(decide(&q, 2, tat, 2 * interval).allowed);
    }

    #[test]
    fn stale_tat_in_the_past_is_treated_as_empty() {
        let q = quota_10_per_sec();
        // A TAT well in the past relative to now means the bucket is empty.
        let d = decide(&q, 1, Some(0), SECOND_NANOS * 100);
        assert!(d.allowed);
        assert_eq!(d.remaining, 9);
    }

    #[test]
    fn zero_cost_is_treated_as_one() {
        let q = quota_10_per_sec();
        let d = decide(&q, 0, None, 0);
        assert!(d.allowed);
        // Treated as cost 1, so nine remain.
        assert_eq!(d.remaining, 9);
    }
}
