//! Error types for the crate.

use thiserror::Error;

/// Errors that can occur while making a rate-limit decision.
#[derive(Debug, Error)]
pub enum Error {
    /// The requested quota was invalid (zero limit or zero period).
    #[error("invalid quota: limit and period_seconds must both be non-zero")]
    InvalidQuota,

    /// The backing store failed. For the Redis store this wraps connection or
    /// scripting errors.
    #[error("store backend error: {0}")]
    Store(String),
}

/// Convenience alias for results returned by the limiter and stores.
pub type Result<T> = std::result::Result<T, Error>;
