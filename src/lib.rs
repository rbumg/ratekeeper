//! `ratekeeper` is a distributed rate limiter built on the Generic Cell Rate
//! Algorithm (GCRA).
//!
//! The crate is organized in three layers:
//!
//! * [`gcra`] — a pure, deterministic implementation of the algorithm. Every
//!   decision is a function of `(quota, cost, stored TAT, now)`, which makes it
//!   exhaustively unit-testable without sleeping or any I/O.
//! * [`store`] — the [`Store`] abstraction and two backends. [`MemoryStore`]
//!   serves a single process; [`RedisStore`] shares one limit across many
//!   processes by running the GCRA decision atomically inside Redis.
//! * [`limiter`] — the [`Limiter`] trait that library consumers depend on, plus
//!   [`StoreLimiter`], which validates quotas and delegates to a store.
//!
//! # Library usage
//!
//! ```
//! use ratekeeper::{Limiter, MemoryStore, StoreLimiter};
//! use std::time::Duration;
//!
//! # async fn run() -> ratekeeper::Result<()> {
//! let limiter = StoreLimiter::new(MemoryStore::new());
//! // Allow 100 requests per minute for this key, charging one unit.
//! let decision = limiter
//!     .check("tenant:acme", 100, Duration::from_secs(60), 1)
//!     .await?;
//! if decision.allowed {
//!     // serve the request
//! } else {
//!     // shed load; advise the caller to retry after `decision.retry_after`
//! }
//! # Ok(())
//! # }
//! ```

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod error;
pub mod gcra;
pub mod http;
pub mod limiter;
pub mod metrics;
pub mod store;

pub use error::{Error, Result};
pub use gcra::{Decision, Quota};
pub use limiter::{Limiter, StoreLimiter};
pub use store::{MemoryStore, RedisStore, Store};
