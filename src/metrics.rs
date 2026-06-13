//! Prometheus metrics for the service.
//!
//! Metrics are recorded through the [`metrics`] facade and rendered by a
//! [`PrometheusHandle`] installed once at startup. Recording is decoupled from
//! the exporter so the library code does not depend on the HTTP layer.

use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use std::time::Duration;

/// Names of the metrics this service emits. Centralized so the recorder and any
/// dashboards reference identical strings.
pub mod names {
    /// Counter: total `/v1/check` decisions made, labeled by `outcome`.
    pub const DECISIONS_TOTAL: &str = "ratekeeper_decisions_total";
    /// Histogram: latency of a single rate-limit decision, in seconds.
    pub const DECISION_DURATION: &str = "ratekeeper_decision_duration_seconds";
    /// Counter: decisions that failed because the store returned an error.
    pub const STORE_ERRORS_TOTAL: &str = "ratekeeper_store_errors_total";
}

/// Installs the Prometheus recorder and returns a handle that renders the
/// current metrics in the text exposition format.
///
/// Must be called exactly once for the lifetime of the process; a second call
/// returns an error from the underlying recorder installation.
pub fn install() -> Result<PrometheusHandle, String> {
    PrometheusBuilder::new()
        .install_recorder()
        .map_err(|e| e.to_string())
}

/// Records the outcome and latency of one rate-limit decision.
pub fn record_decision(allowed: bool, elapsed: Duration) {
    let outcome = if allowed { "allowed" } else { "limited" };
    metrics::counter!(names::DECISIONS_TOTAL, "outcome" => outcome).increment(1);
    metrics::histogram!(names::DECISION_DURATION).record(elapsed.as_secs_f64());
}

/// Records that a decision could not be made because the store errored.
pub fn record_store_error() {
    metrics::counter!(names::STORE_ERRORS_TOTAL).increment(1);
}
