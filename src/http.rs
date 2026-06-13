//! The axum HTTP surface: `POST /v1/check`, `GET /metrics`, `GET /healthz`.
//!
//! The router is generic over any [`Limiter`], so it is exercised in tests with
//! an in-memory backend and run in production against Redis without changing a
//! line of handler code.

use crate::limiter::Limiter;
use crate::metrics as rk_metrics;
use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use metrics_exporter_prometheus::PrometheusHandle;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Shared application state handed to every request handler.
#[derive(Clone)]
pub struct AppState {
    /// The limiter backing `/v1/check`.
    pub limiter: Arc<dyn Limiter>,
    /// Renders Prometheus metrics for `/metrics`, when metrics are enabled.
    pub metrics: Option<PrometheusHandle>,
}

/// Request body for `POST /v1/check`.
#[derive(Debug, Deserialize)]
pub struct CheckRequest {
    /// The identity the limit applies to (a user id, API key, IP, tenant, ...).
    pub key: String,
    /// Number of units permitted per period.
    pub limit: u64,
    /// Length of the period, in seconds.
    pub period_seconds: u64,
    /// Units this request consumes. Defaults to 1.
    #[serde(default = "default_cost")]
    pub cost: u64,
}

fn default_cost() -> u64 {
    1
}

/// Response body for `POST /v1/check`.
#[derive(Debug, Serialize)]
pub struct CheckResponse {
    /// Whether the request is admitted.
    pub allowed: bool,
    /// Estimated whole units still available after this decision.
    pub remaining: u64,
    /// Milliseconds the caller should wait before retrying. Zero when allowed.
    pub retry_after_ms: u64,
    /// Milliseconds until the bucket fully drains (the limit resets).
    pub reset_after_ms: u64,
}

/// Builds the application router with the given state.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/v1/check", post(check))
        .route("/metrics", get(metrics))
        .route("/healthz", get(healthz))
        .with_state(state)
}

/// `GET /healthz` — liveness probe. Always returns 200 once the process is up.
async fn healthz() -> impl IntoResponse {
    (StatusCode::OK, "ok")
}

/// `GET /metrics` — Prometheus text exposition.
async fn metrics(State(state): State<AppState>) -> Response {
    match state.metrics {
        Some(handle) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/plain; version=0.0.4")],
            handle.render(),
        )
            .into_response(),
        None => (StatusCode::NOT_FOUND, "metrics are not enabled").into_response(),
    }
}

/// `POST /v1/check` — make a rate-limit decision.
async fn check(State(state): State<AppState>, Json(req): Json<CheckRequest>) -> Response {
    if req.limit == 0 || req.period_seconds == 0 {
        return (
            StatusCode::BAD_REQUEST,
            Json(ErrorBody {
                error: "limit and period_seconds must both be greater than zero".to_owned(),
            }),
        )
            .into_response();
    }

    let period = Duration::from_secs(req.period_seconds);
    let started = Instant::now();
    let result = state
        .limiter
        .check(&req.key, req.limit, period, req.cost)
        .await;
    let elapsed = started.elapsed();

    let decision = match result {
        Ok(d) => d,
        Err(err) => {
            rk_metrics::record_store_error();
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorBody {
                    error: err.to_string(),
                }),
            )
                .into_response();
        }
    };

    rk_metrics::record_decision(decision.allowed, elapsed);

    let body = CheckResponse {
        allowed: decision.allowed,
        remaining: decision.remaining,
        retry_after_ms: duration_to_millis(decision.retry_after),
        reset_after_ms: duration_to_millis(decision.reset_after),
    };

    if decision.allowed {
        (StatusCode::OK, Json(body)).into_response()
    } else {
        // 429 with a Retry-After header in seconds (rounded up), per RFC 9110.
        let retry_secs =
            decision.retry_after.as_secs() + u64::from(decision.retry_after.subsec_nanos() > 0);
        (
            StatusCode::TOO_MANY_REQUESTS,
            [(header::RETRY_AFTER, retry_secs.to_string())],
            Json(body),
        )
            .into_response()
    }
}

/// Body returned for client and server errors.
#[derive(Debug, Serialize)]
struct ErrorBody {
    error: String,
}

fn duration_to_millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::MemoryStore;
    use crate::StoreLimiter;
    use axum::body::{to_bytes, Body};
    use axum::http::Request;
    use tower::ServiceExt;

    fn test_state() -> AppState {
        AppState {
            limiter: Arc::new(StoreLimiter::new(MemoryStore::new())),
            metrics: None,
        }
    }

    async fn body_json(resp: Response) -> serde_json::Value {
        let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    fn check_request(body: &str) -> Request<Body> {
        Request::builder()
            .method("POST")
            .uri("/v1/check")
            .header("content-type", "application/json")
            .body(Body::from(body.to_owned()))
            .unwrap()
    }

    #[tokio::test]
    async fn healthz_returns_ok() {
        let app = router(test_state());
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/healthz")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn check_allows_then_limits_with_429_and_retry_after() {
        let app = router(test_state());
        let payload = r#"{"key":"k","limit":1,"period_seconds":60}"#;

        let first = app.clone().oneshot(check_request(payload)).await.unwrap();
        assert_eq!(first.status(), StatusCode::OK);
        let json = body_json(first).await;
        assert_eq!(json["allowed"], true);

        let second = app.oneshot(check_request(payload)).await.unwrap();
        assert_eq!(second.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(second.headers().contains_key(header::RETRY_AFTER));
        let json = body_json(second).await;
        assert_eq!(json["allowed"], false);
        assert!(json["retry_after_ms"].as_u64().unwrap() > 0);
    }

    #[tokio::test]
    async fn check_defaults_cost_to_one() {
        let app = router(test_state());
        let payload = r#"{"key":"k","limit":2,"period_seconds":60}"#;
        let resp = app.oneshot(check_request(payload)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let json = body_json(resp).await;
        // limit 2, one consumed => one remaining.
        assert_eq!(json["remaining"], 1);
    }

    #[tokio::test]
    async fn check_honors_explicit_cost() {
        let app = router(test_state());
        let payload = r#"{"key":"k","limit":10,"period_seconds":60,"cost":10}"#;
        let resp = app.oneshot(check_request(payload)).await.unwrap();
        let json = body_json(resp).await;
        assert_eq!(json["allowed"], true);
        assert_eq!(json["remaining"], 0);
    }

    #[tokio::test]
    async fn invalid_quota_is_bad_request() {
        let app = router(test_state());
        let payload = r#"{"key":"k","limit":0,"period_seconds":60}"#;
        let resp = app.oneshot(check_request(payload)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn metrics_disabled_returns_not_found() {
        let app = router(test_state());
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }
}
