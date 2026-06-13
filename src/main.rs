//! The `ratekeeper` server binary.
//!
//! Configuration is read from the environment (see [`Config::from_env`]). When
//! a Redis URL is provided the limiter is backed by Redis and shared across all
//! instances; otherwise it falls back to an in-process store.

use ratekeeper::http::{router, AppState};
use ratekeeper::store::{MemoryStore, RedisStore, Store};
use ratekeeper::{metrics, StoreLimiter};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

/// Server configuration sourced from the environment.
#[derive(Debug, Clone)]
struct Config {
    /// Address the HTTP server binds to. Env: `RATEKEEPER_BIND`.
    bind: SocketAddr,
    /// Optional Redis URL. Env: `RATEKEEPER_REDIS_URL`. When unset, the
    /// in-memory store is used.
    redis_url: Option<String>,
}

impl Config {
    /// Reads configuration from environment variables, applying defaults.
    fn from_env() -> Result<Self, String> {
        let bind = std::env::var("RATEKEEPER_BIND")
            .unwrap_or_else(|_| "0.0.0.0:8080".to_owned())
            .parse::<SocketAddr>()
            .map_err(|e| format!("invalid RATEKEEPER_BIND: {e}"))?;

        let redis_url = std::env::var("RATEKEEPER_REDIS_URL")
            .ok()
            .filter(|s| !s.trim().is_empty());

        Ok(Self { bind, redis_url })
    }
}

#[tokio::main]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("fatal: {err}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), String> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let config = Config::from_env()?;

    let metrics_handle = metrics::install().map_err(|e| format!("metrics install failed: {e}"))?;

    // Select the backend. The router is generic over the store, so each branch
    // builds a limiter and the rest of startup is identical.
    let limiter: Arc<dyn ratekeeper::Limiter> = match &config.redis_url {
        Some(url) => {
            info!(redis_url = %redact(url), "using Redis store (limits shared across instances)");
            let store = RedisStore::connect(url)
                .await
                .map_err(|e| format!("redis connect failed: {e}"))?;
            // Probe the store so a misconfigured Redis fails fast at startup
            // rather than on the first request.
            probe(&store).await?;
            Arc::new(StoreLimiter::new(store))
        }
        None => {
            warn!("no RATEKEEPER_REDIS_URL set; using in-memory store (limits are per-instance)");
            Arc::new(StoreLimiter::new(MemoryStore::new()))
        }
    };

    let state = AppState {
        limiter,
        metrics: Some(metrics_handle),
    };

    let listener = tokio::net::TcpListener::bind(config.bind)
        .await
        .map_err(|e| format!("bind {} failed: {e}", config.bind))?;
    info!(addr = %config.bind, "ratekeeper listening");

    axum::serve(listener, router(state))
        .with_graceful_shutdown(shutdown_signal())
        .await
        .map_err(|e| format!("server error: {e}"))?;

    info!("shutdown complete");
    Ok(())
}

/// Issues a throwaway decision so connectivity and the Lua script are verified
/// before the server begins accepting traffic.
async fn probe<S: Store>(store: &S) -> Result<(), String> {
    let quota = ratekeeper::Quota::new(1, Duration::from_secs(1));
    store
        .check("__ratekeeper_startup_probe__", &quota, 1)
        .await
        .map(|_| ())
        .map_err(|e| format!("redis probe failed: {e}"))
}

/// Hides any password embedded in a Redis URL before logging it.
fn redact(url: &str) -> String {
    match (url.find("://"), url.rfind('@')) {
        (Some(scheme_end), Some(at)) if at > scheme_end + 3 => {
            format!("{}://***@{}", &url[..scheme_end], &url[at + 1..])
        }
        _ => url.to_owned(),
    }
}

/// Resolves when the process receives SIGINT or (on Unix) SIGTERM.
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    info!("shutdown signal received");
}
