# ratekeeper

A distributed rate limiter built on the Generic Cell Rate Algorithm (GCRA). It
ships as both a library crate and an HTTP service. The same limit can be
enforced by a single process using an in-memory store, or shared across many
service instances using Redis, where the rate-limit decision runs atomically
inside an embedded Lua script.

## What it does

`ratekeeper` answers one question as fast and as correctly as possible: *given a
key, a quota, and a cost, may this request proceed right now, and if not, when
may it?*

- **GCRA core.** The decision is computed by a pure function of
  `(quota, cost, stored state, now)`. There is no background refill task and no
  stored window of timestamps — each key needs a single scalar of state (a
  "theoretical arrival time"). This makes decisions constant-time and the whole
  algorithm exhaustively testable without sleeping.
- **Pluggable stores.** `MemoryStore` for single-process use; `RedisStore` for
  sharing one limit across a fleet.
- **HTTP API.** `POST /v1/check` returns a JSON decision and the correct status
  code and `Retry-After` header. `GET /metrics` exposes Prometheus metrics.
  `GET /healthz` is a liveness probe.
- **Honest scope.** This enforces rate limits; it is not a general API gateway,
  it does not do authentication, and it does not persist limit configuration —
  the quota is supplied on each request.

## Why GCRA, and why an atomic Redis script

GCRA represents a rate limit as a single timestamp per key: the *theoretical
arrival time* (TAT), the earliest moment at which the bucket would be empty if
no further requests arrived. A request is admitted when the current time has
caught up to within a fixed *burst tolerance* of where the TAT would land after
charging the request. Admitting a request advances the TAT; rejecting one leaves
it untouched. That single comparison captures both a sustained rate
(`limit / period`) and a burst allowance (a full bucket of `limit` units), with
no window to scan and nothing to garbage-collect except idle keys.

The subtle part in a distributed system is the read-modify-write. The decision
must (1) read the stored TAT, (2) compute the new TAT, and (3) conditionally
write it back — and those three steps must be **atomic** with respect to other
service instances. If two instances both read the old TAT before either writes,
they will both admit, and the shared limit is silently violated under exactly
the concurrency it exists to control.

`RedisStore` solves this by shipping the entire GCRA decision to Redis as a Lua
script (`src/store/gcra.lua`). Redis executes scripts atomically, so the read,
the computation, and the write happen as one indivisible operation. No
distributed lock, no optimistic-retry loop, no `WATCH`/`MULTI` dance — the
algorithm runs where the state lives. The script computes in nanoseconds,
identically to the Rust `gcra::decide` function, and an integration test drives
both backends through the same timed sequence to assert they agree.

## HTTP API

### `POST /v1/check`

Request body:

```json
{
  "key": "tenant:acme",
  "limit": 100,
  "period_seconds": 60,
  "cost": 1
}
```

`cost` is optional and defaults to `1`. Response body (for both 200 and 429):

```json
{
  "allowed": true,
  "remaining": 99,
  "retry_after_ms": 0,
  "reset_after_ms": 600
}
```

- `200 OK` when the request is admitted.
- `429 Too Many Requests` when it is limited, with a `Retry-After` header (in
  seconds, rounded up) per RFC 9110.
- `400 Bad Request` when `limit` or `period_seconds` is zero.

`remaining` is the estimated number of whole additional units available after
this decision; `retry_after_ms` is how long to wait before the same request
would succeed; `reset_after_ms` is how long until the bucket fully drains.

### Examples

Allow 5 requests per 10 seconds for one key, then watch it limit:

```bash
for i in $(seq 1 6); do
  curl -s -o /dev/null -w "%{http_code}\n" \
    -X POST http://localhost:8080/v1/check \
    -H 'content-type: application/json' \
    -d '{"key":"user:42","limit":5,"period_seconds":10}'
done
# 200 200 200 200 200 429
```

Inspect a single decision:

```bash
curl -i -X POST http://localhost:8080/v1/check \
  -H 'content-type: application/json' \
  -d '{"key":"user:42","limit":5,"period_seconds":10,"cost":2}'
```

Other endpoints:

```bash
curl http://localhost:8080/healthz   # -> ok
curl http://localhost:8080/metrics   # Prometheus text exposition
```

## Metrics

`GET /metrics` exposes, via the `metrics` / `metrics-exporter-prometheus`
crates:

- `ratekeeper_decisions_total{outcome="allowed|limited"}` — decision counter.
- `ratekeeper_decision_duration_seconds` — decision latency histogram.
- `ratekeeper_store_errors_total` — decisions that failed because the store
  errored (for example, Redis became unreachable).

## Configuration

The server is configured through the environment:

| Variable               | Default          | Meaning                                                        |
| ---------------------- | ---------------- | -------------------------------------------------------------- |
| `RATEKEEPER_BIND`      | `0.0.0.0:8080`   | Address the HTTP server binds to.                              |
| `RATEKEEPER_REDIS_URL` | *(unset)*        | Redis URL, e.g. `redis://127.0.0.1:6379`. If unset, the in-memory store is used. |
| `RUST_LOG`             | `info`           | Standard `tracing`/`env_logger` filter.                        |

When `RATEKEEPER_REDIS_URL` is set, the server probes Redis at startup so a
misconfiguration fails fast rather than on the first request. When it is unset,
the in-memory store is used and limits are per-instance.

## Running with docker-compose

```bash
docker compose up --build
```

This starts Redis and the server wired to it. The server listens on
`localhost:8080`:

```bash
curl -X POST http://localhost:8080/v1/check \
  -H 'content-type: application/json' \
  -d '{"key":"demo","limit":3,"period_seconds":5}'
```

## Library usage

Add the crate and use a `StoreLimiter` over any `Store`:

```rust
use ratekeeper::{Limiter, MemoryStore, StoreLimiter};
use std::time::Duration;

#[tokio::main]
async fn main() -> ratekeeper::Result<()> {
    let limiter = StoreLimiter::new(MemoryStore::new());

    let decision = limiter
        .check("tenant:acme", 100, Duration::from_secs(60), 1)
        .await?;

    if decision.allowed {
        // serve the request
    } else {
        // shed load; advise the caller to retry after `decision.retry_after`
    }
    Ok(())
}
```

For a shared limit across instances, swap the backend:

```rust
use ratekeeper::{RedisStore, StoreLimiter};

let store = RedisStore::connect("redis://127.0.0.1:6379").await?;
let limiter = StoreLimiter::new(store);
```

The pure algorithm is also usable directly via `ratekeeper::gcra::decide` when
you want to manage state yourself.

## Development

```bash
cargo build
cargo test                                   # no external services required
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

The default test suite is fully deterministic: the GCRA core and the
`MemoryStore` are driven by an explicit clock, so there is no sleeping and no
Redis dependency.

### Redis integration tests

The Redis backend is covered by integration tests gated behind a feature flag
and marked `#[ignore]`, so they never run in the default suite. To run them
against a live Redis:

```bash
docker run --rm -p 6379:6379 redis:7-alpine

RATEKEEPER_TEST_REDIS_URL=redis://127.0.0.1:6379 \
  cargo test --features redis-integration-tests -- --ignored
```

One of these tests drives the Redis and in-memory backends through an identical
timed sequence and asserts their admission decisions match exactly.

## License

MIT. See [LICENSE](LICENSE).
