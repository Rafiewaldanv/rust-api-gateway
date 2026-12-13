# Rust API Gateway & Token-Bucket Rate Limiter

A lightweight, asynchronous HTTP reverse proxy and rate limiter built with **Rust**, **Tokio**, and **Axum**. Designed to sit in front of internal B2B microservices (such as Go or Node.js backends) to enforce API key authentication and protect upstream services from traffic spikes.

## Architecture & Key Features
- **Non-Blocking Async Runtime (`Tokio` + `Axum`):** Handles concurrent client connections and upstream proxying over a shared `reqwest` HTTP connection pool.
- **Lock-Free Per-Client Rate Limiting (`DashMap`):** Implements the **Token Bucket** algorithm (`burst capacity` + continuous `refill rate`) per `X-API-Key` without global `Mutex` contention.
- **Standard HTTP Rate-Limit Semantics:** Returns `429 Too Many Requests` with `Retry-After` headers when quotas are exhausted, and exposes `X-RateLimit-Remaining` on allowed requests.
- **Real-Time Telemetry (`AtomicU64`):** Exposes `/gateway/health` and `/gateway/metrics` endpoints for live operational monitoring.
- **Built-in Mock Upstream:** Spawns a local background upstream service via `tokio::spawn` when `UPSTREAM_URL` is not configured.

## Quick Start

### 1. Run with Built-in Mock Upstream
```bash
cargo run --release
```
The gateway listens on `http://127.0.0.1:8080` and forwards `/api/*` requests to the mock upstream on port `9000`.

### 2. Connect to an External Backend (e.g., Go Service on Port 3000)
```bash
# PowerShell
$env:UPSTREAM_URL="[http://127.0.0.1:3000](http://127.0.0.1:3000)"
cargo run --release
```

### 3. Test Endpoints
```bash
# Send an authenticated request
curl -i -H "X-API-Key: client_live_alpha_123" [http://127.0.0.1:8080/api/orders](http://127.0.0.1:8080/api/orders)

# Inspect live gateway metrics
curl [http://127.0.0.1:8080/gateway/metrics](http://127.0.0.1:8080/gateway/metrics)
```

## Running Tests
```bash
cargo test
```