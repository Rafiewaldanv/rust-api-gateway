use axum::{
    Json, Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::{any, get},
};
use dashmap::DashMap;
use serde::Serialize;
use std::{
    env,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

/// Implementasi algoritma Token Bucket per API Key
struct TokenBucket {
    tokens: f64,
    capacity: f64,
    refill_rate_per_sec: f64,
    last_refill: Instant,
}

impl TokenBucket {
    fn new(capacity: f64, refill_rate_per_sec: f64) -> Self {
        Self {
            tokens: capacity,
            capacity,
            refill_rate_per_sec,
            last_refill: Instant::now(),
        }
    }

    /// Mengembalikan Ok(sisa_token) jika diizinkan, atau Err(detik_tunggu) jika kena limit
    fn try_consume(&mut self, amount: f64) -> Result<u64, u64> {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last_refill).as_secs_f64();

        self.tokens = (self.tokens + elapsed * self.refill_rate_per_sec).min(self.capacity);
        self.last_refill = now;

        if self.tokens >= amount {
            self.tokens -= amount;
            Ok(self.tokens.floor() as u64)
        } else {
            let missing = amount - self.tokens;
            let retry_after = (missing / self.refill_rate_per_sec).ceil() as u64;
            Err(retry_after.max(1))
        }
    }
}

/// Shared state yang dibagikan ke seluruh worker thread Tokio via Arc
struct AppState {
    client: reqwest::Client,
    upstream_base_url: String,
    buckets: DashMap<String, TokenBucket>,
    allowed_keys: Vec<String>,
    bucket_capacity: f64,
    refill_rate_per_sec: f64,
    total_forwarded: AtomicU64,
    total_rate_limited: AtomicU64,
}

#[derive(Serialize)]
struct GatewayError {
    error: &'static str,
    message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    retry_after_seconds: Option<u64>,
}

#[derive(Serialize)]
struct GatewayMetrics {
    status: &'static str,
    upstream_target: String,
    total_forwarded: u64,
    total_rate_limited: u64,
    active_api_keys: usize,
}

#[tokio::main]
async fn main() {
    // Jika UPSTREAM_URL tidak diatur, jalankan mock backend lokal di port 9000
    let upstream_url = match env::var("UPSTREAM_URL") {
        Ok(url) => url,
        Err(_) => {
            tokio::spawn(run_mock_upstream());
            String::from("http://127.0.0.1:9000")
        }
    };

    let state = Arc::new(AppState {
        client: reqwest::Client::new(),
        upstream_base_url: upstream_url.clone(),
        buckets: DashMap::new(),
        allowed_keys: vec![
            String::from("client_live_alpha_123"),
            String::from("client_live_beta_456"),
        ],
        bucket_capacity: 5.0,     // Maksimal burst 5 request
        refill_rate_per_sec: 1.0, // Isi ulang 1 token per detik
        total_forwarded: AtomicU64::new(0),
        total_rate_limited: AtomicU64::new(0),
    });

    let app = Router::new()
        .route("/gateway/health", get(health_handler))
        .route("/gateway/metrics", get(metrics_handler))
        .route("/api/{*path}", any(proxy_handler))
        .with_state(state);

    let addr = "127.0.0.1:8080";
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("Gagal mengikat port 8080");

    println!("Rust API Gateway aktif di http://{}", addr);
    println!("Meneruskan trafik /api/* ke upstream: {}", upstream_url);
    println!("Gunakan header -> X-API-Key: client_live_alpha_123");

    axum::serve(listener, app)
        .await
        .expect("Server gateway berhenti tak terduga");
}

async fn health_handler() -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "status": "healthy",
        "service": "rust-api-gateway"
    }))
}

async fn metrics_handler(State(state): State<Arc<AppState>>) -> Json<GatewayMetrics> {
    Json(GatewayMetrics {
        status: "running",
        upstream_target: state.upstream_base_url.clone(),
        total_forwarded: state.total_forwarded.load(Ordering::Relaxed),
        total_rate_limited: state.total_rate_limited.load(Ordering::Relaxed),
        active_api_keys: state.buckets.len(),
    })
}

async fn proxy_handler(
    State(state): State<Arc<AppState>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    // 1. Validasi keberadaan dan keaslian header X-API-Key
    let api_key = match headers.get("x-api-key").and_then(|v| v.to_str().ok()) {
        Some(key) if state.allowed_keys.iter().any(|allowed| allowed == key) => key.to_string(),
        _ => {
            let err = GatewayError {
                error: "unauthorized",
                message: String::from("Header X-API-Key tidak ada atau tidak valid"),
                retry_after_seconds: None,
            };
            return (StatusCode::UNAUTHORIZED, Json(err)).into_response();
        }
    };

    // 2. Cek kuota Token Bucket milik API Key tersebut secara thread-safe
    let remaining_tokens = {
        let mut bucket = state
            .buckets
            .entry(api_key)
            .or_insert_with(|| TokenBucket::new(state.bucket_capacity, state.refill_rate_per_sec));

        match bucket.try_consume(1.0) {
            Ok(remaining) => remaining,
            Err(retry_after) => {
                state.total_rate_limited.fetch_add(1, Ordering::Relaxed);
                let err = GatewayError {
                    error: "rate_limit_exceeded",
                    message: String::from("Kuota request habis. Coba lagi beberapa saat."),
                    retry_after_seconds: Some(retry_after),
                };
                return (
                    StatusCode::TOO_MANY_REQUESTS,
                    [("Retry-After", retry_after.to_string())],
                    Json(err),
                )
                    .into_response();
            }
        }
    };

    // 3. Teruskan (Reverse Proxy) request ke layanan upstream backend
    let path_and_query = uri
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or(uri.path());
    let target_url = format!("{}{}", state.upstream_base_url, path_and_query);

    let reqwest_method =
        reqwest::Method::from_bytes(method.as_str().as_bytes()).unwrap_or(reqwest::Method::GET);
    let mut req_builder = state.client.request(reqwest_method, &target_url);

    for (name, value) in headers.iter() {
        let key_name = name.as_str();
        if key_name.eq_ignore_ascii_case("host") || key_name.eq_ignore_ascii_case("x-api-key") {
            continue;
        }
        if let Ok(val_str) = value.to_str() {
            req_builder = req_builder.header(key_name, val_str);
        }
    }

    if !body.is_empty() {
        req_builder = req_builder.body(body.to_vec());
    }

    match req_builder.send().await {
        Ok(upstream_resp) => {
            state.total_forwarded.fetch_add(1, Ordering::Relaxed);

            let status = StatusCode::from_u16(upstream_resp.status().as_u16())
                .unwrap_or(StatusCode::BAD_GATEWAY);
            let resp_headers = upstream_resp.headers().clone();
            let resp_bytes = upstream_resp.bytes().await.unwrap_or_default();

            let mut response = (status, resp_bytes).into_response();
            for (name, value) in resp_headers.iter() {
                let key_name = name.as_str();
                if key_name.eq_ignore_ascii_case("transfer-encoding")
                    || key_name.eq_ignore_ascii_case("content-length")
                {
                    continue;
                }
                if let (Ok(h_name), Ok(h_val)) = (
                    axum::http::header::HeaderName::from_bytes(key_name.as_bytes()),
                    axum::http::header::HeaderValue::from_bytes(value.as_bytes()),
                ) {
                    response.headers_mut().insert(h_name, h_val);
                }
            }

            if let Ok(rem_val) =
                axum::http::header::HeaderValue::from_str(&remaining_tokens.to_string())
            {
                response
                    .headers_mut()
                    .insert("X-RateLimit-Remaining", rem_val);
            }

            response
        }
        Err(e) => {
            let err = GatewayError {
                error: "bad_gateway",
                message: format!("Gagal menghubungi upstream backend: {}", e),
                retry_after_seconds: None,
            };
            (StatusCode::BAD_GATEWAY, Json(err)).into_response()
        }
    }
}

/// Server backend tiruan (berjalan di background via tokio::spawn) untuk pengujian lokal
async fn run_mock_upstream() {
    let mock_app = Router::new().route(
        "/{*path}",
        any(|method: Method, uri: Uri| async move {
            Json(serde_json::json!({
                "upstream": "mock-backend-service",
                "method": method.as_str(),
                "path": uri.path(),
                "data": "Transaksi berhasil diproses oleh layanan internal"
            }))
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:9000")
        .await
        .expect("Gagal menjalankan mock upstream di port 9000");

    axum::serve(listener, mock_app).await.ok();
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn test_token_bucket_rate_limit_and_refill() {
        let mut bucket = TokenBucket::new(2.0, 2.0); // Kapasitas 2, isi ulang 2/detik

        assert_eq!(bucket.try_consume(1.0), Ok(1));
        assert_eq!(bucket.try_consume(1.0), Ok(0));
        // Request ke-3 langsung ditolak karena token habis
        assert!(bucket.try_consume(1.0).is_err());

        // Tunggu 600ms -> terisi ulang ~1.2 token -> kembali diizinkan
        std::thread::sleep(Duration::from_millis(600));
        assert!(bucket.try_consume(1.0).is_ok());
    }
}
