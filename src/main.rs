use axum::{
    extract::{Request, State},
    http::{header, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use rand::Rng;
use reqwest::{Client, Proxy};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, VecDeque},
    fs,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::RwLock;
use tracing::{error, info, warn};
use uuid::Uuid;

// ==========================================
// 1. DATA STRUCTURES (CONFIG & API)
// ==========================================

#[derive(Deserialize, Clone)]
struct ServerConfig {
    host: String,
    port: u16,
    api_token: String,
    max_log_history: usize,
}

#[derive(Deserialize, Clone)]
struct HttpConfig {
    timeout_secs: u64,
    max_retries: u32,
    retry_delay_secs: u64,
}

#[derive(Deserialize, Clone)]
struct ProxiesConfig {
    list: Vec<String>,
}

#[derive(Deserialize, Clone)]
struct AppConfig {
    server: ServerConfig,
    http: HttpConfig,
    proxies: ProxiesConfig,
}

#[derive(Deserialize, Debug, Clone, Default)]
#[serde(rename_all = "UPPERCASE")]
enum HttpMethod {
    #[default]
    Get,
    Post,
}

fn default_false() -> bool { false }

#[derive(Deserialize, Debug, Clone)]
struct IncomingRequest {
    url: String,
    #[serde(default)]
    method: HttpMethod,
    #[serde(default)]
    headers: HashMap<String, String>,
    body: Option<String>,
    #[serde(default = "default_false")]
    use_proxy: bool,
}

#[derive(Serialize)]
struct TaskResponse {
    status: String,
    task_id: Uuid,
}

#[derive(Serialize)]
struct StatsResponse {
    total_received: usize,
    successful: usize,
    failed: usize,
    in_progress: usize,
}

#[derive(Serialize)]
struct StandardResponse {
    status: String,
    message: String,
}

// ==========================================
// 2. LOG STRUCTURES
// ==========================================

#[derive(Serialize, Clone)]
struct LogRequestPayload {
    url: String,
    method: String,
    headers: HashMap<String, String>,
    body: Option<String>,
}

#[derive(Serialize, Clone)]
struct LogResponsePayload {
    status_code: u16,
    body: String,
}

#[derive(Serialize, Clone)]
struct TaskLogEntry {
    task_id: Uuid,
    timestamp: DateTime<Utc>,
    status: String,
    attempts: u32,
    use_proxy: bool,
    proxy_used: Option<String>,
    error_message: Option<String>,
    request: LogRequestPayload,
    response: Option<LogResponsePayload>,
}

// ==========================================
// 3. APPLICATION STATE
// ==========================================

struct AppState {
    // Counters
    total_received: AtomicUsize,
    successful: AtomicUsize,
    failed: AtomicUsize,
    in_progress: AtomicUsize,

    // Clients
    direct_client: Client,
    proxy_clients: Vec<(String, Client)>, // Tuple: (Masked Proxy URL, HTTP Client)

    // Log History (Ring Buffer protected by async lock)
    logs: RwLock<VecDeque<TaskLogEntry>>,

    config: AppConfig,
}

// ==========================================
// 4. MAIN ENTRY POINT
// ==========================================

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    let config_str = fs::read_to_string("config.toml").expect("Failed to read config.toml");
    let config: AppConfig = toml::from_str(&config_str).expect("Failed to parse config.toml");

    let timeout = Duration::from_secs(config.http.timeout_secs);
    let connect_timeout = Duration::from_secs(config.http.timeout_secs / 2);

    info!("Initializing AnyRelay...");

    // Build Direct Client
    let direct_client = Client::builder()
        .timeout(timeout)
        .connect_timeout(connect_timeout)
        .build()
        .expect("Failed to build direct client");

    // Build Proxy Clients
    let mut proxy_clients = Vec::new();
    for proxy_url in &config.proxies.list {
        let proxy = Proxy::all(proxy_url).unwrap_or_else(|_| panic!("Invalid proxy URL: {}", proxy_url));
        let client = Client::builder()
            .proxy(proxy)
            .timeout(timeout)
            .connect_timeout(connect_timeout)
            .build()
            .expect("Failed to build proxy client");
        
        // Hide password for logging
        let masked_url = mask_proxy_url(proxy_url);
        proxy_clients.push((masked_url, client));
    }
    
    if proxy_clients.is_empty() {
        warn!("No proxies configured! Tasks with use_proxy=true will fail.");
    } else {
        info!("Loaded {} proxy clients.", proxy_clients.len());
    }

    let state = Arc::new(AppState {
        total_received: AtomicUsize::new(0),
        successful: AtomicUsize::new(0),
        failed: AtomicUsize::new(0),
        in_progress: AtomicUsize::new(0),
        direct_client,
        proxy_clients,
        logs: RwLock::new(VecDeque::with_capacity(config.server.max_log_history)),
        config: config.clone(),
    });

    let app = Router::new()
        .route("/api/v1/tasks", post(handle_add_task))
        .route("/api/v1/stats", get(handle_stats))
        .route("/api/v1/logs", get(handle_logs))
        .route_layer(middleware::from_fn_with_state(state.clone(), auth_middleware))
        .with_state(state);

    let addr = format!("{}:{}", config.server.host, config.server.port);
    let listener = tokio::net::TcpListener::bind(&addr).await.unwrap();
    
    info!("AnyRelay Server running on http://{}", addr);
    axum::serve(listener, app).await.unwrap();
}

// ==========================================
// 5. HELPER FUNCTIONS
// ==========================================

// Simple function to hide passwords in logs (e.g., socks5h://user:***@ip:port)
fn mask_proxy_url(url: &str) -> String {
    if let Some(at_idx) = url.find('@') {
        if let Some(colon_idx) = url.find("://") {
            let prefix = &url[..colon_idx + 3];
            let rest = &url[colon_idx + 3..at_idx];
            if let Some(user_colon_idx) = rest.find(':') {
                let user = &rest[..user_colon_idx];
                return format!("{}{}***@{}", prefix, user, &url[at_idx + 1..]);
            }
        }
    }
    url.to_string()
}

// ==========================================
// 6. ROUTE HANDLERS & MIDDLEWARE
// ==========================================

async fn auth_middleware(
    State(state): State<Arc<AppState>>,
    req: Request,
    next: Next,
) -> Result<Response, impl IntoResponse> {
    let auth_header = req.headers().get(header::AUTHORIZATION);

    let auth_failed = || {
        let response = StandardResponse {
            status: "error".to_string(),
            message: "Unauthorized: Invalid or missing Bearer token".to_string(),
        };
        (StatusCode::UNAUTHORIZED, Json(response)).into_response()
    };

    if let Some(header_value) = auth_header {
        if let Ok(header_str) = header_value.to_str() {
            if let Some(token) = header_str.strip_prefix("Bearer ") {
                if token == state.config.server.api_token {
                    return Ok(next.run(req).await);
                }
            }
        }
    }
    Err(auth_failed())
}

async fn handle_add_task(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<IncomingRequest>,
) -> impl IntoResponse {
    let task_id = Uuid::new_v4();
    state.total_received.fetch_add(1, Ordering::SeqCst);
    state.in_progress.fetch_add(1, Ordering::SeqCst);

    info!("Accepted task {} (Proxy: {}) for URL: {}", task_id, payload.use_proxy, payload.url);

    // Spawn background worker
    tokio::spawn(async move {
        process_task(state, task_id, payload).await;
    });

    let response = TaskResponse {
        status: "accepted".to_string(),
        task_id,
    };

    (StatusCode::ACCEPTED, Json(response))
}

async fn handle_stats(State(state): State<Arc<AppState>>) -> Json<StatsResponse> {
    let stats = StatsResponse {
        total_received: state.total_received.load(Ordering::SeqCst),
        successful: state.successful.load(Ordering::SeqCst),
        failed: state.failed.load(Ordering::SeqCst),
        in_progress: state.in_progress.load(Ordering::SeqCst),
    };
    Json(stats)
}

async fn handle_logs(State(state): State<Arc<AppState>>) -> Json<Vec<TaskLogEntry>> {
    let logs = state.logs.read().await;
    // Return logs as a vector (newest first)
    let logs_vec: Vec<TaskLogEntry> = logs.iter().cloned().rev().collect();
    Json(logs_vec)
}

// ==========================================
// 7. BACKGROUND WORKER (CORE LOGIC)
// ==========================================

async fn process_task(state: Arc<AppState>, task_id: Uuid, payload: IncomingRequest) {
    let max_retries = state.config.http.max_retries;
    let mut attempts = 0;
    
    // Validate proxy setup
    if payload.use_proxy && state.proxy_clients.is_empty() {
        finish_task(&state, task_id, payload.clone(), 0, "failed", Some("No proxies configured on server".to_string()), None, None).await;
        return;
    }

    // Determine initial proxy index (random load balancing)
    let mut current_proxy_idx = if payload.use_proxy {
        rand::thread_rng().gen_range(0..state.proxy_clients.len())
    } else {
        0
    };

    loop {
        attempts += 1;
        
        let (proxy_name, client) = if payload.use_proxy {
            let (name, cl) = &state.proxy_clients[current_proxy_idx];
            (Some(name.clone()), cl)
        } else {
            (None, &state.direct_client)
        };

        info!("Task {} | Attempt {}/{} | URL: {}", task_id, attempts, max_retries, payload.url);

        // Build the request
        let mut request_builder = match payload.method {
            HttpMethod::Get => client.get(&payload.url),
            HttpMethod::Post => client.post(&payload.url),
        };

        // Add headers
        for (k, v) in &payload.headers {
            request_builder = request_builder.header(k, v);
        }

        // Add body
        if let Some(ref b) = payload.body {
            request_builder = request_builder.body(b.clone());
        }

        // Execute request
        match request_builder.send().await {
            Ok(response) => {
                let status_code = response.status();
                
                // Read response body (limit to ~10KB to save memory)
                let body_text = match response.text().await {
                    Ok(text) => {
                        if text.len() > 10000 {
                            format!("{}... [TRUNCATED]", &text[..10000])
                        } else {
                            text
                        }
                    },
                    Err(_) => "[Failed to read response body]".to_string(),
                };

                let resp_payload = LogResponsePayload {
                    status_code: status_code.as_u16(),
                    body: body_text,
                };

                if status_code.is_success() {
                    info!("Task {} | SUCCESS", task_id);
                    finish_task(&state, task_id, payload, attempts, "success", None, proxy_name, Some(resp_payload)).await;
                    return;
                } else {
                    warn!("Task {} | FAILED (Status: {})", task_id, status_code);
                    if attempts >= max_retries {
                        finish_task(&state, task_id, payload, attempts, "failed", Some(format!("HTTP Error: {}", status_code)), proxy_name, Some(resp_payload)).await;
                        return;
                    }
                }
            }
            Err(e) => {
                error!("Task {} | NETWORK ERROR: {}", task_id, e);
                if attempts >= max_retries {
                    finish_task(&state, task_id, payload, attempts, "failed", Some(e.to_string()), proxy_name, None).await;
                    return;
                }
            }
        }

        // --- RETRY LOGIC (PROXY ROTATION) ---
        if payload.use_proxy {
            // Move to the next proxy in the list (round-robin)
            current_proxy_idx = (current_proxy_idx + 1) % state.proxy_clients.len();
            info!("Task {} | Switching proxy to index {} for next retry", task_id, current_proxy_idx);
        }

        tokio::time::sleep(Duration::from_secs(state.config.http.retry_delay_secs)).await;
    }
}

// Function to update counters and save to Ring Buffer Log
async fn finish_task(
    state: &Arc<AppState>,
    task_id: Uuid,
    req_payload: IncomingRequest,
    attempts: u32,
    status: &str,
    error_msg: Option<String>,
    proxy_used: Option<String>,
    resp_payload: Option<LogResponsePayload>,
) {
    state.in_progress.fetch_sub(1, Ordering::SeqCst);
    if status == "success" {
        state.successful.fetch_add(1, Ordering::SeqCst);
    } else {
        state.failed.fetch_add(1, Ordering::SeqCst);
    }

    let log_request = LogRequestPayload {
        url: req_payload.url,
        method: format!("{:?}", req_payload.method),
        headers: req_payload.headers,
        body: req_payload.body,
    };

    let log_entry = TaskLogEntry {
        task_id,
        timestamp: Utc::now(),
        status: status.to_string(),
        attempts,
        use_proxy: req_payload.use_proxy,
        proxy_used,
        error_message: error_msg,
        request: log_request,
        response: resp_payload,
    };

    let mut logs = state.logs.write().await;
    if logs.len() >= state.config.server.max_log_history {
        logs.pop_front(); // Remove oldest
    }
    logs.push_back(log_entry);
}
