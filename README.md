# AnyRelay 🚀

[![Rust](https://img.shields.io/badge/rust-v1.70%2B-blue.svg)](https://www.rust-lang.org/)
[![License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

**AnyRelay** is a high-performance, asynchronous background HTTP worker written in Rust. It acts as a "fire-and-forget" middleman for your web applications.

## 🎯 The Problem It Solves

Web scripts (like PHP, Python, or Node.js) often "hang" or timeout when sending requests to slow third-party APIs (like Telegram, VK, etc.) or when routing traffic through unstable SOCKS5 proxies. 

With **AnyRelay**, your application sends a local request to the relay, instantly receives a `202 Accepted` response (in milliseconds), and continues its work. AnyRelay takes over the heavy lifting, executing the actual HTTP request in the background with automatic retries and proxy rotation.

## ✨ Features

- **True Asynchronous Execution:** Instantly frees up the calling client.
- **SOCKS5 Proxy Rotation:** Supports a list of SOCKS5 proxies. If a request fails, AnyRelay automatically retries using the next proxy in the list (round-robin).
- **Direct Requests:** Can send traffic directly (bypassing proxies) based on the task payload.
- **Resilience & Retries:** Configurable timeouts, maximum retry attempts, and delays between retries.
- **In-Memory Logging:** Maintains a fast, lock-free ring buffer of the last N requests and their responses for easy debugging.
- **Security:** Protected by Bearer Token authorization.

---

## ⚙️ Configuration

Create a `config.toml` file in the root directory (or working directory of the daemon):

```toml
[server]
host = "127.0.0.1"
port = 47788
api_token = "YourSuperSecretTokenHere"
max_log_history = 50

[http]
timeout_secs = 60
max_retries = 3
retry_delay_secs = 5

[proxies]
# List of SOCKS5 proxies. Leave empty `[]` if you don't use proxies.
list = [
    "socks5h://user1:pass1@111.111.11.11:1080",
    "socks5h://user2:pass2@222.222.22.22:1080"
]
```

---

## 🚀 Installation & Build

1. Clone the repository:
```bash
git clone https://github.com/18woldemar/anyrelay-rs.git
cd anyrelay-rs
```

2. Build the release version:
```bash
cargo build --release
```

3. Run the server:
```bash
./target/release/anyrelay
```

*(For production, it is highly recommended to set up AnyRelay as a `systemd` service and proxy it via Nginx).*

---

## 📖 API Usage

All API endpoints require the `Authorization: Bearer <token>` header.

### 1. Add a Task
`POST /api/v1/tasks`

**Payload Example (Via SOCKS5 Proxy):**
```json
{
  "url": "https://api.telegram.org/bot<TOKEN>/sendMessage",
  "method": "POST",
  "use_proxy": true,
  "headers": {
    "Content-Type": "application/json"
  },
  "body": "{\"chat_id\": \"12345\", \"text\": \"Hello World\"}"
}
```

**Payload Example (Direct connection, no proxy):**
```json
{
  "url": "https://api.vk.com/method/messages.send",
  "method": "POST",
  "use_proxy": false,
  "headers": {
    "Content-Type": "application/x-www-form-urlencoded"
  },
  "body": "peer_id=12345&message=Hello"
}
```

### 2. View Statistics
`GET /api/v1/stats`

**Response:**
```json
{
  "total_received": 150,
  "successful": 149,
  "failed": 1,
  "in_progress": 0
}
```

### 3. View Logs
`GET /api/v1/logs`

Returns a JSON array of the most recent tasks (up to `max_log_history`), including the proxy used, the exact request sent, and the truncated response received from the target server.
