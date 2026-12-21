# agy-bridge API & Self-Hosting Guide

Use `agy-bridge` as a drop-in **Anthropic Messages API** backend for your own apps, agents, workflows, and team servers — locally or deployed in Docker on a VPS.

- **Base URL (local)**: `http://127.0.0.1:8080`
- **Base URL (self-hosted)**: `https://ai.yourdomain.com`
- **Protocol**: Anthropic Messages API (`anthropic-version: 2023-06-01`)
- **Works with**: Official Anthropic SDKs (TypeScript, Python, Go, Java), raw `reqwest` / `fetch` / `curl`, Claude Code, Claude Desktop, and any Anthropic-compatible client.

---

## 1. Deploy on Your Server (Docker)

### `docker-compose.yml` (production VPS)

```yaml
services:
  agy-bridge:
    image: ghcr.io/zxcloli666/agy-bridge:latest
    container_name: agy-bridge
    restart: unless-stopped
    ports:
      # Bind to localhost only — put Caddy or Nginx with HTTPS in front!
      - "127.0.0.1:8080:8080"
    environment:
      AGY_BRIDGE_HOST: "0.0.0.0"
      AGY_BRIDGE_PORT: "8080"
      AGY_BRIDGE_DATA_DIR: "/data"
      AGY_BRIDGE_APP_DATA_DIR: "agy-bridge"
      # Protect your server API with a strong secret key
      AGY_BRIDGE_API_KEY: "${AGY_BRIDGE_API_KEY}"
      # Optional custom routing (Carbon -> Fable, Neon -> Opus, Helium -> Sonnet, Hydrogen Low -> Haiku)
      AGY_BRIDGE_MODEL_MAP: '{"fable":"gemini-4-carbon","opus":"gemini-4-neon","sonnet":"gemini-helium","haiku":"gemini-4-hydrogen-low"}'
      AGY_BRIDGE_DEFAULT_MODEL: "gemini-helium-medium"
      AGY_BRIDGE_MAX_CONCURRENCY: "16"
      AGY_BRIDGE_ALLOW_BUILTIN_TOOLS: "false"
      # Optional proxy for `agy` CLI (http://, https://, socks5://, socks5h://; loopback MCP is always bypassed)
      AGY_BRIDGE_PROXY: "${AGY_BRIDGE_PROXY:-}"
      AGY_BRIDGE_NO_PROXY: "${AGY_BRIDGE_NO_PROXY:-}"
      AGY_BRIDGE_CHECK_UPDATES: "true"
      RUST_LOG: "info,agy_bridge=info"
    volumes:
      - agy_bridge_data:/data
      - agy_bridge_gemini:/home/agy/.gemini

volumes:
  agy_bridge_data:
  agy_bridge_gemini:
```

### Start & authenticate `agy` inside Docker

```bash
# 1. Set your API key in .env on the server
echo 'AGY_BRIDGE_API_KEY=sk-agy-change-me-to-a-long-random-secret' > .env

# 2. Pull and start the container
docker compose pull
docker compose up -d

# 3. Authenticate Google Antigravity CLI once inside the container
docker compose exec -it agy-bridge agy acp --login
```

*(Headless alternative: pass `GEMINI_API_KEY` in `environment` with `{"modelProvider":"gemini"}` inside `/home/agy/.gemini/antigravity-cli/settings.json`.)*

Verify the container is healthy:

```bash
curl -s http://127.0.0.1:8080/health
curl -s http://127.0.0.1:8080/ready
```

### Expose over HTTPS (Reverse Proxy)

Never expose port `8080` directly without TLS. Make sure SSE buffering is disabled so streaming tokens arrive immediately.

**Caddy** (automatic Let's Encrypt HTTPS, recommended):

```caddyfile
ai.yourdomain.com {
    reverse_proxy 127.0.0.1:8080 {
        flush_interval -1
    }
}
```

**Nginx**:

```nginx
server {
    listen 443 ssl http2;
    server_name ai.yourdomain.com;

    # ssl_certificate ...
    # ssl_certificate_key ...

    client_max_body_size 50M;

    location / {
        proxy_pass http://127.0.0.1:8080;
        proxy_http_version 1.1;
        proxy_set_header Connection "";
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;

        # Critical for SSE streaming & long thinking turns:
        proxy_buffering off;
        proxy_cache off;
        proxy_read_timeout 600s;
        proxy_send_timeout 600s;
    }
}
```

---

## 2. Authentication & Diagnostic Headers

### Request Headers

Pass your configured `AGY_BRIDGE_API_KEY` using either standard header:

```http
x-api-key: sk-agy-your-secret-key
```
or
```http
Authorization: Bearer sk-agy-your-secret-key
```

### Response Headers

Every `POST /v1/messages` response returns diagnostic headers (also exposed via CORS):

| Header | Example | Meaning |
| --- | --- | --- |
| `x-agy-model` | `gemini-4-neon-high` | Exact backend `agy` model used for this turn |
| `x-agy-session-id` | `9af4b9f7-...` | Underlying persistent ACP session ID |
| `x-agy-session-reused` | `true` / `false` | `true` when delta-only KV-cache session reuse hit |
| `request-id` | `req_850685f8...` | Unique request ID for correlating logs |
| `Retry-After` | `45` | *(On HTTP 429)* Seconds to wait before retrying |
| `x-agy-rate-limited` | `true` | *(On HTTP 429)* Machine-readable rate-limit flag |

---

## 3. Endpoints

| Method | Path | Description |
| --- | --- | --- |
| `POST` | `/v1/messages` | Main Anthropic Messages API (`stream: true` SSE or `stream: false` JSON) |
| `POST` | `/v1/messages/count_tokens` | Fast local input token estimation |
| `GET` | `/v1/models` | List available models |
| `GET` | `/v1/models/{model_id}` | Get metadata for a specific model |
| `POST` | `/v1/messages/batches` | Create an async Message Batch |
| `GET` | `/v1/messages/batches` | List batches |
| `GET` | `/v1/messages/batches/{id}` | Poll batch status |
| `GET` | `/v1/messages/batches/{id}/results` | Fetch NDJSON batch results |
| `POST` | `/v1/messages/batches/{id}/cancel` | Cancel an in-progress batch |
| `DELETE` | `/v1/messages/batches/{id}` | Delete a batch |
| `POST` | `/v1/complete` | Legacy Anthropic text completions |
| `GET` | `/health` | Liveness check (no auth required) |
| `GET` | `/ready` | Readiness check — verifies `agy acp` subprocess is warm (no auth required) |
| `GET` | `/v1/bridge/stats` | Aggregate requests, tokens, cache hit stats, and uptime |
| `GET` | `/v1/bridge/sessions` | Inspect cached ACP sessions |
| `DELETE` | `/v1/bridge/sessions/{id}` | Close and evict a cached session |

---

## 4. Handling Rate Limits (`429`) & Errors

`agy-bridge` translates both JSON-RPC errors and upstream plain-text `429 RESOURCE_EXHAUSTED` / quota errors from `agy` into standard Anthropic errors — it will **never** return a raw quota error disguised as a normal assistant reply, and will **never** corrupt your cached session history.

### Error Status Codes

| HTTP Status | `error.type` | When it happens |
| --- | --- | --- |
| `400` | `invalid_request_error` | Malformed JSON, empty `messages`, unsupported media MIME |
| `401` | `authentication_error` | Wrong `AGY_BRIDGE_API_KEY`, or `agy` CLI is not signed in |
| `404` | `not_found_error` | Unknown model ID or batch ID |
| `429` | `rate_limit_error` | Upstream quota / rate limit reached (`Retry-After` + `x-agy-rate-limited: true`) |
| `500` | `api_error` | Unexpected upstream ACP error |
| `503` | `overloaded_error` | Request timeout or server shutting down |

### Non-Streaming (`stream: false`) Rate-Limit Response

```http
HTTP/1.1 429 Too Many Requests
content-type: application/json
retry-after: 60
x-agy-rate-limited: true
x-agy-model: gemini-4-neon-high
```
```json
{
  "type": "error",
  "error": {
    "type": "rate_limit_error",
    "message": "API error: transport error (ResourceExhausted, HTTP 429): ..."
  }
}
```

### Streaming (`stream: true`) Rate-Limit Event

If a rate limit happens mid-stream after SSE headers are already sent, `agy-bridge` emits a standard Anthropic SSE `error` event (no fake `content_block_delta`):

```text
event: error
data: {"type":"error","error":{"type":"rate_limit_error","message":"..."}}
```

---

## 5. Code Examples

### TypeScript (`@anthropic-ai/sdk`)

```ts
import Anthropic from "@anthropic-ai/sdk";

const client = new Anthropic({
  baseURL: "https://ai.yourdomain.com", // or "http://127.0.0.1:8080"
  apiKey: process.env.AGY_BRIDGE_API_KEY || "local-agy-bridge",
  maxRetries: 3, // SDK automatically retries HTTP 429 using Retry-After!
});

// Non-streaming with response headers
const { data: msg, response } = await client.messages
  .create({
    model: "claude-sonnet-5-5",
    max_tokens: 1024,
    system: "You are a concise Rust engineer.",
    messages: [{ role: "user", content: "Explain Pin<Box<T>> in 3 bullet points." }],
  })
  .withResponse();

console.log("Actual model:", response.headers.get("x-agy-model"));
console.log("Cache reused:", response.headers.get("x-agy-session-reused"));
console.log("Cached read tokens:", msg.usage.cache_read_input_tokens ?? 0);
console.log(msg.content);
```

**TypeScript streaming + error handling:**

```ts
const stream = client.messages.stream({
  model: "claude-opus-5-5",
  max_tokens: 4096,
  thinking: { type: "enabled", budget_tokens: 8192 },
  messages: [{ role: "user", content: "Design a lock-free ring buffer." }],
});

stream.on("text", (delta) => process.stdout.write(delta));
stream.on("error", (err) => {
  if (err instanceof Anthropic.RateLimitError) {
    console.error("Rate limited — back off and retry:", err.message);
  } else {
    console.error("Stream error:", err);
  }
});

await stream.finalMessage();
```

### Rust (`reqwest`)

```rust
use reqwest::StatusCode;
use serde_json::{Value, json};
use std::time::Duration;

async fn ask_with_retry(client: &reqwest::Client, base_url: &str, api_key: &str, prompt: &str) -> anyhow::Result<Value> {
    let body = json!({
        "model": "claude-sonnet-5-5",
        "max_tokens": 1024,
        "stream": false,
        "messages": [{ "role": "user", "content": prompt }]
    });

    for attempt in 1..=3 {
        let resp = client
            .post(format!("{base_url}/v1/messages"))
            .header("x-api-key", api_key)
            .header("anthropic-version", "2023-06-01")
            .json(&body)
            .send()
            .await?;

        if resp.status() == StatusCode::TOO_MANY_REQUESTS {
            let wait_secs = resp
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u64>().ok())
                .unwrap_or(60);
            eprintln!("Hit rate limit (attempt {attempt}), waiting {wait_secs}s...");
            tokio::time::sleep(Duration::from_secs(wait_secs)).await;
            continue;
        }

        let model = resp
            .headers()
            .get("x-agy-model")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("unknown")
            .to_string();
        let reused = resp
            .headers()
            .get("x-agy-session-reused")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("false")
            .to_string();

        let json: Value = resp.error_for_status()?.json().await?;
        println!("model={model} session_reused={reused}");
        return Ok(json);
    }

    anyhow::bail!("Exceeded retries after 429 rate limits")
}
```

### Python (`anthropic` SDK)

```python
import anthropic

client = anthropic.Anthropic(
    base_url="https://ai.yourdomain.com",
    api_key="sk-agy-your-secret-key",
    max_retries=3,
)

msg = client.messages.create(
    model="claude-opus-5-5",
    max_tokens=1024,
    messages=[{"role": "user", "content": "Hello from Python!"}],
)
print(msg.content[0].text)
```

### `curl` — Live Web Search, Vision & Tool Use

**Live Web Search** (executes natively via `agy`'s built-in search):

```bash
curl -s https://ai.yourdomain.com/v1/messages \
  -H "content-type: application/json" \
  -H "x-api-key: sk-agy-your-secret-key" \
  -H "anthropic-version: 2023-06-01" \
  -d '{
    "model": "claude-sonnet-5-5",
    "max_tokens": 1024,
    "tools": [{"type": "web_search_20250305", "name": "web_search"}],
    "messages": [{"role": "user", "content": "Latest stable Rust release version?"}]
  }'
```

**Image / Vision** (`base64` or `url`):

```bash
curl -s https://ai.yourdomain.com/v1/messages \
  -H "content-type: application/json" \
  -H "x-api-key: sk-agy-your-secret-key" \
  -H "anthropic-version: 2023-06-01" \
  -d '{
    "model": "claude-sonnet-5-5",
    "max_tokens": 512,
    "messages": [{
      "role": "user",
      "content": [
        {"type": "image", "source": {"type": "url", "url": "https://example.com/diagram.png"}},
        {"type": "text", "text": "What is in this image?"}
      ]
    }]
  }'
```

---

## 6. Account Quota & Grafana / Prometheus Monitoring (`GET /usage`, `GET /metrics`)

`agy-bridge` exposes dedicated non-Anthropic monitoring endpoints backed by `agy usage --json` + live SQLite bridge telemetry. Both endpoints respect `AGY_BRIDGE_API_KEY` (`Authorization: Bearer ...` or `x-api-key`) and cache quota probes in memory (single-flight, default `AGY_BRIDGE_USAGE_CACHE_SECS=60`) so frequent scrapes never hammer Google's backend.

| Endpoint | Format | Notes |
| --- | --- | --- |
| `GET /usage` *(alias `/v1/bridge/usage`)* | JSON | Full quota groups, flat `buckets` map (easy JSONPath for Grafana Infinity), live countdowns (`reset_in_seconds`), and bridge stats. Pass `?refresh=true` to bypass TTL cache, or `?format=prometheus` for Prometheus text format. |
| `GET /metrics` | Prometheus (`text/plain; version=0.0.4`) | Direct scrape endpoint for Prometheus → Grafana dashboards & alerts. Always returns `200 OK` with `agy_quota_scrape_success 0/1` plus bridge counters. |

### JSON Example (`GET /usage`)

```bash
curl -s https://ai.yourdomain.com/usage \
  -H "Authorization: Bearer sk-agy-your-secret-key"
```

```json
{
  "fetched_at": "2026-12-13T02:50:00Z",
  "cached": false,
  "cache_ttl_seconds": 60,
  "description": "Within each group, models share a weekly limit and a 5-hour limit...",
  "groups": [
    {
      "name": "Gemini Models",
      "description": "Models within this group: Gemini 4 Neon, Gemini 4 Carbon, Gemini Helium, Gemini 4 Hydrogen...",
      "buckets": [
        {
          "id": "gemini-weekly",
          "name": "Weekly Limit Remaining",
          "window": "weekly",
          "remaining_fraction": 0.92488,
          "remaining_percent": 92.49,
          "used_percent": 7.51,
          "reset_time": "2026-12-19T21:57:21Z",
          "reset_timestamp_seconds": 1797717441,
          "reset_in_seconds": 587241,
          "description": "You have used some of your weekly limit..."
        }
      ]
    }
  ],
  "buckets": {
    "gemini-weekly": { "group": "Gemini Models", "window": "weekly", "remaining_fraction": 0.92488, "remaining_percent": 92.49, "used_percent": 7.51, "reset_time": "2026-12-19T21:57:21Z", "reset_timestamp_seconds": 1797717441, "reset_in_seconds": 587241 },
    "gemini-5h": { "group": "Gemini Models", "window": "5h", "remaining_fraction": 0.79528, "remaining_percent": 79.53, "used_percent": 20.47, "reset_time": "2026-12-13T03:29:25Z", "reset_timestamp_seconds": 1797132565, "reset_in_seconds": 2365 },
    "3p-weekly": { "group": "Claude and GPT models", "window": "weekly", "remaining_fraction": 0.60145, "remaining_percent": 60.15, "used_percent": 39.85, "reset_time": "2026-12-18T14:35:01Z", "reset_timestamp_seconds": 1797604501, "reset_in_seconds": 474301 },
    "3p-5h": { "group": "Claude and GPT models", "window": "5h", "remaining_fraction": 0.98005, "remaining_percent": 98.0, "used_percent": 2.0, "reset_time": "2026-12-13T04:06:18Z", "reset_timestamp_seconds": 1797134778, "reset_in_seconds": 4578 }
  },
  "bridge": {
    "uptime_seconds": 3600,
    "agy_alive": true,
    "agy_restarts": 0,
    "total_requests": 420,
    "cache_hit_sessions": 380,
    "active_sessions_stored": 15,
    "cache_savings_ratio": 0.89,
    "total_input_tokens": 1200000,
    "total_output_tokens": 85000,
    "total_cached_read_tokens": 9800000
  }
}
```

### Connect to Prometheus & Grafana

Add a scrape job in `prometheus.yml`:

```yaml
scrape_configs:
  - job_name: agy-bridge
    scrape_interval: 60s
    metrics_path: /metrics
    scheme: https
    authorization:
      type: Bearer
      credentials: "sk-agy-your-secret-key"
    static_configs:
      - targets: ["ai.yourdomain.com"]
```

Ready-to-use **PromQL** queries for Grafana panels & alerts:

- **Quota Remaining % (Stat / Gauge panel):**
  ```promql
  agy_quota_remaining_percent
  ```
- **Alert when 5-hour quota drops below 15%:**
  ```promql
  agy_quota_remaining_percent{window="5h"} < 15
  ```
- **Time until reset (seconds):**
  ```promql
  agy_quota_reset_in_seconds{bucket="gemini-5h"}
  ```
- **KV-Cache Hit Ratio %:**
  ```promql
  agy_bridge_cache_savings_ratio * 100
  ```
- **Token throughput (tokens/sec):**
  ```promql
  rate(agy_bridge_tokens_total[5m])
  ```

*(Using Grafana **Infinity / JSON** datasource without Prometheus? Point it at `GET https://ai.yourdomain.com/usage` and query `$.buckets["gemini-5h"].remaining_percent`, `$.buckets["3p-5h"].remaining_percent`, or `$.groups[*].buckets[*]`.)*

---

## 7. Getting 85–95%+ KV-Cache Hits in Your App

`agy-bridge` automatically hashes your conversation prefix and sends **only the new delta message** to the warm ACP session. To maximize cache hits in your own app:

1. **Keep `system` stable** across turns in the same conversation (don't inject changing timestamps like `Current time: 10:23:14` into `system` on every turn).
2. **Keep `tools` definitions stable** across turns in the same conversation.
3. **Pass the full prior `messages` array** just like standard Anthropic API calls — `agy-bridge` matches the prefix automatically and sends only the new user turn.
4. **Verify cache reuse** by checking the `x-agy-session-reused: true` response header and `usage.cache_read_input_tokens` in the JSON response (or inspect `GET /v1/bridge/stats`).

---

## Related Docs

- **Overview & Claude Desktop / Claude Code setup**: [README.md](README.md) · [README.ru.md](README.ru.md)
- **Architecture & internals**: [TECHNICAL.md](TECHNICAL.md)
- **All environment variables**: [.env.example](.env.example)
