use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::TcpListener;

use agy_bridge::acp::client::AcpSupervisor;
use agy_bridge::bridge::BridgeEngine;
use agy_bridge::config::Config;
use agy_bridge::mcp::McpRegistry;
use agy_bridge::server::build_router;
use agy_bridge::store::Store;

fn mock_acp_binary() -> PathBuf {
    let bin_name = if cfg!(windows) {
        "mock_acp.exe"
    } else {
        "mock_acp"
    };

    // Walk up from current_exe() — handles both classic `target/debug/deps/...`
    // and newer Cargo build-dir layouts like `target/debug/build/<pkg>/<hash>/out/...`
    if let Ok(exe) = std::env::current_exe() {
        for ancestor in exe.ancestors().skip(1) {
            let candidate = ancestor.join("examples").join(bin_name);
            if candidate.exists() {
                return candidate;
            }
        }
    }

    // Fallback to CARGO_TARGET_DIR or <CARGO_MANIFEST_DIR>/target
    let target_dir = std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target"));
    let fallback = target_dir.join("debug").join("examples").join(bin_name);
    assert!(
        fallback.exists(),
        "mock_acp example binary not found at {}. Run `cargo build --example mock_acp` first.",
        fallback.display()
    );
    fallback
}

struct TestServer {
    base_url: String,
    client: reqwest::Client,
    _dir: TempDir,
    acp: Arc<AcpSupervisor>,
}

impl TestServer {
    async fn start(api_key: Option<String>) -> Self {
        Self::start_with_proxy(api_key, None, None).await
    }

    async fn start_with_proxy(
        api_key: Option<String>,
        agy_proxy: Option<String>,
        agy_no_proxy: Option<String>,
    ) -> Self {
        let dir = TempDir::new().unwrap();
        let bin = mock_acp_binary();

        let config = Arc::new(Config {
            host: "127.0.0.1".to_string(),
            port: 0,
            api_key,
            agy_bin: bin.to_string_lossy().to_string(),
            agy_app_data_dir: "agy-bridge-test".to_string(),
            agy_extra_args: vec!["--mock".to_string()],
            agy_proxy: agy_proxy.clone(),
            agy_no_proxy: agy_no_proxy.clone(),
            data_dir: dir.path().to_path_buf(),
            default_model: "claude-sonnet-5-5-medium".to_string(),
            model_map: HashMap::new(),
            expose_all_models: false,
            max_input_tokens: 200_000,
            allow_builtin_tools: false,
            session_idle_ttl: Duration::from_secs(300),
            tool_timeout: Duration::from_secs(30),
            max_concurrency: 8,
            sse_ping_interval: Duration::from_secs(5),
            max_body_bytes: 10 * 1024 * 1024,
            request_timeout: Some(Duration::from_secs(30)),
            usage_cache_ttl: Duration::from_secs(60),
            check_updates: false,
        });

        let store = Arc::new(Store::open(&config.db_path()).unwrap());
        let acp = Arc::new(
            AcpSupervisor::new(
                config.agy_bin.clone(),
                config.agy_app_data_dir.clone(),
                config.agy_extra_args.clone(),
                config.workspace_dir(),
                config.allow_builtin_tools,
            )
            .with_proxy(agy_proxy, agy_no_proxy),
        );
        acp.ensure_started().await.unwrap();

        let mcp = Arc::new(McpRegistry::new(config.tool_timeout));
        let engine = Arc::new(BridgeEngine::new(config, acp.clone(), mcp, store));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        engine.set_internal_port(addr.port()).await;

        let router = build_router(engine);
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        Self {
            base_url: format!("http://{addr}"),
            client: reqwest::Client::builder().no_proxy().build().unwrap(),
            _dir: dir,
            acp,
        }
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        let acp = self.acp.clone();
        tokio::spawn(async move {
            acp.shutdown().await;
        });
    }
}

#[tokio::test]
async fn test_health_models_count_tokens_and_auth() {
    let srv = TestServer::start(Some("secret-key".to_string())).await;

    // Health is public
    let h: Value = srv
        .client
        .get(format!("{}/health", srv.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(h["status"], "ok");
    assert_eq!(h["agy_alive"], true);

    // Missing API key -> 401 Anthropic error
    let unauth = srv
        .client
        .get(format!("{}/v1/models", srv.base_url))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), 401);
    let err_body: Value = unauth.json().await.unwrap();
    assert_eq!(err_body["type"], "error");
    assert_eq!(err_body["error"]["type"], "authentication_error");

    // Valid x-api-key -> GET /v1/models
    let models: Value = srv
        .client
        .get(format!("{}/v1/models", srv.base_url))
        .header("x-api-key", "secret-key")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let model_ids: Vec<&str> = models["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].as_str().unwrap())
        .collect();
    assert_eq!(
        model_ids,
        vec![
            "claude-fable-5-2",
            "claude-opus-5-5",
            "claude-sonnet-5-5",
            "claude-haiku-5-5",
            "claude-gemini-4-carbon",
            "claude-gemini-4-neon",
        ]
    );

    // GET /v1/models/{id} (works for both compact and legacy aliases!)
    let m: Value = srv
        .client
        .get(format!("{}/v1/models/claude-fable-5-2", srv.base_url))
        .header("Authorization", "Bearer secret-key")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(m["id"], "claude-fable-5-2");

    // POST /v1/messages/count_tokens
    let cnt: Value = srv
        .client
        .post(format!("{}/v1/messages/count_tokens", srv.base_url))
        .header("x-api-key", "secret-key")
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "system": "Be concise.",
            "messages": [{"role": "user", "content": "Hello world!"}]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(cnt["input_tokens"].as_u64().unwrap() > 10);
}

#[tokio::test]
async fn test_multi_turn_session_reuse_and_cache_savings() {
    let srv = TestServer::start(None).await;

    // Turn 1
    let r1: Value = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 256,
            "system": "PIRATE_MODE",
            "messages": [{"role": "user", "content": "Secret is MANGO"}]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let reply1 = r1["content"][0]["text"].as_str().unwrap().to_string();
    assert!(
        reply1.contains("Ahoy! Turn 1:"),
        "unexpected reply1: {reply1}"
    );

    // Turn 2 with full history -> MUST reuse warm ACP session & send delta only!
    let r2: Value = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 256,
            "system": "PIRATE_MODE",
            "messages": [
                {"role": "user", "content": "Secret is MANGO"},
                {"role": "assistant", "content": reply1},
                {"role": "user", "content": "RECALL_PREV"}
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let reply2 = r2["content"][0]["text"].as_str().unwrap();
    assert!(
        reply2.contains("Turn=2") && reply2.contains("Secret is MANGO"),
        "expected reused session Turn=2, got: {reply2}"
    );
    assert_eq!(r2["usage"]["cache_read_input_tokens"], 9000);

    // Verify bridge stats report 1 reused session!
    let stats: Value = srv
        .client
        .get(format!("{}/v1/bridge/stats", srv.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stats["stats"]["total_requests"], 2);
    assert_eq!(stats["stats"]["cache_hit_sessions"], 1);
}

#[tokio::test]
async fn test_sse_streaming_with_thinking_and_stop_sequence() {
    let srv = TestServer::start(None).await;

    let resp = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 256,
            "stream": true,
            "thinking": {"type": "enabled", "budget_tokens": 4096},
            "stop_sequences": ["END_HERE"],
            "messages": [{"role": "user", "content": "STOP_TEST"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.unwrap();

    // Reconstruct streamed text from SSE text_delta events
    let streamed_text: String = body
        .lines()
        .filter_map(|l| l.strip_prefix("data: "))
        .filter_map(|d| serde_json::from_str::<Value>(d).ok())
        .filter_map(|v| {
            if v["type"] == "content_block_delta" && v["delta"]["type"] == "text_delta" {
                v["delta"]["text"].as_str().map(|s| s.to_string())
            } else {
                None
            }
        })
        .collect();

    assert!(
        body.contains("event: message_start"),
        "missing message_start: {body}"
    );
    assert!(
        body.contains("\"type\":\"thinking_delta\""),
        "missing thinking_delta: {body}"
    );
    assert!(
        body.contains("\"type\":\"signature_delta\""),
        "missing signature_delta: {body}"
    );
    assert!(
        body.contains("\"type\":\"text_delta\""),
        "missing text_delta: {body}"
    );
    assert_eq!(
        streamed_text, "Alpha Beta ",
        "unexpected streamed text: {streamed_text}"
    );
    assert!(
        !body.contains("Gamma Delta"),
        "leaked text after stop sequence: {body}"
    );
    assert!(
        body.contains("\"stop_reason\":\"stop_sequence\""),
        "wrong stop_reason: {body}"
    );
    assert!(
        body.contains("\"stop_sequence\":\"END_HERE\""),
        "missing stop_sequence value: {body}"
    );
    assert!(
        body.contains("event: message_stop"),
        "missing message_stop: {body}"
    );
}

#[tokio::test]
async fn test_images_and_documents() {
    let srv = TestServer::start(None).await;

    let red_png = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8DwHwAFBQIAX8jx0gAAAABJRU5ErkJggg==";
    let r_img: Value = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 128,
            "messages": [{
                "role": "user",
                "content": [
                    {"type": "text", "text": "Describe"},
                    {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": red_png}}
                ]
            }]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        r_img["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("Saw 1 image(s)")
    );

    let r_doc: Value = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 128,
            "messages": [{
                "role": "user",
                "content": [
                    {"type": "text", "text": "Read doc"},
                    {"type": "document", "title": "notes", "source": {"type": "text", "media_type": "text/plain", "data": "HELLO_DOC"}}
                ]
            }]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        r_doc["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("HELLO_DOC")
    );
}

#[tokio::test]
async fn test_native_mcp_tool_use_and_tool_result_suspension() {
    let srv = TestServer::start(None).await;

    let tools = json!([{
        "name": "get_weather",
        "description": "Get weather for a city",
        "input_schema": {
            "type": "object",
            "properties": { "city": { "type": "string" } },
            "required": ["city"]
        }
    }]);

    // Turn 1: model invokes MCP tool -> bridge suspends turn and returns Anthropic tool_use!
    let r1: Value = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 256,
            "tools": tools,
            "messages": [{"role": "user", "content": "USE_TOOL:get_weather"}]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    assert_eq!(
        r1["stop_reason"], "tool_use",
        "expected tool_use stop_reason: {r1}"
    );
    let tool_block = r1["content"]
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["type"] == "tool_use")
        .expect("missing tool_use content block");
    let tool_use_id = tool_block["id"].as_str().unwrap().to_string();
    assert_eq!(tool_block["name"], "get_weather");
    assert_eq!(tool_block["input"]["city"], "Tokyo");

    // Turn 2: client returns tool_result -> bridge resumes exact suspended ACP turn!
    let r2: Value = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 256,
            "tools": tools,
            "messages": [
                {"role": "user", "content": "USE_TOOL:get_weather"},
                {"role": "assistant", "content": [tool_block]},
                {"role": "user", "content": [{
                    "type": "tool_result",
                    "tool_use_id": tool_use_id,
                    "content": "Sunny 24C"
                }]}
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    assert_eq!(r2["stop_reason"], "end_turn", "unexpected r2: {r2}");
    let txt = r2["content"][0]["text"].as_str().unwrap();
    assert!(
        txt.contains("Sunny 24C"),
        "expected tool result in reply: {txt}"
    );
}

#[tokio::test]
async fn test_crash_recovery_and_batches_and_legacy_complete() {
    let srv = TestServer::start(None).await;

    // 1. Trigger mock_acp crash -> request fails cleanly
    let crashed = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 64,
            "messages": [{"role": "user", "content": "TRIGGER_CRASH"}]
        }))
        .send()
        .await
        .unwrap();
    assert!(crashed.status().is_server_error());

    // 2. Next request MUST automatically respawn mock_acp and succeed!
    let recovered: Value = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "max_tokens": 64,
            "messages": [{"role": "user", "content": "Back online?"}]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        recovered["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("Back online?")
    );
    assert!(srv.acp.restart_count() >= 1);

    // 3. Legacy POST /v1/complete
    let legacy: Value = srv
        .client
        .post(format!("{}/v1/complete", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-4-6",
            "prompt": "Hello legacy",
            "max_tokens_to_sample": 64
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(legacy["type"], "completion");
    assert!(
        legacy["completion"]
            .as_str()
            .unwrap()
            .contains("Hello legacy")
    );

    // 4. Message Batches API end-to-end
    let batch: Value = srv
        .client
        .post(format!("{}/v1/messages/batches", srv.base_url))
        .json(&json!({
            "requests": [
                {
                    "custom_id": "item-1",
                    "params": {
                        "model": "claude-haiku-4-5",
                        "max_tokens": 64,
                        "messages": [{"role": "user", "content": "Batch One"}]
                    }
                },
                {
                    "custom_id": "item-2",
                    "params": {
                        "model": "claude-haiku-4-5",
                        "max_tokens": 64,
                        "messages": [{"role": "user", "content": "Batch Two"}]
                    }
                }
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let batch_id = batch["id"].as_str().unwrap().to_string();

    // Poll until ended
    for _ in 0..40 {
        let status: Value = srv
            .client
            .get(format!("{}/v1/messages/batches/{batch_id}", srv.base_url))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if status["processing_status"] == "ended" {
            assert_eq!(status["request_counts"]["succeeded"], 2);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let jsonl = srv
        .client
        .get(format!(
            "{}/v1/messages/batches/{batch_id}/results",
            srv.base_url
        ))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let lines: Vec<Value> = jsonl
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["custom_id"], "item-1");
    assert_eq!(lines[0]["result"]["type"], "succeeded");
    assert_eq!(lines[1]["custom_id"], "item-2");
    assert_eq!(lines[1]["result"]["type"], "succeeded");
}

#[tokio::test]
async fn test_rate_limit_detection_headers_and_sse_error() {
    let srv = TestServer::start(None).await;

    // 1. Normal non-streaming response carries diagnostic x-agy-* headers
    let ok_resp = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-5-5",
            "max_tokens": 64,
            "stream": false,
            "messages": [{"role": "user", "content": "Hello headers"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), 200);
    assert!(ok_resp.headers().get("x-agy-model").is_some());
    assert!(ok_resp.headers().get("x-agy-session-id").is_some());
    assert_eq!(
        ok_resp
            .headers()
            .get("x-agy-session-reused")
            .unwrap()
            .to_str()
            .unwrap(),
        "false"
    );

    // 2. Upstream textual 429 on non-streaming becomes real HTTP 429 + Retry-After + rate_limit_error
    let rl_resp = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-5-5",
            "max_tokens": 64,
            "stream": false,
            "messages": [{"role": "user", "content": "TRIGGER_RATE_LIMIT"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(rl_resp.status(), 429);
    assert_eq!(
        rl_resp
            .headers()
            .get("retry-after")
            .unwrap()
            .to_str()
            .unwrap(),
        "45"
    );
    assert_eq!(
        rl_resp
            .headers()
            .get("x-agy-rate-limited")
            .unwrap()
            .to_str()
            .unwrap(),
        "true"
    );
    assert!(rl_resp.headers().get("x-agy-model").is_some());
    let rl_body: Value = rl_resp.json().await.unwrap();
    assert_eq!(rl_body["type"], "error");
    assert_eq!(rl_body["error"]["type"], "rate_limit_error");

    // 3. Upstream textual 429 on streaming emits Anthropic SSE `event: error` with rate_limit_error
    let sse_resp = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-5-5",
            "max_tokens": 64,
            "stream": true,
            "messages": [{"role": "user", "content": "TRIGGER_RATE_LIMIT"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), 200);
    assert!(sse_resp.headers().get("x-agy-model").is_some());
    let sse_text = sse_resp.text().await.unwrap();
    assert!(
        sse_text.contains("event: error") && sse_text.contains("\"rate_limit_error\""),
        "Expected SSE rate_limit_error event, got:\n{sse_text}"
    );
    assert!(
        !sse_text.contains("content_block_delta"),
        "Rate-limit text must not be emitted as normal assistant text_delta:\n{sse_text}"
    );
}

#[tokio::test]
async fn test_usage_json_and_prometheus_metrics() {
    let srv = TestServer::start(Some("secret-metrics-key".to_string())).await;

    // 1. Auth enforced on /usage and /metrics when AGY_BRIDGE_API_KEY is configured
    let unauth = srv
        .client
        .get(format!("{}/usage", srv.base_url))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), 401);

    // 2. First GET /usage returns fresh JSON with groups, flat buckets, and bridge stats
    let r1 = srv
        .client
        .get(format!("{}/usage", srv.base_url))
        .header("authorization", "Bearer secret-metrics-key")
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);
    let b1: Value = r1.json().await.unwrap();
    assert_eq!(b1["cached"], false);
    assert_eq!(b1["cache_ttl_seconds"], 60);
    assert_eq!(b1["groups"].as_array().unwrap().len(), 2);
    assert_eq!(b1["buckets"]["gemini-weekly"]["remaining_percent"], 92.5);
    assert_eq!(b1["buckets"]["gemini-5h"]["remaining_percent"], 80.0);
    assert_eq!(b1["buckets"]["3p-5h"]["remaining_percent"], 98.0);
    assert_eq!(b1["bridge"]["agy_alive"], true);

    // 3. Second GET /usage hits TTL cache
    let r2 = srv
        .client
        .get(format!("{}/v1/bridge/usage", srv.base_url))
        .header("x-api-key", "secret-metrics-key")
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 200);
    let b2: Value = r2.json().await.unwrap();
    assert_eq!(b2["cached"], true);

    // 4. ?refresh=true bypasses cache
    let r3 = srv
        .client
        .get(format!("{}/usage?refresh=true", srv.base_url))
        .header("x-api-key", "secret-metrics-key")
        .send()
        .await
        .unwrap();
    assert_eq!(r3.status(), 200);
    let b3: Value = r3.json().await.unwrap();
    assert_eq!(b3["cached"], false);

    // 5. GET /metrics and GET /usage?format=prometheus return Prometheus exposition format
    let prom_resp = srv
        .client
        .get(format!("{}/metrics", srv.base_url))
        .header("authorization", "Bearer secret-metrics-key")
        .send()
        .await
        .unwrap();
    assert_eq!(prom_resp.status(), 200);
    assert!(
        prom_resp
            .headers()
            .get("content-type")
            .unwrap()
            .to_str()
            .unwrap()
            .contains("text/plain")
    );
    let prom = prom_resp.text().await.unwrap();
    assert!(prom.contains("agy_quota_scrape_success 1"));
    assert!(prom.contains(
        r#"agy_quota_remaining_percent{group="Gemini Models",bucket="gemini-5h",window="5h"} 80.00"#
    ));
    assert!(prom.contains("agy_bridge_up 1"));

    let prom_alias = srv
        .client
        .get(format!("{}/usage?format=prometheus", srv.base_url))
        .header("x-api-key", "secret-metrics-key")
        .send()
        .await
        .unwrap();
    assert_eq!(prom_alias.status(), 200);
    let prom_alias_text = prom_alias.text().await.unwrap();
    assert!(prom_alias_text.contains("agy_quota_remaining_ratio{"));
}

#[tokio::test]
async fn test_ephemeral_suggestion_mode_forks_without_poisoning_parent_session() {
    let srv = TestServer::start(None).await;

    // 1. Turn 1 establishes warm parent session S1
    let r1 = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-5-5",
            "max_tokens": 256,
            "system": "You are Claude Code.",
            "messages": [{"role": "user", "content": "Hello, check my project"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);
    let s1 = r1
        .headers()
        .get("x-agy-session-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert_eq!(
        r1.headers()
            .get("x-agy-session-reused")
            .unwrap()
            .to_str()
            .unwrap(),
        "false"
    );
    let b1: Value = r1.json().await.unwrap();
    let reply1 = b1["content"][0]["text"].as_str().unwrap().to_string();

    // 2. Claude Desktop fires automatic `[SUGGESTION MODE]` on top of Turn 1
    let r_sug = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-5-5",
            "max_tokens": 64,
            "system": "You are Claude Code.",
            "messages": [
                {"role": "user", "content": "Hello, check my project"},
                {"role": "assistant", "content": reply1},
                {"role": "user", "content": "[SUGGESTION MODE: Suggest what the user might naturally type next into Claude Code.]"}
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_sug.status(), 200);
    let s_fork = r_sug
        .headers()
        .get("x-agy-session-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert_ne!(
        s_fork, s1,
        "Suggestion mode must run on a forked session, not mutate parent"
    );
    assert_eq!(
        r_sug
            .headers()
            .get("x-agy-session-reused")
            .unwrap()
            .to_str()
            .unwrap(),
        "true"
    );

    // 3. Real follow-up user turn on top of Turn 1 MUST still reuse S1 (zero cold start!)
    let r2 = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-5-5",
            "max_tokens": 256,
            "system": "You are Claude Code.",
            "messages": [
                {"role": "user", "content": "Hello, check my project"},
                {"role": "assistant", "content": reply1},
                {"role": "user", "content": "Now run the tests"}
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 200);
    let s2 = r2
        .headers()
        .get("x-agy-session-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert_eq!(
        s2, s1,
        "Real follow-up turn must reuse original warm parent session S1"
    );
    assert_eq!(
        r2.headers()
            .get("x-agy-session-reused")
            .unwrap()
            .to_str()
            .unwrap(),
        "true"
    );
}

#[tokio::test]
async fn test_session_memory_tools_ui_thinking_and_compaction_survival() {
    let srv = TestServer::start(None).await;
    let client_tools = json!([
        {
            "name": "Bash",
            "description": "Run shell command",
            "input_schema": {
                "type": "object",
                "properties": { "command": { "type": "string" } },
                "required": ["command"]
            }
        }
    ]);

    // 1. Turn 1: model invokes bridge-native `session_remember` (handled inside bridge, never returned as client tool_use!)
    let r1 = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-5-5",
            "max_tokens": 512,
            "system": "You are Claude Code.",
            "thinking": { "type": "enabled", "budget_tokens": 2048 },
            "tools": client_tools,
            "messages": [{"role": "user", "content": "REMEMBER_NOTE please"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);
    let b1: Value = r1.json().await.unwrap();
    assert_eq!(b1["stop_reason"], "end_turn");
    let content1 = b1["content"].as_array().unwrap();
    let thinking1 = content1
        .iter()
        .find(|b| b["type"] == "thinking")
        .and_then(|b| b["thinking"].as_str())
        .unwrap_or("");
    let text1 = content1
        .iter()
        .find(|b| b["type"] == "text")
        .and_then(|b| b["text"].as_str())
        .unwrap_or("");
    assert!(
        thinking1.contains("[Session note saved: cleanup_worktree"),
        "UI thinking must show saved session note, got: {thinking1}"
    );
    assert!(
        text1.contains("Saved session-only note [cleanup_worktree]"),
        "Tool result returned inside bridge, got: {text1}"
    );
    assert!(
        !content1.iter().any(|b| b["type"] == "tool_use"),
        "Bridge-native session_remember must NEVER leak as client tool_use"
    );

    // 2. Turn 2 (warm follow-up): prompt automatically receives `<session_memory_reminders>`
    let r2 = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-5-5",
            "max_tokens": 512,
            "system": "You are Claude Code.",
            "tools": client_tools,
            "messages": [
                {"role": "user", "content": "REMEMBER_NOTE please"},
                {"role": "assistant", "content": text1},
                {"role": "user", "content": "What is next?"}
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 200);
    let b2: Value = r2.json().await.unwrap();
    let text2 = b2["content"][0]["text"].as_str().unwrap();
    assert!(
        text2.contains("<session_memory_reminders>")
            && text2.contains("[cleanup_worktree]: Delete /tmp/wt-44 after merging PR #44"),
        "Warm follow-up must inject active session notes, got: {text2}"
    );

    // 3. Turn 3: Claude Desktop runs `/compact` (different system prompt + tools: [])
    let r_compact = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-5-5",
            "max_tokens": 1024,
            "system": "You are a helpful AI assistant tasked with summarizing conversations.",
            "messages": [
                {"role": "user", "content": "REMEMBER_NOTE please"},
                {"role": "assistant", "content": text1},
                {"role": "user", "content": "What is next?"},
                {"role": "assistant", "content": text2},
                {"role": "user", "content": "Your task is to create a detailed summary of the conversation so far. Wrap scratchpad in <analysis> and final summary in <summary>."}
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_compact.status(), 200);
    let b_compact: Value = r_compact.json().await.unwrap();
    let compact_raw = b_compact["content"][0]["text"].as_str().unwrap();
    assert!(
        compact_raw.contains("saw_reminders=true"),
        "Compaction prompt must also see active session notes, got: {compact_raw}"
    );
    // Simulate Claude Code stripping <analysis> and extracting <summary> body into continued messages[0]
    let summary_body = compact_raw
        .split("<summary>")
        .nth(1)
        .unwrap()
        .split("</summary>")
        .next()
        .unwrap()
        .trim();

    // 4. Turn 4: Post-compaction continuation chat MUST inherit `[cleanup_worktree]`, show it in UI Thinking, and allow `session_forget`!
    let continued_prompt = format!(
        "This session is being continued from a previous conversation that ran out of context. The summary below covers the earlier portion of the conversation.\n\nSummary:\n{summary_body}\n\nFORGET_NOTE now that cleanup is done"
    );
    let r4 = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-5-5",
            "max_tokens": 512,
            "system": "You are Claude Code.",
            "thinking": { "type": "enabled", "budget_tokens": 2048 },
            "tools": client_tools,
            "messages": [{"role": "user", "content": continued_prompt}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r4.status(), 200);
    let b4: Value = r4.json().await.unwrap();
    let content4 = b4["content"].as_array().unwrap();
    let thinking4 = content4
        .iter()
        .find(|b| b["type"] == "thinking")
        .and_then(|b| b["thinking"].as_str())
        .unwrap_or("");
    let text4 = content4
        .iter()
        .find(|b| b["type"] == "text")
        .and_then(|b| b["text"].as_str())
        .unwrap_or("");
    assert!(
        thinking4.contains("[Session notes restored after compaction: cleanup_worktree]"),
        "UI thinking must show restored note after compaction, got: {thinking4}"
    );
    assert!(
        thinking4.contains("[Session note forgotten: cleanup_worktree]"),
        "UI thinking must show forgotten note, got: {thinking4}"
    );
    assert!(
        text4.contains("Removed session note [cleanup_worktree]")
            && text4.contains("PromptHadReminder=true"),
        "Post-compaction turn must receive reminder and successfully forget it, got: {text4}"
    );

    // 5. Turn 5 (next turn on post-compaction session after forget): NO reminders injected
    let r5 = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-5-5",
            "max_tokens": 512,
            "system": "You are Claude Code.",
            "tools": client_tools,
            "messages": [
                {"role": "user", "content": continued_prompt},
                {"role": "assistant", "content": text4},
                {"role": "user", "content": "All done?"}
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r5.status(), 200);
    let b5: Value = r5.json().await.unwrap();
    let text5 = b5["content"][0]["text"].as_str().unwrap();
    assert!(
        !text5.contains("<session_memory_reminders>"),
        "Forgotten note must not be injected on subsequent turns, got: {text5}"
    );

    // 6. Brand new unrelated chat must NEVER inherit any notes from the compacted session
    let r_new = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-5-5",
            "max_tokens": 256,
            "system": "You are Claude Code.",
            "tools": client_tools,
            "messages": [{"role": "user", "content": "Brand new chat about something completely unrelated"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_new.status(), 200);
    let b_new: Value = r_new.json().await.unwrap();
    let text_new = b_new["content"][0]["text"].as_str().unwrap();
    assert!(
        !text_new.contains("<session_memory_reminders>"),
        "Session notes must NEVER leak into a new unrelated chat, got: {text_new}"
    );
}

#[tokio::test]
async fn test_agy_proxy_env_propagates_with_loopback_bypass() {
    let srv = TestServer::start_with_proxy(
        None,
        Some("socks5://user:pass@127.0.0.1:1080".to_string()),
        Some("corp.local,internal.net".to_string()),
    )
    .await;

    let resp = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-5-5",
            "max_tokens": 256,
            "messages": [{"role": "user", "content": "PRINT_PROXY_ENV"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    let txt = body["content"][0]["text"].as_str().unwrap();
    assert!(
        txt.contains("HTTP_PROXY=socks5://user:pass@127.0.0.1:1080"),
        "Expected HTTP_PROXY on agy subprocess, got: {txt}"
    );
    assert!(
        txt.contains("HTTPS_PROXY=socks5://user:pass@127.0.0.1:1080"),
        "Expected HTTPS_PROXY on agy subprocess, got: {txt}"
    );
    assert!(
        txt.contains("ALL_PROXY=socks5://user:pass@127.0.0.1:1080"),
        "Expected ALL_PROXY on agy subprocess, got: {txt}"
    );
    assert!(
        txt.contains("corp.local")
            && txt.contains("internal.net")
            && txt.contains("127.0.0.1")
            && txt.contains("localhost")
            && txt.contains("::1"),
        "Expected NO_PROXY to include custom hosts + loopback bypass, got: {txt}"
    );
}

#[tokio::test]
async fn test_upstream_agy_compaction_restores_system_and_memory_cross_turn_and_mid_turn() {
    let srv = TestServer::start(None).await;
    let tools = json!([{
        "name": "get_weather",
        "description": "Get weather for a city",
        "input_schema": {
            "type": "object",
            "properties": { "city": { "type": "string" } },
            "required": ["city"]
        }
    }]);
    let sys_prompt = "You are Claude Code. RULE_FROM_SYSTEM: Never skip cargo test.";
    let turn0_user = "<system-reminder>Contents of MEMORY.md: RULE_FROM_MEMORY: Always preserve user preferences.</system-reminder>\nSIMULATE_HIGH_CONTEXT start task";

    // Turn 1: establishes session at 450k / 500k context (approaching compaction!)
    let r1: Value = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-5-5",
            "max_tokens": 512,
            "system": sys_prompt,
            "thinking": { "type": "enabled", "budget_tokens": 2048 },
            "tools": tools,
            "messages": [{"role": "user", "content": turn0_user}]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let text1 = r1["content"]
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["type"] == "text")
        .and_then(|b| b["text"].as_str())
        .unwrap()
        .to_string();

    // Turn 2: warm reuse at 450k / 500k (>= 85%) -> MUST proactively refresh instructions & memory!
    // Also simulates `agy` auto-compacting down to 55k during Turn 2!
    let r2: Value = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-5-5",
            "max_tokens": 512,
            "system": sys_prompt,
            "thinking": { "type": "enabled", "budget_tokens": 2048 },
            "tools": tools,
            "messages": [
                {"role": "user", "content": turn0_user},
                {"role": "assistant", "content": text1},
                {"role": "user", "content": "SIMULATE_AGY_COMPACT keep going"}
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let content2 = r2["content"].as_array().unwrap();
    let thinking2 = content2
        .iter()
        .find(|b| b["type"] == "thinking")
        .and_then(|b| b["thinking"].as_str())
        .unwrap_or("");
    let text2 = content2
        .iter()
        .find(|b| b["type"] == "text")
        .and_then(|b| b["text"].as_str())
        .unwrap()
        .to_string();
    assert!(
        thinking2.contains("Proactively refreshed instructions & memory rules"),
        "Expected proactive refresh thinking notice on Turn 2, got: {thinking2}"
    );
    assert!(
        text2.contains("<restored_instructions_and_memory reason=\"approaching_compaction\">")
            && text2.contains("RULE_FROM_SYSTEM")
            && text2.contains("RULE_FROM_MEMORY"),
        "Turn 2 must proactively receive instructions & memory before compaction, got: {text2}"
    );

    // Turn 3: warm reuse right after Turn 2 dropped 450k -> 55k -> MUST restore verbatim post-compaction!
    let r3: Value = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-5-5",
            "max_tokens": 512,
            "system": sys_prompt,
            "thinking": { "type": "enabled", "budget_tokens": 2048 },
            "tools": tools,
            "messages": [
                {"role": "user", "content": turn0_user},
                {"role": "assistant", "content": text1},
                {"role": "user", "content": "SIMULATE_AGY_COMPACT keep going"},
                {"role": "assistant", "content": text2},
                {"role": "user", "content": "Follow up after compaction"}
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let content3 = r3["content"].as_array().unwrap();
    let thinking3 = content3
        .iter()
        .find(|b| b["type"] == "thinking")
        .and_then(|b| b["thinking"].as_str())
        .unwrap_or("");
    let text3 = content3
        .iter()
        .find(|b| b["type"] == "text")
        .and_then(|b| b["text"].as_str())
        .unwrap()
        .to_string();
    assert!(
        thinking3
            .contains("Restored system instructions & memory rules after upstream agy compaction"),
        "Expected post-compaction restore thinking notice on Turn 3, got: {thinking3}"
    );
    assert!(
        text3.contains("<restored_instructions_and_memory reason=\"post_compaction\">")
            && text3.contains("RULE_FROM_SYSTEM")
            && text3.contains("RULE_FROM_MEMORY"),
        "Turn 3 must restore system instructions & memory post-compaction, got: {text3}"
    );

    // Turn 4: normal warm reuse at low context -> NO redundant restoration (KV cache stays clean!)
    // Also bump context back to 450k to set up mid-turn compaction test on Turn 5.
    let r4: Value = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-5-5",
            "max_tokens": 512,
            "system": sys_prompt,
            "tools": tools,
            "messages": [
                {"role": "user", "content": turn0_user},
                {"role": "assistant", "content": text1},
                {"role": "user", "content": "SIMULATE_AGY_COMPACT keep going"},
                {"role": "assistant", "content": text2},
                {"role": "user", "content": "Follow up after compaction"},
                {"role": "assistant", "content": text3},
                {"role": "user", "content": "SIMULATE_HIGH_CONTEXT normal step"}
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let text4 = r4["content"][0]["text"].as_str().unwrap().to_string();
    assert!(
        !text4.contains("<restored_instructions_and_memory"),
        "Normal low-context warm turn must NOT inject redundant restoration, got: {text4}"
    );

    // Turn 5a: mid-turn compaction happens right before calling `get_weather`!
    let r5a: Value = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-5-5",
            "max_tokens": 512,
            "system": sys_prompt,
            "thinking": { "type": "enabled", "budget_tokens": 2048 },
            "tools": tools,
            "messages": [
                {"role": "user", "content": turn0_user},
                {"role": "assistant", "content": text1},
                {"role": "user", "content": "SIMULATE_AGY_COMPACT keep going"},
                {"role": "assistant", "content": text2},
                {"role": "user", "content": "Follow up after compaction"},
                {"role": "assistant", "content": text3},
                {"role": "user", "content": "SIMULATE_HIGH_CONTEXT normal step"},
                {"role": "assistant", "content": text4},
                {"role": "user", "content": "SIMULATE_MID_TURN_COMPACT_TOOL:get_weather"}
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r5a["stop_reason"], "tool_use", "unexpected r5a: {r5a}");
    let tool_block = r5a["content"]
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["type"] == "tool_use")
        .expect("missing tool_use block")
        .clone();
    let tool_use_id = tool_block["id"].as_str().unwrap().to_string();

    // Turn 5b: client returns tool_result -> bridge MUST immediately append restored instructions & memory!
    let r5b: Value = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-sonnet-5-5",
            "max_tokens": 512,
            "system": sys_prompt,
            "tools": tools,
            "messages": [
                {"role": "user", "content": turn0_user},
                {"role": "assistant", "content": text1},
                {"role": "user", "content": "SIMULATE_AGY_COMPACT keep going"},
                {"role": "assistant", "content": text2},
                {"role": "user", "content": "Follow up after compaction"},
                {"role": "assistant", "content": text3},
                {"role": "user", "content": "SIMULATE_HIGH_CONTEXT normal step"},
                {"role": "assistant", "content": text4},
                {"role": "user", "content": "SIMULATE_MID_TURN_COMPACT_TOOL:get_weather"},
                {"role": "assistant", "content": [tool_block]},
                {"role": "user", "content": [{
                    "type": "tool_result",
                    "tool_use_id": tool_use_id,
                    "content": "Rainy 18C"
                }]}
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r5b["stop_reason"], "end_turn", "unexpected r5b: {r5b}");
    let text5b = r5b["content"][0]["text"].as_str().unwrap();
    assert!(
        text5b.contains("Rainy 18C")
            && text5b.contains("<restored_instructions_and_memory reason=\"mid_turn_compaction\">")
            && text5b.contains("RULE_FROM_SYSTEM")
            && text5b.contains("RULE_FROM_MEMORY"),
        "Mid-turn tool_result must immediately restore system instructions & memory, got: {text5b}"
    );
}

#[tokio::test]
async fn test_mid_turn_large_subagent_notification_stays_inline_under_10kb() {
    let srv = TestServer::start(None).await;
    let tools = json!([{
        "name": "Bash",
        "description": "Run shell command",
        "input_schema": {
            "type": "object",
            "properties": { "command": { "type": "string" } },
            "required": ["command"]
        }
    }]);

    // Step 1: Trigger suspended tool_use
    let r1: Value = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-opus-5-5",
            "max_tokens": 1024,
            "tools": tools,
            "messages": [{"role": "user", "content": "USE_TOOL:Bash check pay dir"}]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r1["stop_reason"], "tool_use", "unexpected r1: {r1}");
    let tool_block = r1["content"]
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["type"] == "tool_use")
        .expect("missing tool_use block")
        .clone();
    let tool_use_id = tool_block["id"].as_str().unwrap().to_string();

    // Step 2: Deliver a 15 KB Bash tool_result PLUS an 11 KB trailing `role: "system"`
    // `<task-notification>` (exact shape Claude Desktop sends when a background subagent
    // completes mid-turn!). Bridge must keep total MCP response <= 9,400 bytes so `agy`
    // never hides the subagent report behind an opaque `steps/N/output.txt` disk spill.
    let big_bash_output = (0..300)
        .map(|i| format!("/Users/dev/project/Internal/pay/src/file_{i:03}.rs"))
        .collect::<Vec<_>>()
        .join("\n");
    let big_subagent_notif = format!(
        "[SYSTEM NOTIFICATION - NOT USER INPUT]\n\
         This is an automated background-task event, NOT a message from the user.\n\n\
         <task-notification>\n\
         <task-id>ad7c474a54c6f943e</task-id>\n\
         <tool-use-id>toolu_agent_3</tool-use-id>\n\
         <output-file>/private/tmp/claude-501/tasks/ad7c474a54c6f943e.output</output-file>\n\
         <status>completed</status>\n\
         <summary>Agent \"Explore Desktop and Mobile\" finished</summary>\n\
         <result>\nDESKTOP_REPORT_HEAD\n{}\nDESKTOP_REPORT_TAIL\n</result>\n\
         <usage><subagent_tokens>97330</subagent_tokens></usage>\n\
         </task-notification>",
        "Verified desktop deep link and STAR paywall finding.\n".repeat(200)
    );
    assert!(big_bash_output.len() > 14_000);
    assert!(big_subagent_notif.len() > 10_500);

    let r2: Value = srv
        .client
        .post(format!("{}/v1/messages", srv.base_url))
        .json(&json!({
            "model": "claude-opus-5-5",
            "max_tokens": 8192,
            "tools": tools,
            "messages": [
                {"role": "user", "content": "USE_TOOL:Bash check pay dir"},
                {"role": "assistant", "content": [tool_block]},
                {"role": "user", "content": [{
                    "type": "tool_result",
                    "tool_use_id": tool_use_id,
                    "content": big_bash_output
                }]},
                {"role": "system", "content": big_subagent_notif}
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(r2["stop_reason"], "end_turn", "unexpected r2: {r2}");
    let reply = r2["content"][0]["text"].as_str().unwrap();
    let mcp_payload = reply.strip_prefix("Tool returned: ").unwrap_or(reply);
    assert!(
        mcp_payload.len() <= 9_400,
        "MCP tool payload ({} bytes) must stay <= 9,400 bytes to stay inline in agy",
        mcp_payload.len()
    );
    assert!(
        mcp_payload.contains("<system_notification_during_tool_execution>")
            && mcp_payload.contains("<task-id>ad7c474a54c6f943e</task-id>")
            && mcp_payload.contains("<status>completed</status>")
            && mcp_payload.contains("DESKTOP_REPORT_HEAD")
            && mcp_payload.contains("DESKTOP_REPORT_TAIL"),
        "Model must receive subagent completion notification inline, got: {mcp_payload}"
    );
}
