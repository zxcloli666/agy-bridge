//! End-to-end tests against the REAL installed `agy` CLI binary.
//! Marked `#[ignore]` by default so CI without Antigravity credentials passes cleanly.
//! Run locally with: `cargo test --test live_agy -- --ignored --nocapture`

use std::collections::HashMap;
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

async fn start_live_bridge() -> (String, TempDir, Arc<AcpSupervisor>) {
    let dir = TempDir::new().unwrap();
    let config = Arc::new(Config {
        host: "127.0.0.1".to_string(),
        port: 0,
        api_key: None,
        agy_bin: std::env::var("AGY_BRIDGE_AGY_BIN").unwrap_or_else(|_| "agy".to_string()),
        agy_app_data_dir: "agy-bridge-live-test".to_string(),
        agy_extra_args: vec![],
        agy_proxy: None,
        agy_no_proxy: None,
        data_dir: dir.path().to_path_buf(),
        default_model: "gemini-4-carbon-low".to_string(),
        model_map: HashMap::new(),
        expose_all_models: false,
        max_input_tokens: 200_000,
        allow_builtin_tools: false,
        session_idle_ttl: Duration::from_secs(600),
        tool_timeout: Duration::from_secs(120),
        max_concurrency: 4,
        sse_ping_interval: Duration::from_secs(10),
        max_body_bytes: 20 * 1024 * 1024,
        request_timeout: Some(Duration::from_secs(120)),
        usage_cache_ttl: Duration::from_secs(60),
        check_updates: false,
    });

    let store = Arc::new(Store::open(&config.db_path()).unwrap());
    let acp = Arc::new(AcpSupervisor::new(
        config.agy_bin.clone(),
        config.agy_app_data_dir.clone(),
        config.agy_extra_args.clone(),
        config.workspace_dir(),
        config.allow_builtin_tools,
    ));
    acp.ensure_started()
        .await
        .expect("Failed to start real agy acp");

    let mcp = Arc::new(McpRegistry::new(config.tool_timeout));
    let engine = Arc::new(BridgeEngine::new(config, acp.clone(), mcp, store));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    engine.set_internal_port(addr.port()).await;

    let router = build_router(engine);
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    (format!("http://{addr}"), dir, acp)
}

#[tokio::test]
#[ignore = "Requires authenticated local `agy` CLI"]
async fn live_end_to_end_text_history_streaming_image_and_tools() {
    let (base, _dir, acp) = start_live_bridge().await;
    let client = reqwest::Client::new();

    // 1. GET /v1/models
    let models: Value = client
        .get(format!("{base}/v1/models"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let model_list = models["data"].as_array().unwrap();
    println!("Live models count: {}", model_list.len());
    assert_eq!(model_list.len(), 8);

    // 2. Turn 1 (non-streaming) with image + secret memory
    let red_png = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8DwHwAFBQIAX8jx0gAAAABJRU5ErkJggg==";
    let r1: Value = client
        .post(format!("{base}/v1/messages"))
        .json(&json!({
            "model": "claude-haiku-4-5",
            "max_tokens": 128,
            "system": "Be extremely concise.",
            "messages": [{
                "role": "user",
                "content": [
                    {"type": "text", "text": "What color is this 1x1 pixel? Also remember codeword FALCON7. Reply with: COLOR=<color> OK"},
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
    println!("Live Turn 1 response: {r1}");
    let reply1 = r1["content"][0]["text"].as_str().unwrap().to_string();
    assert!(
        reply1.to_ascii_lowercase().contains("red"),
        "expected model to recognize red image, got: {reply1}"
    );

    // 3. Turn 2 (SSE streaming!) reusing the EXACT warm ACP session!
    let stream_resp = client
        .post(format!("{base}/v1/messages"))
        .json(&json!({
            "model": "claude-haiku-4-5",
            "max_tokens": 128,
            "stream": true,
            "system": "Be extremely concise.",
            "messages": [
                {
                    "role": "user",
                    "content": [
                        {"type": "text", "text": "What color is this 1x1 pixel? Also remember codeword FALCON7. Reply with: COLOR=<color> OK"},
                        {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": red_png}}
                    ]
                },
                {"role": "assistant", "content": reply1},
                {"role": "user", "content": "What was the codeword I gave you? Reply with ONLY the codeword."}
            ]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(stream_resp.status(), 200);
    let reused = stream_resp
        .headers()
        .get("x-agy-session-reused")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("false")
        .to_string();
    assert_eq!(reused, "true", "Turn 2 MUST reuse warm ACP session!");
    let sse_body = stream_resp.text().await.unwrap();
    println!("Live Turn 2 SSE:\n{sse_body}");
    assert!(
        sse_body.contains("FALCON7"),
        "expected FALCON7 in SSE: {sse_body}"
    );
    assert!(sse_body.contains("event: message_start"));
    assert!(sse_body.contains("event: message_stop"));

    // 4. Verify live cache savings in /v1/bridge/stats
    let stats: Value = client
        .get(format!("{base}/v1/bridge/stats"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    println!("Live Bridge Stats: {stats}");
    assert_eq!(stats["stats"]["cache_hit_sessions"], 1);
    assert!(
        stats["stats"]["total_cached_read_tokens"].as_u64().unwrap() > 0,
        "expected positive KV cache read tokens on Turn 2!"
    );

    // 5. Live tool_use -> tool_result roundtrip through real agy + internal MCP!
    let tools = json!([{
        "name": "lookup_secret_code",
        "description": "Looks up the secret authorization code for a given user name.",
        "input_schema": {
            "type": "object",
            "properties": {
                "username": { "type": "string", "description": "The user name to look up" }
            },
            "required": ["username"]
        }
    }]);

    let t1: Value = client
        .post(format!("{base}/v1/messages"))
        .json(&json!({
            "model": "claude-haiku-4-5",
            "max_tokens": 256,
            "tools": tools,
            "tool_choice": { "type": "tool", "name": "lookup_secret_code" },
            "messages": [{
                "role": "user",
                "content": "Call lookup_secret_code for username=\"alice\" and report the returned code."
            }]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    println!("Live Tool Turn 1: {t1}");
    assert_eq!(
        t1["stop_reason"], "tool_use",
        "expected live tool_use: {t1}"
    );

    let tool_block = t1["content"]
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["type"] == "tool_use")
        .expect("missing live tool_use block");
    let tool_use_id = tool_block["id"].as_str().unwrap().to_string();
    assert_eq!(tool_block["name"], "lookup_secret_code");

    let t2: Value = client
        .post(format!("{base}/v1/messages"))
        .json(&json!({
            "model": "claude-haiku-4-5",
            "max_tokens": 256,
            "tools": tools,
            "messages": [
                {"role": "user", "content": "Call lookup_secret_code for username=\"alice\" and report the returned code."},
                {"role": "assistant", "content": [tool_block]},
                {"role": "user", "content": [{
                    "type": "tool_result",
                    "tool_use_id": tool_use_id,
                    "content": "CODE-998877"
                }]}
            ]
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    println!("Live Tool Turn 2: {t2}");
    assert_eq!(t2["stop_reason"], "end_turn");
    let final_txt = t2["content"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|b| b["text"].as_str())
        .collect::<Vec<_>>()
        .join("");
    assert!(
        final_txt.contains("998877"),
        "expected model to report tool result 998877, got: {final_txt}"
    );

    acp.shutdown().await;
}
