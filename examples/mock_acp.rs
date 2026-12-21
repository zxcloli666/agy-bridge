//! Deterministic mock `agy acp` stdio server used by integration tests.
//! Speaks ACP JSON-RPC 2.0 over stdin/stdout, maintains per-session memory,
//! supports images, embedded resources, thinking chunks, model/thought switching,
//! session resume/fork/close, and real HTTP MCP `tools/list` + `tools/call` callbacks.

use std::collections::HashMap;
use std::io::{self, BufRead, Write};

use serde_json::{Value, json};
use uuid::Uuid;

#[derive(Default)]
struct MockSession {
    model: String,
    thought_level: String,
    system_prompt: String,
    turns: Vec<String>,
    mcp_url: Option<String>,
    last_ctx: u64,
}

fn write_msg(out: &mut impl Write, val: &Value) {
    let s = serde_json::to_string(val).unwrap();
    let _ = writeln!(out, "{s}");
    let _ = out.flush();
}

#[tokio::main]
async fn main() {
    if std::env::args().nth(1).as_deref() == Some("usage") {
        let payload = json!({
            "conversation_id": "",
            "status": "SUCCESS",
            "response": "Gemini Models\tWeekly Limit Remaining\t92%\t2026-12-19T21:57:21Z\n",
            "command": {
                "name": "usage",
                "data": {
                    "description": "Mock Antigravity quota groups.",
                    "groups": [
                        {
                            "name": "Gemini Models",
                            "description": "Gemini 4 family",
                            "buckets": [
                                {
                                    "id": "gemini-weekly",
                                    "name": "Weekly Limit Remaining",
                                    "description": "Weekly mock quota",
                                    "window": "weekly",
                                    "remaining_fraction": 0.925,
                                    "reset_time": "2030-01-01T00:00:00Z"
                                },
                                {
                                    "id": "gemini-5h",
                                    "name": "Five Hour Limit Remaining",
                                    "description": "5h mock quota",
                                    "window": "5h",
                                    "remaining_fraction": 0.80,
                                    "reset_time": "2030-01-01T00:00:00Z"
                                }
                            ]
                        },
                        {
                            "name": "Claude and GPT models",
                            "description": "3P models",
                            "buckets": [
                                {
                                    "id": "3p-5h",
                                    "name": "Five Hour Limit Remaining",
                                    "description": "3p 5h mock quota",
                                    "window": "5h",
                                    "remaining_fraction": 0.98,
                                    "reset_time": "2030-01-01T00:00:00Z"
                                }
                            ]
                        }
                    ]
                }
            }
        });
        println!("{payload}");
        return;
    }

    let stdin = io::stdin();
    let mut stdout = io::stdout();
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut sessions: HashMap<String, MockSession> = HashMap::new();

    for line in stdin.lock().lines() {
        let Ok(raw) = line else { break };
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(req) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };

        let method = req.get("method").and_then(|v| v.as_str()).unwrap_or("");
        let id = req.get("id").cloned();

        // Notifications
        if id.is_none() {
            if method == "session/cancel" {
                continue;
            }
            continue;
        }
        let id = id.unwrap();
        let params = req.get("params").cloned().unwrap_or(Value::Null);

        match method {
            "initialize" => {
                write_msg(
                    &mut stdout,
                    &json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "protocolVersion": 1,
                            "agentCapabilities": {
                                "loadSession": true,
                                "promptCapabilities": { "image": true, "audio": true, "embeddedContext": true },
                                "sessionCapabilities": { "resume": {}, "close": {}, "fork": {} },
                                "mcpCapabilities": { "http": true },
                                "_meta": { "antigravity": { "systemPrompt": { "append": true } } }
                            },
                            "agentInfo": { "name": "Mock ACP Server", "version": "0.1.0" }
                        }
                    }),
                );
            }
            "session/new" => {
                let sid = Uuid::new_v4().to_string();
                let sys = params
                    .pointer("/_meta/antigravity/systemPrompt/append")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let mcp_url = params
                    .get("mcpServers")
                    .and_then(|v| v.as_array())
                    .and_then(|a| a.first())
                    .and_then(|s| s.get("url"))
                    .and_then(|u| u.as_str())
                    .map(|s| s.to_string());

                if let Some(ref url) = mcp_url {
                    let _ = http
                        .post(url)
                        .json(&json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25"}}))
                        .send()
                        .await;
                    let _ = http
                        .post(url)
                        .json(&json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}))
                        .send()
                        .await;
                }

                sessions.insert(
                    sid.clone(),
                    MockSession {
                        model: "claude-sonnet-5-5-medium".to_string(),
                        thought_level: "medium".to_string(),
                        system_prompt: sys,
                        turns: Vec::new(),
                        mcp_url,
                        last_ctx: 0,
                    },
                );

                write_msg(
                    &mut stdout,
                    &json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": session_payload(&sid, "claude-sonnet-5-5-medium", "medium")
                    }),
                );
            }
            "session/resume" => {
                let sid = params
                    .get("sessionId")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let mcp_url = params
                    .get("mcpServers")
                    .and_then(|v| v.as_array())
                    .and_then(|a| a.first())
                    .and_then(|s| s.get("url"))
                    .and_then(|u| u.as_str())
                    .map(|s| s.to_string());
                sessions.entry(sid.clone()).or_insert_with(|| MockSession {
                    model: "claude-sonnet-5-5-medium".to_string(),
                    thought_level: "medium".to_string(),
                    system_prompt: String::new(),
                    turns: vec!["resumed".to_string()],
                    mcp_url,
                    last_ctx: 0,
                });
                write_msg(
                    &mut stdout,
                    &json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": session_payload(&sid, "claude-sonnet-5-5-medium", "medium")
                    }),
                );
            }
            "session/fork" => {
                let parent_sid = params
                    .get("sessionId")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let fork_sid = Uuid::new_v4().to_string();
                let forked = if let Some(parent) = sessions.get(parent_sid) {
                    MockSession {
                        model: parent.model.clone(),
                        thought_level: parent.thought_level.clone(),
                        system_prompt: parent.system_prompt.clone(),
                        turns: parent.turns.clone(),
                        mcp_url: None,
                        last_ctx: parent.last_ctx,
                    }
                } else {
                    MockSession {
                        model: "claude-sonnet-5-5-medium".to_string(),
                        thought_level: "medium".to_string(),
                        system_prompt: String::new(),
                        turns: Vec::new(),
                        mcp_url: None,
                        last_ctx: 0,
                    }
                };
                let (m, tl) = (forked.model.clone(), forked.thought_level.clone());
                sessions.insert(fork_sid.clone(), forked);
                write_msg(
                    &mut stdout,
                    &json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": session_payload(&fork_sid, &m, &tl)
                    }),
                );
            }
            "session/set_config_option" => {
                let sid = params
                    .get("sessionId")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let cid = params
                    .get("configId")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let val = params.get("value").and_then(|v| v.as_str()).unwrap_or("");
                if let Some(s) = sessions.get_mut(sid) {
                    if cid == "model" {
                        s.model = val.to_string();
                    } else if cid == "thought_level" {
                        s.thought_level = val.to_string();
                    }
                }
                let (m, tl) = sessions
                    .get(sid)
                    .map(|s| (s.model.clone(), s.thought_level.clone()))
                    .unwrap_or_else(|| ("claude-sonnet-5-5-medium".into(), "medium".into()));
                write_msg(
                    &mut stdout,
                    &json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "configOptions": config_options(&m, &tl)
                        }
                    }),
                );
            }
            "session/close" => {
                if let Some(sid) = params.get("sessionId").and_then(|v| v.as_str()) {
                    sessions.remove(sid);
                }
                write_msg(
                    &mut stdout,
                    &json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
                );
            }
            "session/prompt" => {
                let sid = params
                    .get("sessionId")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let blocks = params
                    .get("prompt")
                    .and_then(|v| v.as_array())
                    .cloned()
                    .unwrap_or_default();

                let mut text_parts = Vec::new();
                let mut image_count = 0usize;
                let mut resource_texts = Vec::new();

                for b in &blocks {
                    match b.get("type").and_then(|v| v.as_str()) {
                        Some("text") => {
                            if let Some(t) = b.get("text").and_then(|v| v.as_str()) {
                                text_parts.push(t.to_string());
                            }
                        }
                        Some("image") => {
                            image_count += 1;
                        }
                        Some("resource") => {
                            if let Some(t) = b.pointer("/resource/text").and_then(|v| v.as_str()) {
                                resource_texts.push(t.to_string());
                            } else if let Some(m) =
                                b.pointer("/resource/mimeType").and_then(|v| v.as_str())
                            {
                                resource_texts.push(format!("blob:{m}"));
                            }
                        }
                        _ => {}
                    }
                }

                let joined = text_parts.join("\n");
                let turn_num;
                let mcp_url;
                let sys_has_marker;
                let prev_turns;
                {
                    let sess = sessions.entry(sid.clone()).or_default();
                    sess.turns.push(joined.clone());
                    turn_num = sess.turns.len();
                    mcp_url = sess.mcp_url.clone();
                    sys_has_marker = sess.system_prompt.contains("PIRATE_MODE")
                        || sess.turns.iter().any(|t| t.contains("PIRATE_MODE"));
                    prev_turns = sess.turns.clone();
                }

                // Special directive: simulate crash to test supervisor auto-recovery!
                if joined.contains("TRIGGER_CRASH") {
                    std::process::exit(42);
                }

                // Special directive: simulate upstream `agy` textual 429 RESOURCE_EXHAUSTED error!
                if joined.contains("TRIGGER_RATE_LIMIT") {
                    write_msg(
                        &mut stdout,
                        &json!({
                            "jsonrpc": "2.0",
                            "method": "session/update",
                            "params": {
                                "sessionId": sid,
                                "update": {
                                    "sessionUpdate": "agent_message_chunk",
                                    "content": {
                                        "type": "text",
                                        "text": "API error: transport error (ResourceExhausted, HTTP 429): RESOURCE_EXHAUSTED (code 429): retry after 45s."
                                    }
                                }
                            }
                        }),
                    );
                    write_msg(
                        &mut stdout,
                        &json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "stopReason": "end_turn",
                                "usage": {
                                    "inputTokens": 0,
                                    "outputTokens": 23,
                                    "totalTokens": 23
                                }
                            }
                        }),
                    );
                    continue;
                }

                // Emit thinking chunk first
                write_msg(
                    &mut stdout,
                    &json!({
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": {
                            "sessionId": sid,
                            "update": {
                                "sessionUpdate": "agent_thought_chunk",
                                "content": { "type": "text", "text": format!("Thinking on turn {turn_num}...") }
                            }
                        }
                    }),
                );

                // Special directive: call bridge-native session memory MCP tools or client MCP tool!
                let mut tool_output_summary = String::new();
                if joined.contains("REMEMBER_NOTE") {
                    if let Some(ref url) = mcp_url {
                        let resp = http
                            .post(url)
                            .json(&json!({
                                "jsonrpc": "2.0",
                                "id": 101,
                                "method": "tools/call",
                                "params": {
                                    "name": "session_remember",
                                    "arguments": {
                                        "key": "cleanup_worktree",
                                        "note": "Delete /tmp/wt-44 after merging PR #44"
                                    }
                                }
                            }))
                            .send()
                            .await;
                        if let Ok(r) = resp {
                            if let Ok(val) = r.json::<Value>().await {
                                let txt = val
                                    .pointer("/result/content/0/text")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("no-result");
                                tool_output_summary = format!("Remembered: {txt}");
                            }
                        }
                    }
                } else if joined.contains("FORGET_NOTE") {
                    if let Some(ref url) = mcp_url {
                        let resp = http
                            .post(url)
                            .json(&json!({
                                "jsonrpc": "2.0",
                                "id": 102,
                                "method": "tools/call",
                                "params": {
                                    "name": "session_forget",
                                    "arguments": { "key": "cleanup_worktree" }
                                }
                            }))
                            .send()
                            .await;
                        if let Ok(r) = resp {
                            if let Ok(val) = r.json::<Value>().await {
                                let txt = val
                                    .pointer("/result/content/0/text")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("no-result");
                                tool_output_summary = format!(
                                    "Forgot: {txt} | PromptHadReminder={}",
                                    joined.contains("<session_memory_reminders>")
                                );
                            }
                        }
                    }
                } else if joined.contains("SIMULATE_MID_TURN_COMPACT_TOOL:") {
                    // Simulate upstream agy auto-compacting mid-turn right before calling an MCP tool!
                    write_msg(
                        &mut stdout,
                        &json!({
                            "jsonrpc": "2.0",
                            "method": "session/update",
                            "params": {
                                "sessionId": sid,
                                "update": {
                                    "sessionUpdate": "usage_update",
                                    "used": 52_000,
                                    "size": 500_000
                                }
                            }
                        }),
                    );
                    if let Some(url) = mcp_url {
                        let tool_name = joined
                            .split("SIMULATE_MID_TURN_COMPACT_TOOL:")
                            .nth(1)
                            .unwrap_or("get_weather")
                            .split_whitespace()
                            .next()
                            .unwrap_or("get_weather")
                            .to_string();
                        let resp = http
                            .post(&url)
                            .json(&json!({
                                "jsonrpc": "2.0",
                                "id": 103,
                                "method": "tools/call",
                                "params": {
                                    "name": tool_name,
                                    "arguments": { "city": "Kyoto" }
                                }
                            }))
                            .send()
                            .await;
                        if let Ok(r) = resp {
                            if let Ok(val) = r.json::<Value>().await {
                                let all_texts: String = val
                                    .pointer("/result/content")
                                    .and_then(|v| v.as_array())
                                    .map(|arr| {
                                        arr.iter()
                                            .filter_map(|item| {
                                                item.get("text").and_then(|t| t.as_str())
                                            })
                                            .collect::<Vec<_>>()
                                            .join("\n")
                                    })
                                    .unwrap_or_else(|| "no-result".to_string());
                                tool_output_summary = format!("MidTurnToolSaw: {all_texts}");
                            }
                        }
                    }
                } else if joined.contains("USE_TOOL:") {
                    if let Some(url) = mcp_url {
                        let tool_name = joined
                            .split("USE_TOOL:")
                            .nth(1)
                            .unwrap_or("get_weather")
                            .split_whitespace()
                            .next()
                            .unwrap_or("get_weather")
                            .to_string();

                        let resp = http
                            .post(&url)
                            .json(&json!({
                                "jsonrpc": "2.0",
                                "id": 100,
                                "method": "tools/call",
                                "params": {
                                    "name": tool_name,
                                    "arguments": { "city": "Tokyo" }
                                }
                            }))
                            .send()
                            .await;

                        if let Ok(r) = resp {
                            if let Ok(val) = r.json::<Value>().await {
                                let txt = val
                                    .pointer("/result/content/0/text")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("no-result");
                                tool_output_summary = format!("Tool returned: {txt}");
                            }
                        }
                    }
                }

                let reply = if joined.contains("PRINT_PROXY_ENV") {
                    let http_p = std::env::var("HTTP_PROXY").unwrap_or_default();
                    let https_p = std::env::var("HTTPS_PROXY").unwrap_or_default();
                    let all_p = std::env::var("ALL_PROXY").unwrap_or_default();
                    let no_p = std::env::var("NO_PROXY").unwrap_or_default();
                    format!(
                        "HTTP_PROXY={http_p}|HTTPS_PROXY={https_p}|ALL_PROXY={all_p}|NO_PROXY={no_p}"
                    )
                } else if joined.contains(
                    "Your task is to create a detailed summary of the conversation so far",
                ) {
                    let saw_reminders = joined.contains("<session_memory_reminders>");
                    format!(
                        "<analysis>Internal scratchpad saw_reminders={saw_reminders}</analysis>\n<summary>\n1. Primary Request and Intent:\nUser asked to merge PR #44 and clean up temporary worktree /tmp/wt-44 afterwards (saw_reminders={saw_reminders}).\n</summary>"
                    )
                } else if !tool_output_summary.is_empty() {
                    tool_output_summary
                } else if joined.contains("STOP_TEST") {
                    "Alpha Beta END_HERE Gamma Delta".to_string()
                } else if joined.contains("RECALL_PREV") {
                    format!(
                        "Turn={turn_num} Prev={}",
                        prev_turns.first().cloned().unwrap_or_default()
                    )
                } else if image_count > 0 {
                    format!("Saw {image_count} image(s). Prompt: {joined}")
                } else if !resource_texts.is_empty() {
                    format!("Saw resource: {}", resource_texts.join(", "))
                } else if sys_has_marker {
                    format!("Ahoy! Turn {turn_num}: {joined}")
                } else {
                    format!("Echo turn {turn_num}: {joined}")
                };

                // Stream reply in 2 chunks to exercise multi-chunk SSE streaming
                let mid = reply.len() / 2;
                let mut split = mid;
                while split > 0 && !reply.is_char_boundary(split) {
                    split -= 1;
                }
                for chunk in [&reply[..split], &reply[split..]] {
                    if !chunk.is_empty() {
                        write_msg(
                            &mut stdout,
                            &json!({
                                "jsonrpc": "2.0",
                                "method": "session/update",
                                "params": {
                                    "sessionId": sid,
                                    "update": {
                                        "sessionUpdate": "agent_message_chunk",
                                        "content": { "type": "text", "text": chunk }
                                    }
                                }
                            }),
                        );
                    }
                }

                let prev_ctx = sessions.get(&sid).map(|s| s.last_ctx).unwrap_or(0);
                let (cached, input_toks, usage_update_used) =
                    if joined.contains("SIMULATE_HIGH_CONTEXT") {
                        (440_000u64, 10_000u64, Some(450_000u64))
                    } else if joined.contains("SIMULATE_AGY_COMPACT") {
                        (50_000u64, 5_000u64, Some(55_000u64))
                    } else if joined.contains("SIMULATE_MID_TURN_COMPACT_TOOL:") {
                        (50_000u64, 8_000u64, Some(58_000u64))
                    } else if prev_ctx > 0 {
                        (prev_ctx, 150u64, Some(prev_ctx + 150))
                    } else if turn_num > 1 {
                        (9_000u64, 150u64, None)
                    } else {
                        (0u64, 10_000u64, None)
                    };
                if let Some(used_val) = usage_update_used {
                    if let Some(s) = sessions.get_mut(&sid) {
                        s.last_ctx = used_val;
                    }
                    write_msg(
                        &mut stdout,
                        &json!({
                            "jsonrpc": "2.0",
                            "method": "session/update",
                            "params": {
                                "sessionId": sid,
                                "update": {
                                    "sessionUpdate": "usage_update",
                                    "used": used_val,
                                    "size": 500_000
                                }
                            }
                        }),
                    );
                }
                write_msg(
                    &mut stdout,
                    &json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "stopReason": "end_turn",
                            "usage": {
                                "inputTokens": input_toks,
                                "outputTokens": 24,
                                "cachedReadTokens": cached,
                                "cachedWriteTokens": 0,
                                "thoughtTokens": 12,
                                "totalTokens": input_toks + 24 + cached
                            }
                        }
                    }),
                );
            }
            _ => {
                write_msg(
                    &mut stdout,
                    &json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
                );
            }
        }
    }
}

fn config_options(model: &str, thought: &str) -> Value {
    json!([
        {
            "id": "model",
            "name": "Model",
            "currentValue": model,
            "options": [
                { "value": "claude-sonnet-5-5-medium", "name": "Claude Sonnet 5.5 (Medium)" },
                { "value": "claude-opus-5-5-high", "name": "Claude Opus 5.5 (High)" },
                { "value": "gemini-4-carbon-low", "name": "Gemini 4 Carbon (Low)" }
            ]
        },
        {
            "id": "thought_level",
            "name": "Thinking Level",
            "currentValue": thought,
            "options": [
                { "value": "low", "name": "Low" },
                { "value": "medium", "name": "Medium" },
                { "value": "high", "name": "High" }
            ]
        }
    ])
}

fn session_payload(sid: &str, model: &str, thought: &str) -> Value {
    json!({
        "sessionId": sid,
        "models": {
            "availableModels": [
                { "modelId": "claude-sonnet-5-5-medium", "name": "Claude Sonnet 5.5 (Medium)" },
                { "modelId": "claude-sonnet-5-5-high", "name": "Claude Sonnet 5.5 (High)" },
                { "modelId": "claude-opus-5-5-high", "name": "Claude Opus 5.5 (High)" },
                { "modelId": "gemini-4-carbon-low", "name": "Gemini 4 Carbon (Low)" },
                { "modelId": "gemini-4-neon-high", "name": "Gemini 4 Neon (High)" }
            ],
            "currentModelId": model
        },
        "configOptions": config_options(model, thought)
    })
}
