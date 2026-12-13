use std::sync::Arc;
use std::time::Duration;

use dashmap::DashMap;
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, warn};
use uuid::Uuid;

use crate::anthropic::types::ToolDefinition;

/// A tool call issued by `agy` over our internal loopback MCP server,
/// forwarded to the Anthropic API client as a `tool_use` content block.
#[derive(Debug, Clone)]
pub struct IncomingToolCall {
    pub id: String,
    pub name: String,
    pub input: Value,
}

/// The result sent back by the Anthropic client in a `tool_result` block,
/// forwarded back to the suspended MCP `tools/call` HTTP request.
#[derive(Debug, Clone)]
pub struct McpToolResult {
    pub content: Vec<Value>,
    pub is_error: bool,
}

struct RegisteredMcpSession {
    tools: Vec<ToolDefinition>,
    tool_call_tx: mpsc::UnboundedSender<IncomingToolCall>,
}

struct PendingToolCall {
    responder: oneshot::Sender<McpToolResult>,
    agy_session_id: String,
    mcp_token: String,
}

/// Manages internal loopback MCP endpoints (one per tool-enabled ACP session)
/// and bridges `tools/call` <-> Anthropic `tool_use`/`tool_result` turn suspension.
pub struct McpRegistry {
    sessions: DashMap<String, RegisteredMcpSession>,
    pending_calls: DashMap<String, PendingToolCall>,
    token_to_session: DashMap<String, String>,
    tool_timeout: Duration,
}

impl McpRegistry {
    pub fn new(tool_timeout: Duration) -> Self {
        Self {
            sessions: DashMap::new(),
            pending_calls: DashMap::new(),
            token_to_session: DashMap::new(),
            tool_timeout,
        }
    }

    pub fn register_session(
        &self,
        tools: Vec<ToolDefinition>,
        tool_call_tx: mpsc::UnboundedSender<IncomingToolCall>,
    ) -> String {
        let token = Uuid::new_v4().simple().to_string();
        self.register_with_token(&token, tools, tool_call_tx);
        token
    }

    pub fn register_with_token(
        &self,
        token: &str,
        tools: Vec<ToolDefinition>,
        tool_call_tx: mpsc::UnboundedSender<IncomingToolCall>,
    ) {
        self.sessions.insert(
            token.to_string(),
            RegisteredMcpSession {
                tools,
                tool_call_tx,
            },
        );
    }

    pub fn bind_agy_session(&self, mcp_token: &str, agy_session_id: &str) {
        self.token_to_session
            .insert(mcp_token.to_string(), agy_session_id.to_string());
    }

    pub fn update_tool_sender(
        &self,
        mcp_token: &str,
        tool_call_tx: mpsc::UnboundedSender<IncomingToolCall>,
    ) {
        if let Some(mut entry) = self.sessions.get_mut(mcp_token) {
            entry.tool_call_tx = tool_call_tx;
        }
    }

    pub fn update_tools(&self, mcp_token: &str, tools: Vec<ToolDefinition>) {
        if let Some(mut entry) = self.sessions.get_mut(mcp_token) {
            entry.tools = tools;
        }
    }

    pub fn unregister_session(&self, mcp_token: &str) {
        self.sessions.remove(mcp_token);
        self.token_to_session.remove(mcp_token);
        let to_remove: Vec<String> = self
            .pending_calls
            .iter()
            .filter(|e| e.value().mcp_token == mcp_token)
            .map(|e| e.key().clone())
            .collect();
        for id in to_remove {
            if let Some((_, pending)) = self.pending_calls.remove(&id) {
                let _ = pending.responder.send(McpToolResult {
                    content: vec![json!({"type": "text", "text": "Session closed"})],
                    is_error: true,
                });
            }
        }
    }

    /// Check whether a suspended `tool_use_id` is still awaiting a client `tool_result`.
    pub fn has_pending_call(&self, tool_use_id: &str) -> bool {
        self.pending_calls.contains_key(tool_use_id)
    }

    /// Look up which `agy_session_id` owns a pending `tool_use_id`.
    pub fn session_for_tool_call(&self, tool_use_id: &str) -> Option<String> {
        self.pending_calls
            .get(tool_use_id)
            .map(|e| e.agy_session_id.clone())
    }

    /// Resolve a suspended MCP `tools/call` with the Anthropic client's `tool_result`.
    pub fn resolve_tool_call(&self, tool_use_id: &str, result: McpToolResult) -> bool {
        if let Some((_, pending)) = self.pending_calls.remove(tool_use_id) {
            pending.responder.send(result).is_ok()
        } else {
            false
        }
    }

    /// Handle an HTTP JSON-RPC POST from `agy` to `/_internal/mcp/{token}`.
    /// Returns `Ok(None)` for HTTP 202 notifications, or `Ok(Some(json_response))` for RPC calls.
    pub async fn handle_rpc(
        self: &Arc<Self>,
        token: &str,
        body: Value,
    ) -> Result<Option<Value>, String> {
        let method = body.get("method").and_then(|v| v.as_str()).unwrap_or("");
        let req_id = body.get("id").cloned();

        // Notifications have no `id`
        if req_id.is_none() || method.starts_with("notifications/") {
            debug!(token = %token, method = %method, "MCP notification received");
            return Ok(None);
        }
        let id = req_id.unwrap();

        match method {
            "server/discover" => Ok(Some(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {}
            }))),
            "initialize" => {
                let proto = body
                    .get("params")
                    .and_then(|p| p.get("protocolVersion"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("2025-03-26");
                Ok(Some(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "protocolVersion": proto,
                        "capabilities": { "tools": {} },
                        "serverInfo": {
                            "name": "agy-bridge-mcp",
                            "version": env!("CARGO_PKG_VERSION")
                        }
                    }
                })))
            }
            "tools/list" => {
                let tools: Vec<Value> = match self.sessions.get(token) {
                    Some(sess) => sess
                        .tools
                        .iter()
                        .map(|t| {
                            json!({
                                "name": t.name,
                                "description": t.description.clone().unwrap_or_default(),
                                "inputSchema": t.effective_input_schema(),
                            })
                        })
                        .collect(),
                    None => Vec::new(),
                };
                tracing::info!(token = %token, count = tools.len(), "MCP tools/list served");
                Ok(Some(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": { "tools": tools }
                })))
            }
            "tools/call" => {
                let params = body.get("params").cloned().unwrap_or(Value::Null);
                let name = params
                    .get("name")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let arguments = params
                    .get("arguments")
                    .cloned()
                    .unwrap_or_else(|| json!({}));

                let tool_use_id = format!("toolu_{}", &Uuid::new_v4().simple().to_string()[..24]);
                let agy_session_id = self
                    .token_to_session
                    .get(token)
                    .map(|s| s.clone())
                    .unwrap_or_default();

                let (tx, rx) = oneshot::channel();
                self.pending_calls.insert(
                    tool_use_id.clone(),
                    PendingToolCall {
                        responder: tx,
                        agy_session_id,
                        mcp_token: token.to_string(),
                    },
                );

                let sent = if let Some(sess) = self.sessions.get(token) {
                    sess.tool_call_tx
                        .send(IncomingToolCall {
                            id: tool_use_id.clone(),
                            name: name.clone(),
                            input: arguments,
                        })
                        .is_ok()
                } else {
                    false
                };

                if !sent {
                    self.pending_calls.remove(&tool_use_id);
                    return Ok(Some(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "content": [{ "type": "text", "text": "Tool session is no longer active." }],
                            "isError": true
                        }
                    })));
                }

                tracing::info!(tool = %name, tool_use_id = %tool_use_id, "Suspended MCP tools/call awaiting client tool_result");

                match tokio::time::timeout(self.tool_timeout, rx).await {
                    Ok(Ok(res)) => Ok(Some(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "content": res.content,
                            "isError": res.is_error
                        }
                    }))),
                    Ok(Err(_)) => {
                        self.pending_calls.remove(&tool_use_id);
                        Ok(Some(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "content": [{ "type": "text", "text": "Tool call was canceled." }],
                                "isError": true
                            }
                        })))
                    }
                    Err(_) => {
                        self.pending_calls.remove(&tool_use_id);
                        warn!(tool = %name, tool_use_id = %tool_use_id, "MCP tool call timed out waiting for client tool_result");
                        Ok(Some(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "content": [{ "type": "text", "text": "Timed out waiting for client tool_result." }],
                                "isError": true
                            }
                        })))
                    }
                }
            }
            _ => Ok(Some(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {}
            }))),
        }
    }
}
