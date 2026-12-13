use std::sync::{Arc, OnceLock};
use std::time::Duration;

use dashmap::DashMap;
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::anthropic::types::ToolDefinition;
use crate::store::{SessionNote, Store};

pub const SESSION_REMEMBER_TOOL: &str = "session_remember";
pub const SESSION_FORGET_TOOL: &str = "session_forget";

/// Returns bridge-native MCP tool definitions for ephemeral, current-session-only reminders.
pub fn session_memory_tool_definitions() -> Vec<ToolDefinition> {
    vec![
        ToolDefinition {
            kind: None,
            name: SESSION_REMEMBER_TOOL.to_string(),
            description: Some(
                "Save or update a temporary reminder scoped ONLY to the current chat session \
                 (survives follow-up turns and /compact in this chat, automatically vanishes in new chats). \
                 Use for temporary in-session cleanup checklists (e.g. 'delete temporary files/worktree before finishing'), \
                 current-task constraints, or pending follow-ups. NEVER use this for permanent cross-chat memory — \
                 continue using the client's memory system (e.g. Claude Memory / MEMORY.md) for durable cross-session facts."
                    .to_string(),
            ),
            input_schema: Some(json!({
                "type": "object",
                "properties": {
                    "key": {
                        "type": "string",
                        "description": "Short unique snake_case key for this reminder (e.g. 'cleanup_worktree', 'recheck_tests'). Reusing an existing key updates it."
                    },
                    "note": {
                        "type": "string",
                        "description": "Concise reminder text to keep in mind for this session only."
                    }
                },
                "required": ["key", "note"]
            })),
            cache_control: None,
        },
        ToolDefinition {
            kind: None,
            name: SESSION_FORGET_TOOL.to_string(),
            description: Some(
                "Remove a temporary in-session reminder previously saved with `session_remember` \
                 once the task/cleanup is completed or no longer relevant."
                    .to_string(),
            ),
            input_schema: Some(json!({
                "type": "object",
                "properties": {
                    "key": {
                        "type": "string",
                        "description": "Key of the specific session reminder to remove."
                    },
                    "all": {
                        "type": "boolean",
                        "description": "Set to true to clear all temporary reminders for this session."
                    }
                }
            })),
            cache_control: None,
        },
    ]
}

/// Returns true if client tools do not already declare `session_remember` / `session_forget`.
pub fn can_inject_session_memory_tools(client_tools: &[ToolDefinition]) -> bool {
    !client_tools
        .iter()
        .any(|t| t.name == SESSION_REMEMBER_TOOL || t.name == SESSION_FORGET_TOOL)
}

/// Events produced by the internal loopback MCP server toward an active ACP turn driver.
#[derive(Debug, Clone)]
pub enum McpSessionEvent {
    /// Forward a client-declared tool invocation to the Anthropic API client as `tool_use`.
    ToolCall(IncomingToolCall),
    /// Surface a brief bridge-handled notice (e.g. session note saved/forgotten) in UI Thinking.
    ThinkingNotice(String),
}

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
    event_tx: mpsc::UnboundedSender<McpSessionEvent>,
    session_memory_enabled: bool,
}

struct PendingToolCall {
    responder: oneshot::Sender<McpToolResult>,
    agy_session_id: String,
    mcp_token: String,
}

/// Manages internal loopback MCP endpoints (one per tool-enabled ACP session)
/// and bridges `tools/call` <-> Anthropic `tool_use`/`tool_result` turn suspension,
/// plus handles bridge-native session memory tools (`session_remember` / `session_forget`).
pub struct McpRegistry {
    sessions: DashMap<String, RegisteredMcpSession>,
    pending_calls: DashMap<String, PendingToolCall>,
    token_to_session: DashMap<String, String>,
    store: OnceLock<Arc<Store>>,
    tool_timeout: Duration,
}

impl McpRegistry {
    pub fn new(tool_timeout: Duration) -> Self {
        Self {
            sessions: DashMap::new(),
            pending_calls: DashMap::new(),
            token_to_session: DashMap::new(),
            store: OnceLock::new(),
            tool_timeout,
        }
    }

    pub fn attach_store(&self, store: Arc<Store>) {
        let _ = self.store.set(store);
    }

    pub fn register_session(
        &self,
        tools: Vec<ToolDefinition>,
        event_tx: mpsc::UnboundedSender<McpSessionEvent>,
        session_memory_enabled: bool,
    ) -> String {
        let token = Uuid::new_v4().simple().to_string();
        self.register_with_token(&token, tools, event_tx, session_memory_enabled);
        token
    }

    pub fn register_with_token(
        &self,
        token: &str,
        tools: Vec<ToolDefinition>,
        event_tx: mpsc::UnboundedSender<McpSessionEvent>,
        session_memory_enabled: bool,
    ) {
        let enable_mem = session_memory_enabled && can_inject_session_memory_tools(&tools);
        self.sessions.insert(
            token.to_string(),
            RegisteredMcpSession {
                tools,
                event_tx,
                session_memory_enabled: enable_mem,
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
        event_tx: mpsc::UnboundedSender<McpSessionEvent>,
    ) {
        if let Some(mut entry) = self.sessions.get_mut(mcp_token) {
            entry.event_tx = event_tx;
        }
    }

    pub fn update_tools(&self, mcp_token: &str, tools: Vec<ToolDefinition>) {
        if let Some(mut entry) = self.sessions.get_mut(mcp_token) {
            if !can_inject_session_memory_tools(&tools) {
                entry.session_memory_enabled = false;
            }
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
                    Some(sess) => {
                        let mut list: Vec<Value> = sess
                            .tools
                            .iter()
                            .map(|t| {
                                json!({
                                    "name": t.name,
                                    "description": t.description.clone().unwrap_or_default(),
                                    "inputSchema": t.effective_input_schema(),
                                })
                            })
                            .collect();
                        if sess.session_memory_enabled {
                            for t in session_memory_tool_definitions() {
                                list.push(json!({
                                    "name": t.name,
                                    "description": t.description.clone().unwrap_or_default(),
                                    "inputSchema": t.effective_input_schema(),
                                }));
                            }
                        }
                        list
                    }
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

                let agy_session_id = self
                    .token_to_session
                    .get(token)
                    .map(|s| s.clone())
                    .unwrap_or_default();

                // Intercept bridge-native session memory tools locally (never forwarded to client as `tool_use`)
                let is_bridge_session_memory_call = self
                    .sessions
                    .get(token)
                    .map(|s| s.session_memory_enabled)
                    .unwrap_or(false)
                    && (name == SESSION_REMEMBER_TOOL || name == SESSION_FORGET_TOOL);
                if is_bridge_session_memory_call {
                    let (text, is_error, thinking_notice) =
                        self.handle_session_memory_call(&agy_session_id, &name, &arguments);
                    if let Some(notice) = thinking_notice {
                        if let Some(sess) = self.sessions.get(token) {
                            let _ = sess.event_tx.send(McpSessionEvent::ThinkingNotice(notice));
                        }
                    }
                    return Ok(Some(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "content": [{ "type": "text", "text": text }],
                            "isError": is_error
                        }
                    })));
                }

                let tool_use_id = format!("toolu_{}", &Uuid::new_v4().simple().to_string()[..24]);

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
                    sess.event_tx
                        .send(McpSessionEvent::ToolCall(IncomingToolCall {
                            id: tool_use_id.clone(),
                            name: name.clone(),
                            input: arguments,
                        }))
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

    fn handle_session_memory_call(
        &self,
        agy_session_id: &str,
        tool_name: &str,
        arguments: &Value,
    ) -> (String, bool, Option<String>) {
        let Some(store) = self.store.get() else {
            return (
                "Session memory store is not available.".to_string(),
                true,
                None,
            );
        };
        if agy_session_id.is_empty() {
            return (
                "Session memory is not bound to an active session yet.".to_string(),
                true,
                None,
            );
        }

        if tool_name == SESSION_REMEMBER_TOOL {
            let raw_key = arguments.get("key").and_then(|v| v.as_str()).unwrap_or("");
            let raw_note = arguments
                .get("note")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim();

            if raw_note.is_empty() {
                return ("`note` must be a non-empty string.".to_string(), true, None);
            }

            let key = sanitize_note_key(raw_key);
            let note = truncate_chars(raw_note, 1000);
            match store.upsert_session_note(agy_session_id, &key, &note) {
                Ok(all_notes) => {
                    let preview = truncate_chars(&note.replace('\n', " "), 140);
                    info!(
                        session_id = %agy_session_id,
                        key = %key,
                        active_count = all_notes.len(),
                        "Saved session-only memory note"
                    );
                    let notice = format!("\n[Session note saved: {key} — {preview}]\n");
                    let summary = format_notes_status(
                        &format!("Saved session-only note [{key}]."),
                        &all_notes,
                    );
                    (summary, false, Some(notice))
                }
                Err(e) => (format!("Failed to save session note: {e}"), true, None),
            }
        } else {
            let clear_all = arguments
                .get("all")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let raw_key = arguments.get("key").and_then(|v| v.as_str()).unwrap_or("");

            if clear_all {
                match store.clear_session_notes(agy_session_id) {
                    Ok(removed) => {
                        info!(
                            session_id = %agy_session_id,
                            removed,
                            "Cleared all session-only memory notes"
                        );
                        let notice = if removed > 0 {
                            Some(format!("\n[Session notes cleared ({removed} removed)]\n"))
                        } else {
                            None
                        };
                        (
                            format!("Cleared {removed} session-only note(s)."),
                            false,
                            notice,
                        )
                    }
                    Err(e) => (format!("Failed to clear session notes: {e}"), true, None),
                }
            } else {
                let key = raw_key.trim();
                if key.is_empty() {
                    return (
                        "Provide either `key` or `all: true` to `session_forget`.".to_string(),
                        true,
                        None,
                    );
                }
                match store.delete_session_note(agy_session_id, key) {
                    Ok((removed, remaining)) => {
                        if removed {
                            info!(
                                session_id = %agy_session_id,
                                key = %key,
                                remaining = remaining.len(),
                                "Forgot session-only memory note"
                            );
                            let notice = format!("\n[Session note forgotten: {key}]\n");
                            let summary = format_notes_status(
                                &format!("Removed session note [{key}]."),
                                &remaining,
                            );
                            (summary, false, Some(notice))
                        } else {
                            let summary = format_notes_status(
                                &format!("No session note found with key [{key}]."),
                                &remaining,
                            );
                            (summary, false, None)
                        }
                    }
                    Err(e) => (format!("Failed to forget session note: {e}"), true, None),
                }
            }
        }
    }
}

fn sanitize_note_key(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return format!("note_{}", &Uuid::new_v4().simple().to_string()[..6]);
    }
    let cleaned: String = trimmed
        .chars()
        .take(64)
        .map(|c| {
            if c.is_alphanumeric() || matches!(c, '_' | '-' | '.') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let cleaned = cleaned.trim_matches('_').to_string();
    if cleaned.is_empty() {
        format!("note_{}", &Uuid::new_v4().simple().to_string()[..6])
    } else {
        cleaned
    }
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    let mut iter = s.chars();
    let taken: String = iter.by_ref().take(max_chars).collect();
    if iter.next().is_some() {
        format!("{taken}…")
    } else {
        taken
    }
}

fn format_notes_status(header: &str, notes: &[SessionNote]) -> String {
    if notes.is_empty() {
        format!("{header} Active session notes: 0.")
    } else {
        let mut out = format!("{header} Active session notes ({}):", notes.len());
        for n in notes {
            out.push_str(&format!("\n- [{}]: {}", n.key, n.content));
        }
        out
    }
}
