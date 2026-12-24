use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use dashmap::DashMap;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, Semaphore, mpsc};
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::acp::client::AcpSupervisor;
use crate::acp::protocol::{
    AcpMcpServerHttp, AcpModelInfo, AcpPromptBlock, AcpResource, AcpSessionEvent, AcpUsage,
};
use crate::anthropic::error::ApiError;
use crate::anthropic::models::{ModelMapper, ResolvedModel};
use crate::anthropic::tokens::estimate_text_tokens;
use crate::anthropic::types::{
    ContentBlock, DocumentSource, ImageSource, Message, MessageContent, MessagesRequest,
    MessagesResponse, ResponseContentBlock, StopReason, SystemPrompt, ThinkingConfig, ToolChoice,
    ToolDefinition, ToolResultContent, Usage,
};
use crate::config::Config;
use crate::mcp::{
    IncomingToolCall, McpRegistry, McpSessionEvent, McpToolResult, SESSION_FORGET_TOOL,
    SESSION_REMEMBER_TOOL, can_inject_session_memory_tools,
};
use crate::store::{SessionNote, Store};
use crate::usage::UsageCache;

/// Events delivered from a running ACP turn to the HTTP streaming/non-streaming handler.
#[derive(Debug, Clone)]
pub enum TurnStreamItem {
    ThinkingDelta(String),
    TextDelta(String),
    ToolCalls(Vec<IncomingToolCall>),
    Finished {
        stop_reason: StopReason,
        stop_sequence: Option<String>,
        usage: Usage,
    },
    Error(ApiError),
}

/// Shared broker linking a long-lived background `session/prompt` task to
/// one or more sequential HTTP request consumers (across `tool_use` -> `tool_result` handoffs).
struct TurnBroker {
    agy_session_id: String,
    model_used: String,
    system_hash: String,
    tools_hash: Mutex<String>,
    mcp_token: Option<String>,
    /// Swappable channel for the currently attached HTTP response consumer.
    consumer: Mutex<Option<mpsc::UnboundedSender<TurnStreamItem>>>,
    /// Small queue for items produced in the brief instant before the next consumer attaches.
    backlog: Mutex<Vec<TurnStreamItem>>,
    /// True while the turn is intentionally paused waiting for client `tool_result`.
    awaiting_tool_result: AtomicBool,
    /// True once the underlying `session/prompt` has completed or failed.
    completed: AtomicBool,
    /// Accumulated assistant content for updating SQLite prefix hash upon completion.
    acc_text: Mutex<String>,
    acc_tool_uses: Mutex<Vec<IncomingToolCall>>,
    /// True for throwaway side-requests (e.g. Claude Desktop `[SUGGESTION MODE]`) whose
    /// forked/temporary ACP session must never overwrite SQLite prefix hashes and should
    /// be closed immediately when the turn finishes.
    ephemeral: bool,
    /// When this turn is a `/compact` or auto-compact summarization of an existing session
    /// that holds active session-only notes, stores that source `agy_session_id` so we can
    /// record a compaction handoff snippet once the summary is generated.
    compaction_source_session_id: Option<String>,
    /// Context size known BEFORE this turn started (used to detect upstream `agy` compaction drops).
    initial_peak_context_tokens: u64,
    /// Set mid-turn when upstream `agy` emits a sharp context drop or compaction event; consumed
    /// on the very next `tool_result` (or persisted to `needs_memory_reinject` if no tool follows).
    pending_compaction_reinject: AtomicBool,
    /// True once instructions & memory were re-injected mid-turn after a compaction.
    reinjected_during_turn: AtomicBool,
    /// Set when a mid-turn compaction reinjection had to be truncated to stay under `agy`'s
    /// 10 KiB MCP inline spill limit, so the full `<restored_instructions_and_memory>` block
    /// is still delivered verbatim on the next `session/prompt` turn.
    deferred_full_memory_reinject: AtomicBool,
    /// Final observed context state written by `spawn_turn_driver` and persisted by `persist_completion`.
    final_context_tokens: AtomicU64,
    final_context_window_size: AtomicU64,
    needs_memory_reinject_after_turn: AtomicBool,
}

impl TurnBroker {
    #[allow(clippy::too_many_arguments)]
    fn new(
        agy_session_id: String,
        model_used: String,
        system_hash: String,
        tools_hash: String,
        mcp_token: Option<String>,
        ephemeral: bool,
        compaction_source_session_id: Option<String>,
        initial_peak_context_tokens: u64,
    ) -> Self {
        Self {
            agy_session_id,
            model_used,
            system_hash,
            tools_hash: Mutex::new(tools_hash),
            mcp_token,
            consumer: Mutex::new(None),
            backlog: Mutex::new(Vec::new()),
            awaiting_tool_result: AtomicBool::new(false),
            completed: AtomicBool::new(false),
            acc_text: Mutex::new(String::new()),
            acc_tool_uses: Mutex::new(Vec::new()),
            ephemeral,
            compaction_source_session_id,
            initial_peak_context_tokens,
            pending_compaction_reinject: AtomicBool::new(false),
            reinjected_during_turn: AtomicBool::new(false),
            deferred_full_memory_reinject: AtomicBool::new(false),
            final_context_tokens: AtomicU64::new(initial_peak_context_tokens),
            final_context_window_size: AtomicU64::new(0),
            needs_memory_reinject_after_turn: AtomicBool::new(false),
        }
    }

    async fn attach_consumer(&self) -> mpsc::UnboundedReceiver<TurnStreamItem> {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut backlog = self.backlog.lock().await;
        for item in backlog.drain(..) {
            let _ = tx.send(item);
        }
        *self.consumer.lock().await = Some(tx);
        rx
    }

    async fn detach_consumer(&self) {
        *self.consumer.lock().await = None;
    }

    async fn emit(&self, item: TurnStreamItem) {
        let mut consumer_guard = self.consumer.lock().await;
        if let Some(tx) = consumer_guard.as_ref() {
            if tx.send(item.clone()).is_ok() {
                return;
            }
            *consumer_guard = None;
        }
        drop(consumer_guard);
        self.backlog.lock().await.push(item);
    }
}

/// Handle returned to HTTP endpoints for reading a streaming or non-streaming turn.
/// Dropping this handle while the turn is active (and NOT parked awaiting `tool_result`)
/// cancels the underlying `agy acp` turn to stop token generation immediately.
pub struct ActiveTurnStream {
    pub message_id: String,
    pub requested_model: String,
    pub agy_session_id: String,
    pub session_reused: bool,
    pub include_thinking: bool,
    pub stop_sequences: Vec<String>,
    pub max_tokens: u32,
    pub request_messages: Vec<Message>,
    pub rx: mpsc::UnboundedReceiver<TurnStreamItem>,
    broker: Arc<TurnBroker>,
    acp: Arc<AcpSupervisor>,
    store: Arc<Store>,
    started_at: Instant,
    finished_normally: bool,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

#[derive(Debug, Clone)]
pub struct TurnResponseMeta {
    pub agy_session_id: String,
    pub agy_model_id: String,
    pub session_reused: bool,
}

impl ActiveTurnStream {
    pub fn agy_model_id(&self) -> &str {
        &self.broker.model_used
    }

    pub fn mark_finished(&mut self) {
        self.finished_normally = true;
    }

    pub async fn persist_completion(
        &self,
        assistant_blocks: &[ResponseContentBlock],
        stop_reason: StopReason,
        usage: &Usage,
    ) {
        let duration_ms = self.started_at.elapsed().as_millis() as u64;
        let cached = usage.cache_read_input_tokens.unwrap_or(0);

        // If this turn compacted an existing session that has session-only notes, record a
        // deterministic summary snippet so the post-compaction continuation turn inherits them.
        if stop_reason != StopReason::ToolUse {
            if let Some(ref src_sid) = self.broker.compaction_source_session_id {
                let assistant_text: String = assistant_blocks
                    .iter()
                    .filter_map(|b| match b {
                        ResponseContentBlock::Text { text } => Some(text.as_str()),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                if let Some(snippet) = extract_compaction_summary_snippet(&assistant_text) {
                    if let Err(e) = self.store.record_compaction_handoff(src_sid, &snippet) {
                        warn!(error = %e, "Failed to record compaction handoff in SQLite");
                    } else {
                        info!(
                            source_session_id = %src_sid,
                            snippet_len = snippet.len(),
                            "Recorded compaction handoff for session-only memory notes"
                        );
                    }
                }
            }
        }

        // NEVER persist a mid-tool-call suspended session OR an ephemeral throwaway turn
        // (such as Claude Desktop's automatic `[SUGGESTION MODE]` side-request) as a
        // resumable prefix in SQLite!
        if stop_reason != StopReason::ToolUse && !self.broker.ephemeral {
            let mut updated_msgs = self.request_messages.clone();
            let blocks: Vec<ContentBlock> = assistant_blocks
                .iter()
                .filter_map(|b| match b {
                    ResponseContentBlock::Text { text } => Some(ContentBlock::Text {
                        text: text.clone(),
                        cache_control: None,
                    }),
                    ResponseContentBlock::ToolUse { id, name, input } => {
                        Some(ContentBlock::ToolUse {
                            id: id.clone(),
                            name: name.clone(),
                            input: input.clone(),
                            cache_control: None,
                        })
                    }
                    ResponseContentBlock::Thinking { .. } => None,
                })
                .collect();

            if !blocks.is_empty() {
                updated_msgs.push(Message {
                    role: "assistant".to_string(),
                    content: MessageContent::Blocks(blocks),
                });
            }

            let new_prefix_hash = compute_messages_hash(&self.broker.system_hash, &updated_msgs);
            let new_messages_hash = compute_messages_only_hash(&updated_msgs);
            let current_tools_hash = self.broker.tools_hash.lock().await.clone();

            if let Err(e) = self.store.upsert_session(
                &self.agy_session_id,
                &new_prefix_hash,
                &new_messages_hash,
                &self.broker.system_hash,
                &current_tools_hash,
                &self.broker.model_used,
                self.broker.mcp_token.as_deref(),
                updated_msgs.len(),
                usage.input_tokens,
                usage.output_tokens,
                cached,
            ) {
                warn!(error = %e, "Failed to persist session state in SQLite");
            } else {
                let ctx_tokens = self.broker.final_context_tokens.load(Ordering::SeqCst);
                let win_size = self.broker.final_context_window_size.load(Ordering::SeqCst);
                let needs_reinject = self
                    .broker
                    .needs_memory_reinject_after_turn
                    .load(Ordering::SeqCst);
                if let Err(e) = self.store.update_session_context_state(
                    &self.agy_session_id,
                    ctx_tokens,
                    win_size,
                    needs_reinject,
                ) {
                    warn!(error = %e, "Failed to persist session context/compaction state in SQLite");
                }
            }
        }

        if let Err(e) = self.store.record_request(
            &self.agy_session_id,
            &self.requested_model,
            self.session_reused,
            usage.input_tokens,
            usage.output_tokens,
            cached,
            duration_ms,
        ) {
            warn!(error = %e, "Failed to record request telemetry in SQLite");
        }
    }
}

impl Drop for ActiveTurnStream {
    fn drop(&mut self) {
        if !self.finished_normally
            && !self.broker.awaiting_tool_result.load(Ordering::SeqCst)
            && !self.broker.completed.load(Ordering::SeqCst)
        {
            let acp = self.acp.clone();
            let sid = self.agy_session_id.clone();
            debug!(session_id = %sid, "Client disconnected mid-turn; sending session/cancel to agy");
            tokio::spawn(async move {
                acp.cancel_session(&sid).await;
            });
        }
    }
}

/// Live per-session upstream context window tracking used to detect silent `agy`
/// auto-compactions and automatically re-inject client system instructions + memory rules.
#[derive(Debug, Clone, Default)]
struct SessionContextState {
    last_context_tokens: u64,
    context_window_size: u64,
    needs_memory_reinject: bool,
    proactive_refreshed_at_peak: u64,
}

struct ReusedWarmSession {
    session_id: String,
    mcp_token: Option<String>,
    mcp_rx: Option<mpsc::UnboundedReceiver<McpSessionEvent>>,
    ctx_state: Option<SessionContextState>,
}

/// Core orchestration engine mapping Anthropic API calls to stateful `agy acp` sessions.
pub struct BridgeEngine {
    pub config: Arc<Config>,
    pub acp: Arc<AcpSupervisor>,
    pub mcp: Arc<McpRegistry>,
    pub store: Arc<Store>,
    pub mapper: Arc<ModelMapper>,
    pub usage_cache: Arc<UsageCache>,
    http_client: reqwest::Client,
    concurrency: Arc<Semaphore>,
    /// Per-ACP-session mutex so concurrent requests on the same session serialize cleanly.
    session_locks: DashMap<String, Arc<Mutex<()>>>,
    /// ACP sessions currently executing or parked mid-tool-call -> active `agy_model_id`
    /// (never reused via prefix match; also lets sub-requests avoid same-family concurrent 429s).
    busy_sessions: DashMap<String, String>,
    /// Parked turns waiting for a client `tool_result` (indexed by `tool_use_id`).
    parked_turns: DashMap<String, Arc<TurnBroker>>,
    /// Active MCP token -> latest `agy_session_id` mapping.
    session_mcp_tokens: DashMap<String, String>,
    /// Per-session upstream context token & compaction tracking.
    session_context: DashMap<String, SessionContextState>,
    /// LRU order of currently open ACP sessions (evicts oldest idle session past cap to prevent MCP bloat).
    open_session_lru: Mutex<std::collections::VecDeque<String>>,
    /// Actual bound loopback port for internal MCP server URLs.
    internal_port: Mutex<u16>,
}

impl BridgeEngine {
    pub fn new(
        config: Arc<Config>,
        acp: Arc<AcpSupervisor>,
        mcp: Arc<McpRegistry>,
        store: Arc<Store>,
    ) -> Self {
        mcp.attach_store(store.clone());
        let mapper = Arc::new(
            ModelMapper::new(
                config.default_model.clone(),
                config.model_map.clone(),
                config.expose_all_models,
            )
            .with_max_input_tokens(config.max_input_tokens),
        );
        let http_client = reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .user_agent(concat!("agy-bridge/", env!("CARGO_PKG_VERSION")))
            .build()
            .expect("Failed to construct reqwest client");
        let port = config.port;
        let max_conc = config.max_concurrency;
        let usage_cache = Arc::new(
            UsageCache::new(config.agy_bin.clone(), config.usage_cache_ttl)
                .with_proxy(config.agy_proxy.clone(), config.agy_no_proxy.clone()),
        );
        Self {
            config,
            acp,
            mcp,
            store,
            mapper,
            usage_cache,
            http_client,
            concurrency: Arc::new(Semaphore::new(max_conc)),
            session_locks: DashMap::new(),
            busy_sessions: DashMap::new(),
            parked_turns: DashMap::new(),
            session_mcp_tokens: DashMap::new(),
            session_context: DashMap::new(),
            open_session_lru: Mutex::new(std::collections::VecDeque::new()),
            internal_port: Mutex::new(port),
        }
    }

    pub async fn set_internal_port(&self, port: u16) {
        *self.internal_port.lock().await = port;
    }

    fn session_lock(&self, session_id: &str) -> Arc<Mutex<()>> {
        self.session_locks
            .entry(session_id.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    /// Background task that periodically closes idle ACP sessions to save memory
    /// while preserving their IDs in SQLite for transparent `session/resume`.
    pub fn start_idle_sweeper(self: &Arc<Self>) {
        let engine = self.clone();
        let ttl = engine.config.session_idle_ttl;
        if ttl.is_zero() {
            return;
        }
        tokio::spawn(async move {
            let interval = (ttl / 4).max(Duration::from_secs(60));
            let mut ticker = tokio::time::interval(interval);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                let cutoff = (chrono::Utc::now()
                    - chrono::Duration::from_std(ttl)
                        .unwrap_or_else(|_| chrono::Duration::minutes(30)))
                .to_rfc3339();
                if let Ok(idle_ids) = engine.store.find_idle_sessions(&cutoff) {
                    for sid in idle_ids {
                        if engine.busy_sessions.contains_key(&sid) {
                            continue;
                        }
                        if let Some((_, tok)) = engine.session_mcp_tokens.remove(&sid) {
                            engine.mcp.unregister_session(&tok);
                        }
                        engine.acp.close_session(&sid).await;
                        engine.session_locks.remove(&sid);
                    }
                }
                engine.prune_stale_parked_turns();
                prune_old_overflow_files();
            }
        });
    }

    /// Removes `parked_turns` entries whose turn finished or whose MCP tool call timed out/canceled.
    fn prune_stale_parked_turns(&self) {
        self.parked_turns.retain(|tid, broker| {
            !broker.completed.load(Ordering::SeqCst)
                && broker.awaiting_tool_result.load(Ordering::SeqCst)
                && self.mcp.has_pending_call(tid)
        });
    }

    /// Start a streaming turn (used by both `stream: true` and `stream: false` handlers).
    pub async fn start_message_turn(
        self: &Arc<Self>,
        req: MessagesRequest,
    ) -> Result<ActiveTurnStream, ApiError> {
        if req.messages.is_empty() {
            return Err(ApiError::invalid_request("`messages` must not be empty"));
        }

        let permit = self
            .concurrency
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| ApiError::overloaded("Server shutting down"))?;

        let started_at = Instant::now();
        let message_id = format!("msg_{}", &Uuid::new_v4().simple().to_string()[..24]);
        let include_thinking = req
            .thinking
            .as_ref()
            .map(ThinkingConfig::is_enabled)
            .unwrap_or(false);
        let stop_sequences = req.stop_sequences.clone().unwrap_or_default();

        // 1. Check if this request is delivering `tool_result` for a suspended MCP turn!
        //    Also capture any user interjection text/images sent alongside or right after
        //    the `tool_result` (e.g. mid-turn user messages queued in Claude Desktop) so
        //    they are NEVER silently dropped!
        let extracted = extract_trailing_tool_results(&req.messages);
        if !extracted.tool_results.is_empty() {
            let mut matched_broker: Option<Arc<TurnBroker>> = None;
            let mut matched_tids: HashSet<String> = HashSet::new();
            for (tid, _) in &extracted.tool_results {
                if let Some((_, broker)) = self.parked_turns.remove(tid) {
                    matched_tids.insert(tid.clone());
                    matched_broker = Some(broker);
                }
            }
            if let Some(broker) = matched_broker {
                let has_interjection = !extracted.interjection_texts.is_empty()
                    || !extracted.interjection_images.is_empty();
                let has_system_notif = !extracted.system_notifications.is_empty();
                info!(
                    session_id = %broker.agy_session_id,
                    tool_results = extracted.tool_results.len(),
                    has_interjection,
                    has_system_notif,
                    "Resuming suspended ACP turn with client tool_result(s)"
                );
                // If client dynamically loaded more tools (e.g. via ToolSearch), update tools_hash & MCP registry
                let (latest_tools, _) = partition_tools(&req);
                let latest_tools_hash = compute_tools_hash(&latest_tools);
                *broker.tools_hash.lock().await = latest_tools_hash;
                if let Some(ref tok) = broker.mcp_token {
                    self.mcp.update_tools(tok, latest_tools);
                }
                // Attach new consumer BEFORE resolving MCP oneshots so no continuation tokens are lost!
                broker.awaiting_tool_result.store(false, Ordering::SeqCst);
                let rx = broker.attach_consumer().await;

                // If upstream `agy` auto-compacted mid-turn before this tool_result came back,
                // immediately restore `<system_instructions>`, CLAUDE.md, MEMORY.md, and active
                // session notes alongside the tool_result so the next model step never runs blind!
                let mid_turn_restored_memory = if broker
                    .pending_compaction_reinject
                    .swap(false, Ordering::SeqCst)
                {
                    let sys_text = req
                        .system
                        .as_ref()
                        .map(SystemPrompt::to_plain_text)
                        .unwrap_or_default();
                    let split_idx = find_delta_split_index(&req.messages);
                    let mut restored = build_restored_instructions_and_memory_block(
                        &sys_text,
                        &req.messages[..split_idx],
                        "mid_turn_compaction",
                    )
                    .unwrap_or_default();
                    if let Ok(active_notes) = self.store.list_session_notes(&broker.agy_session_id)
                    {
                        if !active_notes.is_empty() {
                            restored.push_str(&format_session_memory_prompt_block(
                                &active_notes,
                                false,
                            ));
                        }
                    }
                    if restored.is_empty() {
                        None
                    } else {
                        broker.reinjected_during_turn.store(true, Ordering::SeqCst);
                        info!(
                            session_id = %broker.agy_session_id,
                            restored_bytes = restored.len(),
                            "Re-injecting system instructions & memory mid-turn alongside tool_result after upstream compaction"
                        );
                        Some(restored)
                    }
                } else {
                    None
                };

                let mut converted_results: Vec<(String, McpToolResult)> =
                    Vec::with_capacity(extracted.tool_results.len());
                for (tid, result) in extracted.tool_results {
                    let mcp_res = self.convert_tool_result_to_mcp(&result).await;
                    converted_results.push((tid, mcp_res));
                }

                // Prefer attaching mid-turn piggybacks (subagent `<task-notification>`, user
                // interjections, compaction restore) to the smallest matched pending tool result
                // so maximum inline space stays available under `agy`'s 10 KiB MCP spill limit!
                let piggyback_idx = converted_results
                    .iter()
                    .enumerate()
                    .filter(|(_, (tid, _))| matched_tids.contains(tid))
                    .min_by_key(|(_, (_, res))| mcp_result_text_bytes(res))
                    .map(|(i, _)| i)
                    .unwrap_or_else(|| converted_results.len().saturating_sub(1));

                let mut interjection_media: Vec<Value> = Vec::new();
                for img in &extracted.interjection_images {
                    match img {
                        ImageSource::Base64 { media_type, data } => {
                            interjection_media.push(json!({
                                "type": "image",
                                "data": data,
                                "mimeType": media_type
                            }));
                        }
                        ImageSource::Url { url } => {
                            if let Ok((bytes, mime)) =
                                self.fetch_remote_media(url, "image/png").await
                            {
                                interjection_media.push(json!({
                                    "type": "image",
                                    "data": BASE64.encode(&bytes),
                                    "mimeType": mime
                                }));
                            }
                        }
                    }
                }

                for (idx, (tid, mcp_res)) in converted_results.into_iter().enumerate() {
                    let original_tool_bytes = mcp_result_text_bytes(&mcp_res);
                    let built = if idx == piggyback_idx {
                        if !extracted.system_notifications.is_empty() {
                            let notif_bytes: usize =
                                extracted.system_notifications.iter().map(String::len).sum();
                            info!(
                                session_id = %broker.agy_session_id,
                                notifications = extracted.system_notifications.len(),
                                notification_bytes = notif_bytes,
                                tool_bytes = original_tool_bytes,
                                "Delivering mid-turn system/subagent notification alongside MCP tool_result"
                            );
                        }
                        if !extracted.interjection_texts.is_empty() {
                            let interj_bytes: usize =
                                extracted.interjection_texts.iter().map(String::len).sum();
                            info!(
                                session_id = %broker.agy_session_id,
                                interjection_bytes = interj_bytes,
                                "Delivering mid-turn user message alongside MCP tool_result"
                            );
                        }
                        let mut b = assemble_spill_safe_mcp_result(
                            mcp_res,
                            Some(MidTurnPiggybacks {
                                interjection_texts: &extracted.interjection_texts,
                                system_notifications: &extracted.system_notifications,
                                restored_memory: mid_turn_restored_memory.as_deref(),
                            }),
                            AGY_MCP_INLINE_SAFE_BYTES,
                        );
                        if b.restored_memory_truncated {
                            broker
                                .deferred_full_memory_reinject
                                .store(true, Ordering::SeqCst);
                            info!(
                                session_id = %broker.agy_session_id,
                                "Mid-turn restored memory exceeded 10 KiB MCP inline limit; delivered compact rules excerpt and scheduled full restore on next turn"
                            );
                        }
                        b.result.content.append(&mut interjection_media);
                        b
                    } else {
                        assemble_spill_safe_mcp_result(mcp_res, None, AGY_MCP_INLINE_SAFE_BYTES)
                    };

                    if built.spilled_any {
                        let final_bytes = mcp_result_text_bytes(&built.result);
                        info!(
                            session_id = %broker.agy_session_id,
                            tool_use_id = %tid,
                            original_tool_bytes,
                            final_inline_bytes = final_bytes,
                            "Bounded MCP tool_result under 10 KiB to prevent opaque agy spill and keep notifications/preview inline"
                        );
                    }
                    self.mcp.resolve_tool_call(&tid, built.result);
                }

                return Ok(ActiveTurnStream {
                    message_id,
                    requested_model: req.model,
                    agy_session_id: broker.agy_session_id.clone(),
                    session_reused: true,
                    include_thinking,
                    stop_sequences,
                    max_tokens: req.max_tokens,
                    request_messages: req.messages,
                    rx,
                    broker,
                    acp: self.acp.clone(),
                    store: self.store.clone(),
                    started_at,
                    finished_normally: false,
                    _permit: permit,
                });
            }
        }

        // 2. Normal turn (or fresh conversation / branch / post-restart resume)
        let available_models = self.acp.available_models().await;
        let mut resolved_model = self.mapper.resolve(
            &req.model,
            req.thinking.as_ref(),
            req.output_config.as_ref(),
            &available_models,
        );

        let system_text = req
            .system
            .as_ref()
            .map(SystemPrompt::to_plain_text)
            .unwrap_or_default();
        let (active_tools, has_server_web_tools) = partition_tools(&req);

        // Antigravity can rate-limit (429 RESOURCE_EXHAUSTED) burst helper sub-requests on the same
        // model family while a parent session is parked mid-tool-call (e.g. Claude Desktop's
        // `WebSearch` and `WebFetch` sub-requests fired on the parent's model). Route server-side
        // web searches and tool-less helper sub-requests (only when a parked parent turn is on the
        // same non-lightweight model family!) onto a fast non-conflicting family, while keeping
        // unrelated clients' concurrent requests (e.g. Haiku / Hydrogen batch jobs) on their
        // requested model.
        self.prune_stale_parked_turns();
        let parked_models: Vec<String> = self
            .parked_turns
            .iter()
            .map(|entry| entry.value().model_used.clone())
            .collect();
        let is_parked_helper_subrequest = req.messages.len() == 1
            && active_tools.is_empty()
            && should_route_parked_helper(&resolved_model.agy_model_id, &parked_models);
        if has_server_web_tools || is_parked_helper_subrequest {
            let busy_models: Vec<String> = self
                .busy_sessions
                .iter()
                .map(|entry| entry.value().clone())
                .collect();
            if let Some(alt) = pick_non_conflicting_helper_model(
                &resolved_model.agy_model_id,
                &busy_models,
                &available_models,
                has_server_web_tools,
            ) {
                info!(
                    original = %resolved_model.agy_model_id,
                    chosen = %alt.agy_model_id,
                    has_server_web = has_server_web_tools,
                    busy_count = busy_models.len(),
                    parked_count = parked_models.len(),
                    "Routing sub-request / web search to non-conflicting model to avoid concurrent 429"
                );
                resolved_model = alt;
            }
        }

        let system_hash = compute_system_hash(&system_text, req.output_config.as_ref());
        let tools_hash = compute_tools_hash(&active_tools);

        // Try prefix matching against stored sessions using all messages BEFORE the new trailing turn!
        let split_idx = find_delta_split_index(&req.messages);
        let prefix_msgs = &req.messages[..split_idx];
        let delta_msgs = &req.messages[split_idx..];

        // Claude Desktop fires an automatic `[SUGGESTION MODE: ...]` request ~45ms after every
        // EndTurn on top of the main conversation. If we mutated the main warm ACP session for
        // that throwaway suggestion, it would poison SQLite's `prefix_hash` and force a massive
        // cold-start bootstrap on the user's real next message. Instead, fork the warm session
        // (preserving KV-cache!) and close the ephemeral fork right after the turn finishes.
        let is_ephemeral = is_ephemeral_suggestion_request(delta_msgs);
        let is_structured_json = req
            .output_config
            .as_ref()
            .and_then(|c| c.format.as_ref())
            .is_some();
        let enable_session_memory = !active_tools.is_empty()
            && !is_ephemeral
            && !has_server_web_tools
            && !is_structured_json
            && can_inject_session_memory_tools(&active_tools);
        let is_compaction = !is_ephemeral
            && !prefix_msgs.is_empty()
            && is_compaction_request(delta_msgs, &system_text, active_tools.is_empty());

        let mut compaction_source_session_id: Option<String> = None;
        let mut compaction_notes_for_prompt: Vec<SessionNote> = Vec::new();
        let mut inherit_notes_from: Option<String> = None;
        let mut restored_notes_notice: Option<String> = None;

        let mut reused_session: Option<ReusedWarmSession> = None;
        if !prefix_msgs.is_empty() {
            let prefix_hash = compute_messages_hash(&system_hash, prefix_msgs);
            if let Ok(Some(rec)) =
                self.store
                    .find_session_by_prefix(&prefix_hash, &system_hash, &tools_hash)
            {
                if self.busy_sessions.contains_key(&rec.agy_session_id) {
                    warn!(
                        session_id = %rec.agy_session_id,
                        "Skipping busy ACP session; creating fresh session instead"
                    );
                } else {
                    // Register MCP tools BEFORE session/resume so agy's tools/list immediately sees them!
                    let (mcp_servers, mcp_tok, mcp_rx) = self
                        .prepare_mcp_for_resume(
                            &active_tools,
                            rec.mcp_token.as_deref(),
                            &rec.agy_session_id,
                            enable_session_memory,
                        )
                        .await;
                    if self
                        .acp
                        .ensure_session_loaded(&rec.agy_session_id, mcp_servers)
                        .await
                        .is_ok()
                    {
                        if is_ephemeral {
                            match self.acp.fork_session(&rec.agy_session_id).await {
                                Ok(forked) => {
                                    info!(
                                        parent_session_id = %rec.agy_session_id,
                                        fork_session_id = %forked.session_id,
                                        prefix_msgs = prefix_msgs.len(),
                                        "Forked warm ACP session for ephemeral suggestion request (parent preserved)"
                                    );
                                    reused_session = Some(ReusedWarmSession {
                                        session_id: forked.session_id,
                                        mcp_token: None,
                                        mcp_rx: None,
                                        ctx_state: None,
                                    });
                                }
                                Err(e) => {
                                    warn!(
                                        parent_session_id = %rec.agy_session_id,
                                        error = %e,
                                        "Failed to fork warm ACP session for ephemeral request; falling back to isolated fresh session"
                                    );
                                }
                            }
                        } else {
                            if is_compaction {
                                if let Ok(notes) =
                                    self.store.list_session_notes(&rec.agy_session_id)
                                {
                                    if !notes.is_empty() {
                                        compaction_source_session_id =
                                            Some(rec.agy_session_id.clone());
                                        compaction_notes_for_prompt = notes;
                                    }
                                }
                            }
                            // Hydrate per-session upstream context tracking (in-memory preferred,
                            // falling back to SQLite across restarts / idle eviction).
                            let ctx_state = self
                                .session_context
                                .get(&rec.agy_session_id)
                                .map(|s| s.clone())
                                .unwrap_or_else(|| SessionContextState {
                                    last_context_tokens: rec.last_context_tokens,
                                    context_window_size: rec.context_window_size,
                                    needs_memory_reinject: rec.needs_memory_reinject,
                                    proactive_refreshed_at_peak: 0,
                                });
                            info!(
                                session_id = %rec.agy_session_id,
                                prefix_msgs = prefix_msgs.len(),
                                delta_msgs = delta_msgs.len(),
                                last_ctx = ctx_state.last_context_tokens,
                                window_size = ctx_state.context_window_size,
                                needs_reinject = ctx_state.needs_memory_reinject,
                                "Reusing warm ACP session (delta-only prompt for max cache hit)"
                            );
                            reused_session = Some(ReusedWarmSession {
                                session_id: rec.agy_session_id,
                                mcp_token: mcp_tok,
                                mcp_rx,
                                ctx_state: Some(ctx_state),
                            });
                        }
                    }
                }
            }
        }

        // If exact `(prefix_hash, system_hash, tools_hash)` missed (e.g. `/compact` runs with
        // `tools: []` and its own system prompt, or user toggled MCP plugins mid-chat), check
        // pure `messages_hash` so session-only notes seamlessly survive both compaction and tool changes.
        if reused_session.is_none() && !prefix_msgs.is_empty() && !is_ephemeral {
            let prefix_messages_hash = compute_messages_only_hash(prefix_msgs);
            if let Ok(Some(prev_rec)) = self
                .store
                .find_session_by_messages_hash(&prefix_messages_hash)
            {
                if let Ok(prev_notes) = self.store.list_session_notes(&prev_rec.agy_session_id) {
                    if !prev_notes.is_empty() {
                        if is_compaction {
                            info!(
                                source_session_id = %prev_rec.agy_session_id,
                                notes = prev_notes.len(),
                                "Detected compaction of session with active notes; arming compaction handoff"
                            );
                            compaction_source_session_id = Some(prev_rec.agy_session_id);
                            compaction_notes_for_prompt = prev_notes;
                        } else {
                            inherit_notes_from = Some(prev_rec.agy_session_id);
                        }
                    }
                }
            }
        }

        let is_ephemeral_turn = is_ephemeral || (is_compaction && reused_session.is_none());
        let mut memory_restore_notice: Option<String> = None;
        let mut initial_peak_context_tokens: u64 = 0;

        let (agy_session_id, session_reused, mcp_token, mcp_event_rx, mut prompt_blocks) =
            if let Some(ReusedWarmSession {
                session_id: sid,
                mcp_token: existing_mcp_token,
                mcp_rx,
                ctx_state: ctx_opt,
            }) = reused_session
            {
                let mut blocks = self
                    .build_delta_prompt_blocks(delta_msgs, req.tool_choice.as_ref())
                    .await?;

                if let Some(mut ctx_state) = ctx_opt {
                    initial_peak_context_tokens = ctx_state.last_context_tokens;
                    if !is_ephemeral && !is_compaction {
                        if ctx_state.needs_memory_reinject {
                            if let Some(restored) = build_restored_instructions_and_memory_block(
                                &system_text,
                                prefix_msgs,
                                "post_compaction",
                            ) {
                                info!(
                                    session_id = %sid,
                                    restored_bytes = restored.len(),
                                    last_ctx = ctx_state.last_context_tokens,
                                    "Re-injecting client system instructions & memory rules after upstream agy compaction"
                                );
                                blocks.insert(0, AcpPromptBlock::Text { text: restored });
                                memory_restore_notice = Some(
                                    "\n[Restored system instructions & memory rules after upstream agy compaction]\n"
                                        .to_string(),
                                );
                            }
                            ctx_state.needs_memory_reinject = false;
                            ctx_state.proactive_refreshed_at_peak = 0;
                            self.session_context.insert(sid.clone(), ctx_state);
                        } else if should_proactively_refresh_memory(
                            ctx_state.last_context_tokens,
                            ctx_state.context_window_size,
                            ctx_state.proactive_refreshed_at_peak,
                        ) {
                            if let Some(restored) = build_restored_instructions_and_memory_block(
                                &system_text,
                                prefix_msgs,
                                "approaching_compaction",
                            ) {
                                info!(
                                    session_id = %sid,
                                    restored_bytes = restored.len(),
                                    last_ctx = ctx_state.last_context_tokens,
                                    window_size = ctx_state.context_window_size,
                                    "Proactively refreshing client system instructions & memory rules before upstream agy compaction"
                                );
                                blocks.insert(0, AcpPromptBlock::Text { text: restored });
                                memory_restore_notice = Some(
                                    "\n[Proactively refreshed instructions & memory rules ahead of upstream compaction]\n"
                                        .to_string(),
                                );
                            }
                            ctx_state.proactive_refreshed_at_peak = ctx_state.last_context_tokens;
                            self.session_context.insert(sid.clone(), ctx_state);
                        }
                    }
                }

                (sid, true, existing_mcp_token, mcp_rx, blocks)
            } else {
                // Create a brand new ACP session with full system prompt + optional MCP tool server.
                // Skip MCP tool registration for ephemeral suggestion-mode requests (they never use tools).
                let bootstrap_tools: &[ToolDefinition] =
                    if is_ephemeral { &[] } else { &active_tools };
                let (mcp_servers, mcp_tok, mcp_server_name, mcp_event_rx) =
                    if !bootstrap_tools.is_empty() {
                        let (event_tx, event_rx) = mpsc::unbounded_channel();
                        let tok = self.mcp.register_session(
                            bootstrap_tools.to_vec(),
                            event_tx,
                            enable_session_memory,
                        );
                        let srv_name = format!("agybridge_{}", &tok[..8]);
                        let port = *self.internal_port.lock().await;
                        let srv = AcpMcpServerHttp {
                            kind: "http".to_string(),
                            name: srv_name.clone(),
                            url: format!("http://127.0.0.1:{port}/_internal/mcp/{tok}"),
                            headers: vec![],
                        };
                        (vec![srv], Some(tok), Some(srv_name), Some(event_rx))
                    } else {
                        (vec![], None, None, None)
                    };

                let (session_sys_append, inline_sys_prefix) = build_bridge_system_prompt(
                    &system_text,
                    bootstrap_tools,
                    mcp_server_name.as_deref(),
                    has_server_web_tools && !is_ephemeral,
                    req.output_config.as_ref(),
                    self.config.allow_builtin_tools,
                    enable_session_memory,
                );

                let sess = self
                    .acp
                    .create_session(
                        if session_sys_append.is_empty() {
                            None
                        } else {
                            Some(session_sys_append.as_str())
                        },
                        mcp_servers,
                    )
                    .await
                    .map_err(|e| {
                        if let Some(ref tok) = mcp_tok {
                            self.mcp.unregister_session(tok);
                        }
                        map_acp_error(e)
                    })?;

                if let Some(ref tok) = mcp_tok {
                    self.mcp.bind_agy_session(tok, &sess.session_id);
                    self.session_mcp_tokens
                        .insert(sess.session_id.clone(), tok.clone());
                }

                // Carry over session-only notes either from a same-chat cold start (e.g. tools changed)
                // or from a recorded `/compact` / auto-compact handoff matching `messages[0]`.
                if let Some(ref prev_sid) = inherit_notes_from {
                    if let Ok(copied) = self.store.copy_session_notes(prev_sid, &sess.session_id) {
                        if !copied.is_empty() {
                            info!(
                                from_session_id = %prev_sid,
                                to_session_id = %sess.session_id,
                                count = copied.len(),
                                "Carried over session-only notes to fresh session"
                            );
                        }
                    }
                } else if !is_ephemeral && !is_compaction && !req.messages.is_empty() {
                    let first_text = blocks_to_plain_text(&req.messages[0].content.into_blocks());
                    if first_text.len() >= 40 {
                        let norm = normalize_whitespace(&first_text);
                        if let Ok(Some(src_sid)) = self.store.find_compaction_handoff_match(&norm) {
                            if let Ok(copied) =
                                self.store.copy_session_notes(&src_sid, &sess.session_id)
                            {
                                if !copied.is_empty() {
                                    let keys: Vec<&str> =
                                        copied.iter().map(|n| n.key.as_str()).collect();
                                    info!(
                                        from_session_id = %src_sid,
                                        to_session_id = %sess.session_id,
                                        count = copied.len(),
                                        "Restored session-only notes across compaction"
                                    );
                                    restored_notes_notice = Some(format!(
                                        "\n[Session notes restored after compaction: {}]\n",
                                        keys.join(", ")
                                    ));
                                }
                            }
                        }
                    }
                }

                let sys_prefix_bytes = inline_sys_prefix.as_ref().map_or(0, String::len);
                let mut blocks = self
                    .build_bootstrap_prompt_blocks(
                        &req.messages,
                        req.tool_choice.as_ref(),
                        sys_prefix_bytes,
                    )
                    .await?;
                if let Some(sys_prefix) = inline_sys_prefix {
                    blocks.insert(0, AcpPromptBlock::Text { text: sys_prefix });
                }
                (sess.session_id, false, mcp_tok, mcp_event_rx, blocks)
            };

        // Inject active session-only reminders at the tail of the delta prompt (never into the
        // system prompt, so historical prefix KV cache stays 100% warm; 0 extra tokens when empty).
        if !is_ephemeral {
            if !compaction_notes_for_prompt.is_empty() {
                prompt_blocks.push(AcpPromptBlock::Text {
                    text: format_session_memory_prompt_block(&compaction_notes_for_prompt, true),
                });
            } else if let Ok(active_notes) = self.store.list_session_notes(&agy_session_id) {
                if !active_notes.is_empty() {
                    prompt_blocks.push(AcpPromptBlock::Text {
                        text: format_session_memory_prompt_block(&active_notes, false),
                    });
                }
            }
        }

        // Record LRU & evict oldest idle ACP session if > max live sessions are open
        // (skip for ephemeral forked/temporary sessions since they are closed right after the turn).
        if !is_ephemeral_turn {
            self.touch_open_session(&agy_session_id).await;
        }

        // Configure model and thought level for this turn
        if let Err(e) = self
            .acp
            .configure_session(
                &agy_session_id,
                &resolved_model.agy_model_id,
                resolved_model.thought_level.as_deref(),
            )
            .await
        {
            if is_ephemeral_turn {
                self.acp.close_session(&agy_session_id).await;
            }
            return Err(map_acp_error(e));
        }

        let broker = Arc::new(TurnBroker::new(
            agy_session_id.clone(),
            resolved_model.agy_model_id.clone(),
            system_hash,
            tools_hash,
            mcp_token.clone(),
            is_ephemeral_turn,
            compaction_source_session_id,
            initial_peak_context_tokens,
        ));
        let rx = broker.attach_consumer().await;
        if let Some(notice) = memory_restore_notice {
            broker.emit(TurnStreamItem::ThinkingDelta(notice)).await;
        }
        if let Some(notice) = restored_notes_notice {
            broker.emit(TurnStreamItem::ThinkingDelta(notice)).await;
        }

        let disable_parallel = matches!(
            req.tool_choice,
            Some(ToolChoice::Auto {
                disable_parallel_tool_use: Some(true)
            }) | Some(ToolChoice::Any {
                disable_parallel_tool_use: Some(true)
            }) | Some(ToolChoice::Tool {
                disable_parallel_tool_use: Some(true),
                ..
            })
        );

        // Spawn background turn driver that pumps ACP events + MCP tool calls into `broker`.
        self.spawn_turn_driver(
            broker.clone(),
            prompt_blocks,
            mcp_event_rx,
            disable_parallel,
        );

        Ok(ActiveTurnStream {
            message_id,
            requested_model: req.model,
            agy_session_id,
            session_reused,
            include_thinking,
            stop_sequences,
            max_tokens: req.max_tokens,
            request_messages: req.messages,
            rx,
            broker,
            acp: self.acp.clone(),
            store: self.store.clone(),
            started_at,
            finished_normally: false,
            _permit: permit,
        })
    }

    async fn prepare_mcp_for_resume(
        &self,
        active_tools: &[ToolDefinition],
        existing_token: Option<&str>,
        agy_session_id: &str,
        enable_session_memory: bool,
    ) -> (
        Vec<AcpMcpServerHttp>,
        Option<String>,
        Option<mpsc::UnboundedReceiver<McpSessionEvent>>,
    ) {
        if active_tools.is_empty() {
            return (vec![], None, None);
        }
        let port = *self.internal_port.lock().await;
        let (event_tx, event_rx) = mpsc::unbounded_channel();
        let tok = match existing_token {
            Some(existing) => {
                self.mcp.register_with_token(
                    existing,
                    active_tools.to_vec(),
                    event_tx,
                    enable_session_memory,
                );
                existing.to_string()
            }
            None => {
                self.mcp
                    .register_session(active_tools.to_vec(), event_tx, enable_session_memory)
            }
        };
        self.mcp.bind_agy_session(&tok, agy_session_id);
        let srv_name = format!("agybridge_{}", &tok[..8]);
        (
            vec![AcpMcpServerHttp {
                kind: "http".to_string(),
                name: srv_name,
                url: format!("http://127.0.0.1:{port}/_internal/mcp/{tok}"),
                headers: vec![],
            }],
            Some(tok),
            Some(event_rx),
        )
    }

    async fn touch_open_session(&self, session_id: &str) {
        let max_open_acp_sessions = self.config.max_concurrency.max(16);
        let to_evict: Vec<String> = {
            let mut lru = self.open_session_lru.lock().await;
            lru.retain(|s| s != session_id);
            lru.push_back(session_id.to_string());
            let mut evicted = Vec::new();
            while lru.len() > max_open_acp_sessions {
                let Some(idx) = lru.iter().position(|s| !self.busy_sessions.contains_key(s)) else {
                    // All open sessions are actively running/parked
                    break;
                };
                if let Some(candidate) = lru.remove(idx) {
                    evicted.push(candidate);
                }
            }
            evicted
        };
        for sid in to_evict {
            debug!(session_id = %sid, "Evicting oldest idle ACP session to keep agy lean");
            if let Some((_, tok)) = self.session_mcp_tokens.remove(&sid) {
                self.mcp.unregister_session(&tok);
            }
            self.acp.close_session(&sid).await;
            self.session_locks.remove(&sid);
        }
    }

    fn spawn_turn_driver(
        self: &Arc<Self>,
        broker: Arc<TurnBroker>,
        prompt_blocks: Vec<AcpPromptBlock>,
        mut mcp_event_rx: Option<mpsc::UnboundedReceiver<McpSessionEvent>>,
        disable_parallel_tools: bool,
    ) {
        struct TurnCleanupGuard {
            engine: Arc<BridgeEngine>,
            sid: String,
            broker: Arc<TurnBroker>,
        }

        impl Drop for TurnCleanupGuard {
            fn drop(&mut self) {
                self.broker.completed.store(true, Ordering::SeqCst);
                self.broker
                    .awaiting_tool_result
                    .store(false, Ordering::SeqCst);
                self.engine.busy_sessions.remove(&self.sid);
                self.engine
                    .parked_turns
                    .retain(|_, b| !Arc::ptr_eq(b, &self.broker));
            }
        }

        let engine = self.clone();
        let sid = broker.agy_session_id.clone();
        self.busy_sessions
            .insert(sid.clone(), broker.model_used.clone());
        let cleanup_guard = TurnCleanupGuard {
            engine: engine.clone(),
            sid: sid.clone(),
            broker: broker.clone(),
        };

        tokio::spawn(async move {
            let _cleanup_guard = cleanup_guard;
            let lock = engine.session_lock(&sid);
            let _session_guard = lock.lock().await;

            let (acp_ev_tx, mut acp_ev_rx) = mpsc::unbounded_channel::<AcpSessionEvent>();
            let acp = engine.acp.clone();
            let sid_prompt = sid.clone();
            let prompt_fut =
                tokio::spawn(
                    async move { acp.prompt(&sid_prompt, prompt_blocks, acp_ev_tx).await },
                );
            tokio::pin!(prompt_fut);

            let mut prompt_result: Option<anyhow::Result<crate::acp::protocol::AcpPromptResult>> =
                None;
            let mut got_first_thought = false;
            let mut got_first_text = false;
            let mut suppressed_rate_limit: Option<(String, u64)> = None;
            let mut suppressed_transport_error: Option<String> = None;
            let mut latest_context_used: u64 = 0;
            let mut latest_context_size: u64 = 0;
            let mut turn_peak_ctx: u64 = broker.initial_peak_context_tokens;
            let mut tool_rounds: u64 = 0;

            loop {
                tokio::select! {
                    biased;

                    // 1. Incoming MCP events (client tool calls suspend turn; bridge-native session memory notices stream to Thinking!)
                    maybe_mcp = recv_optional(&mut mcp_event_rx) => {
                        match maybe_mcp {
                            Some(McpSessionEvent::ThinkingNotice(notice)) => {
                                got_first_thought = true;
                                broker.emit(TurnStreamItem::ThinkingDelta(notice)).await;
                            }
                            Some(McpSessionEvent::ToolCall(first_tc)) => {
                                let mut batch = vec![first_tc];
                                if !disable_parallel_tools {
                                    // Tight coalesce window (15ms): catches genuinely concurrent loopback
                                    // MCP calls without adding 120ms dead latency to every sequential call.
                                    let deadline = tokio::time::Instant::now() + Duration::from_millis(15);
                                    while let Ok(Some(next_ev)) = tokio::time::timeout_at(deadline, recv_optional(&mut mcp_event_rx)).await {
                                        match next_ev {
                                            McpSessionEvent::ToolCall(tc) => batch.push(tc),
                                            McpSessionEvent::ThinkingNotice(notice) => {
                                                got_first_thought = true;
                                                broker.emit(TurnStreamItem::ThinkingDelta(notice)).await;
                                            }
                                        }
                                    }
                                }
                                broker.awaiting_tool_result.store(true, Ordering::SeqCst);
                                {
                                    let mut acc = broker.acc_tool_uses.lock().await;
                                    acc.extend(batch.clone());
                                }
                                for tc in &batch {
                                    engine.parked_turns.insert(tc.id.clone(), broker.clone());
                                }
                                tool_rounds += 1;
                                broker.emit(TurnStreamItem::ToolCalls(batch)).await;
                                // Detach current HTTP consumer so the next POST /v1/messages with tool_result attaches cleanly
                                broker.detach_consumer().await;
                            }
                            None => {
                                // Channel closed; stop polling it so other select branches aren't starved
                                mcp_event_rx = None;
                            }
                        }
                    }

                    // 2. Streaming ACP chunks (text & thinking)
                    maybe_ev = acp_ev_rx.recv() => {
                        match maybe_ev {
                            Some(AcpSessionEvent::TextChunk(text)) => {
                                if !text.is_empty() {
                                    if let Some((ref mut err_buf, _)) = suppressed_rate_limit {
                                        err_buf.push_str(&text);
                                        continue;
                                    }
                                    if let Some(ref mut err_buf) = suppressed_transport_error {
                                        err_buf.push_str(&text);
                                        continue;
                                    }
                                    if !got_first_text
                                        && !got_first_thought
                                        && broker.acc_tool_uses.lock().await.is_empty()
                                    {
                                        if let Some(retry_secs) =
                                            detect_upstream_rate_limit_text(&text)
                                        {
                                            warn!(
                                                session_id = %sid,
                                                model = %broker.model_used,
                                                retry_after_secs = retry_secs,
                                                "Detected upstream rate-limit error text from agy"
                                            );
                                            suppressed_rate_limit = Some((text, retry_secs));
                                            got_first_text = true;
                                            continue;
                                        }
                                    }
                                    if let Some((clean_prefix, err_banner)) =
                                        split_upstream_transport_error_banner(&text)
                                    {
                                        if !clean_prefix.is_empty() {
                                            if !got_first_text {
                                                info!(session_id = %sid, "ACP first text chunk received");
                                            }
                                            broker.acc_text.lock().await.push_str(clean_prefix);
                                            broker
                                                .emit(TurnStreamItem::TextDelta(
                                                    clean_prefix.to_string(),
                                                ))
                                                .await;
                                        }
                                        warn!(
                                            session_id = %sid,
                                            model = %broker.model_used,
                                            error_banner = %err_banner.trim(),
                                            "Detected inline upstream transport error banner from agy; converting to API error"
                                        );
                                        suppressed_transport_error = Some(err_banner.to_string());
                                        got_first_text = true;
                                        continue;
                                    }
                                    if !got_first_text {
                                        got_first_text = true;
                                        info!(session_id = %sid, "ACP first text chunk received");
                                    }
                                    broker.acc_text.lock().await.push_str(&text);
                                    broker.emit(TurnStreamItem::TextDelta(text)).await;
                                }
                            }
                            Some(AcpSessionEvent::ThoughtChunk(thought)) => {
                                if !thought.is_empty() {
                                    if !got_first_thought {
                                        got_first_thought = true;
                                        info!(session_id = %sid, "ACP first thought chunk received");
                                    }
                                    broker.emit(TurnStreamItem::ThinkingDelta(thought)).await;
                                }
                            }
                            Some(AcpSessionEvent::ToolCall {
                                name,
                                status,
                                ..
                            }) => {
                                let is_bridge_mcp = name == "call_mcp_tool"
                                    || crate::acp::client::is_bridge_mcp_tool(&name, "");
                                if !is_bridge_mcp {
                                    warn!(
                                        session_id = %sid,
                                        tool = %name,
                                        status = %status,
                                        "ACP invoked non-MCP built-in tool"
                                    );
                                    if status == "in_progress" {
                                        broker
                                            .emit(TurnStreamItem::ThinkingDelta(format!(
                                                "\n[Internal tool: {name}]\n"
                                            )))
                                            .await;
                                    }
                                } else {
                                    info!(session_id = %sid, tool = %name, status = %status, "ACP internal tool step");
                                }
                            }
                            Some(AcpSessionEvent::UsageUpdate { used, size }) => {
                                if size > 0 {
                                    latest_context_size = size;
                                }
                                if used > 0 {
                                    latest_context_used = used;
                                    if !broker.ephemeral && is_upstream_compaction_drop(turn_peak_ctx, used) {
                                        warn!(
                                            session_id = %sid,
                                            prev_ctx = turn_peak_ctx,
                                            new_ctx = used,
                                            window_size = latest_context_size,
                                            "Detected upstream agy auto-compaction mid-turn; arming instructions & memory restoration"
                                        );
                                        broker.pending_compaction_reinject.store(true, Ordering::SeqCst);
                                        got_first_thought = true;
                                        broker
                                            .emit(TurnStreamItem::ThinkingDelta(format!(
                                                "\n[Upstream agy compaction detected ({}k → {}k tokens) — restoring system instructions & memory rules]\n",
                                                turn_peak_ctx / 1000,
                                                used / 1000
                                            )))
                                            .await;
                                        turn_peak_ctx = used;
                                    } else {
                                        turn_peak_ctx = turn_peak_ctx.max(used);
                                    }
                                }
                            }
                            Some(AcpSessionEvent::CompactionDetected(kind)) => {
                                if !broker.ephemeral {
                                    warn!(
                                        session_id = %sid,
                                        event = %kind,
                                        "Upstream agy reported session compaction; arming instructions & memory restoration"
                                    );
                                    broker.pending_compaction_reinject.store(true, Ordering::SeqCst);
                                    got_first_thought = true;
                                    broker
                                        .emit(TurnStreamItem::ThinkingDelta(
                                            "\n[Upstream agy compaction detected — restoring system instructions & memory rules]\n"
                                                .to_string(),
                                        ))
                                        .await;
                                }
                            }
                            None => {
                                // Wait for prompt_fut to resolve
                                if let Ok(res) = (&mut prompt_fut).await {
                                    prompt_result = Some(res);
                                }
                                break;
                            }
                        }
                    }

                    // 3. ACP prompt completion
                    join_res = &mut prompt_fut => {
                        match join_res {
                            Ok(res) => prompt_result = Some(res),
                            Err(e) => prompt_result = Some(Err(anyhow::anyhow!("Prompt task panicked: {e}"))),
                        }
                        // Drain any remaining buffered events from acp_ev_rx
                        while let Ok(ev) = acp_ev_rx.try_recv() {
                            match ev {
                                AcpSessionEvent::TextChunk(text) if !text.is_empty() => {
                                    if let Some((ref mut err_buf, _)) = suppressed_rate_limit {
                                        err_buf.push_str(&text);
                                        continue;
                                    }
                                    if let Some(ref mut err_buf) = suppressed_transport_error {
                                        err_buf.push_str(&text);
                                        continue;
                                    }
                                    if !got_first_text
                                        && !got_first_thought
                                        && broker.acc_tool_uses.lock().await.is_empty()
                                    {
                                        if let Some(retry_secs) =
                                            detect_upstream_rate_limit_text(&text)
                                        {
                                            suppressed_rate_limit = Some((text, retry_secs));
                                            got_first_text = true;
                                            continue;
                                        }
                                    }
                                    if let Some((clean_prefix, err_banner)) =
                                        split_upstream_transport_error_banner(&text)
                                    {
                                        if !clean_prefix.is_empty() {
                                            broker.acc_text.lock().await.push_str(clean_prefix);
                                            broker
                                                .emit(TurnStreamItem::TextDelta(
                                                    clean_prefix.to_string(),
                                                ))
                                                .await;
                                        }
                                        warn!(
                                            session_id = %sid,
                                            model = %broker.model_used,
                                            error_banner = %err_banner.trim(),
                                            "Detected inline upstream transport error banner from agy; converting to API error"
                                        );
                                        suppressed_transport_error = Some(err_banner.to_string());
                                        got_first_text = true;
                                        continue;
                                    }
                                    got_first_text = true;
                                    broker.acc_text.lock().await.push_str(&text);
                                    broker.emit(TurnStreamItem::TextDelta(text)).await;
                                }
                                AcpSessionEvent::ThoughtChunk(thought) if !thought.is_empty() => {
                                    got_first_thought = true;
                                    broker.emit(TurnStreamItem::ThinkingDelta(thought)).await;
                                }
                                AcpSessionEvent::UsageUpdate { used, size } => {
                                    if size > 0 {
                                        latest_context_size = size;
                                    }
                                    if used > 0 {
                                        latest_context_used = used;
                                        if !broker.ephemeral
                                            && is_upstream_compaction_drop(turn_peak_ctx, used)
                                        {
                                            warn!(
                                                session_id = %sid,
                                                prev_ctx = turn_peak_ctx,
                                                new_ctx = used,
                                                window_size = latest_context_size,
                                                "Detected upstream agy auto-compaction in buffered turn events; arming instructions & memory restoration"
                                            );
                                            broker
                                                .pending_compaction_reinject
                                                .store(true, Ordering::SeqCst);
                                            turn_peak_ctx = used;
                                        } else {
                                            turn_peak_ctx = turn_peak_ctx.max(used);
                                        }
                                    }
                                }
                                AcpSessionEvent::CompactionDetected(kind) if !broker.ephemeral => {
                                    warn!(
                                        session_id = %sid,
                                        event = %kind,
                                        "Upstream agy reported session compaction in buffered events; arming instructions & memory restoration"
                                    );
                                    broker
                                        .pending_compaction_reinject
                                        .store(true, Ordering::SeqCst);
                                }
                                _ => {}
                            }
                        }
                        break;
                    }
                }
            }

            broker.completed.store(true, Ordering::SeqCst);
            broker.awaiting_tool_result.store(false, Ordering::SeqCst);
            engine.busy_sessions.remove(&sid);
            engine.parked_turns.retain(|_, b| !Arc::ptr_eq(b, &broker));

            let mut close_corrupted_session = false;
            match prompt_result {
                Some(Ok(res)) => {
                    if let Some((err_text, retry_secs)) = suppressed_rate_limit {
                        broker
                            .emit(TurnStreamItem::Error(
                                ApiError::rate_limit_with_retry(err_text.trim(), retry_secs)
                                    .with_agy_model(broker.model_used.clone()),
                            ))
                            .await;
                    } else if let Some(err_text) = suppressed_transport_error {
                        close_corrupted_session = true;
                        broker
                            .emit(TurnStreamItem::Error(
                                ApiError::internal(err_text.trim())
                                    .with_agy_model(broker.model_used.clone()),
                            ))
                            .await;
                    } else {
                        let full_text = broker.acc_text.lock().await.clone();
                        let trailing_transport_err = full_text
                            .lines()
                            .rev()
                            .find(|l| !l.trim().is_empty())
                            .filter(|l| detect_upstream_transport_error_text(l))
                            .map(|l| l.trim().to_string());

                        if !got_first_thought
                            && broker.acc_tool_uses.lock().await.is_empty()
                            && res.usage.input_tokens == 0
                            && detect_upstream_rate_limit_text(&full_text).is_some()
                        {
                            let retry_secs =
                                detect_upstream_rate_limit_text(&full_text).unwrap_or(60);
                            broker
                                .emit(TurnStreamItem::Error(
                                    ApiError::rate_limit_with_retry(full_text.trim(), retry_secs)
                                        .with_agy_model(broker.model_used.clone()),
                                ))
                                .await;
                        } else if let Some(err_line) = trailing_transport_err {
                            warn!(
                                session_id = %sid,
                                model = %broker.model_used,
                                error_banner = %err_line,
                                "Detected trailing inline upstream transport error banner across chunks; converting to API error"
                            );
                            close_corrupted_session = true;
                            broker
                                .emit(TurnStreamItem::Error(
                                    ApiError::internal(&err_line)
                                        .with_agy_model(broker.model_used.clone()),
                                ))
                                .await;
                        } else {
                            let stop_reason = map_acp_stop_reason(&res.stop_reason);
                            let usage =
                                normalize_turn_usage(&res.usage, latest_context_used, tool_rounds);
                            if !broker.ephemeral {
                                let observed_ctx = if latest_context_used > 0 {
                                    latest_context_used
                                } else {
                                    usage
                                        .input_tokens
                                        .saturating_add(usage.cache_read_input_tokens.unwrap_or(0))
                                };
                                let drop_at_end =
                                    is_upstream_compaction_drop(turn_peak_ctx, observed_ctx);
                                if drop_at_end {
                                    warn!(
                                        session_id = %sid,
                                        prev_ctx = turn_peak_ctx,
                                        new_ctx = observed_ctx,
                                        window_size = latest_context_size,
                                        "Detected upstream agy auto-compaction at turn completion; arming instructions & memory restoration for next turn"
                                    );
                                }
                                let still_pending = broker
                                    .pending_compaction_reinject
                                    .load(Ordering::SeqCst)
                                    || broker.deferred_full_memory_reinject.load(Ordering::SeqCst)
                                    || drop_at_end;
                                let reinjected_mid_turn =
                                    broker.reinjected_during_turn.load(Ordering::SeqCst);

                                let prev_state = engine
                                    .session_context
                                    .get(&sid)
                                    .map(|s| s.clone())
                                    .unwrap_or_default();
                                let new_ctx = if observed_ctx > 0 {
                                    observed_ctx
                                } else {
                                    prev_state.last_context_tokens
                                };
                                let new_win = if latest_context_size > 0 {
                                    latest_context_size
                                } else {
                                    prev_state.context_window_size
                                };
                                let new_proactive_peak = if still_pending || reinjected_mid_turn {
                                    0
                                } else {
                                    prev_state.proactive_refreshed_at_peak
                                };

                                engine.session_context.insert(
                                    sid.clone(),
                                    SessionContextState {
                                        last_context_tokens: new_ctx,
                                        context_window_size: new_win,
                                        needs_memory_reinject: still_pending,
                                        proactive_refreshed_at_peak: new_proactive_peak,
                                    },
                                );
                                broker.final_context_tokens.store(new_ctx, Ordering::SeqCst);
                                broker
                                    .final_context_window_size
                                    .store(new_win, Ordering::SeqCst);
                                broker
                                    .needs_memory_reinject_after_turn
                                    .store(still_pending, Ordering::SeqCst);
                            }
                            broker
                                .emit(TurnStreamItem::Finished {
                                    stop_reason,
                                    stop_sequence: None,
                                    usage,
                                })
                                .await;
                        }
                    }
                }
                Some(Err(e)) => {
                    broker
                        .emit(TurnStreamItem::Error(
                            map_acp_error(e).with_agy_model(broker.model_used.clone()),
                        ))
                        .await;
                }
                None => {
                    broker
                        .emit(TurnStreamItem::Error(
                            ApiError::internal("ACP prompt stream ended unexpectedly")
                                .with_agy_model(broker.model_used.clone()),
                        ))
                        .await;
                }
            }

            // Release the per-session guard before cleaning up locks / closing ephemeral or corrupted sessions.
            drop(_session_guard);
            if broker.ephemeral || close_corrupted_session {
                if close_corrupted_session && !broker.ephemeral {
                    if let Some((_, tok)) = engine.session_mcp_tokens.remove(&sid) {
                        engine.mcp.unregister_session(&tok);
                    }
                }
                engine.acp.close_session(&sid).await;
                engine.session_locks.remove(&sid);
            }
        });
    }

    /// Execute a full non-streaming `/v1/messages` turn and assemble the complete `MessagesResponse`.
    pub async fn run_message_non_streaming(
        self: &Arc<Self>,
        req: MessagesRequest,
    ) -> Result<MessagesResponse, ApiError> {
        let (resp, _) = self.run_message_non_streaming_with_meta(req).await?;
        Ok(resp)
    }

    /// Same as `run_message_non_streaming`, also returning diagnostic bridge metadata for HTTP headers.
    pub async fn run_message_non_streaming_with_meta(
        self: &Arc<Self>,
        req: MessagesRequest,
    ) -> Result<(MessagesResponse, TurnResponseMeta), ApiError> {
        let mut stream = self.start_message_turn(req).await?;
        let meta = TurnResponseMeta {
            agy_session_id: stream.agy_session_id.clone(),
            agy_model_id: stream.agy_model_id().to_string(),
            session_reused: stream.session_reused,
        };
        let mut thinking_buf = String::new();
        let mut text_buf = String::new();
        let mut tool_uses: Vec<IncomingToolCall> = Vec::new();
        let mut stop_filter = StopSequenceFilter::new(stream.stop_sequences.clone());
        let mut final_stop_reason = StopReason::EndTurn;
        let mut final_stop_seq: Option<String> = None;
        let mut final_usage = Usage::default();
        let mut emitted_output_tokens = 0u64;

        let timeout_fut = async {
            while let Some(item) = stream.rx.recv().await {
                match item {
                    TurnStreamItem::ThinkingDelta(t) => {
                        if stream.include_thinking {
                            thinking_buf.push_str(&t);
                        }
                    }
                    TurnStreamItem::TextDelta(t) => match stop_filter.push(&t) {
                        StopFilterOutput::Emit(chunk) => {
                            text_buf.push_str(&chunk);
                            emitted_output_tokens = estimate_text_tokens(&text_buf);
                            if emitted_output_tokens >= stream.max_tokens as u64 {
                                final_stop_reason = StopReason::MaxTokens;
                                self.acp.cancel_session(&stream.agy_session_id).await;
                                break;
                            }
                        }
                        StopFilterOutput::Matched { before, sequence } => {
                            text_buf.push_str(&before);
                            final_stop_reason = StopReason::StopSequence;
                            final_stop_seq = Some(sequence);
                            self.acp.cancel_session(&stream.agy_session_id).await;
                            break;
                        }
                    },
                    TurnStreamItem::ToolCalls(calls) => {
                        let tail = stop_filter.flush();
                        text_buf.push_str(&tail);
                        tool_uses = calls;
                        final_stop_reason = StopReason::ToolUse;
                        break;
                    }
                    TurnStreamItem::Finished {
                        stop_reason,
                        stop_sequence,
                        usage,
                    } => {
                        let tail = stop_filter.flush();
                        text_buf.push_str(&tail);
                        final_stop_reason = stop_reason;
                        final_stop_seq = stop_sequence;
                        final_usage = usage;
                        break;
                    }
                    TurnStreamItem::Error(err) => {
                        return Err(err);
                    }
                }
            }
            Ok(())
        };

        if let Some(limit) = self.config.request_timeout {
            tokio::time::timeout(limit, timeout_fut)
                .await
                .map_err(|_| ApiError::overloaded("Request timed out waiting for agy"))??;
        } else {
            timeout_fut.await?;
        }

        stream.mark_finished();

        let mut content = Vec::new();
        if stream.include_thinking && !thinking_buf.is_empty() {
            content.push(ResponseContentBlock::Thinking {
                thinking: thinking_buf,
                signature: format!("agy_sig_{}", &stream.message_id[4..]),
            });
        }
        if !text_buf.is_empty() || tool_uses.is_empty() {
            content.push(ResponseContentBlock::Text { text: text_buf });
        }
        for tc in tool_uses {
            content.push(ResponseContentBlock::ToolUse {
                id: tc.id,
                name: tc.name,
                input: tc.input,
            });
        }

        if final_usage.output_tokens == 0 {
            final_usage.output_tokens = emitted_output_tokens.max(1);
        }

        stream
            .persist_completion(&content, final_stop_reason, &final_usage)
            .await;

        Ok((
            MessagesResponse {
                id: stream.message_id.clone(),
                kind: "message".to_string(),
                role: "assistant".to_string(),
                content,
                model: stream.requested_model.clone(),
                stop_reason: Some(final_stop_reason),
                stop_sequence: final_stop_seq,
                usage: final_usage,
            },
            meta,
        ))
    }

    async fn build_delta_prompt_blocks(
        &self,
        delta_msgs: &[Message],
        tool_choice: Option<&ToolChoice>,
    ) -> Result<Vec<AcpPromptBlock>, ApiError> {
        let mut out = Vec::new();
        for msg in delta_msgs {
            if msg.role == "assistant" {
                // Assistant prefill at the end of messages
                let prefill = blocks_to_plain_text(&msg.content.into_blocks());
                if !prefill.is_empty() {
                    out.push(AcpPromptBlock::Text {
                        text: format!(
                            "\n[Continue your response seamlessly starting directly after this prefix without repeating it:]\n{prefill}"
                        ),
                    });
                }
            } else {
                let converted = self
                    .convert_content_blocks(&msg.content.into_blocks())
                    .await?;
                out.extend(converted);
            }
        }
        if let Some(hint) = tool_choice_hint(tool_choice) {
            out.push(AcpPromptBlock::Text { text: hint });
        }
        if out.is_empty() {
            out.push(AcpPromptBlock::Text {
                text: "Continue.".to_string(),
            });
        }
        Ok(out)
    }

    async fn build_bootstrap_prompt_blocks(
        &self,
        messages: &[Message],
        tool_choice: Option<&ToolChoice>,
        sys_prefix_bytes: usize,
    ) -> Result<Vec<AcpPromptBlock>, ApiError> {
        // Split history from the trailing active turn using the exact same rules as delta reuse,
        // so trailing `["user", "system"]` (Claude Desktop reminders) or assistant prefills are
        // NEVER swallowed into `<conversation_history>` or misclassified!
        let split_idx = find_delta_split_index(messages);
        let history_msgs = &messages[..split_idx];
        let current_msgs = &messages[split_idx..];

        let current_blocks = self
            .build_delta_prompt_blocks(current_msgs, tool_choice)
            .await?;

        if history_msgs.is_empty() {
            return Ok(current_blocks);
        }

        let current_bytes: usize = current_blocks
            .iter()
            .map(|b| match b {
                AcpPromptBlock::Text { text } => text.len(),
                _ => 0,
            })
            .sum();

        // Keep total cold-start prompt safely under `agy acp`'s ~256 KiB single-prompt cap
        // so `agy` never silently truncates the tail (`<truncated N bytes>`) and drops the
        // recent context + user's current question.
        let mut history_budget = MAX_BOOTSTRAP_PROMPT_BYTES
            .saturating_sub(
                sys_prefix_bytes
                    .saturating_add(current_bytes)
                    .saturating_add(4_096),
            )
            .max(16_000);

        let (mut transcript, mut kept_indices, original_bytes, mut omitted_turns) =
            build_budgeted_history_transcript(history_msgs, history_budget);

        // If cold-start compaction shortened or omitted older turns (including Turn 0's CLAUDE.md /
        // MEMORY.md reminders or earlier-read memory files), preserve those persistent rules/memory
        // blocks verbatim in a dedicated block so cold-start compaction NEVER drops rules!
        let mut preserved_memory_block: Option<String> = None;
        if omitted_turns > 0 || transcript.len() < original_bytes {
            let mem_cap = (history_budget / 3).clamp(12_000, 48_000);
            if let Some(mem_block) =
                build_missing_persistent_memory_block(history_msgs, &transcript, mem_cap)
            {
                let reduced_budget = history_budget.saturating_sub(mem_block.len()).max(16_000);
                if reduced_budget < history_budget {
                    history_budget = reduced_budget;
                    let (t2, k2, _, o2) =
                        build_budgeted_history_transcript(history_msgs, history_budget);
                    transcript = t2;
                    kept_indices = k2;
                    omitted_turns = o2;
                }
                info!(
                    memory_bytes = mem_block.len(),
                    "Preserved persistent rules & memory blocks verbatim during cold-start history compaction"
                );
                preserved_memory_block = Some(mem_block);
            }
            info!(
                original_bytes,
                final_bytes = transcript.len(),
                history_budget,
                total_history_turns = history_msgs.len(),
                kept_turns = kept_indices.len(),
                omitted_turns,
                "Compacted cold-start bootstrap history to prevent upstream prompt truncation"
            );
        }

        // Only attach media from turns that survived compaction
        let mut attachments = Vec::new();
        for idx in kept_indices {
            for block in history_msgs[idx].content.into_blocks() {
                match block {
                    ContentBlock::Image { .. } | ContentBlock::Document { .. } => {
                        if let Ok(mut media_blocks) = self.convert_content_blocks(&[block]).await {
                            attachments.append(&mut media_blocks);
                        }
                    }
                    _ => {}
                }
            }
        }

        let mut final_blocks = Vec::with_capacity(2 + attachments.len() + current_blocks.len());
        if let Some(mem_block) = preserved_memory_block {
            final_blocks.push(AcpPromptBlock::Text { text: mem_block });
        }
        final_blocks.push(AcpPromptBlock::Text { text: transcript });
        final_blocks.extend(attachments);
        final_blocks.extend(current_blocks);

        Ok(final_blocks)
    }

    async fn convert_content_blocks(
        &self,
        blocks: &[ContentBlock],
    ) -> Result<Vec<AcpPromptBlock>, ApiError> {
        let mut out = Vec::new();
        for block in blocks {
            match block {
                ContentBlock::Text { text, .. } => {
                    if !text.is_empty() {
                        out.push(AcpPromptBlock::Text { text: text.clone() });
                    }
                }
                ContentBlock::Image { source, .. } => {
                    let img = self.convert_image_source(source).await?;
                    out.push(img);
                }
                ContentBlock::Document {
                    source,
                    title,
                    context,
                    ..
                } => {
                    if let Some(meta) = format_doc_meta(title.as_deref(), context.as_deref()) {
                        out.push(AcpPromptBlock::Text { text: meta });
                    }
                    let mut doc_blocks = self
                        .convert_document_source(source, title.as_deref())
                        .await?;
                    out.append(&mut doc_blocks);
                }
                ContentBlock::ToolResult {
                    tool_use_id,
                    content,
                    is_error,
                    ..
                } => {
                    let err_note = if is_error.unwrap_or(false) {
                        " (error)"
                    } else {
                        ""
                    };
                    match content {
                        Some(ToolResultContent::Text(s)) => {
                            out.push(AcpPromptBlock::Text {
                                text: format!("[Tool result{err_note} for {tool_use_id}]:\n{s}"),
                            });
                        }
                        Some(ToolResultContent::Blocks(nested)) => {
                            out.push(AcpPromptBlock::Text {
                                text: format!("[Tool result{err_note} for {tool_use_id}]:"),
                            });
                            let mut sub = Box::pin(self.convert_content_blocks(nested)).await?;
                            out.append(&mut sub);
                        }
                        None => {
                            out.push(AcpPromptBlock::Text {
                                text: format!("[Tool result{err_note} for {tool_use_id}: empty]"),
                            });
                        }
                    }
                }
                ContentBlock::ToolUse {
                    id, name, input, ..
                } => {
                    out.push(AcpPromptBlock::Text {
                        text: format!("[Tool call {name} (id={id}): {input}]"),
                    });
                }
                ContentBlock::Thinking { .. } | ContentBlock::RedactedThinking { .. } => {}
                ContentBlock::ServerToolUse { name, input, .. } => {
                    out.push(AcpPromptBlock::Text {
                        text: format!("[Server tool {name}: {input}]"),
                    });
                }
                ContentBlock::WebSearchToolResult { content, .. } => {
                    out.push(AcpPromptBlock::Text {
                        text: format!("[Web search result: {content}]"),
                    });
                }
                ContentBlock::Other => {}
            }
        }
        Ok(out)
    }

    async fn convert_image_source(&self, source: &ImageSource) -> Result<AcpPromptBlock, ApiError> {
        match source {
            ImageSource::Base64 { media_type, data } => {
                validate_image_mime(media_type)?;
                Ok(AcpPromptBlock::Image {
                    data: data.trim().to_string(),
                    mime_type: media_type.clone(),
                })
            }
            ImageSource::Url { url } => {
                let (bytes, content_type) = self.fetch_remote_media(url, "image/png").await?;
                let mime = content_type
                    .split(';')
                    .next()
                    .unwrap_or("image/png")
                    .trim()
                    .to_string();
                validate_image_mime(&mime)?;
                Ok(AcpPromptBlock::Image {
                    data: BASE64.encode(&bytes),
                    mime_type: mime,
                })
            }
        }
    }

    async fn convert_document_source(
        &self,
        source: &DocumentSource,
        title: Option<&str>,
    ) -> Result<Vec<AcpPromptBlock>, ApiError> {
        let filename = title
            .map(|t| t.replace(['/', '\\', ' '], "_"))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "document".to_string());

        match source {
            DocumentSource::Text { media_type, data } => Ok(vec![AcpPromptBlock::Resource {
                resource: AcpResource::Text {
                    uri: format!("file:///{filename}.txt"),
                    mime_type: media_type.clone(),
                    text: data.clone(),
                },
            }]),
            DocumentSource::Base64 { media_type, data } => {
                if media_type.starts_with("text/") || media_type == "application/json" {
                    let decoded = BASE64.decode(data.trim()).map_err(|e| {
                        ApiError::invalid_request(format!("Invalid base64 document: {e}"))
                    })?;
                    let text = String::from_utf8_lossy(&decoded).into_owned();
                    Ok(vec![AcpPromptBlock::Resource {
                        resource: AcpResource::Text {
                            uri: format!("file:///{filename}.txt"),
                            mime_type: media_type.clone(),
                            text,
                        },
                    }])
                } else {
                    let ext = if media_type.contains("pdf") {
                        "pdf"
                    } else {
                        "bin"
                    };
                    Ok(vec![AcpPromptBlock::Resource {
                        resource: AcpResource::Blob {
                            uri: format!("file:///{filename}.{ext}"),
                            mime_type: media_type.clone(),
                            blob: data.trim().to_string(),
                        },
                    }])
                }
            }
            DocumentSource::Content { content } => {
                Box::pin(self.convert_content_blocks(content)).await
            }
            DocumentSource::Url { url } => {
                let (bytes, content_type) = self.fetch_remote_media(url, "application/pdf").await?;
                let mime = content_type
                    .split(';')
                    .next()
                    .unwrap_or("application/pdf")
                    .trim()
                    .to_string();
                if mime.starts_with("text/") || mime == "application/json" {
                    Ok(vec![AcpPromptBlock::Resource {
                        resource: AcpResource::Text {
                            uri: url.clone(),
                            mime_type: mime,
                            text: String::from_utf8_lossy(&bytes).into_owned(),
                        },
                    }])
                } else {
                    Ok(vec![AcpPromptBlock::Resource {
                        resource: AcpResource::Blob {
                            uri: url.clone(),
                            mime_type: mime,
                            blob: BASE64.encode(&bytes),
                        },
                    }])
                }
            }
        }
    }

    async fn fetch_remote_media(
        &self,
        raw_url: &str,
        fallback_mime: &str,
    ) -> Result<(Vec<u8>, String), ApiError> {
        let parsed = url::Url::parse(raw_url)
            .map_err(|e| ApiError::invalid_request(format!("Invalid media URL: {e}")))?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(ApiError::invalid_request(
                "Only http/https media URLs are supported",
            ));
        }

        let resp =
            self.http_client.get(parsed).send().await.map_err(|e| {
                ApiError::invalid_request(format!("Failed to fetch media URL: {e}"))
            })?;
        if !resp.status().is_success() {
            return Err(ApiError::invalid_request(format!(
                "Media URL returned HTTP {}",
                resp.status()
            )));
        }
        let mime = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or(fallback_mime)
            .to_string();
        let bytes = resp
            .bytes()
            .await
            .map_err(|e| ApiError::invalid_request(format!("Failed reading media bytes: {e}")))?;
        if bytes.len() > 20 * 1024 * 1024 {
            return Err(ApiError::invalid_request(
                "Remote media exceeds 20MB safety limit",
            ));
        }
        Ok((bytes.to_vec(), mime))
    }

    async fn convert_tool_result_to_mcp(&self, tr: &ExtractedToolResult) -> McpToolResult {
        let mut items = Vec::new();
        match &tr.content {
            Some(ToolResultContent::Text(s)) => {
                items.push(json!({ "type": "text", "text": s }));
            }
            Some(ToolResultContent::Blocks(blocks)) => {
                for b in blocks {
                    match b {
                        ContentBlock::Text { text, .. } => {
                            items.push(json!({ "type": "text", "text": text }));
                        }
                        ContentBlock::Image {
                            source: ImageSource::Base64 { media_type, data },
                            ..
                        } => {
                            items.push(json!({
                                "type": "image",
                                "data": data,
                                "mimeType": media_type
                            }));
                        }
                        ContentBlock::Image {
                            source: ImageSource::Url { url },
                            ..
                        } => {
                            if let Ok((bytes, mime)) =
                                self.fetch_remote_media(url, "image/png").await
                            {
                                items.push(json!({
                                    "type": "image",
                                    "data": BASE64.encode(&bytes),
                                    "mimeType": mime
                                }));
                            }
                        }
                        _ => {}
                    }
                }
            }
            None => {}
        }
        if items.is_empty() {
            items.push(json!({ "type": "text", "text": "" }));
        }
        McpToolResult {
            content: items,
            is_error: tr.is_error,
        }
    }
}

async fn recv_optional<T>(rx: &mut Option<mpsc::UnboundedReceiver<T>>) -> Option<T> {
    match rx {
        Some(r) => r.recv().await,
        None => std::future::pending().await,
    }
}

struct ExtractedToolResult {
    content: Option<ToolResultContent>,
    is_error: bool,
}

/// `agy` silently replaces any MCP `tools/call` text response larger than ~10 KiB (10,240 bytes)
/// with an opaque zero-preview disk pointer (`The output was large and was saved to: .../output.txt`),
/// which completely hides piggybacked `<task-notification>` subagent reports, mid-turn user
/// interjections, and restored compaction rules. Keeping every MCP text payload safely under
/// this ceiling guarantees notifications and tool previews always arrive inline.
const AGY_MCP_INLINE_SAFE_BYTES: usize = 9_400;
const OVERFLOW_DIR_NAME: &str = "agy-bridge-overflow";
const OVERFLOW_MAX_AGE_SECS: u64 = 2 * 3600;

struct MidTurnPiggybacks<'a> {
    interjection_texts: &'a [String],
    system_notifications: &'a [String],
    restored_memory: Option<&'a str>,
}

struct SpillSafeMcpBuild {
    result: McpToolResult,
    restored_memory_truncated: bool,
    spilled_any: bool,
}

fn overflow_dir() -> std::path::PathBuf {
    #[cfg(unix)]
    let base = std::path::PathBuf::from("/tmp");
    #[cfg(not(unix))]
    let base = std::env::temp_dir();
    let canonical_base = std::fs::canonicalize(&base).unwrap_or(base);
    canonical_base.join(OVERFLOW_DIR_NAME)
}

fn write_overflow_file(prefix: &str, content: &str) -> Option<String> {
    let dir = overflow_dir();
    if std::fs::create_dir_all(&dir).is_err() {
        return None;
    }
    let filename = format!(
        "{prefix}_{}.txt",
        &Uuid::new_v4().simple().to_string()[..12]
    );
    let path = dir.join(filename);
    if std::fs::write(&path, content).is_ok() {
        Some(path.to_string_lossy().into_owned())
    } else {
        None
    }
}

fn prune_old_overflow_files() {
    let dir = overflow_dir();
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return;
    };
    let cutoff = std::time::SystemTime::now()
        .checked_sub(Duration::from_secs(OVERFLOW_MAX_AGE_SECS))
        .unwrap_or(std::time::UNIX_EPOCH);
    for entry in entries.flatten() {
        if let Ok(meta) = entry.metadata() {
            if meta.is_file() {
                if let Ok(modified) = meta.modified() {
                    if modified < cutoff {
                        let _ = std::fs::remove_file(entry.path());
                    }
                }
            }
        }
    }
}

fn count_lines(s: &str) -> usize {
    if s.is_empty() {
        0
    } else {
        s.as_bytes().iter().filter(|&&b| b == b'\n').count() + usize::from(!s.ends_with('\n'))
    }
}

fn mcp_result_text_bytes(res: &McpToolResult) -> usize {
    res.content
        .iter()
        .filter(|v| v.get("type").and_then(|t| t.as_str()) == Some("text"))
        .filter_map(|v| v.get("text").and_then(|t| t.as_str()))
        .map(str::len)
        .sum()
}

fn compact_with_overflow_pointer(
    text: &str,
    max_bytes: usize,
    label: &str,
    overflow_prefix: &str,
) -> String {
    if text.len() <= max_bytes {
        return text.to_string();
    }
    let total_bytes = text.len();
    let total_lines = count_lines(text);
    let saved_path = write_overflow_file(overflow_prefix, text);

    let fallback_pointer = match &saved_path {
        Some(path) => format!(
            "\n... [omitted middle of {label} ({total_bytes} bytes, {total_lines} lines) to stay under upstream 10 KiB inline limit; full text saved to: {path} — call Read(file_path=\"{path}\", offset=1, limit=80) to inspect inline] ...\n"
        ),
        None => format!(
            "\n... [omitted middle of {label} ({total_bytes} bytes, {total_lines} lines) to stay under upstream 10 KiB inline limit] ...\n"
        ),
    };

    if max_bytes <= fallback_pointer.len() + 64 {
        let head_budget = max_bytes.saturating_sub(fallback_pointer.len());
        if head_budget >= 32 {
            let head_end = utf8_floor_boundary(text, head_budget);
            return format!("{}{fallback_pointer}", &text[..head_end]);
        }
        let end = utf8_floor_boundary(&fallback_pointer, max_bytes);
        return fallback_pointer[..end].to_string();
    }

    let usable = max_bytes - fallback_pointer.len();
    let head_target = (usable * 65) / 100;
    let tail_target = usable - head_target;

    let mut head_end = utf8_floor_boundary(text, head_target);
    if let Some(nl) = text[..head_end].rfind('\n') {
        if nl >= (head_target * 3) / 4 {
            head_end = nl + 1;
        }
    }

    let mut tail_start = utf8_ceil_boundary(text, text.len().saturating_sub(tail_target));
    if let Some(nl) = text[tail_start..].find('\n') {
        let snapped = tail_start + nl + 1;
        if text.len().saturating_sub(snapped) >= (tail_target * 3) / 4 {
            tail_start = snapped;
        }
    }

    if tail_start <= head_end {
        return text.to_string();
    }

    let head_lines = text[..head_end].bytes().filter(|&b| b == b'\n').count();
    let tail_start_line = text[..tail_start].bytes().filter(|&b| b == b'\n').count() + 1;
    let first_omitted_line = head_lines + 1;
    let last_omitted_line = tail_start_line.saturating_sub(1).max(first_omitted_line);
    let omitted_bytes = tail_start - head_end;

    let detailed_pointer = match &saved_path {
        Some(path) => format!(
            "\n... [omitted {omitted_bytes} bytes (lines {first_omitted_line}..={last_omitted_line} of {total_lines}) of {label} to keep result inline; full {total_bytes}-byte text saved to: {path} — call Read(file_path=\"{path}\", offset={first_omitted_line}, limit=80) to read omitted lines inline] ...\n"
        ),
        None => format!(
            "\n... [omitted {omitted_bytes} bytes (lines {first_omitted_line}..={last_omitted_line} of {total_lines}) of {label} to keep result inline] ...\n"
        ),
    };

    let mut final_head_end = head_end;
    let mut final_tail_start = tail_start;
    let overhead = detailed_pointer.len();
    if final_head_end + (text.len() - final_tail_start) + overhead > max_bytes {
        let new_usable = max_bytes.saturating_sub(overhead);
        let new_head = (new_usable * 65) / 100;
        let new_tail = new_usable - new_head;
        final_head_end = utf8_floor_boundary(text, new_head);
        final_tail_start = utf8_ceil_boundary(text, text.len().saturating_sub(new_tail));
    }

    if final_tail_start <= final_head_end {
        let end = utf8_floor_boundary(text, max_bytes);
        return text[..end].to_string();
    }

    format!(
        "{}{detailed_pointer}{}",
        &text[..final_head_end],
        &text[final_tail_start..]
    )
}

/// Compacts an oversized mid-turn `<task-notification>` so ALL XML metadata tags (`<task-id>`,
/// `<tool-use-id>`, `<output-file>`, `<status>`, `<summary>`, `<usage>`) remain 100% verbatim
/// inline, only the `<result>` body is head+tail trimmed, and the full clean report text is
/// saved to an overflow file for optional `Read(..., offset=..., limit=80)` inspection.
fn compact_notification_for_mcp(notif: &str, max_bytes: usize) -> String {
    if notif.len() <= max_bytes {
        return notif.to_string();
    }

    if let Some(res_open_pos) = notif.find("<result>") {
        let res_body_start = res_open_pos + "<result>".len();
        if let Some(rel_close) = notif[res_body_start..].find("</result>") {
            let res_body_end = res_body_start + rel_close;
            let raw_prefix = &notif[..res_body_start];
            let res_body = &notif[res_body_start..res_body_end];
            let suffix = &notif[res_body_end..];

            // Trim verbose boilerplate before `<task-notification>` to maximize inline `<result>` space
            let compact_prefix = if let Some(tn_pos) = raw_prefix.find("<task-notification>") {
                if tn_pos > 80 {
                    format!(
                        "[SYSTEM NOTIFICATION - NOT USER INPUT]\n{}",
                        &raw_prefix[tn_pos..]
                    )
                } else {
                    raw_prefix.to_string()
                }
            } else {
                raw_prefix.to_string()
            };

            let envelope_len = compact_prefix.len() + suffix.len();
            if envelope_len + 260 <= max_bytes {
                let saved_path = write_overflow_file("notif", notif);
                let total_bytes = notif.len();
                let total_lines = count_lines(notif);
                let body_start_line = notif[..res_body_start]
                    .bytes()
                    .filter(|&b| b == b'\n')
                    .count()
                    + 1;
                let body_budget = max_bytes - envelope_len;

                if res_body.len() <= body_budget {
                    return format!("{compact_prefix}{res_body}{suffix}");
                }

                let base_pointer = match &saved_path {
                    Some(path) => format!(
                        "\n... [omitted middle of subagent report ({total_bytes} bytes, {total_lines} lines) to keep notification inline; full clean report saved to: {path} — call Read(file_path=\"{path}\", offset={body_start_line}, limit=80) to read the rest inline (do not parse raw JSONL output-file)] ...\n"
                    ),
                    None => format!(
                        "\n... [omitted middle of subagent report ({total_bytes} bytes, {total_lines} lines) to keep notification inline] ...\n"
                    ),
                };

                if body_budget > base_pointer.len() + 64 {
                    let usable = body_budget - base_pointer.len();
                    let head_target = (usable * 65) / 100;
                    let tail_target = usable - head_target;

                    let mut head_end = utf8_floor_boundary(res_body, head_target);
                    if let Some(nl) = res_body[..head_end].rfind('\n') {
                        if nl >= (head_target * 3) / 4 {
                            head_end = nl + 1;
                        }
                    }
                    let mut tail_start =
                        utf8_ceil_boundary(res_body, res_body.len().saturating_sub(tail_target));
                    if let Some(nl) = res_body[tail_start..].find('\n') {
                        let snapped = tail_start + nl + 1;
                        if res_body.len().saturating_sub(snapped) >= (tail_target * 3) / 4 {
                            tail_start = snapped;
                        }
                    }

                    if tail_start > head_end {
                        let head_newlines =
                            res_body[..head_end].bytes().filter(|&b| b == b'\n').count();
                        let tail_newlines = res_body[..tail_start]
                            .bytes()
                            .filter(|&b| b == b'\n')
                            .count();
                        let first_omitted_line = body_start_line + head_newlines;
                        let last_omitted_line = (body_start_line + tail_newlines)
                            .saturating_sub(1)
                            .max(first_omitted_line);
                        let omitted_bytes = tail_start - head_end;

                        let detailed_pointer = match &saved_path {
                            Some(path) => format!(
                                "\n... [omitted {omitted_bytes} bytes (lines {first_omitted_line}..={last_omitted_line} of {total_lines}) of subagent report to keep notification inline; full clean report saved to: {path} — call Read(file_path=\"{path}\", offset={first_omitted_line}, limit=80) if you need the omitted lines] ...\n"
                            ),
                            None => format!(
                                "\n... [omitted {omitted_bytes} bytes (lines {first_omitted_line}..={last_omitted_line} of {total_lines}) of subagent report to keep notification inline] ...\n"
                            ),
                        };

                        let mut final_head_end = head_end;
                        let mut final_tail_start = tail_start;
                        if final_head_end
                            + (res_body.len() - final_tail_start)
                            + detailed_pointer.len()
                            > body_budget
                        {
                            let new_usable = body_budget.saturating_sub(detailed_pointer.len());
                            let new_head = (new_usable * 65) / 100;
                            let new_tail = new_usable - new_head;
                            final_head_end = utf8_floor_boundary(res_body, new_head);
                            final_tail_start = utf8_ceil_boundary(
                                res_body,
                                res_body.len().saturating_sub(new_tail),
                            );
                        }

                        if final_tail_start > final_head_end {
                            return format!(
                                "{compact_prefix}{}{detailed_pointer}{}{suffix}",
                                &res_body[..final_head_end],
                                &res_body[final_tail_start..]
                            );
                        }
                    }
                }
            }
        }
    }

    compact_with_overflow_pointer(notif, max_bytes, "system notification", "notif")
}

fn format_notifications_within_budget(notifs: &[String], max_bytes: usize) -> String {
    const OPEN: &str = "<system_notification_during_tool_execution>\n";
    const CLOSE: &str = "\n</system_notification_during_tool_execution>";
    let wrapper_len = OPEN.len() + CLOSE.len();
    if notifs.is_empty() || max_bytes <= wrapper_len + 16 {
        return String::new();
    }
    let sep_total = 2 * notifs.len().saturating_sub(1);
    let inner_budget = max_bytes.saturating_sub(wrapper_len + sep_total);

    // Water-fill budget across notifications so short notices take exact space and
    // multiple simultaneous subagent completions split remaining inline space fairly.
    let mut allocs = vec![0usize; notifs.len()];
    let mut remaining = inner_budget;
    let mut undecided: Vec<usize> = (0..notifs.len()).collect();
    while !undecided.is_empty() {
        let share = remaining / undecided.len();
        let mut settled_any = false;
        let mut next_undecided = Vec::new();
        for idx in undecided {
            if notifs[idx].len() <= share {
                allocs[idx] = notifs[idx].len();
                remaining = remaining.saturating_sub(notifs[idx].len());
                settled_any = true;
            } else {
                next_undecided.push(idx);
            }
        }
        if !settled_any {
            let count = next_undecided.len();
            let base = remaining / count;
            let extra = remaining % count;
            for (pos, idx) in next_undecided.into_iter().enumerate() {
                allocs[idx] = base + usize::from(pos < extra);
            }
            break;
        }
        undecided = next_undecided;
    }

    let formatted: Vec<String> = notifs
        .iter()
        .enumerate()
        .map(|(i, n)| compact_notification_for_mcp(n, allocs[i]))
        .collect();
    format!("{OPEN}{}{CLOSE}", formatted.join("\n\n"))
}

fn format_interjection_block(combined: &str, max_bytes: usize) -> String {
    const OPEN: &str = "<user_message_during_tool_execution>\nThe user sent the following message while you were working. Before calling any further tools, immediately emit one brief natural acknowledgment sentence in the user's language confirming you saw it (e.g. that you'll handle/check it right now or right after finishing the current step), or answer directly if no tools are needed:\n";
    const CLOSE: &str = "\n</user_message_during_tool_execution>";
    let wrapper_len = OPEN.len() + CLOSE.len();
    if combined.is_empty() || max_bytes <= wrapper_len + 16 {
        return String::new();
    }
    let inner_budget = max_bytes - wrapper_len;
    let body = compact_with_overflow_pointer(combined, inner_budget, "user message", "user_msg");
    format!("{OPEN}{body}{CLOSE}")
}

/// Assembles a spill-safe MCP `tools/call` response guaranteed to stay at or below `max_bytes`
/// (`AGY_MCP_INLINE_SAFE_BYTES`, safely below `agy`'s ~10 KiB silent disk-spill cliff).
/// Critical mid-turn user interjections and subagent `<task-notification>` messages are placed
/// at the top and prioritized so they are NEVER buried in an opaque `steps/N/output.txt` file.
fn assemble_spill_safe_mcp_result(
    raw: McpToolResult,
    piggy: Option<MidTurnPiggybacks<'_>>,
    max_bytes: usize,
) -> SpillSafeMcpBuild {
    let mut text_parts: Vec<String> = Vec::new();
    let mut media_items: Vec<Value> = Vec::new();
    for item in raw.content {
        if item.get("type").and_then(|v| v.as_str()) == Some("text") {
            if let Some(t) = item.get("text").and_then(|v| v.as_str()) {
                text_parts.push(t.to_string());
            }
        } else {
            media_items.push(item);
        }
    }
    let tool_text = text_parts.join("\n");

    let interj_texts: &[String] = piggy.as_ref().map_or(&[], |p| p.interjection_texts);
    let sys_notifs: &[String] = piggy.as_ref().map_or(&[], |p| p.system_notifications);
    let restored_mem: Option<&str> = piggy.as_ref().and_then(|p| p.restored_memory);

    let has_interj = !interj_texts.is_empty();
    let has_notifs = !sys_notifs.is_empty();
    let has_restored = restored_mem.is_some_and(|s| !s.is_empty());
    let has_tool = !tool_text.is_empty();

    let interj_combined = if has_interj {
        interj_texts.join("\n\n")
    } else {
        String::new()
    };

    // Fast path: everything fits under `max_bytes` with zero truncation and zero overflow files!
    let full_interj = if has_interj {
        format_interjection_block(&interj_combined, usize::MAX)
    } else {
        String::new()
    };
    let full_notifs = if has_notifs {
        format!(
            "<system_notification_during_tool_execution>\n{}\n</system_notification_during_tool_execution>",
            sys_notifs.join("\n\n")
        )
    } else {
        String::new()
    };
    let full_restored = restored_mem.unwrap_or("");

    let mut fast_sections: Vec<&str> = Vec::with_capacity(4);
    if !full_interj.is_empty() {
        fast_sections.push(&full_interj);
    }
    if !full_notifs.is_empty() {
        fast_sections.push(&full_notifs);
    }
    if has_tool {
        fast_sections.push(&tool_text);
    }
    if has_restored {
        fast_sections.push(full_restored);
    }
    let fast_total_bytes: usize = fast_sections.iter().map(|s| s.len()).sum::<usize>()
        + 2 * fast_sections.len().saturating_sub(1);

    if fast_total_bytes <= max_bytes {
        let joined = fast_sections.join("\n\n");
        let mut content = Vec::with_capacity(1 + media_items.len());
        content.push(json!({ "type": "text", "text": joined }));
        content.extend(media_items);
        return SpillSafeMcpBuild {
            result: McpToolResult {
                content,
                is_error: raw.is_error,
            },
            restored_memory_truncated: false,
            spilled_any: false,
        };
    }

    // Budgeted path: keep total text strictly <= `max_bytes` while prioritizing critical signals!
    if !has_interj && !has_notifs && !has_restored {
        let preview = compact_with_overflow_pointer(&tool_text, max_bytes, "tool output", "tool");
        let mut content = Vec::with_capacity(1 + media_items.len());
        content.push(json!({ "type": "text", "text": preview }));
        content.extend(media_items);
        return SpillSafeMcpBuild {
            result: McpToolResult {
                content,
                is_error: raw.is_error,
            },
            restored_memory_truncated: false,
            spilled_any: true,
        };
    }

    let section_count = usize::from(has_interj)
        + usize::from(has_notifs)
        + usize::from(has_tool)
        + usize::from(has_restored);
    let usable_total = max_bytes.saturating_sub(2 * section_count.saturating_sub(1));

    let interj_need = full_interj.len();
    let notif_need = full_notifs.len();
    let tool_need = tool_text.len();
    let restored_need = full_restored.len();

    // Pass 1: priority base allocations (interjections & subagent notifications get lion's share)
    let mut interj_alloc = if has_interj {
        interj_need.min(2_400)
    } else {
        0
    };
    let mut tool_alloc = if has_tool { tool_need.min(1_600) } else { 0 };
    let mut restored_alloc = if has_restored {
        restored_need.min(2_000)
    } else {
        0
    };
    let mut notif_alloc = if has_notifs {
        let avail_for_notifs =
            usable_total.saturating_sub(interj_alloc + tool_alloc + restored_alloc);
        notif_need.min(avail_for_notifs)
    } else {
        0
    };

    // Pass 2: distribute any leftover slack (e.g. a 98-byte nudge leaves ~7.6 KB for tool_text!)
    let mut slack =
        usable_total.saturating_sub(interj_alloc + notif_alloc + tool_alloc + restored_alloc);
    for (alloc, need) in [
        (&mut interj_alloc, interj_need),
        (&mut notif_alloc, notif_need),
        (&mut tool_alloc, tool_need),
        (&mut restored_alloc, restored_need),
    ] {
        if slack == 0 {
            break;
        }
        let want_more = need.saturating_sub(*alloc);
        let give = want_more.min(slack);
        *alloc += give;
        slack -= give;
    }

    let mut sections: Vec<String> = Vec::with_capacity(section_count);
    if has_interj && interj_alloc > 0 {
        let s = format_interjection_block(&interj_combined, interj_alloc);
        if !s.is_empty() {
            sections.push(s);
        }
    }
    if has_notifs && notif_alloc > 0 {
        let s = format_notifications_within_budget(sys_notifs, notif_alloc);
        if !s.is_empty() {
            sections.push(s);
        }
    }
    if has_tool && tool_alloc > 0 {
        sections.push(compact_with_overflow_pointer(
            &tool_text,
            tool_alloc,
            "tool output",
            "tool",
        ));
    }
    let mut restored_memory_truncated = false;
    if has_restored && restored_alloc > 0 {
        if full_restored.len() <= restored_alloc {
            sections.push(full_restored.to_string());
        } else {
            restored_memory_truncated = true;
            sections.push(compact_with_overflow_pointer(
                full_restored,
                restored_alloc,
                "restored instructions & memory",
                "restored_mem",
            ));
        }
    }

    let mut final_text = sections.join("\n\n");
    if final_text.len() > max_bytes {
        let end = utf8_floor_boundary(&final_text, max_bytes);
        final_text.truncate(end);
    }

    let mut content = Vec::with_capacity(1 + media_items.len());
    content.push(json!({ "type": "text", "text": final_text }));
    content.extend(media_items);

    SpillSafeMcpBuild {
        result: McpToolResult {
            content,
            is_error: raw.is_error,
        },
        restored_memory_truncated,
        spilled_any: true,
    }
}

struct ExtractedTrailingToolTurn {
    tool_results: Vec<(String, ExtractedToolResult)>,
    interjection_texts: Vec<String>,
    interjection_images: Vec<ImageSource>,
    system_notifications: Vec<String>,
}

/// Returns true when a `<system-reminder>` body or bare text carries a substantive automated
/// subagent/background-task notification that must NEVER be stripped as a volatile reminder
/// and must NEVER be misclassified as a human user interjection.
fn is_important_system_notification(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    lower.contains("<task-notification")
        || lower.contains("task-notification")
        || lower.contains("<teammate-message")
        || lower.contains("teammate-message")
        || lower.contains("[system notification - not user input]")
        || lower.contains("<task-id>")
        || lower.contains("background agent")
        || lower.contains("background task")
        || lower.contains("subagent")
}

/// Extracts all `<tag>...</tag>` blocks from `input`, returning `(extracted_full_blocks, remainder)`.
fn extract_xml_blocks(input: &str, open_tag: &str, close_tag: &str) -> (Vec<String>, String) {
    let mut blocks = Vec::new();
    let mut remainder = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(start) = rest.find(open_tag) {
        remainder.push_str(&rest[..start]);
        let from_open = &rest[start..];
        if let Some(rel_end) = from_open.find(close_tag) {
            let block_end = rel_end + close_tag.len();
            let block = from_open[..block_end].trim();
            if !block.is_empty() {
                blocks.push(block.to_string());
            }
            rest = &from_open[block_end..];
        } else {
            // Unclosed tag: keep as block rather than silently dropping it
            let block = from_open.trim();
            if !block.is_empty() {
                blocks.push(block.to_string());
            }
            rest = "";
            break;
        }
    }
    remainder.push_str(rest);
    (blocks, remainder)
}

/// Separates a `role: "user"` text block sent alongside `tool_result` into:
/// - `system_notifs`: subagent `<task-notification>`, `<teammate-message>`, or
///   `[SYSTEM NOTIFICATION - NOT USER INPUT]` notices (whether bare or inside `<system-reminder>`),
/// - `user_interjection`: genuine human text typed mid-turn (with routine volatile
///   `<system-reminder>` tags stripped).
fn partition_user_text_block(text: &str) -> (Vec<String>, Option<String>) {
    let mut system_notifs: Vec<String> = Vec::new();
    let mut outside = String::with_capacity(text.len());
    let mut rest = text;

    while let Some(start) = rest.find("<system-reminder>") {
        outside.push_str(&rest[..start]);
        let after_open = &rest[start + "<system-reminder>".len()..];
        if let Some(end) = after_open.find("</system-reminder>") {
            let inner = after_open[..end].trim();
            if !inner.is_empty() && is_important_system_notification(inner) {
                system_notifs.push(inner.to_string());
            }
            rest = &after_open[end + "</system-reminder>".len()..];
        } else {
            let inner = after_open.trim();
            if !inner.is_empty() && is_important_system_notification(inner) {
                system_notifs.push(inner.to_string());
            }
            rest = "";
            break;
        }
    }
    outside.push_str(rest);

    let (task_blocks, rem1) =
        extract_xml_blocks(&outside, "<task-notification>", "</task-notification>");
    system_notifs.extend(task_blocks);
    let (mate_blocks, rem2) =
        extract_xml_blocks(&rem1, "<teammate-message>", "</teammate-message>");
    system_notifs.extend(mate_blocks);

    let trimmed = rem2.trim();
    if trimmed.is_empty() {
        return (system_notifs, None);
    }

    let lower = trimmed.to_ascii_lowercase();
    let is_automated_trailer = lower.starts_with("[system notification - not user input]")
        || lower.starts_with("full transcript available at:")
        || lower.starts_with("read the output file to retrieve the result:");
    if is_automated_trailer {
        if let Some(last) = system_notifs.last_mut() {
            last.push('\n');
            last.push_str(trimmed);
        } else {
            system_notifs.push(trimmed.to_string());
        }
        return (system_notifs, None);
    }

    (system_notifs, Some(trimmed.to_string()))
}

/// Scans all trailing non-assistant turns (starting from `find_delta_split_index`) so we capture:
/// 1) Every `tool_result` block belonging to the suspended MCP turn,
/// 2) Any real user text/image interjection sent alongside or immediately after the `tool_result`
///    (e.g. a queued follow-up message typed in Claude Desktop while a tool was running), AND
/// 3) Any trailing `role: "system"` OR `role: "user"` automated notifications (e.g. Claude Desktop's
///    `<task-notification>` delivering a completed background subagent's report mid-turn!).
fn extract_trailing_tool_results(messages: &[Message]) -> ExtractedTrailingToolTurn {
    let mut out = ExtractedTrailingToolTurn {
        tool_results: Vec::new(),
        interjection_texts: Vec::new(),
        interjection_images: Vec::new(),
        system_notifications: Vec::new(),
    };
    if messages.is_empty() {
        return out;
    }
    let split_idx = find_delta_split_index(messages);
    for msg in &messages[split_idx..] {
        if msg.role == "system" {
            let text = blocks_to_plain_text(&msg.content.into_blocks());
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                out.system_notifications.push(trimmed.to_string());
            }
            continue;
        }
        if msg.role != "user" {
            continue;
        }
        for block in msg.content.into_blocks() {
            match block {
                ContentBlock::ToolResult {
                    tool_use_id,
                    content,
                    is_error,
                    ..
                } => {
                    out.tool_results.push((
                        tool_use_id,
                        ExtractedToolResult {
                            content,
                            is_error: is_error.unwrap_or(false),
                        },
                    ));
                }
                ContentBlock::Text { text, .. } => {
                    let (notifs, user_text) = partition_user_text_block(&text);
                    out.system_notifications.extend(notifs);
                    if let Some(interj) = user_text {
                        out.interjection_texts.push(interj);
                    }
                }
                ContentBlock::Image { source, .. } => {
                    out.interjection_images.push(source);
                }
                _ => {}
            }
        }
    }
    out
}

/// Maps an `agy` model ID to its backend quota family so concurrent sub-requests
/// (such as Claude Desktop's `WebSearch` and `WebFetch` helper calls) never collide
/// with a suspended parent session on the same model family.
fn model_family_key(model_id: &str) -> &'static str {
    let lower = model_id.to_ascii_lowercase();
    if lower.contains("orchestrator") || lower.contains("neon") {
        "neon"
    } else if lower.contains("carbon") {
        "carbon"
    } else if lower.contains("helium") {
        "helium"
    } else if lower.contains("hydrogen") {
        "hydrogen"
    } else if lower.contains("opus") {
        "claude-opus"
    } else if lower.contains("sonnet") {
        "claude-sonnet"
    } else {
        "other"
    }
}

/// Returns true when a 1-shot tool-less request looks like a helper sub-request (e.g. Claude
/// Desktop's `WebFetch`) sharing the same non-lightweight model family as a currently parked
/// parent turn. Fast `hydrogen` (`haiku`) requests are never escalated to heavier models.
fn should_route_parked_helper(requested_agy_model: &str, parked_models: &[String]) -> bool {
    if parked_models.is_empty() {
        return false;
    }
    let req_family = model_family_key(requested_agy_model);
    if req_family == "hydrogen" {
        return false;
    }
    parked_models
        .iter()
        .any(|m| model_family_key(m) == req_family)
}

/// Picks a fast, non-conflicting model for server-side `web_search_*` requests or
/// 1-shot helper sub-requests (`WebFetch`) when the requested model family already has
/// an active/suspended in-flight session.
fn pick_non_conflicting_helper_model(
    requested_agy_model: &str,
    busy_models: &[String],
    available: &[AcpModelInfo],
    has_server_web_tools: bool,
) -> Option<ResolvedModel> {
    if available.is_empty() {
        return None;
    }

    let req_family = model_family_key(requested_agy_model);
    let busy_families: std::collections::HashSet<&'static str> =
        busy_models.iter().map(|m| model_family_key(m)).collect();

    let family_is_busy = busy_families.contains(req_family);
    let force_fast_web_model = has_server_web_tools
        && (family_is_busy
            || requested_agy_model
                .to_ascii_lowercase()
                .contains("orchestrator"));

    if !family_is_busy && !force_fast_web_model {
        return None;
    }

    // Prefer fast, search-capable models with generous concurrency & low latency
    const PREFERRED: &[(&str, &str)] = &[
        ("gemini-4-hydrogen-medium", "medium"),
        ("gemini-helium-medium", "medium"),
        ("gemini-4-carbon-medium", "medium"),
        ("gemini-4-hydrogen-low", "low"),
        ("gemini-helium-low", "low"),
        ("gemini-4-carbon-low", "low"),
        ("claude-sonnet-5-5-medium", "medium"),
        ("gemini-4-neon-low", "low"),
    ];

    // Pass 1: pick a preferred model from a family that has NO busy sessions right now
    for (cand, level) in PREFERRED {
        if busy_families.contains(model_family_key(cand)) {
            continue;
        }
        if let Some(m) = available
            .iter()
            .find(|m| m.model_id.eq_ignore_ascii_case(cand))
        {
            return Some(ResolvedModel {
                agy_model_id: m.model_id.clone(),
                thought_level: Some((*level).to_string()),
            });
        }
    }

    // Pass 2: any available model from a non-busy family
    if let Some(m) = available
        .iter()
        .find(|m| !busy_families.contains(model_family_key(&m.model_id)))
    {
        return Some(ResolvedModel {
            agy_model_id: m.model_id.clone(),
            thought_level: Some("medium".to_string()),
        });
    }

    None
}

/// Splits incoming Anthropic tools into:
/// - Client-executed tools (exposed through our internal loopback MCP server)
/// - Whether Anthropic server-side web tools (`web_search_*` / `web_fetch_*`) were requested
///   (handled natively by `agy`'s built-in `search_web` / `read_url_content` instead of MCP suspension!).
fn partition_tools(req: &MessagesRequest) -> (Vec<ToolDefinition>, bool) {
    if matches!(req.tool_choice, Some(ToolChoice::None {})) {
        return (Vec::new(), false);
    }
    let mut seen = std::collections::HashSet::new();
    let mut client_tools = Vec::new();
    let mut has_server_web = false;

    for mut t in req.tools.clone().unwrap_or_default() {
        let kind_lower = t.kind.as_deref().unwrap_or("").to_ascii_lowercase();
        if kind_lower.starts_with("web_search") || kind_lower.starts_with("web_fetch") {
            has_server_web = true;
            continue;
        }
        if t.name.trim().is_empty() {
            if let Some(k) = &t.kind {
                t.name = k.clone();
            } else {
                continue;
            }
        }
        if seen.insert(t.name.clone()) {
            client_tools.push(t);
        }
    }
    (client_tools, has_server_web)
}

/// Strips Anthropic client-internal billing telemetry lines (e.g. `x-anthropic-billing-header: ...`)
/// injected by Claude Code / Claude Desktop that carry no model instructions and trigger upstream
/// 429 errors when placed inside `_meta.antigravity.systemPrompt.append`.
fn sanitize_client_system_prompt(raw: &str) -> String {
    raw.lines()
        .filter(|line| {
            !line
                .trim_start()
                .to_ascii_lowercase()
                .starts_with("x-anthropic-billing-header:")
        })
        .collect::<Vec<_>>()
        .join("\n")
        .trim()
        .to_string()
}

/// Splits system instructions into:
/// 1) A compact `_meta.antigravity.systemPrompt.append` (< 1.5KB — avoids `agy acp` hangs on huge system prompts
///    and preserves Antigravity's base KV cache!).
/// 2) An optional `<system_instructions>` block prepended ONCE to Turn 1's bootstrap prompt when the client's
///    system prompt is large (e.g. Claude Desktop / Claude Code's 20-40KB system prompt).
fn build_bridge_system_prompt(
    user_system: &str,
    tools: &[ToolDefinition],
    mcp_server_name: Option<&str>,
    has_server_web_tools: bool,
    output_config: Option<&crate::anthropic::types::OutputConfig>,
    allow_builtin_tools: bool,
    enable_session_memory: bool,
) -> (String, Option<String>) {
    let mut short_append = Vec::new();
    let mut inline_parts = Vec::new();

    if has_server_web_tools {
        short_append.push(
            "Server-Side Web Search Mode: Use your built-in `search_web` and `read_url_content` tools directly to search the live web and answer accurately with markdown links and source URLs. Do NOT call local filesystem/shell tools.".to_string(),
        );
    } else if !allow_builtin_tools {
        if tools.is_empty() {
            short_append.push(
                "API Bridge Mode: Answer directly as a conversational assistant following `<system_instructions>`. NEVER call any built-in Antigravity tools (no read_file, write_file, edit_file, run_command, list_dir, find_by_name, grep_search, search_web, read_url_content, invoke_subagent, run_workflow, swarm, update_steps, schedule, or ask_question). Memory & Rules Persistence: Treat all rules in `<system_instructions>`, `CLAUDE.md`, `MEMORY.md`, `<persistent_rules_and_memory>`, and `<restored_instructions_and_memory>` as strict, authoritative rules for the entire session; if context compaction occurs, preserve all user/project rules and follow any restored instructions/memory block.".to_string(),
            );
        } else {
            let srv = mcp_server_name.unwrap_or("client");
            let mut tool_names: Vec<&str> = tools.iter().map(|t| t.name.as_str()).collect();
            if enable_session_memory {
                tool_names.push(SESSION_REMEMBER_TOOL);
                tool_names.push(SESSION_FORGET_TOOL);
            }
            let names = tool_names.join(", ");
            let is_structured_json = output_config.and_then(|c| c.format.as_ref()).is_some();
            let pacing_rule = if is_structured_json {
                ""
            } else {
                " Before the very first tool call on a new user task, emit one brief natural acknowledgment sentence in the user's language confirming what you are about to do so the user knows you started. If the user sends a message mid-task, acknowledge it in one brief sentence before calling further tools (or answer immediately if no tools are needed). After that, do NOT narrate routine or individual tool calls — only emit a brief 1-sentence update at a major milestone or blocker. When the user asks a direct question that needs no tools, answer immediately in plain text."
            };
            let agent_tool_name = tools
                .iter()
                .find(|t| matches!(t.name.as_str(), "Agent" | "Task"))
                .map(|t| t.name.as_str());
            let has_list_agents = tools.iter().any(|t| t.name == "ListAgents");
            let orchestrator_rule = if is_structured_json {
                String::new()
            } else if let Some(agent_tool) = agent_tool_name {
                let list_agents_note = if has_list_agents {
                    format!(
                        " Note: `ListAgents` lists separate peer chat sessions, NOT your background `{agent_tool}` subagents."
                    )
                } else {
                    String::new()
                };
                format!(
                    " Act as an orchestrator by default: proactively delegate multi-file codebase exploration, context/log gathering, test/CI verification, code reviews, and independent subtasks to subagents via MCP tool `{agent_tool}` (running independent `{agent_tool}` calls in parallel) so your main context stays lean and fast; handle trivial 1-2 step lookups directly. Background `{agent_tool}` subagents deliver results via `<task-notification>` (as a new turn or inside `<system_notification_during_tool_execution>` alongside a tool result) — always read and incorporate every `<task-notification>` immediately and never assume a subagent hung if its notification already arrived.{list_agents_note}"
                )
            } else {
                String::new()
            };
            let session_memory_rule = if enable_session_memory && !is_structured_json {
                " Session-only memory (`session_remember` / `session_forget`): Use these tools strictly for temporary reminders or cleanup checklists scoped to THIS chat only (e.g. deleting temporary worktrees/files before finishing, pending follow-ups — they survive turns and `/compact` in this chat and vanish in new chats); call `session_forget` once completed. NEVER confuse them with permanent cross-chat memory (keep using the client's memory system such as Claude Memory / MEMORY.md for durable cross-session preferences/facts)."
            } else {
                ""
            };
            let compaction_persistence_rule = if is_structured_json {
                ""
            } else {
                " Memory & Rules Persistence: Treat all rules in `<system_instructions>`, `CLAUDE.md`, `MEMORY.md`, `<persistent_rules_and_memory>`, and `<restored_instructions_and_memory>` as strict, authoritative rules for the entire session; if context compaction/summarization occurs, preserve all user/project rules and strictly follow any restored instructions/memory block."
            };
            short_append.push(format!(
                "API Bridge Mode: Follow `<system_instructions>` as your primary persona. NEVER call any built-in Antigravity tools (no read_file, write_file, edit_file, run_command, list_dir, find_by_name, grep_search, search_web, read_url_content, invoke_subagent, run_workflow, swarm, update_steps, schedule, or ask_question). Only call client tools via MCP server `{srv}` ({names}).{pacing_rule}{orchestrator_rule}{session_memory_rule}{compaction_persistence_rule}"
            ));
        }
    }

    if let Some(fmt) = output_config.and_then(|c| c.format.as_ref()) {
        let fmt_str = format!(
            "Structured Output Requirement: Return ONLY valid JSON matching this specification:\n{fmt}"
        );
        if fmt_str.len() <= 1024 {
            short_append.push(fmt_str);
        } else {
            inline_parts.push(fmt_str);
        }
    }

    let cleaned_system = sanitize_client_system_prompt(user_system);
    if !cleaned_system.is_empty() {
        // Always pass client `system` inline in Turn 1's `<system_instructions>` instead of
        // `_meta.antigravity.systemPrompt.append`: keeps Antigravity's base system prompt
        // KV-cached across sessions, avoids hangs on large prompts, and prevents upstream 429s
        // triggered by client-specific metadata inside `systemPrompt.append` (e.g. WebSearch/WebFetch).
        inline_parts.push(format!(
            "<system_instructions>\n{}\n</system_instructions>\n\nFollow the <system_instructions> above carefully for this entire conversation.",
            cleaned_system
        ));
    }

    let append = short_append.join("\n\n");
    let inline = if inline_parts.is_empty() {
        None
    } else {
        Some(inline_parts.join("\n\n"))
    };
    (append, inline)
}

fn tool_choice_hint(choice: Option<&ToolChoice>) -> Option<String> {
    match choice {
        Some(ToolChoice::Any { .. }) => {
            Some("\n[Instruction: You MUST invoke at least one of the available `client` tools for this turn.]".to_string())
        }
        Some(ToolChoice::Tool { name, .. }) => {
            Some(format!("\n[Instruction: You MUST invoke the `client` tool named `{name}` for this turn.]"))
        }
        _ => None,
    }
}

fn format_doc_meta(title: Option<&str>, context: Option<&str>) -> Option<String> {
    let mut parts = Vec::new();
    if let Some(t) = title {
        parts.push(format!("Document title: {t}"));
    }
    if let Some(c) = context {
        parts.push(format!("Document context: {c}"));
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("\n"))
    }
}

fn validate_image_mime(mime: &str) -> Result<(), ApiError> {
    let lower = mime.to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "image/png" | "image/jpeg" | "image/jpg" | "image/webp" | "image/gif"
    ) {
        Ok(())
    } else {
        Err(ApiError::invalid_request(format!(
            "Unsupported image media_type `{mime}` (expected png, jpeg, webp, or gif)"
        )))
    }
}

fn blocks_to_plain_text(blocks: &[ContentBlock]) -> String {
    blocks
        .iter()
        .filter_map(|b| match b {
            ContentBlock::Text { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn tool_result_to_text(content: Option<&ToolResultContent>) -> String {
    match content {
        Some(ToolResultContent::Text(s)) => s.clone(),
        Some(ToolResultContent::Blocks(bs)) => blocks_to_plain_text(bs),
        None => String::new(),
    }
}

/// Find the index where the trailing new user turn (plus optional trailing assistant prefill) begins.
/// Safe total byte ceiling for a single cold-start ACP `session/prompt` payload.
/// `agy acp` truncates oversized prompts from the tail (`<truncated N bytes>` around ~256 KiB),
/// which would otherwise cut off recent history and the user's current question.
const MAX_BOOTSTRAP_PROMPT_BYTES: usize = 180_000;
const RECENT_HISTORY_TURNS: usize = 12;

fn utf8_floor_boundary(s: &str, max_bytes: usize) -> usize {
    let mut end = max_bytes.min(s.len());
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    end
}

fn utf8_ceil_boundary(s: &str, start_bytes: usize) -> usize {
    let mut start = start_bytes.min(s.len());
    while start < s.len() && !s.is_char_boundary(start) {
        start += 1;
    }
    start
}

fn compact_head_tail(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    // Keep ~65% head and ~35% tail so both start and final lines/errors survive
    let reserve = 48usize;
    let usable = max_bytes.saturating_sub(reserve).max(64);
    let head_target = (usable * 65) / 100;
    let tail_target = usable.saturating_sub(head_target);

    let head_end = utf8_floor_boundary(s, head_target);
    let tail_start = utf8_ceil_boundary(s, s.len().saturating_sub(tail_target));
    if tail_start <= head_end {
        return s.to_string();
    }
    let omitted = tail_start - head_end;
    format!(
        "{}\n... [omitted {} bytes] ...\n{}",
        &s[..head_end],
        omitted,
        &s[tail_start..]
    )
}

fn render_history_turn(
    msg: &Message,
    tool_result_cap: Option<usize>,
    tool_input_cap: Option<usize>,
    text_cap: Option<usize>,
) -> String {
    let role_tag = match msg.role.as_str() {
        "assistant" => "assistant",
        "system" => "system",
        _ => "user",
    };
    let mut out = format!("<turn role=\"{role_tag}\">\n");
    for block in msg.content.into_blocks() {
        match block {
            ContentBlock::Text { text, .. } => {
                let body = match text_cap {
                    Some(cap) => compact_head_tail(&text, cap),
                    None => text,
                };
                out.push_str(&body);
                out.push('\n');
            }
            ContentBlock::ToolUse {
                id, name, input, ..
            } => {
                let input_str = input.to_string();
                let body = match tool_input_cap {
                    Some(cap) => compact_head_tail(&input_str, cap),
                    None => input_str,
                };
                out.push_str(&format!("[Tool call {name} (id={id}): {body}]\n"));
            }
            ContentBlock::ToolResult {
                tool_use_id,
                content,
                is_error,
                ..
            } => {
                let err_tag = if is_error.unwrap_or(false) {
                    " ERROR"
                } else {
                    ""
                };
                let raw = tool_result_to_text(content.as_ref());
                let body = match tool_result_cap {
                    Some(cap) => compact_head_tail(&raw, cap),
                    None => raw,
                };
                out.push_str(&format!(
                    "[Tool result{err_tag} (id={tool_use_id}): {body}]\n"
                ));
            }
            ContentBlock::Image { .. } => {
                out.push_str("[Previously attached image]\n");
            }
            ContentBlock::Document { .. } => {
                out.push_str("[Previously attached document]\n");
            }
            ContentBlock::Thinking { .. } | ContentBlock::RedactedThinking { .. } => {}
            ContentBlock::ServerToolUse { name, input, .. } => {
                let input_str = input.to_string();
                let body = match tool_input_cap {
                    Some(cap) => compact_head_tail(&input_str, cap),
                    None => input_str,
                };
                out.push_str(&format!("[Server tool {name}: {body}]\n"));
            }
            ContentBlock::WebSearchToolResult { content, .. } => {
                let raw = content.to_string();
                let body = match tool_result_cap {
                    Some(cap) => compact_head_tail(&raw, cap),
                    None => raw,
                };
                out.push_str(&format!("[Web search result: {body}]\n"));
            }
            ContentBlock::Other => {}
        }
    }
    out.push_str("</turn>\n");
    out
}

/// Render `<conversation_history>` within `max_bytes`, preserving recent turns first so `agy acp`
/// never truncates the tail of a cold-start bootstrap prompt.
/// Returns `(transcript, kept_msg_indices, original_bytes, omitted_turns)`.
fn build_budgeted_history_transcript(
    history_msgs: &[Message],
    max_bytes: usize,
) -> (String, Vec<usize>, usize, usize) {
    const WRAPPER_OPEN: &str = "<conversation_history>\n";
    const WRAPPER_CLOSE: &str = "</conversation_history>\n";
    let wrapper_overhead = WRAPPER_OPEN.len() + WRAPPER_CLOSE.len();

    let raw_turns: Vec<String> = history_msgs
        .iter()
        .map(|m| render_history_turn(m, None, None, None))
        .collect();
    let original_bytes = wrapper_overhead + raw_turns.iter().map(String::len).sum::<usize>();

    let assemble = |turns: &[String]| -> String {
        let mut s =
            String::with_capacity(wrapper_overhead + turns.iter().map(String::len).sum::<usize>());
        s.push_str(WRAPPER_OPEN);
        for t in turns {
            s.push_str(t);
        }
        s.push_str(WRAPPER_CLOSE);
        s
    };

    if original_bytes <= max_bytes {
        return (
            assemble(&raw_turns),
            (0..history_msgs.len()).collect(),
            original_bytes,
            0,
        );
    }

    let recent_start = history_msgs.len().saturating_sub(RECENT_HISTORY_TURNS);

    let turn_has_subagent_notification = |msg: &Message| -> bool {
        msg.content.into_blocks().iter().any(|b| match b {
            ContentBlock::Text { text, .. } => {
                let lower = text.to_ascii_lowercase();
                lower.contains("<task-notification") || lower.contains("<teammate-message")
            }
            _ => false,
        })
    };

    // Pass 1: Compact oversized tool calls & tool results in older turns while keeping all prose intact
    let pass1: Vec<String> = history_msgs
        .iter()
        .enumerate()
        .map(|(idx, m)| {
            if idx < recent_start {
                render_history_turn(m, Some(1_000), Some(800), None)
            } else {
                raw_turns[idx].clone()
            }
        })
        .collect();
    if wrapper_overhead + pass1.iter().map(String::len).sum::<usize>() <= max_bytes {
        return (
            assemble(&pass1),
            (0..history_msgs.len()).collect(),
            original_bytes,
            0,
        );
    }

    // Pass 1.5: Compact giant tool outputs in recent turns and oversized non-notification text
    // in older turns while preserving subagent `<task-notification>` reports nearly verbatim.
    let pass1_5: Vec<String> = history_msgs
        .iter()
        .enumerate()
        .map(|(idx, m)| {
            if idx < recent_start {
                let text_cap = if turn_has_subagent_notification(m) {
                    Some(16_000)
                } else {
                    Some(8_000)
                };
                render_history_turn(m, Some(800), Some(600), text_cap)
            } else {
                render_history_turn(m, Some(4_000), Some(1_500), None)
            }
        })
        .collect();
    if wrapper_overhead + pass1_5.iter().map(String::len).sum::<usize>() <= max_bytes {
        return (
            assemble(&pass1_5),
            (0..history_msgs.len()).collect(),
            original_bytes,
            0,
        );
    }

    // Pass 2: Tighter compaction while still giving `<task-notification>` subagent reports a generous cap
    let pass2: Vec<String> = history_msgs
        .iter()
        .enumerate()
        .map(|(idx, m)| {
            if idx < recent_start {
                let text_cap = if turn_has_subagent_notification(m) {
                    Some(10_000)
                } else {
                    Some(3_000)
                };
                render_history_turn(m, Some(600), Some(500), text_cap)
            } else {
                render_history_turn(m, Some(4_000), Some(1_500), None)
            }
        })
        .collect();
    if wrapper_overhead + pass2.iter().map(String::len).sum::<usize>() <= max_bytes {
        return (
            assemble(&pass2),
            (0..history_msgs.len()).collect(),
            original_bytes,
            0,
        );
    }

    // Pass 3: Recency-preserving sliding window (keep Turn 0 initial goal + as many newest turns as fit)
    let inner_budget = max_bytes.saturating_sub(wrapper_overhead + 160);
    let mut kept_tail: Vec<(usize, String)> = Vec::new();
    let mut used = 0usize;

    // Reserve small slice for Turn 0 (initial goal) when there are > 2 turns
    let turn0_text = if history_msgs.len() > 2 {
        Some(compact_head_tail(&pass2[0], 2_000))
    } else {
        None
    };
    let turn0_cost = turn0_text.as_ref().map_or(0, String::len);
    let tail_budget = inner_budget.saturating_sub(turn0_cost);
    let stop_before = if turn0_text.is_some() { 1 } else { 0 };

    for idx in (stop_before..history_msgs.len()).rev() {
        let rendered = &pass2[idx];
        if used + rendered.len() <= tail_budget {
            used += rendered.len();
            kept_tail.push((idx, rendered.clone()));
        } else if kept_tail.is_empty() {
            // Always preserve at least the single most recent history turn
            let capped = compact_head_tail(rendered, tail_budget.max(4_000));
            kept_tail.push((idx, capped));
            break;
        } else {
            break;
        }
    }
    kept_tail.reverse();

    let mut kept_indices = Vec::with_capacity(kept_tail.len() + 1);
    let mut s = String::with_capacity(max_bytes.min(original_bytes));
    s.push_str(WRAPPER_OPEN);

    let first_tail_idx = kept_tail.first().map_or(history_msgs.len(), |(i, _)| *i);
    let mut omitted = first_tail_idx;

    if let Some(t0) = turn0_text {
        kept_indices.push(0);
        s.push_str(&t0);
        omitted = first_tail_idx.saturating_sub(1);
    }

    if omitted > 0 {
        s.push_str(&format!(
            "[... {omitted} earlier conversation turns omitted to fit upstream prompt size limit; {} most recent turns preserved below ...]\n",
            kept_tail.len()
        ));
    }

    for (idx, text) in kept_tail {
        kept_indices.push(idx);
        s.push_str(&text);
    }
    s.push_str(WRAPPER_CLOSE);

    (s, kept_indices, original_bytes, omitted)
}

pub fn find_delta_split_index(messages: &[Message]) -> usize {
    if messages.is_empty() {
        return 0;
    }
    let mut idx = messages.len() - 1;
    // If client ends with an assistant prefill, include both the preceding user turn and the prefill in the delta
    if messages[idx].role == "assistant" && idx > 0 {
        idx -= 1;
    }
    // Include consecutive trailing user/system messages in the delta
    while idx > 0 && matches!(messages[idx - 1].role.as_str(), "user" | "system") {
        idx -= 1;
    }
    idx
}

/// Strip volatile `<system-reminder>...</system-reminder>` blocks injected by Claude Code /
/// Claude Desktop so dynamic timestamps or file-watch reminders don't break session prefix reuse.
fn strip_system_reminders(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(start) = rest.find("<system-reminder>") {
        out.push_str(&rest[..start]);
        let after_start = &rest[start + "<system-reminder>".len()..];
        if let Some(end) = after_start.find("</system-reminder>") {
            rest = &after_start[end + "</system-reminder>".len()..];
        } else {
            rest = "";
            break;
        }
    }
    out.push_str(rest);
    out
}

/// Like `strip_system_reminders`, but preserves `<system-reminder>` blocks that carry
/// substantive subagent / background-task notifications (`<task-notification>`, `<teammate-message>`)
/// so distinct subagent completion turns never collide in `compute_messages_hash`.
fn strip_volatile_system_reminders(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(start) = rest.find("<system-reminder>") {
        out.push_str(&rest[..start]);
        let after_start = &rest[start + "<system-reminder>".len()..];
        if let Some(end) = after_start.find("</system-reminder>") {
            let inner = &after_start[..end];
            if is_important_system_notification(inner) {
                let full_end = start + "<system-reminder>".len() + end + "</system-reminder>".len();
                out.push_str(&rest[start..full_end]);
            }
            rest = &after_start[end + "</system-reminder>".len()..];
        } else {
            if is_important_system_notification(after_start) {
                out.push_str(&rest[start..]);
            }
            rest = "";
            break;
        }
    }
    out.push_str(rest);
    out
}

/// Minimum prior context size before a sharp drop is classified as upstream `agy` auto-compaction.
const COMPACTION_DROP_MIN_PREV_TOKENS: u64 = 30_000;
/// Minimum absolute token drop required to classify as upstream `agy` auto-compaction.
const COMPACTION_DROP_MIN_DELTA_TOKENS: u64 = 15_000;
/// Safe byte ceilings for restoring `<system_instructions>`, `CLAUDE.md`, and `MEMORY.md` after compaction.
const MAX_RESTORED_MEMORY_BYTES: usize = 120_000;
const MAX_RESTORED_READ_FILES_BYTES: usize = 48_000;
const MAX_SINGLE_READ_FILE_BYTES: usize = 12_000;

/// Returns `true` when `new_ctx` dropped sharply from `prev_ctx`, signaling that upstream `agy`
/// auto-compacted its session trajectory (dropping Turn 1's `<system_instructions>` and `CLAUDE.md`/`MEMORY.md`).
pub fn is_upstream_compaction_drop(prev_ctx: u64, new_ctx: u64) -> bool {
    if prev_ctx < COMPACTION_DROP_MIN_PREV_TOKENS || new_ctx == 0 || new_ctx >= prev_ctx {
        return false;
    }
    let dropped = prev_ctx.saturating_sub(new_ctx);
    dropped >= COMPACTION_DROP_MIN_DELTA_TOKENS && new_ctx < (prev_ctx * 80) / 100
}

/// Returns `true` when the warm session is approaching upstream `agy`'s auto-compaction ceiling
/// so we proactively refresh instructions & memory into recent (uncompacted) turns.
pub fn should_proactively_refresh_memory(
    last_ctx: u64,
    window_size: u64,
    last_proactive_peak: u64,
) -> bool {
    if last_ctx < 40_000 || window_size == 0 {
        return false;
    }
    if last_proactive_peak > 0 && last_ctx < last_proactive_peak.saturating_add(40_000) {
        return false;
    }
    let pct_threshold = (window_size * 85) / 100;
    // For 1M-window models (e.g. Gemini 4 Neon), `agy` commonly auto-compacts around ~480k-500k
    // even when `usage_update.size` reports 1,000,000; guard at 430k as well as 85%.
    let threshold = if window_size > 600_000 {
        pct_threshold.min(430_000)
    } else {
        pct_threshold
    };
    last_ctx >= threshold
}

fn extract_tagged_blocks(input: &str, open_tag: &str, close_tag: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut rest = input;
    while let Some(start) = rest.find(open_tag) {
        let after_start = &rest[start + open_tag.len()..];
        if let Some(end) = after_start.find(close_tag) {
            let inner = after_start[..end].trim();
            if !inner.is_empty() {
                out.push(inner.to_string());
            }
            rest = &after_start[end + close_tag.len()..];
        } else {
            break;
        }
    }
    out
}

fn looks_like_persistent_rule_or_memory(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    lower.contains("claude.md")
        || lower.contains("memory.md")
        || lower.contains("agents.md")
        || lower.contains("gemini.md")
        || lower.contains("claudemd")
        || lower.contains("auto memory")
        || lower.contains("auto-memory")
        || lower.contains(".claude/rules")
        || lower.contains(".agents/rules")
        || lower.contains("project instructions")
        || lower.contains("global instructions")
        || lower.contains("user's private")
        || lower.contains("user_memories")
        || lower.contains("user memories")
        || lower.contains("persistent memory")
        || lower.contains("/memory/")
}

pub fn is_memory_or_rule_path(path: &str) -> bool {
    let norm = path.trim().replace('\\', "/").to_ascii_lowercase();
    if norm.is_empty() {
        return false;
    }
    let filename = norm.rsplit('/').next().unwrap_or("");
    if matches!(
        filename,
        "claude.md" | "claude.local.md" | "memory.md" | "agents.md" | "gemini.md"
    ) {
        return true;
    }
    let is_doc = filename.ends_with(".md") || filename.ends_with(".txt");
    is_doc
        && (norm.contains("/.claude/rules/")
            || norm.starts_with(".claude/rules/")
            || norm.contains("/.agents/rules/")
            || norm.starts_with(".agents/rules/")
            || norm.contains("/memory/")
            || norm.starts_with("memory/"))
}

/// Extracts persistent rules & memory content from prior conversation turns:
/// 1) `<system-reminder>` and explicit memory tags from `messages[0]` (plus rule/memory reminders
///    injected in later turns, e.g. nested subdirectory `CLAUDE.md` files), deduplicated.
/// 2) Latest contents of any `CLAUDE.md` / `MEMORY.md` / `.claude/rules/*.md` / `memory/*.md`
///    files read or written via client tools earlier in the conversation.
fn extract_persistent_memory_and_rule_sections(
    messages: &[Message],
) -> (Vec<String>, Vec<(String, String)>) {
    let mut seen_reminders: HashSet<String> = HashSet::new();
    let mut reminders: Vec<String> = Vec::new();
    let mut pending_reads: HashMap<String, String> = HashMap::new();
    let mut file_order: Vec<String> = Vec::new();
    let mut file_contents: HashMap<String, String> = HashMap::new();

    let mut push_reminder = |body: String| {
        let trimmed = body.trim();
        if trimmed.is_empty() {
            return;
        }
        if seen_reminders.insert(trimmed.to_string()) {
            reminders.push(trimmed.to_string());
        }
    };

    let mut record_file = |path: String, content: String| {
        let cleaned = strip_system_reminders(&content);
        let trimmed = cleaned.trim();
        if trimmed.is_empty() {
            return;
        }
        if !file_contents.contains_key(&path) {
            file_order.push(path.clone());
        }
        file_contents.insert(path, trimmed.to_string());
    };

    for (idx, msg) in messages.iter().enumerate() {
        for block in msg.content.into_blocks() {
            match block {
                ContentBlock::Text { text, .. } => {
                    for rem in
                        extract_tagged_blocks(&text, "<system-reminder>", "</system-reminder>")
                    {
                        if idx == 0 || looks_like_persistent_rule_or_memory(&rem) {
                            push_reminder(rem);
                        }
                    }
                    for (open, close) in [
                        ("<memory>", "</memory>"),
                        ("<userMemories>", "</userMemories>"),
                        ("<user_memories>", "</user_memories>"),
                        ("<claudeMd>", "</claudeMd>"),
                    ] {
                        for tagged in extract_tagged_blocks(&text, open, close) {
                            push_reminder(tagged);
                        }
                    }
                }
                ContentBlock::ToolUse {
                    id, name, input, ..
                } => {
                    let lower_name = name.to_ascii_lowercase();
                    let path_opt = input
                        .get("file_path")
                        .or_else(|| input.get("path"))
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty());
                    if let Some(path) = path_opt {
                        if is_memory_or_rule_path(path) {
                            if matches!(
                                lower_name.as_str(),
                                "read" | "read_file" | "view" | "view_file"
                            ) {
                                pending_reads.insert(id, path.to_string());
                            } else if matches!(lower_name.as_str(), "write" | "write_file") {
                                if let Some(content) = input.get("content").and_then(|v| v.as_str())
                                {
                                    record_file(path.to_string(), content.to_string());
                                }
                            }
                        }
                    }
                }
                ContentBlock::ToolResult {
                    tool_use_id,
                    content,
                    is_error,
                    ..
                } if !is_error.unwrap_or(false) => {
                    if let Some(path) = pending_reads.remove(&tool_use_id) {
                        let body = tool_result_to_text(content.as_ref());
                        record_file(path, body);
                    }
                }
                _ => {}
            }
        }
    }

    let files = file_order
        .into_iter()
        .filter_map(|p| file_contents.remove(&p).map(|c| (p, c)))
        .collect();

    (reminders, files)
}

/// Builds a `<restored_instructions_and_memory>` block combining:
/// 1) Persistent rules/memory `<system-reminder>` blocks (`CLAUDE.md`, `MEMORY.md`, etc.)
/// 2) Any `CLAUDE.md` / `MEMORY.md` / `memory/*.md` / `.claude/rules/*.md` files read or written earlier
/// 3) The client's full sanitized `req.system` (`<system_instructions>`)
///
/// Priority order preserves rules & memory first if the combined payload exceeds `MAX_RESTORED_MEMORY_BYTES`.
pub fn build_restored_instructions_and_memory_block(
    system_text: &str,
    prefix_msgs: &[Message],
    reason: &str,
) -> Option<String> {
    let cleaned_system = sanitize_client_system_prompt(system_text);
    let (reminders, files) = extract_persistent_memory_and_rule_sections(prefix_msgs);

    if cleaned_system.is_empty() && reminders.is_empty() && files.is_empty() {
        return None;
    }

    let header = match reason {
        "approaching_compaction" => format!(
            "<restored_instructions_and_memory reason=\"{reason}\">\n\
             IMPORTANT: This session is approaching upstream context compaction, which may drop earlier turns (including Turn 1's system prompt, CLAUDE.md, and MEMORY.md). \
             The authoritative system instructions, project rules, and memory below are refreshed verbatim so they remain active in recent context. Strictly follow EVERY rule below.\n"
        ),
        _ => format!(
            "<restored_instructions_and_memory reason=\"{reason}\">\n\
             CRITICAL: Upstream session context compaction occurred and removed earlier turns (including Turn 1's system prompt, CLAUDE.md, and MEMORY.md). \
             The authoritative system instructions, project rules, and memory below are restored verbatim from the client. You MUST strictly obey EVERY rule and constraint below for this turn and all subsequent turns.\n"
        ),
    };
    const FOOTER: &str = "\n</restored_instructions_and_memory>";

    let mut remaining = MAX_RESTORED_MEMORY_BYTES
        .saturating_sub(header.len() + FOOTER.len())
        .max(8_000);

    // 1. Highest priority: persistent rules & memory reminders (CLAUDE.md / MEMORY.md / rules)
    let mut reminders_section = String::new();
    if !reminders.is_empty() {
        let mut inner = String::new();
        for rem in &reminders {
            let entry = format!("<system-reminder>\n{rem}\n</system-reminder>\n");
            if inner.len() + entry.len() + 64 <= remaining {
                inner.push_str(&entry);
            } else {
                let avail = remaining.saturating_sub(inner.len() + 64);
                if avail >= 512 {
                    let capped = compact_head_tail(rem, avail);
                    inner.push_str(&format!(
                        "<system-reminder>\n{capped}\n</system-reminder>\n"
                    ));
                }
                break;
            }
        }
        if !inner.is_empty() {
            reminders_section =
                format!("\n<persistent_rules_and_memory>\n{inner}</persistent_rules_and_memory>\n");
            remaining = remaining.saturating_sub(reminders_section.len());
        }
    }

    // 2. Second priority: earlier-read or written memory/rule files (e.g. memory/*.md, CLAUDE.md)
    let mut files_section = String::new();
    if !files.is_empty() && remaining > 1_024 {
        let files_budget = remaining.min(MAX_RESTORED_READ_FILES_BYTES);
        let mut inner = String::new();
        for (path, content) in &files {
            let body = compact_head_tail(content, MAX_SINGLE_READ_FILE_BYTES);
            let entry = format!("<memory_file path=\"{path}\">\n{body}\n</memory_file>\n");
            if inner.len() + entry.len() + 64 <= files_budget {
                inner.push_str(&entry);
            } else {
                let avail = files_budget.saturating_sub(inner.len() + 128);
                if avail >= 512 {
                    let capped = compact_head_tail(&body, avail);
                    inner.push_str(&format!(
                        "<memory_file path=\"{path}\">\n{capped}\n</memory_file>\n"
                    ));
                }
                break;
            }
        }
        if !inner.is_empty() {
            files_section = format!("\n<restored_memory_files>\n{inner}</restored_memory_files>\n");
            remaining = remaining.saturating_sub(files_section.len());
        }
    }

    // 3. Third priority: full client system prompt (`req.system`)
    let mut system_section = String::new();
    if !cleaned_system.is_empty() && remaining > 512 {
        let body = if cleaned_system.len() + 64 <= remaining {
            cleaned_system
        } else {
            compact_head_tail(&cleaned_system, remaining.saturating_sub(64))
        };
        system_section = format!("\n<system_instructions>\n{body}\n</system_instructions>\n");
    }

    let mut out = String::with_capacity(
        header.len()
            + system_section.len()
            + reminders_section.len()
            + files_section.len()
            + FOOTER.len(),
    );
    out.push_str(&header);
    out.push_str(&system_section);
    out.push_str(&reminders_section);
    out.push_str(&files_section);
    out.push_str(FOOTER);
    Some(out)
}

/// Used during cold-start bootstrap history compaction: preserves any persistent rules/memory
/// blocks from `history_msgs` that were truncated or omitted from `transcript`.
fn build_missing_persistent_memory_block(
    history_msgs: &[Message],
    transcript: &str,
    max_bytes: usize,
) -> Option<String> {
    let (reminders, files) = extract_persistent_memory_and_rule_sections(history_msgs);
    let missing_reminders: Vec<&String> = reminders
        .iter()
        .filter(|r| !transcript.contains(r.as_str()))
        .collect();
    let missing_files: Vec<&(String, String)> = files
        .iter()
        .filter(|(_, content)| !transcript.contains(content.as_str()))
        .collect();

    if missing_reminders.is_empty() && missing_files.is_empty() {
        return None;
    }

    const OPEN: &str = "<persistent_rules_and_memory>\nThe following rules and memory entries from earlier in the conversation are preserved verbatim:\n";
    const CLOSE: &str = "</persistent_rules_and_memory>\n";
    let mut remaining = max_bytes.saturating_sub(OPEN.len() + CLOSE.len());
    if remaining < 512 {
        return None;
    }

    let mut body = String::new();
    for rem in missing_reminders {
        let entry = format!("<system-reminder>\n{rem}\n</system-reminder>\n");
        if entry.len() <= remaining {
            body.push_str(&entry);
            remaining -= entry.len();
        } else if remaining >= 512 {
            let capped = compact_head_tail(rem, remaining.saturating_sub(48));
            body.push_str(&format!(
                "<system-reminder>\n{capped}\n</system-reminder>\n"
            ));
            remaining = 0;
            break;
        }
    }
    for (path, content) in missing_files {
        if remaining < 512 {
            break;
        }
        let capped = compact_head_tail(content, MAX_SINGLE_READ_FILE_BYTES.min(remaining));
        let entry = format!("<memory_file path=\"{path}\">\n{capped}\n</memory_file>\n");
        if entry.len() <= remaining {
            body.push_str(&entry);
            remaining -= entry.len();
        } else {
            break;
        }
    }

    if body.is_empty() {
        return None;
    }
    Some(format!("{OPEN}{body}{CLOSE}"))
}

pub fn compute_system_hash(
    system_text: &str,
    output_config: Option<&crate::anthropic::types::OutputConfig>,
) -> String {
    let sanitized = sanitize_client_system_prompt(system_text);
    let cleaned = strip_system_reminders(&sanitized);
    let mut h = Sha256::new();
    h.update(b"sys:v2:");
    h.update(cleaned.trim().as_bytes());
    if let Some(fmt) = output_config.and_then(|c| c.format.as_ref()) {
        h.update(b":fmt:");
        h.update(fmt.to_string().as_bytes());
    }
    hex::encode(h.finalize())
}

pub fn compute_tools_hash(tools: &[ToolDefinition]) -> String {
    let mut h = Sha256::new();
    h.update(b"tools:v1:");
    for t in tools {
        h.update(t.name.as_bytes());
        h.update(b"|");
        if let Some(d) = &t.description {
            h.update(d.as_bytes());
        }
        h.update(b"|");
        h.update(t.effective_input_schema().to_string().as_bytes());
        h.update(b"\n");
    }
    hex::encode(h.finalize())
}

/// Compute a canonical rolling hash over `system_hash` + `messages`.
/// Strips `cache_control`, `thinking` blocks, ephemeral `"system"` reminder messages,
/// `<system-reminder>` tags, and normalizes concatenated text blocks so Claude Desktop /
/// Claude Code follow-up turns reliably hit the warm ACP session!
pub fn compute_messages_hash(system_hash: &str, messages: &[Message]) -> String {
    let mut h = Sha256::new();
    h.update(b"msgs:v2:");
    h.update(system_hash.as_bytes());

    for msg in messages {
        if msg.role == "system" {
            continue;
        }
        h.update(b"\x1e");
        h.update(msg.role.as_bytes());
        h.update(b"\x1f");

        let mut merged_text = String::new();
        for block in msg.content.into_blocks() {
            match block {
                ContentBlock::Text { text, .. } => {
                    let cleaned = strip_volatile_system_reminders(&text);
                    let trimmed = cleaned.trim();
                    if !trimmed.is_empty() {
                        if !merged_text.is_empty() {
                            merged_text.push('\n');
                        }
                        merged_text.push_str(trimmed);
                    }
                }
                ContentBlock::Image {
                    source: ImageSource::Base64 { media_type, data },
                    ..
                } => {
                    h.update(b"IB:");
                    h.update(media_type.as_bytes());
                    h.update(b":");
                    let mut ih = Sha256::new();
                    ih.update(data.as_bytes());
                    h.update(ih.finalize());
                    h.update(b"\x1d");
                }
                ContentBlock::Image {
                    source: ImageSource::Url { url },
                    ..
                } => {
                    h.update(b"IU:");
                    h.update(url.as_bytes());
                    h.update(b"\x1d");
                }
                ContentBlock::Document { source, title, .. } => {
                    h.update(b"D:");
                    if let Some(t) = title {
                        h.update(t.as_bytes());
                    }
                    h.update(
                        serde_json::to_string(&source)
                            .unwrap_or_default()
                            .as_bytes(),
                    );
                    h.update(b"\x1d");
                }
                ContentBlock::ToolUse {
                    id, name, input, ..
                } => {
                    h.update(b"TU:");
                    h.update(id.as_bytes());
                    h.update(b":");
                    h.update(name.as_bytes());
                    h.update(b":");
                    h.update(input.to_string().as_bytes());
                    h.update(b"\x1d");
                }
                ContentBlock::ToolResult {
                    tool_use_id,
                    content,
                    is_error,
                    ..
                } => {
                    h.update(b"TR:");
                    h.update(tool_use_id.as_bytes());
                    h.update(if is_error.unwrap_or(false) {
                        b":1:"
                    } else {
                        b":0:"
                    });
                    let cleaned = strip_system_reminders(&tool_result_to_text(content.as_ref()));
                    h.update(cleaned.trim().as_bytes());
                    h.update(b"\x1d");
                }
                ContentBlock::Thinking { .. } | ContentBlock::RedactedThinking { .. } => {}
                _ => {}
            }
        }
        if !merged_text.is_empty() {
            h.update(b"T:");
            h.update(merged_text.as_bytes());
            h.update(b"\x1d");
        }
    }

    hex::encode(h.finalize())
}

fn map_acp_stop_reason(reason: &str) -> StopReason {
    match reason {
        "max_tokens" | "length" => StopReason::MaxTokens,
        "stop_sequence" => StopReason::StopSequence,
        "refusal" => StopReason::Refusal,
        _ => StopReason::EndTurn,
    }
}

/// Normalizes `agy acp`'s cumulative multi-step `session/prompt` token usage into a
/// single-step Anthropic context-window `Usage` so clients like Claude Desktop / Claude Code
/// measure the real current context size instead of `N_tool_steps * context_size` (which
/// otherwise triggers spurious auto-compaction after tool-heavy turns).
fn normalize_turn_usage(raw: &AcpUsage, latest_context_used: u64, tool_rounds: u64) -> Usage {
    let total_in = raw.input_tokens.saturating_add(raw.cached_read_tokens);
    let steps = tool_rounds.saturating_add(1);

    // Case 1: ACP reported the true live context window size via `usage_update`, and the
    // final `session/prompt` usage is a multi-step cumulative sum larger than that window.
    if latest_context_used > 0 && total_in > latest_context_used {
        let scaled_cached = ((latest_context_used as u128) * (raw.cached_read_tokens as u128)
            / (total_in as u128)) as u64;
        let scaled_input = latest_context_used.saturating_sub(scaled_cached);
        let scaled_write = if raw.cached_write_tokens > 0 {
            Some(
                ((latest_context_used as u128) * (raw.cached_write_tokens as u128)
                    / (total_in as u128)) as u64,
            )
            .filter(|&v| v > 0)
        } else {
            None
        };
        let scaled_output = if steps > 1 && raw.output_tokens > 0 {
            (raw.output_tokens / steps).max(1)
        } else {
            raw.output_tokens
        };
        return Usage {
            input_tokens: scaled_input,
            output_tokens: scaled_output,
            cache_creation_input_tokens: scaled_write,
            cache_read_input_tokens: if scaled_cached > 0 {
                Some(scaled_cached)
            } else {
                None
            },
        };
    }

    // Case 2: Multiple MCP tool rounds occurred without a `usage_update` event; average
    // per step so the reported context size does not inflate by `steps`x.
    if steps > 1 && total_in > 0 {
        let avg_input = raw.input_tokens / steps;
        let avg_cached = raw.cached_read_tokens / steps;
        let avg_write = raw.cached_write_tokens / steps;
        let avg_output = if raw.output_tokens > 0 {
            (raw.output_tokens / steps).max(1)
        } else {
            0
        };
        return Usage {
            input_tokens: avg_input,
            output_tokens: avg_output,
            cache_creation_input_tokens: if avg_write > 0 { Some(avg_write) } else { None },
            cache_read_input_tokens: if avg_cached > 0 {
                Some(avg_cached)
            } else {
                None
            },
        };
    }

    map_acp_usage(raw)
}

fn map_acp_usage(u: &AcpUsage) -> Usage {
    Usage {
        input_tokens: u.input_tokens,
        output_tokens: u.output_tokens,
        cache_creation_input_tokens: if u.cached_write_tokens > 0 {
            Some(u.cached_write_tokens)
        } else {
            None
        },
        cache_read_input_tokens: if u.cached_read_tokens > 0 {
            Some(u.cached_read_tokens)
        } else {
            None
        },
    }
}

/// Canonical hash over `messages` ONLY (ignoring `system_hash` and `tools_hash`),
/// used to recognize the same chat during `/compact` or after client tool-list changes.
pub fn compute_messages_only_hash(messages: &[Message]) -> String {
    compute_messages_hash("msgs-only:v1", messages)
}

/// Detects Claude Code / Claude Desktop manual `/compact` and automatic context-compaction
/// summarization requests on top of an existing conversation history.
pub fn is_compaction_request(delta_msgs: &[Message], system_text: &str, tools_empty: bool) -> bool {
    let delta_text: String = delta_msgs
        .iter()
        .filter(|m| m.role == "user")
        .map(|m| blocks_to_plain_text(&m.content.into_blocks()))
        .collect::<Vec<_>>()
        .join("\n");
    let lower = delta_text.to_ascii_lowercase();
    let sys_lower = system_text.to_ascii_lowercase();

    let explicit_claude_compact = lower
        .contains("your task is to create a detailed summary of the conversation so far")
        || (lower.contains("<analysis>") && lower.contains("<summary>"))
        || lower.contains("provide your summary based on the conversation so far")
        || sys_lower.contains("helpful ai assistant tasked with summarizing conversations");

    if explicit_claude_compact {
        return true;
    }

    tools_empty
        && (lower.contains("detailed summary of the conversation")
            || lower.contains("summarize the conversation so far")
            || lower.contains("compact the conversation"))
}

pub fn normalize_whitespace(input: &str) -> String {
    input.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Extracts a stable normalized excerpt from a compaction response (`<summary>...</summary>`
/// preferred) so the post-compaction continuation turn can be matched unambiguously.
pub fn extract_compaction_summary_snippet(assistant_text: &str) -> Option<String> {
    let body = if let Some(start) = assistant_text.find("<summary>") {
        let after = &assistant_text[start + "<summary>".len()..];
        if let Some(end) = after.find("</summary>") {
            &after[..end]
        } else {
            after
        }
    } else if let Some(end_analysis) = assistant_text.find("</analysis>") {
        &assistant_text[end_analysis + "</analysis>".len()..]
    } else {
        assistant_text
    };

    let mut norm = normalize_whitespace(body);
    if let Some(stripped) = norm.strip_prefix("Summary:") {
        norm = stripped.trim_start().to_string();
    }
    if norm.chars().count() < 24 {
        return None;
    }
    let snippet: String = norm.chars().take(160).collect();
    Some(snippet)
}

fn format_session_memory_prompt_block(notes: &[SessionNote], is_compaction: bool) -> String {
    let mut out = String::from("\n<session_memory_reminders>\n");
    if is_compaction {
        out.push_str(
            "Active temporary reminders for THIS session (preserve any still-pending reminders verbatim in your summary):\n",
        );
    } else {
        out.push_str(
            "Active temporary reminders for THIS session only (call `session_forget` once completed; do not confuse with permanent cross-chat memory):\n",
        );
    }
    for note in notes {
        out.push_str(&format!("- [{}]: {}\n", note.key, note.content));
    }
    out.push_str("</session_memory_reminders>");
    out
}

/// Returns `true` when the incoming trailing delta is an automatic, throwaway side-request
/// such as Claude Desktop's `[SUGGESTION MODE: ...]` prompt-suggestion turn fired right after
/// `EndTurn`. Running these on a forked session avoids mutating the parent ACP session or
/// overwriting SQLite's `prefix_hash`.
pub fn is_ephemeral_suggestion_request(delta_msgs: &[Message]) -> bool {
    delta_msgs.iter().any(|msg| {
        msg.role == "user"
            && msg.content.into_blocks().iter().any(|b| match b {
                ContentBlock::Text { text, .. } => {
                    text.trim_start().starts_with("[SUGGESTION MODE:")
                }
                _ => false,
            })
    })
}

/// Detects inline upstream transport error banners that `agy acp` occasionally emits as plain
/// assistant `TextChunk` + `EndTurn` (e.g. `⚠ INVALID_ARGUMENT (code 400): Request contains an
/// invalid argument.`) instead of returning an RPC error. Converting these to Anthropic
/// `api_error` lets clients auto-retry and prevents poisoning SQLite with a broken session.
pub fn detect_upstream_transport_error_text(text: &str) -> bool {
    let trimmed = text.trim();
    if trimmed.is_empty() || trimmed.len() > 500 {
        return false;
    }
    let lower = trimmed.to_ascii_lowercase();
    // Match both `⚠` (U+26A0, what `agy` actually emits) and `⚠️` (U+26A0 + U+FE0F)
    if trimmed.starts_with('⚠')
        && (lower.contains("invalid_argument (code 400)")
            || lower.contains("failed_precondition (code 400)")
            || lower.contains("internal (code 500)")
            || lower.contains("unknown (code 500)")
            || lower.contains("unavailable (code 503)")
            || lower.contains("deadline_exceeded"))
    {
        return true;
    }
    lower.starts_with("api error: transport error (")
        && !lower.contains("resourceexhausted")
        && !lower.contains("http 429")
}

/// Splits an incoming text chunk into `(clean_prefix, error_banner)` if any line in the chunk
/// starts with an `agy` inline transport error banner.
pub fn split_upstream_transport_error_banner(text: &str) -> Option<(&str, &str)> {
    if detect_upstream_transport_error_text(text) {
        return Some(("", text));
    }
    let mut offset = 0usize;
    for line in text.split_inclusive('\n') {
        if detect_upstream_transport_error_text(line) {
            return Some((&text[..offset], &text[offset..]));
        }
        offset += line.len();
    }
    None
}

/// Detects upstream `agy` / Google transport rate-limit errors emitted as plain assistant text
/// (e.g. `API error: transport error (ResourceExhausted, HTTP 429): ...`) while avoiding false
/// positives on normal assistant explanations about HTTP 429.
pub fn detect_upstream_rate_limit_text(text: &str) -> Option<u64> {
    let trimmed = text.trim();
    if trimmed.is_empty() || trimmed.len() > 600 {
        return None;
    }
    let lower = trimmed.to_ascii_lowercase();

    let has_rate_signal = lower.contains("resource_exhausted")
        || lower.contains("resourceexhausted")
        || lower.contains("too many requests")
        || lower.contains("quota exceeded")
        || lower.contains("check quota")
        || lower.contains("rate limit exceeded")
        || lower.contains("rate_limit_error");

    if !has_rate_signal {
        return None;
    }

    let looks_like_transport_error = lower.starts_with("api error")
        || lower.starts_with("error:")
        || lower.starts_with("transport error")
        || lower.starts_with("rate limit")
        || lower.starts_with("quota")
        || lower.starts_with("http 429")
        || lower.starts_with("429 ")
        || lower.starts_with("resource_exhausted")
        || lower.contains("transport error (resourceexhausted")
        || lower.contains("resource_exhausted (code 429)")
        || lower.contains("code 429): resource has been exhausted");

    if looks_like_transport_error {
        Some(extract_retry_after_secs(&lower))
    } else {
        None
    }
}

/// Extracts a retry-after hint in seconds from an upstream rate-limit error string,
/// defaulting to 60s when not specified.
pub fn extract_retry_after_secs(msg_lower: &str) -> u64 {
    // Look for patterns like "retry after 30", "retry-after: 45", "retry in 15s", "reset in 2m"
    for marker in [
        "retry-after:",
        "retry-after ",
        "retry after ",
        "retry in ",
        "try again in ",
        "reset in ",
    ] {
        if let Some(pos) = msg_lower.find(marker) {
            let rest = msg_lower[pos + marker.len()..].trim_start();
            let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
            if let Ok(val) = digits.parse::<u64>() {
                if val > 0 {
                    let after = rest[digits.len()..].trim_start();
                    let secs = if after.starts_with('m') && !after.starts_with("ms") {
                        val.saturating_mul(60)
                    } else if after.starts_with('h') {
                        val.saturating_mul(3600)
                    } else {
                        val
                    };
                    return secs.clamp(5, 3600);
                }
            }
        }
    }
    60
}

fn map_acp_error(err: anyhow::Error) -> ApiError {
    let msg = err.to_string();
    let lower = msg.to_ascii_lowercase();
    if lower.contains("authentication required")
        || lower.contains("-32000")
        || lower.contains("unauthorized")
    {
        ApiError::authentication(format!(
            "Antigravity CLI is not authenticated. Run `agy` or `agy acp --login` (or set GEMINI_API_KEY). Detail: {msg}"
        ))
    } else if lower.contains("rate limit")
        || lower.contains("quota")
        || lower.contains("429")
        || lower.contains("resource_exhausted")
        || lower.contains("resourceexhausted")
    {
        let retry_secs = extract_retry_after_secs(&lower);
        ApiError::rate_limit_with_retry(msg, retry_secs)
    } else if lower.contains("timed out") || lower.contains("terminated") {
        ApiError::overloaded(msg)
    } else {
        ApiError::internal(msg)
    }
}

// ============================================================================
// Real-time UTF-8 safe StopSequenceFilter
// ============================================================================

#[derive(Debug, PartialEq, Eq)]
pub enum StopFilterOutput {
    Emit(String),
    Matched { before: String, sequence: String },
}

pub struct StopSequenceFilter {
    sequences: Vec<String>,
    max_len: usize,
    pending: String,
}

impl StopSequenceFilter {
    pub fn new(sequences: Vec<String>) -> Self {
        let sequences: Vec<String> = sequences.into_iter().filter(|s| !s.is_empty()).collect();
        let max_len = sequences.iter().map(|s| s.len()).max().unwrap_or(0);
        Self {
            sequences,
            max_len,
            pending: String::new(),
        }
    }

    pub fn push(&mut self, chunk: &str) -> StopFilterOutput {
        if self.sequences.is_empty() {
            return StopFilterOutput::Emit(chunk.to_string());
        }
        self.pending.push_str(chunk);

        // Find the earliest match among all stop sequences
        let mut earliest: Option<(usize, String)> = None;
        for seq in &self.sequences {
            if let Some(pos) = self.pending.find(seq.as_str()) {
                match &earliest {
                    Some((best_pos, _)) if pos >= *best_pos => {}
                    _ => earliest = Some((pos, seq.clone())),
                }
            }
        }

        if let Some((pos, seq)) = earliest {
            let before = self.pending[..pos].to_string();
            self.pending.clear();
            return StopFilterOutput::Matched {
                before,
                sequence: seq,
            };
        }

        // Keep at most `max_len - 1` trailing bytes (aligned to UTF-8 char boundary)
        let keep = self.max_len.saturating_sub(1);
        if self.pending.len() > keep {
            let mut split_at = self.pending.len() - keep;
            while split_at > 0 && !self.pending.is_char_boundary(split_at) {
                split_at -= 1;
            }
            let emit = self.pending[..split_at].to_string();
            self.pending = self.pending[split_at..].to_string();
            StopFilterOutput::Emit(emit)
        } else {
            StopFilterOutput::Emit(String::new())
        }
    }

    pub fn flush(&mut self) -> String {
        std::mem::take(&mut self.pending)
    }
}

/// Helper alias used for mapping custom parameters in tests.
pub type BridgeMetaMap = HashMap<String, Value>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stop_sequence_filter_catches_split_utf8_chunks() {
        let mut f = StopSequenceFilter::new(vec!["\nSTOP!".into(), "КОНЕЦ".into()]);
        let mut emitted = String::new();
        for chunk in ["Hello ", "world\nST", "OP! trailing"] {
            match f.push(chunk) {
                StopFilterOutput::Emit(s) => emitted.push_str(&s),
                StopFilterOutput::Matched { before, sequence } => {
                    emitted.push_str(&before);
                    assert_eq!(emitted, "Hello world");
                    assert_eq!(sequence, "\nSTOP!");
                    break;
                }
            }
        }
        assert_eq!(emitted, "Hello world");

        let mut f2 = StopSequenceFilter::new(vec!["КОНЕЦ".into()]);
        let mut emitted2 = String::new();
        for chunk in ["Привет КОН", "ЕЦ тут"] {
            match f2.push(chunk) {
                StopFilterOutput::Emit(s) => emitted2.push_str(&s),
                StopFilterOutput::Matched { before, sequence } => {
                    emitted2.push_str(&before);
                    assert_eq!(emitted2, "Привет ");
                    assert_eq!(sequence, "КОНЕЦ");
                    break;
                }
            }
        }
        assert_eq!(emitted2, "Привет ");
    }

    #[test]
    fn prefix_hash_ignores_cache_control_and_assistant_whitespace() {
        let sys = compute_system_hash("Be concise", None);
        let m1 = vec![
            Message {
                role: "user".into(),
                content: MessageContent::Text("Hi".into()),
            },
            Message {
                role: "assistant".into(),
                content: MessageContent::Text("Hello!\n".into()),
            },
        ];
        let m2 = vec![
            Message {
                role: "user".into(),
                content: MessageContent::Blocks(vec![ContentBlock::Text {
                    text: "Hi".into(),
                    cache_control: Some(json!({"type": "ephemeral"})),
                }]),
            },
            Message {
                role: "assistant".into(),
                content: MessageContent::Text("Hello!".into()),
            },
        ];
        assert_eq!(
            compute_messages_hash(&sys, &m1),
            compute_messages_hash(&sys, &m2)
        );
    }

    #[test]
    fn prefix_hash_ignores_system_reminders_and_ephemeral_system_turns() {
        let sys1 = compute_system_hash("Prompt <system-reminder>t=1</system-reminder>", None);
        let sys2 = compute_system_hash("Prompt <system-reminder>t=2</system-reminder>", None);
        assert_eq!(sys1, sys2);

        let m1 = vec![
            Message {
                role: "user".into(),
                content: MessageContent::Text("Hi <system-reminder>foo</system-reminder>".into()),
            },
            Message {
                role: "system".into(),
                content: MessageContent::Text("ephemeral reminder 1".into()),
            },
            Message {
                role: "assistant".into(),
                content: MessageContent::Text("Hello!".into()),
            },
        ];
        let m2 = vec![
            Message {
                role: "user".into(),
                content: MessageContent::Blocks(vec![
                    ContentBlock::Text {
                        text: "Hi".into(),
                        cache_control: None,
                    },
                    ContentBlock::Text {
                        text: "<system-reminder>bar</system-reminder>".into(),
                        cache_control: None,
                    },
                ]),
            },
            Message {
                role: "system".into(),
                content: MessageContent::Text("ephemeral reminder 2".into()),
            },
            Message {
                role: "assistant".into(),
                content: MessageContent::Text("Hello!\n".into()),
            },
        ];
        assert_eq!(
            compute_messages_hash(&sys1, &m1),
            compute_messages_hash(&sys2, &m2)
        );
    }

    #[test]
    fn partition_tools_separates_server_web_search_from_client_tools() {
        let req = MessagesRequest {
            model: "claude-sonnet-5-5".into(),
            messages: vec![Message {
                role: "user".into(),
                content: MessageContent::Text("search rust 1.98".into()),
            }],
            max_tokens: 1024,
            system: None,
            stream: Some(true),
            temperature: None,
            top_p: None,
            top_k: None,
            stop_sequences: None,
            metadata: None,
            thinking: None,
            tools: Some(vec![
                ToolDefinition {
                    name: "web_search".into(),
                    description: None,
                    input_schema: None,
                    kind: Some("web_search_20250305".into()),
                    cache_control: None,
                },
                ToolDefinition {
                    name: "Read".into(),
                    description: Some("Read file".into()),
                    input_schema: Some(json!({"type": "object"})),
                    kind: None,
                    cache_control: None,
                },
            ]),
            tool_choice: None,
            output_config: None,
            service_tier: None,
        };

        let (client_tools, has_server_web) = partition_tools(&req);
        assert!(has_server_web);
        assert_eq!(client_tools.len(), 1);
        assert_eq!(client_tools[0].name, "Read");
    }

    #[test]
    fn extract_last_user_tool_results_ignores_trailing_system_reminder() {
        let msgs = vec![
            Message {
                role: "user".into(),
                content: MessageContent::Text("run bash".into()),
            },
            Message {
                role: "assistant".into(),
                content: MessageContent::Blocks(vec![ContentBlock::ToolUse {
                    id: "toolu_123".into(),
                    name: "Bash".into(),
                    input: json!({"command": "uname"}),
                    cache_control: None,
                }]),
            },
            Message {
                role: "user".into(),
                content: MessageContent::Blocks(vec![ContentBlock::ToolResult {
                    tool_use_id: "toolu_123".into(),
                    content: Some(ToolResultContent::Text("Darwin".into())),
                    is_error: Some(false),
                    cache_control: None,
                }]),
            },
            Message {
                role: "system".into(),
                content: MessageContent::Text("reminder".into()),
            },
        ];

        let extracted = extract_trailing_tool_results(&msgs);
        assert_eq!(extracted.tool_results.len(), 1);
        assert_eq!(extracted.tool_results[0].0, "toolu_123");
        assert!(extracted.interjection_texts.is_empty());
        assert_eq!(extracted.system_notifications, vec!["reminder".to_string()]);
    }

    #[test]
    fn extract_trailing_tool_results_preserves_mid_turn_user_interjections() {
        // Case 1: Inline user text alongside tool_result (plus a volatile system reminder)
        let msgs_inline = vec![
            Message {
                role: "assistant".into(),
                content: MessageContent::Blocks(vec![ContentBlock::ToolUse {
                    id: "toolu_1".into(),
                    name: "Bash".into(),
                    input: json!({"command": "cargo test"}),
                    cache_control: None,
                }]),
            },
            Message {
                role: "user".into(),
                content: MessageContent::Blocks(vec![
                    ContentBlock::ToolResult {
                        tool_use_id: "toolu_1".into(),
                        content: Some(ToolResultContent::Text("ok".into())),
                        is_error: Some(false),
                        cache_control: None,
                    },
                    ContentBlock::Text {
                        text: "<system-reminder>routine</system-reminder>".into(),
                        cache_control: None,
                    },
                    ContentBlock::Text {
                        text: "стой, сначала почини макос флейки!".into(),
                        cache_control: None,
                    },
                ]),
            },
        ];
        let res1 = extract_trailing_tool_results(&msgs_inline);
        assert_eq!(res1.tool_results.len(), 1);
        assert_eq!(
            res1.interjection_texts,
            vec!["стой, сначала почини макос флейки!".to_string()]
        );

        // Case 2: Separate consecutive user message queued right after tool_result
        let msgs_queued = vec![
            Message {
                role: "assistant".into(),
                content: MessageContent::Blocks(vec![ContentBlock::ToolUse {
                    id: "toolu_2".into(),
                    name: "Read".into(),
                    input: json!({"file_path": "a.rs"}),
                    cache_control: None,
                }]),
            },
            Message {
                role: "user".into(),
                content: MessageContent::Blocks(vec![ContentBlock::ToolResult {
                    tool_use_id: "toolu_2".into(),
                    content: Some(ToolResultContent::Text("fn main() {}".into())),
                    is_error: Some(false),
                    cache_control: None,
                }]),
            },
            Message {
                role: "user".into(),
                content: MessageContent::Text("также баги 31-39 бери в работу".into()),
            },
        ];
        let res2 = extract_trailing_tool_results(&msgs_queued);
        assert_eq!(res2.tool_results.len(), 1);
        assert_eq!(res2.tool_results[0].0, "toolu_2");
        assert_eq!(
            res2.interjection_texts,
            vec!["также баги 31-39 бери в работу".to_string()]
        );
    }

    #[test]
    fn routes_concurrent_web_search_and_fetch_off_busy_model_family() {
        let avail = vec![
            AcpModelInfo {
                model_id: "gemini-4-neon-high".into(),
                name: "Gemini 4 Neon (High)".into(),
            },
            AcpModelInfo {
                model_id: "gemini-pro-orchestrator-neon".into(),
                name: "Orchestrator (Neon)".into(),
            },
            AcpModelInfo {
                model_id: "gemini-4-hydrogen-medium".into(),
                name: "Gemini 4 Hydrogen (Medium)".into(),
            },
            AcpModelInfo {
                model_id: "gemini-4-carbon-medium".into(),
                name: "Gemini 4 Carbon (Medium)".into(),
            },
        ];

        // 1. Standalone WebFetch when nothing is busy stays on requested model
        assert!(
            pick_non_conflicting_helper_model("gemini-4-neon-high", &[], &avail, false).is_none()
        );

        // 2. Concurrent WebFetch while parent Neon session is suspended moves to Hydrogen
        let busy_neon = vec!["gemini-4-neon-high".to_string()];
        let alt =
            pick_non_conflicting_helper_model("gemini-4-neon-high", &busy_neon, &avail, false)
                .unwrap();
        assert_eq!(alt.agy_model_id, "gemini-4-hydrogen-medium");

        // 3. Concurrent WebSearch while parent Hydrogen session is suspended moves to Helium
        let mut avail_with_helium = avail.clone();
        avail_with_helium.push(AcpModelInfo {
            model_id: "gemini-helium-medium".into(),
            name: "Gemini Helium (Medium)".into(),
        });
        let busy_hydrogen = vec!["gemini-4-hydrogen-high".to_string()];
        let alt2 = pick_non_conflicting_helper_model(
            "gemini-4-hydrogen-high",
            &busy_hydrogen,
            &avail_with_helium,
            true,
        )
        .unwrap();
        assert_eq!(alt2.agy_model_id, "gemini-helium-medium");

        // 4. Concurrent WebFetch while parent Helium session is suspended moves to Hydrogen
        let busy_helium = vec!["gemini-helium-high".to_string()];
        let alt_helium = pick_non_conflicting_helper_model(
            "gemini-helium-high",
            &busy_helium,
            &avail_with_helium,
            false,
        )
        .unwrap();
        assert_eq!(alt_helium.agy_model_id, "gemini-4-hydrogen-medium");

        // 5. WebSearch on Orchestrator always moves to fast Hydrogen even when idle
        let alt3 =
            pick_non_conflicting_helper_model("gemini-pro-orchestrator-neon", &[], &avail, true)
                .unwrap();
        assert_eq!(alt3.agy_model_id, "gemini-4-hydrogen-medium");
    }

    #[test]
    fn parked_helper_routing_only_matches_same_non_lightweight_family() {
        let parked_neon = vec!["gemini-4-neon".to_string()];
        let parked_helium = vec!["gemini-helium-medium".to_string()];
        let parked_hydrogen = vec!["gemini-4-hydrogen-low".to_string()];

        // 1-shot Neon helper while Neon parent is parked -> reroute off Neon
        assert!(should_route_parked_helper(
            "gemini-4-neon-high",
            &parked_neon
        ));
        // 1-shot Helium helper while Helium parent is parked -> reroute off Helium
        assert!(should_route_parked_helper(
            "gemini-helium-high",
            &parked_helium
        ));
        // Unrelated Haiku/Hydrogen batch request while Neon parent is parked -> keep on Hydrogen
        assert!(!should_route_parked_helper(
            "gemini-4-hydrogen-low",
            &parked_neon
        ));
        // Fast Hydrogen request never escalates to heavier models even if Hydrogen is parked
        assert!(!should_route_parked_helper(
            "gemini-4-hydrogen-low",
            &parked_hydrogen
        ));
        // Nothing parked -> never reroute
        assert!(!should_route_parked_helper("gemini-4-neon-high", &[]));
    }

    #[test]
    fn sanitize_client_system_prompt_strips_anthropic_billing_header() {
        let raw = "x-anthropic-billing-header: cc_version=2.1.341.66b; cc_entrypoint=claude-desktop-3p;\n\nYou are an assistant for performing a web search.";
        let cleaned = sanitize_client_system_prompt(raw);
        assert_eq!(cleaned, "You are an assistant for performing a web search.");
        assert!(!cleaned.contains("x-anthropic-billing-header"));
    }

    #[test]
    fn detects_upstream_rate_limit_text_without_false_positives() {
        let err1 = "API error: transport error (ResourceExhausted, HTTP 429): Resource has been exhausted (e.g. check quota).";
        assert_eq!(detect_upstream_rate_limit_text(err1), Some(60));

        let err2 = "API error: RESOURCE_EXHAUSTED (code 429): retry after 45s.";
        assert_eq!(detect_upstream_rate_limit_text(err2), Some(45));

        let err3 = "Error: quota exceeded, try again in 2m";
        assert_eq!(detect_upstream_rate_limit_text(err3), Some(120));

        // Normal model explanation about HTTP 429 must NOT be flagged
        let normal = "In REST APIs, HTTP 429 Too Many Requests means the client sent too many requests in a given time window. You should honor the Retry-After header.";
        assert_eq!(detect_upstream_rate_limit_text(normal), None);
    }

    #[test]
    fn normalizes_cumulative_multi_step_usage_to_actual_context_size() {
        // Real case from Claude Desktop: 12 tool rounds summed to 625,687 input+cached,
        // while `usage_update` reported the true context window of 91,000 tokens.
        let raw = AcpUsage {
            input_tokens: 89_622,
            output_tokens: 14_439,
            cached_read_tokens: 536_065,
            cached_write_tokens: 0,
            total_tokens: 640_126,
            thought_tokens: 0,
        };
        let norm = normalize_turn_usage(&raw, 91_000, 12);
        let ctx = norm.input_tokens + norm.cache_read_input_tokens.unwrap_or(0);
        assert_eq!(ctx, 91_000);
        // Cache hit ratio (~85.7%) is preserved
        assert!(norm.cache_read_input_tokens.unwrap() > 75_000);
        assert!(norm.output_tokens < 2_000);

        // Fallback when `usage_update` wasn't sent: divide by (tool_rounds + 1)
        let avg = normalize_turn_usage(&raw, 0, 12);
        let avg_ctx = avg.input_tokens + avg.cache_read_input_tokens.unwrap_or(0);
        assert!(avg_ctx < 60_000);

        // Single-step turn without inflation passes through unchanged
        let single = AcpUsage {
            input_tokens: 3_548,
            output_tokens: 500,
            cached_read_tokens: 87_749,
            cached_write_tokens: 0,
            total_tokens: 91_797,
            thought_tokens: 0,
        };
        let unchanged = normalize_turn_usage(&single, 95_000, 0);
        assert_eq!(unchanged.input_tokens, 3_548);
        assert_eq!(unchanged.cache_read_input_tokens, Some(87_749));
    }

    #[test]
    fn budgeted_bootstrap_history_compacts_huge_tool_results_and_preserves_recent_turns() {
        // Simulate a 60-message coding session (>1 MB of old Read/Bash outputs + Cyrillic text)
        let mut history = Vec::new();
        history.push(Message {
            role: "user".to_string(),
            content: MessageContent::Text(
                "Изначальная цель: рефакторинг rewrite-core-bump".to_string(),
            ),
        });
        for i in 1..60 {
            if i % 2 == 1 {
                history.push(Message {
                    role: "assistant".to_string(),
                    content: MessageContent::Blocks(vec![ContentBlock::ToolUse {
                        id: format!("toolu_{i}"),
                        name: "Read".to_string(),
                        input: serde_json::json!({"file_path": format!("src/file_{i}.rs")}),
                        cache_control: None,
                    }]),
                });
            } else {
                // ~40 KB Cyrillic+ASCII tool result per even turn => ~1.2 MB total
                let big_dump = format!(
                    "Строка вывода #{i}: {}",
                    "данные_файла_1234567890 ".repeat(1200)
                );
                history.push(Message {
                    role: "user".to_string(),
                    content: MessageContent::Blocks(vec![ContentBlock::ToolResult {
                        tool_use_id: format!("toolu_{}", i - 1),
                        content: Some(crate::anthropic::types::ToolResultContent::Text(big_dump)),
                        is_error: Some(false),
                        cache_control: None,
                    }]),
                });
            }
        }
        // Most recent assistant turn right before the user's new question
        history.push(Message {
            role: "assistant".to_string(),
            content: MessageContent::Text(
                "Последний ответ ассистента перед вопросом пользователя.".to_string(),
            ),
        });

        let budget = 140_000;
        let (transcript, kept, original_bytes, _omitted) =
            build_budgeted_history_transcript(&history, budget);

        assert!(original_bytes > 1_000_000, "test input should exceed 1 MB");
        assert!(
            transcript.len() <= budget,
            "compacted transcript {} must fit within budget {budget}",
            transcript.len()
        );
        assert!(
            transcript.contains("rewrite-core-bump"),
            "initial goal preserved"
        );
        assert!(
            transcript.contains("Последний ответ ассистента перед вопросом пользователя."),
            "most recent turn must never be truncated away"
        );
        assert!(kept.contains(&(history.len() - 1)));
    }

    #[test]
    fn find_delta_split_index_keeps_user_and_trailing_system_together() {
        // Exact pattern from Claude Desktop side-question: [..., assistant, user, system]
        let msgs = vec![
            Message {
                role: "user".to_string(),
                content: MessageContent::Text("first".to_string()),
            },
            Message {
                role: "assistant".to_string(),
                content: MessageContent::Text("reply".to_string()),
            },
            Message {
                role: "user".to_string(),
                content: MessageContent::Text("а нафига ты читаешь свои же соо?".to_string()),
            },
            Message {
                role: "system".to_string(),
                content: MessageContent::Text(
                    "<system-reminder>dynamic</system-reminder>".to_string(),
                ),
            },
        ];
        assert_eq!(find_delta_split_index(&msgs), 2);
    }

    #[test]
    fn system_hash_ignores_volatile_billing_header_and_cron_workload() {
        let interactive = "x-anthropic-billing-header: cc_version=2.1.341.66b; cc_entrypoint=claude-desktop-3p;\n\nYou are Claude Code.";
        let cron = "x-anthropic-billing-header: cc_version=2.1.341.66b; cc_entrypoint=claude-desktop-3p; cc_workload=cron;\n\nYou are Claude Code.";
        assert_eq!(
            compute_system_hash(interactive, None),
            compute_system_hash(cron, None)
        );
    }

    #[test]
    fn bridge_system_prompt_enables_orchestrator_rule_only_when_agent_tool_present() {
        let mk_tool = |name: &str| ToolDefinition {
            kind: None,
            name: name.to_string(),
            description: None,
            input_schema: Some(json!({"type": "object"})),
            cache_control: None,
        };

        // Main Claude Desktop session (has `Agent` tool) -> orchestrator-by-default + session memory rules included
        let main_tools = vec![mk_tool("Read"), mk_tool("Bash"), mk_tool("Agent")];
        let (append_main, _) = build_bridge_system_prompt(
            "You are Claude Code.",
            &main_tools,
            Some("agybridge_12345678"),
            false,
            None,
            false,
            true,
        );
        assert!(append_main.contains("Act as an orchestrator by default"));
        assert!(append_main.contains("MCP tool `Agent`"));
        assert!(append_main.contains("session_remember"));
        assert!(append_main.contains("session_forget"));

        // Subagent / read-only session (no `Agent`/`Task` tool, session memory disabled) -> neither rule injected
        let sub_tools = vec![mk_tool("Read"), mk_tool("Grep"), mk_tool("Glob")];
        let (append_sub, _) = build_bridge_system_prompt(
            "You are a subagent.",
            &sub_tools,
            Some("agybridge_87654321"),
            false,
            None,
            false,
            false,
        );
        assert!(!append_sub.contains("Act as an orchestrator by default"));
        assert!(!append_sub.contains("session_remember"));
    }

    #[test]
    fn detects_compaction_request_and_extracts_summary_snippet() {
        let delta = vec![Message {
            role: "user".to_string(),
            content: MessageContent::Text(
                "Your task is to create a detailed summary of the conversation so far, paying close attention to the user's explicit requests. Wrap your scratchpad in <analysis> and final result in <summary>."
                    .to_string(),
            ),
        }];
        assert!(is_compaction_request(
            &delta,
            "You are a helpful AI assistant tasked with summarizing conversations.",
            true
        ));

        let normal_delta = vec![Message {
            role: "user".to_string(),
            content: MessageContent::Text("Check git status".to_string()),
        }];
        assert!(!is_compaction_request(
            &normal_delta,
            "You are Claude Code.",
            false
        ));

        let raw_response = "<analysis>\nInternal reasoning that Claude Code strips.\n</analysis>\n<summary>\n1. Primary Request and Intent:\nRefactor auth flow and remove temporary worktree /tmp/wt-44 once PR #44 merges.\n</summary>";
        let snippet = extract_compaction_summary_snippet(raw_response).unwrap();
        assert!(snippet.starts_with("1. Primary Request and Intent:"));
        assert!(!snippet.contains("Internal reasoning"));
        assert!(snippet.contains("/tmp/wt-44"));
    }

    #[test]
    fn detects_ephemeral_suggestion_mode_and_upstream_400_error_banners() {
        let suggestion_delta = vec![Message {
            role: "user".to_string(),
            content: MessageContent::Text(
                "[SUGGESTION MODE: Suggest what the user might naturally type next into Claude Code.]"
                    .to_string(),
            ),
        }];
        assert!(is_ephemeral_suggestion_request(&suggestion_delta));

        let normal_delta = vec![Message {
            role: "user".to_string(),
            content: MessageContent::Text("Check git status and run tests".to_string()),
        }];
        assert!(!is_ephemeral_suggestion_request(&normal_delta));

        assert!(detect_upstream_transport_error_text(
            "\n⚠ INVALID_ARGUMENT (code 400): Request contains an invalid argument.\n"
        ));
        assert!(detect_upstream_transport_error_text(
            "\n⚠️ INVALID_ARGUMENT (code 400): Request contains an invalid argument.\n"
        ));
        assert!(detect_upstream_transport_error_text(
            "⚠ INTERNAL (code 500): Internal error encountered."
        ));
        assert!(detect_upstream_transport_error_text(
            "API error: transport error (InvalidArgument, HTTP 400): Request contains an invalid argument."
        ));
        let (prefix, banner) = split_upstream_transport_error_banner(
            "Правила проекта прочитаны.\n⚠ INVALID_ARGUMENT (code 400): Request contains an invalid argument.",
        )
        .unwrap();
        assert_eq!(prefix, "Правила проекта прочитаны.\n");
        assert!(banner.starts_with('⚠'));
        // Normal assistant prose mentioning the error code mid-sentence must NOT trigger
        assert!(!detect_upstream_transport_error_text(
            "The server returned ⚠ INVALID_ARGUMENT (code 400) because the payload was malformed."
        ));
        assert!(
            split_upstream_transport_error_banner(
                "The server returned ⚠ INVALID_ARGUMENT (code 400) earlier."
            )
            .is_none()
        );
        // Rate limit 429 is handled by detect_upstream_rate_limit_text instead
        assert!(!detect_upstream_transport_error_text(
            "API error: transport error (ResourceExhausted, HTTP 429): quota exceeded"
        ));
    }

    #[test]
    fn upstream_compaction_drop_detection_matches_real_drops_without_false_positives() {
        // Real compaction drops observed in production sessions
        assert!(is_upstream_compaction_drop(506_417, 63_558));
        assert!(is_upstream_compaction_drop(149_305, 50_754));
        assert!(is_upstream_compaction_drop(78_382, 60_542));
        assert!(is_upstream_compaction_drop(363_634, 182_023));

        // Non-compaction cases (growth, tiny sessions, minor jitter, zero)
        assert!(!is_upstream_compaction_drop(100_000, 110_000));
        assert!(!is_upstream_compaction_drop(100_000, 95_000));
        assert!(!is_upstream_compaction_drop(100_000, 86_000));
        assert!(!is_upstream_compaction_drop(20_000, 4_000));
        assert!(!is_upstream_compaction_drop(500_000, 0));
    }

    #[test]
    fn proactive_refresh_triggers_near_ceiling_and_debounces() {
        // 500k ceiling -> threshold 425k
        assert!(!should_proactively_refresh_memory(300_000, 500_000, 0));
        assert!(should_proactively_refresh_memory(430_000, 500_000, 0));
        // Debounced within +40k of previous proactive refresh
        assert!(!should_proactively_refresh_memory(
            450_000, 500_000, 430_000
        ));
        // Fires again if context grew another >=40k without compacting
        assert!(should_proactively_refresh_memory(475_000, 500_000, 430_000));

        // 1M window still guards at 430k because agy commonly compacts around ~500k
        assert!(!should_proactively_refresh_memory(350_000, 1_000_000, 0));
        assert!(should_proactively_refresh_memory(435_000, 1_000_000, 0));

        // Unknown window size -> never blindly fires
        assert!(!should_proactively_refresh_memory(450_000, 0, 0));
    }

    #[test]
    fn restored_memory_block_preserves_system_claudemd_memorymd_and_read_memory_files() {
        let system = "x-anthropic-billing-header: cc_version=2.1\n\nYou are Claude Code. ALWAYS run cargo test.";
        let messages = vec![
            Message {
                role: "user".into(),
                content: MessageContent::Text(
                    "<system-reminder>Contents of /repo/CLAUDE.md: Rule 1 — never force push.</system-reminder>\n\
                     <system-reminder>Contents of ~/.claude/projects/x/memory/MEMORY.md: - [Feedback](feedback_db.md)</system-reminder>\n\
                     Initial user task: fix auth bug."
                        .into(),
                ),
            },
            Message {
                role: "assistant".into(),
                content: MessageContent::Blocks(vec![
                    ContentBlock::ToolUse {
                        id: "tu_read_mem".into(),
                        name: "Read".into(),
                        input: json!({"file_path": "/Users/dev/.claude/projects/x/memory/feedback_db.md"}),
                        cache_control: None,
                    },
                    ContentBlock::ToolUse {
                        id: "tu_read_code".into(),
                        name: "Read".into(),
                        input: json!({"file_path": "/repo/src/main.rs"}),
                        cache_control: None,
                    },
                ]),
            },
            Message {
                role: "user".into(),
                content: MessageContent::Blocks(vec![
                    ContentBlock::ToolResult {
                        tool_use_id: "tu_read_mem".into(),
                        content: Some(ToolResultContent::Text(
                            "Never mock Postgres in integration tests.\n<system-reminder>malware check</system-reminder>".into(),
                        )),
                        is_error: Some(false),
                        cache_control: None,
                    },
                    ContentBlock::ToolResult {
                        tool_use_id: "tu_read_code".into(),
                        content: Some(ToolResultContent::Text("fn main() {}".into())),
                        is_error: Some(false),
                        cache_control: None,
                    },
                    ContentBlock::Text {
                        text: "<system-reminder>Remember to use TodoWrite</system-reminder>\n\
                               <system-reminder>Contents of /repo/backend/CLAUDE.md: Always use sqlx migrations.</system-reminder>"
                            .into(),
                        cache_control: None,
                    },
                ]),
            },
        ];

        let restored =
            build_restored_instructions_and_memory_block(system, &messages, "post_compaction")
                .expect("should build restored block");

        assert!(restored.contains("ALWAYS run cargo test."));
        assert!(!restored.contains("x-anthropic-billing-header"));
        assert!(restored.contains("Rule 1 — never force push."));
        assert!(restored.contains("feedback_db.md"));
        assert!(restored.contains("Never mock Postgres in integration tests."));
        assert!(restored.contains("Always use sqlx migrations."));
        // Must NOT re-inject old Turn 1 task, unrelated source files, or transient TodoWrite nudges
        assert!(!restored.contains("Initial user task: fix auth bug."));
        assert!(!restored.contains("fn main() {}"));
        assert!(!restored.contains("Remember to use TodoWrite"));
        assert!(!restored.contains("malware check"));
    }

    #[test]
    fn cold_start_bootstrap_rescues_truncated_claudemd_and_memorymd() {
        let mut history = Vec::new();
        history.push(Message {
            role: "user".into(),
            content: MessageContent::Text(format!(
                "<system-reminder>Contents of CLAUDE.md:\n{}CRITICAL_MIDDLE_RULE: never commit .env\n{}</system-reminder>\nStart working.",
                "Rule head filler line 1234567890.\n".repeat(150),
                "Rule tail filler line 1234567890.\n".repeat(150)
            )),
        });
        for i in 1..40 {
            history.push(Message {
                role: if i % 2 == 1 { "assistant" } else { "user" }.into(),
                content: MessageContent::Text(format!(
                    "Turn #{i}: {}",
                    "verbose_output_payload ".repeat(400)
                )),
            });
        }

        let (transcript, _, original_bytes, _) =
            build_budgeted_history_transcript(&history, 40_000);
        assert!(transcript.len() < original_bytes);
        // Turn 0 was compacted down so the middle rule was omitted from transcript...
        assert!(!transcript.contains("CRITICAL_MIDDLE_RULE: never commit .env"));
        // ...and build_missing_persistent_memory_block rescues it verbatim!
        let rescued = build_missing_persistent_memory_block(&history, &transcript, 24_000)
            .expect("should rescue truncated CLAUDE.md reminder");
        assert!(rescued.contains("CRITICAL_MIDDLE_RULE: never commit .env"));
    }

    #[test]
    fn spill_safe_mcp_keeps_large_subagent_notification_and_tool_output_inline() {
        // Exact Step 26 regression: 15 KB Bash `find` output + 11 KB `<task-notification>` report
        let big_bash_output = (0..300)
            .map(|i| format!("/Users/dev/project/src/module_{i:03}/handler.rs"))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(big_bash_output.len() > 13_000);

        let report_body = format!(
            "### Summary\nHEAD_MARKER_DESKTOP_MOBILE\n{}\nTAIL_MARKER_INSTALLER_CLI\n",
            "Detailed codebase finding line with file path and behavior notes.\n".repeat(160)
        );
        let big_notif = format!(
            "[SYSTEM NOTIFICATION - NOT USER INPUT]\n\
             This is an automated background-task event, NOT a message from the user.\n\
             Do NOT interpret this as user acknowledgement, confirmation, or response to any pending question.\n\n\
             <task-notification>\n\
             <task-id>ad7c474a54c6f943e</task-id>\n\
             <tool-use-id>toolu_a004efa8ea35423e8a4d0cbb</tool-use-id>\n\
             <output-file>/private/tmp/claude-501/tasks/ad7c474a54c6f943e.output</output-file>\n\
             <status>completed</status>\n\
             <summary>Agent \"Explore Desktop and Mobile\" finished</summary>\n\
             <result>\n{report_body}</result>\n\
             <usage><subagent_tokens>97330</subagent_tokens></usage>\n\
             </task-notification>"
        );
        assert!(big_notif.len() > 10_500);

        let raw = McpToolResult {
            content: vec![json!({ "type": "text", "text": big_bash_output })],
            is_error: false,
        };
        let built = assemble_spill_safe_mcp_result(
            raw,
            Some(MidTurnPiggybacks {
                interjection_texts: &[],
                system_notifications: std::slice::from_ref(&big_notif),
                restored_memory: None,
            }),
            AGY_MCP_INLINE_SAFE_BYTES,
        );

        assert!(built.spilled_any);
        assert!(!built.restored_memory_truncated);
        assert_eq!(built.result.content.len(), 1);
        let inline_text = built.result.content[0]["text"].as_str().unwrap();
        assert!(
            inline_text.len() <= AGY_MCP_INLINE_SAFE_BYTES,
            "MCP text ({} bytes) MUST stay <= {} to prevent opaque agy 10 KiB spill",
            inline_text.len(),
            AGY_MCP_INLINE_SAFE_BYTES
        );
        // Subagent notification appears at the very top with all XML metadata + head & tail intact!
        let notif_pos = inline_text
            .find("<system_notification_during_tool_execution>")
            .expect("notification wrapper must be present");
        let bash_pos = inline_text
            .find("/Users/dev/project/src/module_000/handler.rs")
            .expect("bash output head must be present");
        assert!(
            notif_pos < bash_pos,
            "notification must precede tool output for immediate visibility"
        );
        assert!(inline_text.contains("<task-id>ad7c474a54c6f943e</task-id>"));
        assert!(inline_text.contains("<status>completed</status>"));
        assert!(inline_text.contains("Explore Desktop and Mobile"));
        assert!(inline_text.contains("HEAD_MARKER_DESKTOP_MOBILE"));
        assert!(inline_text.contains("TAIL_MARKER_INSTALLER_CLI"));
        assert!(inline_text.contains("<usage><subagent_tokens>97330</subagent_tokens></usage>"));
        assert!(inline_text.contains("agy-bridge-overflow/notif_"));
        assert!(inline_text.contains("agy-bridge-overflow/tool_"));

        // Verify the saved overflow file actually contains the full untruncated notification!
        let notif_path = inline_text
            .split("full clean report saved to: ")
            .nth(1)
            .unwrap()
            .split(" — ")
            .next()
            .unwrap();
        let saved =
            std::fs::read_to_string(notif_path).expect("saved notification file must exist");
        assert_eq!(saved, big_notif);
        let _ = std::fs::remove_file(notif_path);
    }

    #[test]
    fn spill_safe_mcp_handles_multiple_simultaneous_subagent_notifications_and_deferred_compaction()
    {
        let mk_notif = |id: &str, title: &str| {
            format!(
                "<task-notification>\n<task-id>{id}</task-id>\n<status>completed</status>\n<summary>{title}</summary>\n<result>\nSTART_{id}\n{}\nEND_{id}\n</result>\n</task-notification>",
                "Finding line for subagent analysis report.\n".repeat(170)
            )
        };
        let n1 = mk_notif("agent_one", "Agent Backend finished");
        let n2 = mk_notif("agent_two", "Agent Desktop finished");
        let raw = McpToolResult {
            content: vec![
                json!({ "type": "text", "text": "short bash ok" }),
                json!({ "type": "image", "data": "AAAA", "mimeType": "image/png" }),
            ],
            is_error: false,
        };
        let big_restored = format!(
            "<restored_instructions_and_memory>{}</restored_instructions_and_memory>",
            "RULE_LINE ".repeat(3_500)
        );

        let built = assemble_spill_safe_mcp_result(
            raw,
            Some(MidTurnPiggybacks {
                interjection_texts: &["проверь оба отчёта".to_string()],
                system_notifications: &[n1, n2],
                restored_memory: Some(&big_restored),
            }),
            AGY_MCP_INLINE_SAFE_BYTES,
        );

        assert!(built.spilled_any);
        assert!(built.restored_memory_truncated);
        assert_eq!(built.result.content.len(), 2); // 1 combined text + 1 preserved image
        assert_eq!(built.result.content[1]["type"], "image");
        let txt = built.result.content[0]["text"].as_str().unwrap();
        assert!(txt.len() <= AGY_MCP_INLINE_SAFE_BYTES);
        assert!(txt.contains("проверь оба отчёта"));
        assert!(txt.contains("<task-id>agent_one</task-id>"));
        assert!(txt.contains("<task-id>agent_two</task-id>"));
        assert!(txt.contains("START_agent_one"));
        assert!(txt.contains("START_agent_two"));
        assert!(txt.contains("short bash ok"));
    }

    #[test]
    fn extract_trailing_tool_results_classifies_bare_and_wrapped_task_notifications() {
        // Case 1: bare `<task-notification>` + trailer in `role: "user"` MUST go to system_notifications (NOT interjection)
        let msgs_bare = vec![
            Message {
                role: "assistant".into(),
                content: MessageContent::Blocks(vec![ContentBlock::ToolUse {
                    id: "toolu_1".into(),
                    name: "Bash".into(),
                    input: json!({"command": "ls"}),
                    cache_control: None,
                }]),
            },
            Message {
                role: "user".into(),
                content: MessageContent::Blocks(vec![
                    ContentBlock::ToolResult {
                        tool_use_id: "toolu_1".into(),
                        content: Some(ToolResultContent::Text("ok".into())),
                        is_error: Some(false),
                        cache_control: None,
                    },
                    ContentBlock::Text {
                        text: "<task-notification>\n<task-id>t1</task-id>\n<status>completed</status>\n<result>All good</result>\n</task-notification>\nFull transcript available at: /tmp/t1.output".into(),
                        cache_control: None,
                    },
                ]),
            },
        ];
        let r1 = extract_trailing_tool_results(&msgs_bare);
        assert!(r1.interjection_texts.is_empty());
        assert_eq!(r1.system_notifications.len(), 1);
        assert!(r1.system_notifications[0].contains("<task-id>t1</task-id>"));

        // Case 2: `<system-reminder>` wrapping `<task-notification>` PLUS a real user interjection in the same block!
        let msgs_mixed = vec![
            Message {
                role: "assistant".into(),
                content: MessageContent::Blocks(vec![ContentBlock::ToolUse {
                    id: "toolu_2".into(),
                    name: "Read".into(),
                    input: json!({"file_path": "a.rs"}),
                    cache_control: None,
                }]),
            },
            Message {
                role: "user".into(),
                content: MessageContent::Blocks(vec![
                    ContentBlock::ToolResult {
                        tool_use_id: "toolu_2".into(),
                        content: Some(ToolResultContent::Text("fn main() {}".into())),
                        is_error: Some(false),
                        cache_control: None,
                    },
                    ContentBlock::Text {
                        text: "<system-reminder>routine date reminder</system-reminder>\n\
                               <system-reminder>[SYSTEM NOTIFICATION - NOT USER INPUT]\n<task-notification><task-id>t2</task-id><status>completed</status></task-notification></system-reminder>\n\
                               проверь ещё Desktop!"
                            .into(),
                        cache_control: None,
                    },
                ]),
            },
        ];
        let r2 = extract_trailing_tool_results(&msgs_mixed);
        assert_eq!(r2.system_notifications.len(), 1);
        assert!(r2.system_notifications[0].contains("<task-id>t2</task-id>"));
        assert!(!r2.system_notifications[0].contains("routine date reminder"));
        assert_eq!(
            r2.interjection_texts,
            vec!["проверь ещё Desktop!".to_string()]
        );

        // Case 3: `compute_messages_hash` distinguishes distinct `<task-notification>` turns wrapped in `<system-reminder>`
        let sys = compute_system_hash("Claude", None);
        let h_a = compute_messages_hash(
            &sys,
            &[Message {
                role: "user".into(),
                content: MessageContent::Text(
                    "<system-reminder><task-notification><task-id>A</task-id></task-notification></system-reminder>".into(),
                ),
            }],
        );
        let h_b = compute_messages_hash(
            &sys,
            &[Message {
                role: "user".into(),
                content: MessageContent::Text(
                    "<system-reminder><task-notification><task-id>B</task-id></task-notification></system-reminder>".into(),
                ),
            }],
        );
        assert_ne!(h_a, h_b);
    }

    #[test]
    fn bootstrap_history_compaction_preserves_subagent_task_notification_reports() {
        let mut history = Vec::new();
        history.push(Message {
            role: "user".into(),
            content: MessageContent::Text(format!(
                "Initial goal.\n<system-reminder>{}</system-reminder>",
                "boilerplate_rule_line ".repeat(2_000)
            )),
        });
        // Add 3 completed 9 KB subagent `<task-notification>` turns early in history
        for n in 1..=3 {
            history.push(Message {
                role: "user".into(),
                content: MessageContent::Text(format!(
                    "<system-reminder><task-notification><task-id>sub_{n}</task-id><status>completed</status><result>\n{}\nSUBAGENT_{n}_MIDDLE_FACT\n{}\n</result></task-notification></system-reminder>",
                    "agent finding head line 1234567890.\n".repeat(120),
                    "agent finding tail line 1234567890.\n".repeat(120),
                )),
            });
            history.push(Message {
                role: "assistant".into(),
                content: MessageContent::Text(format!("Received report {n}")),
            });
        }
        // Add 30 heavy tool turns afterwards so total exceeds 200 KB
        for i in 0..30 {
            history.push(Message {
                role: "assistant".into(),
                content: MessageContent::Blocks(vec![ContentBlock::ToolUse {
                    id: format!("tu_{i}"),
                    name: "Bash".into(),
                    input: json!({"command": format!("cat file_{i}.txt")}),
                    cache_control: None,
                }]),
            });
            history.push(Message {
                role: "user".into(),
                content: MessageContent::Blocks(vec![ContentBlock::ToolResult {
                    tool_use_id: format!("tu_{i}"),
                    content: Some(ToolResultContent::Text(
                        "verbose_tool_output_line_1234567890\n".repeat(150),
                    )),
                    is_error: Some(false),
                    cache_control: None,
                }]),
            });
        }

        let (transcript, _, original_bytes, omitted) =
            build_budgeted_history_transcript(&history, 118_000);
        assert!(original_bytes > 200_000);
        assert!(transcript.len() <= 118_000);
        assert_eq!(omitted, 0);
        for n in 1..=3 {
            assert!(
                transcript.contains(&format!("SUBAGENT_{n}_MIDDLE_FACT")),
                "Subagent {n} report middle must survive cold-start history compaction"
            );
        }
    }

    #[test]
    fn bridge_system_prompt_clarifies_agent_notifications_and_list_agents_distinction() {
        let mk_tool = |name: &str| ToolDefinition {
            kind: None,
            name: name.to_string(),
            description: None,
            input_schema: Some(json!({"type": "object"})),
            cache_control: None,
        };
        let desktop_tools = vec![mk_tool("Bash"), mk_tool("Agent"), mk_tool("ListAgents")];
        let (append_desktop, _) = build_bridge_system_prompt(
            "You are Claude Code.",
            &desktop_tools,
            Some("agybridge_12345678"),
            false,
            None,
            false,
            true,
        );
        assert!(append_desktop.contains("<task-notification>"));
        assert!(append_desktop.contains("`ListAgents` lists separate peer chat sessions"));

        let cli_tools = vec![mk_tool("Bash"), mk_tool("Agent")];
        let (append_cli, _) = build_bridge_system_prompt(
            "You are Claude Code.",
            &cli_tools,
            Some("agybridge_12345678"),
            false,
            None,
            false,
            true,
        );
        assert!(append_cli.contains("<task-notification>"));
        assert!(!append_cli.contains("ListAgents"));
    }
}
