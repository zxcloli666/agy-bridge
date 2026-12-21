use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use dashmap::DashMap;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex, RwLock, mpsc, oneshot};
use tracing::{debug, error, info, warn};

use crate::acp::protocol::{
    AcpConfigOption, AcpMcpServerHttp, AcpModelInfo, AcpPromptBlock, AcpPromptResult,
    AcpSessionEvent, AcpSessionInfo, JsonRpcNotification, JsonRpcRequest, JsonRpcResponse,
};

const MAX_STDERR_LINES: usize = 50;

/// Live connection to a single spawned `agy acp` process.
struct AcpProcess {
    writer_tx: mpsc::UnboundedSender<String>,
    pending_requests: Arc<DashMap<u64, oneshot::Sender<Result<Value>>>>,
    session_listeners: Arc<DashMap<String, mpsc::UnboundedSender<AcpSessionEvent>>>,
    loaded_sessions: Arc<Mutex<HashSet<String>>>,
    alive: Arc<AtomicBool>,
    child_handle: Arc<Mutex<Option<Child>>>,
    stderr_tail: Arc<Mutex<VecDeque<String>>>,
}

impl AcpProcess {
    async fn send_raw(&self, line: String) -> Result<()> {
        if !self.alive.load(Ordering::SeqCst) {
            return Err(anyhow!("ACP subprocess is not alive"));
        }
        self.writer_tx
            .send(line)
            .map_err(|_| anyhow!("ACP stdin channel closed"))
    }

    async fn call(&self, id: u64, method: &str, params: Value) -> Result<Value> {
        let (tx, rx) = oneshot::channel();
        self.pending_requests.insert(id, tx);

        let req = JsonRpcRequest {
            jsonrpc: "2.0".to_string(),
            id,
            method: method.to_string(),
            params: Some(params),
        };
        let encoded = serde_json::to_string(&req)?;
        if let Err(e) = self.send_raw(encoded).await {
            self.pending_requests.remove(&id);
            return Err(e);
        }

        match rx.await {
            Ok(res) => res,
            Err(_) => {
                let tail = self.recent_stderr().await;
                Err(anyhow!(
                    "ACP process exited while awaiting `{method}`{}",
                    if tail.is_empty() {
                        String::new()
                    } else {
                        format!(" (stderr: {tail})")
                    }
                ))
            }
        }
    }

    async fn notify(&self, method: &str, params: Value) -> Result<()> {
        let notif = JsonRpcNotification {
            jsonrpc: "2.0".to_string(),
            method: method.to_string(),
            params: Some(params),
        };
        self.send_raw(serde_json::to_string(&notif)?).await
    }

    async fn recent_stderr(&self) -> String {
        let guard = self.stderr_tail.lock().await;
        guard.iter().cloned().collect::<Vec<_>>().join(" | ")
    }

    async fn shutdown(&self) {
        self.alive.store(false, Ordering::SeqCst);
        let mut child_guard = self.child_handle.lock().await;
        if let Some(mut child) = child_guard.take() {
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
    }
}

/// Supervises a managed `agy acp` subprocess with automatic crash recovery,
/// multiplexed JSON-RPC sessions, permission gating, and model discovery.
pub struct AcpSupervisor {
    agy_bin: String,
    agy_app_data_dir: String,
    agy_extra_args: Vec<String>,
    agy_proxy: Option<String>,
    agy_no_proxy: Option<String>,
    workspace_dir: PathBuf,
    allow_builtin_tools: bool,
    next_id: AtomicU64,
    process: RwLock<Option<Arc<AcpProcess>>>,
    spawn_lock: Mutex<()>,
    available_models: RwLock<Vec<AcpModelInfo>>,
    /// Per-session config options (for checking supported `thought_level` values)
    session_configs: DashMap<String, Vec<AcpConfigOption>>,
    restart_count: AtomicU64,
    initialized_once: AtomicBool,
}

impl AcpSupervisor {
    pub fn new(
        agy_bin: String,
        agy_app_data_dir: String,
        agy_extra_args: Vec<String>,
        workspace_dir: PathBuf,
        allow_builtin_tools: bool,
    ) -> Self {
        let workspace_dir = if workspace_dir.is_relative() {
            std::env::current_dir()
                .map(|d| d.join(&workspace_dir))
                .unwrap_or(workspace_dir)
        } else {
            workspace_dir
        };
        Self {
            agy_bin,
            agy_app_data_dir,
            agy_extra_args,
            agy_proxy: None,
            agy_no_proxy: None,
            workspace_dir,
            allow_builtin_tools,
            next_id: AtomicU64::new(1),
            process: RwLock::new(None),
            spawn_lock: Mutex::new(()),
            available_models: RwLock::new(Vec::new()),
            session_configs: DashMap::new(),
            restart_count: AtomicU64::new(0),
            initialized_once: AtomicBool::new(false),
        }
    }

    pub fn with_proxy(mut self, proxy: Option<String>, no_proxy: Option<String>) -> Self {
        self.agy_proxy = proxy;
        self.agy_no_proxy = no_proxy;
        self
    }

    fn next_req_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Ensure the `agy acp` subprocess is running and initialized.
    pub async fn ensure_started(&self) -> Result<()> {
        let _ = self.ensure_process().await?;
        Ok(())
    }

    async fn ensure_process(&self) -> Result<Arc<AcpProcess>> {
        if let Some(proc) = self.process.read().await.clone() {
            if proc.alive.load(Ordering::SeqCst) {
                return Ok(proc);
            }
        }

        let _guard = self.spawn_lock.lock().await;
        if let Some(proc) = self.process.read().await.clone() {
            if proc.alive.load(Ordering::SeqCst) {
                return Ok(proc);
            }
        }

        if self.initialized_once.load(Ordering::SeqCst) {
            let count = self.restart_count.fetch_add(1, Ordering::Relaxed) + 1;
            let backoff = Duration::from_millis(250 * count.min(8));
            warn!(
                restart_count = count,
                ?backoff,
                "Respawning crashed agy acp subprocess"
            );
            tokio::time::sleep(backoff).await;
        }

        let proc = self.spawn_process().await?;
        *self.process.write().await = Some(proc.clone());
        self.initialized_once.store(true, Ordering::SeqCst);

        // Discover available models once on startup if empty.
        if self.available_models.read().await.is_empty() {
            match self.discover_models_with_proc(&proc).await {
                Ok(models) => {
                    info!(count = models.len(), "Discovered available agy models");
                    *self.available_models.write().await = models;
                }
                Err(e) => {
                    warn!(error = %e, "Model discovery via session/new failed (will retry on first request)");
                }
            }
        }

        Ok(proc)
    }

    async fn spawn_process(&self) -> Result<Arc<AcpProcess>> {
        std::fs::create_dir_all(&self.workspace_dir).with_context(|| {
            format!(
                "Failed to create isolated workspace dir {}",
                self.workspace_dir.display()
            )
        })?;

        let mut cmd = Command::new(&self.agy_bin);
        if self.agy_extra_args.is_empty() {
            cmd.args([
                "acp",
                "--stdio",
                "--include-default-customizations=false",
                "--app-data-dir",
                &self.agy_app_data_dir,
            ]);
        } else {
            cmd.args(&self.agy_extra_args);
        }
        cmd.current_dir(&self.workspace_dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        // Apply configured proxy (HTTP/HTTPS/SOCKS5) and ensure loopback MCP / local language-server
        // traffic (`127.0.0.1`, `localhost`, `::1`) always bypasses any external proxy.
        crate::config::apply_agy_proxy_env(
            &mut cmd,
            self.agy_proxy.as_deref(),
            self.agy_no_proxy.as_deref(),
        );

        let redacted_proxy = self
            .agy_proxy
            .as_deref()
            .map(crate::config::redact_proxy_url);
        info!(
            bin = %self.agy_bin,
            cwd = %self.workspace_dir.display(),
            proxy = redacted_proxy.as_deref().unwrap_or("none"),
            "Spawning agy acp subprocess"
        );
        let mut child = cmd
            .spawn()
            .with_context(|| format!("Failed to spawn `{}`", self.agy_bin))?;

        let mut stdin = child
            .stdin
            .take()
            .ok_or_else(|| anyhow!("Failed to capture agy acp stdin"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| anyhow!("Failed to capture agy acp stdout"))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| anyhow!("Failed to capture agy acp stderr"))?;

        let (writer_tx, mut writer_rx) = mpsc::unbounded_channel::<String>();
        let pending_requests: Arc<DashMap<u64, oneshot::Sender<Result<Value>>>> =
            Arc::new(DashMap::new());
        let session_listeners: Arc<DashMap<String, mpsc::UnboundedSender<AcpSessionEvent>>> =
            Arc::new(DashMap::new());
        let loaded_sessions = Arc::new(Mutex::new(HashSet::new()));
        let alive = Arc::new(AtomicBool::new(true));
        let stderr_tail = Arc::new(Mutex::new(VecDeque::with_capacity(MAX_STDERR_LINES)));

        // Stdin writer task
        let alive_w = alive.clone();
        tokio::spawn(async move {
            while let Some(mut line) = writer_rx.recv().await {
                line.push('\n');
                if let Err(e) = stdin.write_all(line.as_bytes()).await {
                    error!(error = %e, "Failed writing to agy acp stdin");
                    break;
                }
                if let Err(e) = stdin.flush().await {
                    error!(error = %e, "Failed flushing agy acp stdin");
                    break;
                }
            }
            alive_w.store(false, Ordering::SeqCst);
        });

        // Stderr reader task
        let stderr_tail_r = stderr_tail.clone();
        tokio::spawn(async move {
            let mut reader = BufReader::new(stderr);
            let mut line = String::new();
            while let Ok(n) = reader.read_line(&mut line).await {
                if n == 0 {
                    break;
                }
                let trimmed = line.trim().to_string();
                if !trimmed.is_empty() {
                    if trimmed.contains("ERROR")
                        || trimmed.contains("FAIL")
                        || trimmed.contains("error")
                        || trimmed.starts_with('E')
                    {
                        warn!(target: "agy_bridge::acp::stderr", "{}", trimmed);
                    } else {
                        debug!(target: "agy_bridge::acp::stderr", "{}", trimmed);
                    }
                    let mut guard = stderr_tail_r.lock().await;
                    if guard.len() >= MAX_STDERR_LINES {
                        guard.pop_front();
                    }
                    guard.push_back(trimmed);
                }
                line.clear();
            }
        });

        // Stdout JSON-RPC reader task
        let pending_r = pending_requests.clone();
        let listeners_r = session_listeners.clone();
        let alive_r = alive.clone();
        let writer_perm = writer_tx.clone();
        let allow_builtin = self.allow_builtin_tools;
        tokio::spawn(async move {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line).await {
                    Ok(0) => {
                        warn!("agy acp stdout reached EOF");
                        break;
                    }
                    Ok(_) => {
                        let trimmed = line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        match serde_json::from_str::<Value>(trimmed) {
                            Ok(val) => {
                                handle_incoming_jsonrpc(
                                    val,
                                    &pending_r,
                                    &listeners_r,
                                    &writer_perm,
                                    allow_builtin,
                                );
                            }
                            Err(e) => {
                                debug!(error = %e, raw = %trimmed, "Ignoring non-JSON line on agy acp stdout");
                            }
                        }
                    }
                    Err(e) => {
                        error!(error = %e, "Error reading agy acp stdout");
                        break;
                    }
                }
            }
            alive_r.store(false, Ordering::SeqCst);
            // Fail all pending requests cleanly so callers don't hang.
            let keys: Vec<u64> = pending_r.iter().map(|e| *e.key()).collect();
            for k in keys {
                if let Some((_, tx)) = pending_r.remove(&k) {
                    let _ = tx.send(Err(anyhow!("agy acp subprocess terminated unexpectedly")));
                }
            }
            // Drop all active session listeners so streams terminate cleanly.
            listeners_r.clear();
        });

        let proc = Arc::new(AcpProcess {
            writer_tx,
            pending_requests,
            session_listeners,
            loaded_sessions,
            alive,
            child_handle: Arc::new(Mutex::new(Some(child))),
            stderr_tail,
        });

        // Perform ACP handshake (`initialize`)
        let init_id = self.next_req_id();
        let init_res = tokio::time::timeout(
            Duration::from_secs(30),
            proc.call(
                init_id,
                "initialize",
                json!({
                    "protocolVersion": 1,
                    "clientCapabilities": {},
                    "clientInfo": {
                        "name": "agy-bridge",
                        "version": env!("CARGO_PKG_VERSION")
                    }
                }),
            ),
        )
        .await
        .map_err(|_| anyhow!("Timed out waiting for agy acp initialize"))??;

        debug!(result = %init_res, "agy acp initialized");
        Ok(proc)
    }

    async fn discover_models_with_proc(&self, proc: &Arc<AcpProcess>) -> Result<Vec<AcpModelInfo>> {
        let req_id = self.next_req_id();
        let res = tokio::time::timeout(
            Duration::from_secs(30),
            proc.call(
                req_id,
                "session/new",
                json!({
                    "cwd": self.workspace_dir.to_string_lossy(),
                    "mcpServers": []
                }),
            ),
        )
        .await
        .map_err(|_| anyhow!("Timed out during model discovery"))??;

        let info = parse_session_info(&res)?;
        // Immediately close the probe session so we don't leak it.
        let close_id = self.next_req_id();
        let _ = proc
            .call(
                close_id,
                "session/close",
                json!({ "sessionId": info.session_id }),
            )
            .await;

        Ok(info.available_models)
    }

    pub async fn available_models(&self) -> Vec<AcpModelInfo> {
        let cached = self.available_models.read().await.clone();
        if !cached.is_empty() {
            return cached;
        }
        if let Ok(proc) = self.ensure_process().await {
            if let Ok(models) = self.discover_models_with_proc(&proc).await {
                *self.available_models.write().await = models.clone();
                return models;
            }
        }
        Vec::new()
    }

    pub async fn is_healthy(&self) -> bool {
        self.process
            .read()
            .await
            .as_ref()
            .map(|p| p.alive.load(Ordering::SeqCst))
            .unwrap_or(false)
    }

    pub fn restart_count(&self) -> u64 {
        self.restart_count.load(Ordering::Relaxed)
    }

    pub async fn create_session(
        &self,
        system_prompt: Option<&str>,
        mcp_servers: Vec<AcpMcpServerHttp>,
    ) -> Result<AcpSessionInfo> {
        let proc = self.ensure_process().await?;
        let req_id = self.next_req_id();

        let mut params = json!({
            "cwd": self.workspace_dir.to_string_lossy(),
            "mcpServers": mcp_servers,
        });

        if let Some(sp) = system_prompt {
            if !sp.trim().is_empty() {
                params["_meta"] = json!({
                    "antigravity": {
                        "systemPrompt": {
                            "append": sp
                        }
                    }
                });
            }
        }

        let res = proc.call(req_id, "session/new", params).await?;
        let info = parse_session_info(&res)?;

        if !info.available_models.is_empty() {
            *self.available_models.write().await = info.available_models.clone();
        }
        self.session_configs
            .insert(info.session_id.clone(), info.config_options.clone());
        proc.loaded_sessions
            .lock()
            .await
            .insert(info.session_id.clone());

        Ok(info)
    }

    pub async fn ensure_session_loaded(
        &self,
        session_id: &str,
        mcp_servers: Vec<AcpMcpServerHttp>,
    ) -> Result<()> {
        let proc = self.ensure_process().await?;
        if proc.loaded_sessions.lock().await.contains(session_id) {
            return Ok(());
        }

        info!(session_id = %session_id, "Resuming persisted ACP session");
        let req_id = self.next_req_id();
        let res = proc
            .call(
                req_id,
                "session/resume",
                json!({
                    "sessionId": session_id,
                    "cwd": self.workspace_dir.to_string_lossy(),
                    "mcpServers": mcp_servers,
                }),
            )
            .await?;

        if let Ok(info) = parse_session_info(&res) {
            self.session_configs
                .insert(session_id.to_string(), info.config_options);
            if !info.available_models.is_empty() {
                *self.available_models.write().await = info.available_models;
            }
        }
        proc.loaded_sessions
            .lock()
            .await
            .insert(session_id.to_string());
        Ok(())
    }

    pub async fn fork_session(&self, session_id: &str) -> Result<AcpSessionInfo> {
        let proc = self.ensure_process().await?;
        let req_id = self.next_req_id();
        let res = proc
            .call(
                req_id,
                "session/fork",
                json!({
                    "sessionId": session_id,
                    "cwd": self.workspace_dir.to_string_lossy(),
                }),
            )
            .await?;
        let info = parse_session_info(&res)?;
        self.session_configs
            .insert(info.session_id.clone(), info.config_options.clone());
        proc.loaded_sessions
            .lock()
            .await
            .insert(info.session_id.clone());
        Ok(info)
    }

    pub async fn close_session(&self, session_id: &str) {
        self.session_configs.remove(session_id);
        if let Some(proc) = self.process.read().await.clone() {
            proc.loaded_sessions.lock().await.remove(session_id);
            proc.session_listeners.remove(session_id);
            if proc.alive.load(Ordering::SeqCst) {
                let req_id = self.next_req_id();
                let _ = proc
                    .call(req_id, "session/close", json!({ "sessionId": session_id }))
                    .await;
            }
        }
    }

    /// Configure the session's model and optional thought level (clamped to supported choices).
    pub async fn configure_session(
        &self,
        session_id: &str,
        model_id: &str,
        thought_level: Option<&str>,
    ) -> Result<()> {
        let proc = self.ensure_process().await?;

        // Set model
        let req_id = self.next_req_id();
        let res = proc
            .call(
                req_id,
                "session/set_config_option",
                json!({
                    "sessionId": session_id,
                    "configId": "model",
                    "value": model_id,
                }),
            )
            .await;

        match res {
            Ok(val) => {
                if let Some(opts) = val.get("configOptions") {
                    if let Ok(parsed) = serde_json::from_value::<Vec<AcpConfigOption>>(opts.clone())
                    {
                        self.session_configs.insert(session_id.to_string(), parsed);
                    }
                }
            }
            Err(e) => {
                warn!(session_id = %session_id, model = %model_id, error = %e, "Failed to set ACP model option; continuing with session default");
            }
        }

        // Set thought_level if requested and supported by the active model
        if let Some(desired) = thought_level {
            let valid_level = self.clamp_thought_level(session_id, desired);
            if let Some(level) = valid_level {
                let req_id = self.next_req_id();
                if let Err(e) = proc
                    .call(
                        req_id,
                        "session/set_config_option",
                        json!({
                            "sessionId": session_id,
                            "configId": "thought_level",
                            "value": level,
                        }),
                    )
                    .await
                {
                    debug!(session_id = %session_id, level = %level, error = %e, "Skipping unsupported thought_level");
                }
            }
        }

        Ok(())
    }

    fn clamp_thought_level(&self, session_id: &str, desired: &str) -> Option<String> {
        let configs = self.session_configs.get(session_id)?;
        let opt = configs.iter().find(|c| c.id == "thought_level")?;
        if opt.options.is_empty() {
            return None;
        }
        if opt.options.iter().any(|o| o.value == desired) {
            return Some(desired.to_string());
        }
        // Fallback chain (e.g., xhigh -> high -> medium -> low)
        let order = ["low", "medium", "high", "xhigh", "max"];
        let desired_idx = order.iter().position(|&x| x == desired).unwrap_or(1);
        for idx in (0..=desired_idx).rev() {
            if opt.options.iter().any(|o| o.value == order[idx]) {
                return Some(order[idx].to_string());
            }
        }
        opt.options.first().map(|o| o.value.clone())
    }

    /// Execute a prompt turn on `session_id`, streaming updates to `event_tx` and returning the final result.
    pub async fn prompt(
        &self,
        session_id: &str,
        blocks: Vec<AcpPromptBlock>,
        event_tx: mpsc::UnboundedSender<AcpSessionEvent>,
    ) -> Result<AcpPromptResult> {
        let proc = self.ensure_process().await?;
        proc.session_listeners
            .insert(session_id.to_string(), event_tx);

        let req_id = self.next_req_id();
        info!(
            session_id = %session_id,
            blocks = blocks.len(),
            "Sending ACP session/prompt"
        );
        let call_res = proc
            .call(
                req_id,
                "session/prompt",
                json!({
                    "sessionId": session_id,
                    "prompt": blocks,
                }),
            )
            .await;

        proc.session_listeners.remove(session_id);

        let val = match call_res {
            Ok(v) => v,
            Err(e) => {
                error!(session_id = %session_id, error = %e, "ACP session/prompt returned error");
                return Err(e);
            }
        };
        let parsed: AcpPromptResult = serde_json::from_value(val.clone())
            .with_context(|| format!("Unexpected session/prompt result shape: {val}"))?;
        Ok(parsed)
    }

    pub async fn cancel_session(&self, session_id: &str) {
        if let Some(proc) = self.process.read().await.clone() {
            if proc.alive.load(Ordering::SeqCst) {
                let _ = proc
                    .notify("session/cancel", json!({ "sessionId": session_id }))
                    .await;
            }
        }
    }

    pub async fn shutdown(&self) {
        if let Some(proc) = self.process.write().await.take() {
            proc.shutdown().await;
        }
    }
}

fn handle_incoming_jsonrpc(
    val: Value,
    pending_requests: &DashMap<u64, oneshot::Sender<Result<Value>>>,
    session_listeners: &DashMap<String, mpsc::UnboundedSender<AcpSessionEvent>>,
    writer_tx: &mpsc::UnboundedSender<String>,
    allow_builtin_tools: bool,
) {
    let method = val.get("method").and_then(|v| v.as_str());
    let id = val.get("id");

    // 1. Server -> Client RPC request (has both `method` and `id`)
    if let (Some(method), Some(req_id)) = (method, id) {
        if method == "session/request_permission" {
            handle_permission_request(
                req_id.clone(),
                val.get("params"),
                writer_tx,
                allow_builtin_tools,
            );
        } else {
            debug!(method = %method, "Responding with empty result to unhandled ACP server request");
            let resp = JsonRpcResponse {
                jsonrpc: "2.0".to_string(),
                id: req_id.clone(),
                result: Some(json!({})),
                error: None,
            };
            if let Ok(line) = serde_json::to_string(&resp) {
                let _ = writer_tx.send(line);
            }
        }
        return;
    }

    // 2. Server -> Client notification (has `method`, no `id`)
    if let Some(method) = method {
        if method == "session/update" {
            if let Some(params) = val.get("params") {
                handle_session_update(params, session_listeners);
            }
        }
        return;
    }

    // 3. Response to one of our outgoing requests (has `id`, no `method`)
    if let Some(req_id) = id.and_then(|v| v.as_u64()) {
        if let Some((_, tx)) = pending_requests.remove(&req_id) {
            if let Some(err) = val.get("error") {
                let code = err.get("code").and_then(|c| c.as_i64()).unwrap_or(-1);
                let msg = err
                    .get("message")
                    .and_then(|m| m.as_str())
                    .unwrap_or("Unknown ACP error");
                let _ = tx.send(Err(anyhow!("ACP error ({code}): {msg}")));
            } else {
                let result = val.get("result").cloned().unwrap_or(Value::Null);
                let _ = tx.send(Ok(result));
            }
        }
    }
}

/// Returns `true` when an ACP tool call targets `agy-bridge`'s own loopback MCP server,
/// whether invoked via `agy`'s generic wrapper (`call_mcp_tool` with `ServerName: "agybridge_..."`)
/// or via `agy`'s direct MCP tool naming (`mcp_agybridge_<tok>_<tool>`, `mcp__agybridge_<tok>__<tool>`, etc.).
pub fn is_bridge_mcp_tool(tool_name: &str, server_name: &str) -> bool {
    let is_bridge_server = server_name == "client"
        || server_name.starts_with("client_")
        || server_name.starts_with("agybridge_");

    if tool_name == "call_mcp_tool" {
        return is_bridge_server;
    }

    tool_name.starts_with("mcp_agybridge_")
        || tool_name.starts_with("mcp__agybridge_")
        || tool_name.starts_with("agybridge_")
        || tool_name.starts_with("mcp_client_")
        || tool_name.starts_with("mcp__client_")
}

fn handle_permission_request(
    req_id: Value,
    params: Option<&Value>,
    writer_tx: &mpsc::UnboundedSender<String>,
    allow_builtin_tools: bool,
) {
    let tool_call = params.and_then(|p| p.get("toolCall"));
    let tool_name = tool_call
        .and_then(|tc| tc.get("name"))
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let server_name = tool_call
        .and_then(|tc| tc.get("args"))
        .and_then(|a| a.get("ServerName").or_else(|| a.get("serverName")))
        .and_then(|v| v.as_str())
        .unwrap_or("");

    let is_bridge_mcp = is_bridge_mcp_tool(tool_name, server_name);
    // Built-in read-only web search/fetch tools are safe and power Anthropic's server-side WebSearch/WebFetch
    let is_safe_web_tool = matches!(tool_name, "search_web" | "read_url_content");
    let should_approve = is_bridge_mcp || is_safe_web_tool || allow_builtin_tools;

    let options = params
        .and_then(|p| p.get("options"))
        .and_then(|v| v.as_array());

    let outcome = if should_approve {
        let allow_id = options.and_then(|opts| {
            opts.iter()
                .find(|o| {
                    o.get("kind")
                        .and_then(|k| k.as_str())
                        .map(|k| k.starts_with("allow"))
                        .unwrap_or(false)
                })
                .or_else(|| opts.first())
                .and_then(|o| o.get("optionId"))
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
        });
        match allow_id {
            Some(oid) => json!({ "outcome": "selected", "optionId": oid }),
            None => json!({ "outcome": "cancelled" }),
        }
    } else {
        warn!(tool = %tool_name, server = %server_name, "Auto-denying non-bridge tool permission in pure API mode");
        let deny_id = options.and_then(|opts| {
            opts.iter()
                .find(|o| {
                    o.get("kind")
                        .and_then(|k| k.as_str())
                        .map(|k| k.starts_with("reject") || k.starts_with("deny"))
                        .unwrap_or(false)
                })
                .and_then(|o| o.get("optionId"))
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
        });
        match deny_id {
            Some(oid) => json!({ "outcome": "selected", "optionId": oid }),
            None => json!({ "outcome": "cancelled" }),
        }
    };

    let resp = JsonRpcResponse {
        jsonrpc: "2.0".to_string(),
        id: req_id,
        result: Some(json!({ "outcome": outcome })),
        error: None,
    };
    if let Ok(line) = serde_json::to_string(&resp) {
        let _ = writer_tx.send(line);
    }
}

fn handle_session_update(
    params: &Value,
    session_listeners: &DashMap<String, mpsc::UnboundedSender<AcpSessionEvent>>,
) {
    let Some(session_id) = params.get("sessionId").and_then(|v| v.as_str()) else {
        return;
    };
    let Some(update) = params.get("update") else {
        return;
    };
    let Some(kind) = update.get("sessionUpdate").and_then(|v| v.as_str()) else {
        return;
    };

    let event = match kind {
        "agent_message_chunk" => update
            .get("content")
            .and_then(|c| c.get("text"))
            .and_then(|t| t.as_str())
            .map(|t| AcpSessionEvent::TextChunk(t.to_string())),
        "agent_thought_chunk" => update
            .get("content")
            .and_then(|c| c.get("text"))
            .and_then(|t| t.as_str())
            .map(|t| AcpSessionEvent::ThoughtChunk(t.to_string())),
        "tool_call" | "tool_call_update" => {
            let tool_call_id = update
                .get("toolCallId")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let name = update
                .get("name")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let args = update.get("args").cloned().unwrap_or(Value::Null);
            let status = update
                .get("status")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            Some(AcpSessionEvent::ToolCall {
                tool_call_id,
                name,
                args,
                status,
            })
        }
        "usage_update" => {
            let used = update.get("used").and_then(|v| v.as_u64()).unwrap_or(0);
            let size = update.get("size").and_then(|v| v.as_u64()).unwrap_or(0);
            debug!(
                session_id = %session_id,
                used,
                size,
                "ACP usage_update"
            );
            Some(AcpSessionEvent::UsageUpdate { used, size })
        }
        other => {
            let lower = other.to_ascii_lowercase();
            if lower.contains("compact") || lower.contains("checkpoint") {
                info!(
                    session_id = %session_id,
                    session_update = %other,
                    "ACP emitted explicit compaction/checkpoint session update"
                );
                Some(AcpSessionEvent::CompactionDetected(other.to_string()))
            } else {
                debug!(
                    session_id = %session_id,
                    session_update = %other,
                    "Ignoring unhandled ACP sessionUpdate kind"
                );
                None
            }
        }
    };

    if let Some(ev) = event {
        if let Some(tx) = session_listeners.get(session_id) {
            let _ = tx.send(ev);
        }
    }
}

fn parse_session_info(val: &Value) -> Result<AcpSessionInfo> {
    let session_id = val
        .get("sessionId")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow!("Missing sessionId in ACP session response: {val}"))?
        .to_string();

    let available_models = val
        .get("models")
        .and_then(|m| m.get("availableModels"))
        .and_then(|a| serde_json::from_value::<Vec<AcpModelInfo>>(a.clone()).ok())
        .unwrap_or_default();

    let config_options = val
        .get("configOptions")
        .and_then(|c| serde_json::from_value::<Vec<AcpConfigOption>>(c.clone()).ok())
        .unwrap_or_default();

    Ok(AcpSessionInfo {
        session_id,
        available_models,
        config_options,
    })
}

/// Keeps a mapping of active MCP tokens for a session (helper type for tests/debug).
pub type SessionModelMap = HashMap<String, String>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recognizes_both_wrapped_and_direct_bridge_mcp_tool_names() {
        // Legacy / wrapped `call_mcp_tool`
        assert!(is_bridge_mcp_tool("call_mcp_tool", "agybridge_131a9b5a"));
        assert!(is_bridge_mcp_tool("call_mcp_tool", "client"));
        assert!(is_bridge_mcp_tool("call_mcp_tool", "client_abc"));
        assert!(!is_bridge_mcp_tool("call_mcp_tool", "external_mcp"));
        assert!(!is_bridge_mcp_tool("call_mcp_tool", ""));

        // Direct `agy` 1.5.32+ MCP tool names (server_name is empty)
        assert!(is_bridge_mcp_tool("mcp_agybridge_131a9b5a_Bash", ""));
        assert!(is_bridge_mcp_tool("mcp_agybridge_131a9b5a_Read", ""));
        assert!(is_bridge_mcp_tool(
            "mcp_agybridge_131a9b5a_mcp__ccd_turn__update_plan",
            ""
        ));
        assert!(is_bridge_mcp_tool("mcp__agybridge_131a9b5a__Bash", ""));
        assert!(is_bridge_mcp_tool("agybridge_131a9b5a_Bash", ""));

        // Non-bridge built-in or third-party tools MUST still be denied
        assert!(!is_bridge_mcp_tool("read_file", ""));
        assert!(!is_bridge_mcp_tool("run_command", ""));
        assert!(!is_bridge_mcp_tool("Bash", ""));
        assert!(!is_bridge_mcp_tool("mcp_other_server_Bash", ""));
    }
}
