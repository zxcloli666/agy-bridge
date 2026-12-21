use std::path::Path;
use std::sync::Mutex;

use anyhow::{Context, Result};
use chrono::Utc;
use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;

use crate::anthropic::types::{BatchRequestCounts, BatchResponse};

#[derive(Debug, Clone, Serialize)]
pub struct SessionRecord {
    pub agy_session_id: String,
    pub prefix_hash: String,
    pub system_hash: String,
    pub tools_hash: String,
    pub model_id: String,
    pub mcp_token: Option<String>,
    pub message_count: usize,
    pub turn_count: u64,
    pub total_input_tokens: u64,
    pub total_output_tokens: u64,
    pub total_cached_tokens: u64,
    pub last_context_tokens: u64,
    pub context_window_size: u64,
    pub needs_memory_reinject: bool,
    pub created_at: String,
    pub last_used_at: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct BridgeStats {
    pub total_requests: u64,
    pub cache_hit_sessions: u64,
    pub total_input_tokens: u64,
    pub total_output_tokens: u64,
    pub total_cached_read_tokens: u64,
    pub active_sessions_stored: u64,
    pub cache_savings_ratio: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct SessionNote {
    pub key: String,
    pub content: String,
    pub updated_at: String,
}

#[derive(Debug, Clone)]
pub struct BatchItemRecord {
    pub custom_id: String,
    pub params_json: String,
    pub status: String,
    pub result_json: Option<String>,
}

/// Persistent SQLite store for ACP session prefix mapping, conversation history,
/// token telemetry, and Message Batches API state.
pub struct Store {
    conn: Mutex<Connection>,
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("Failed to create DB directory {}", parent.display()))?;
        }

        let conn = Connection::open(path)
            .with_context(|| format!("Failed to open SQLite DB at {}", path.display()))?;

        conn.execute_batch(
            r#"
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            PRAGMA busy_timeout = 5000;
            PRAGMA foreign_keys = ON;

            CREATE TABLE IF NOT EXISTS sessions (
                agy_session_id TEXT PRIMARY KEY,
                prefix_hash TEXT NOT NULL,
                system_hash TEXT NOT NULL,
                tools_hash TEXT NOT NULL,
                model_id TEXT NOT NULL,
                mcp_token TEXT,
                message_count INTEGER NOT NULL DEFAULT 0,
                turn_count INTEGER NOT NULL DEFAULT 0,
                total_input_tokens INTEGER NOT NULL DEFAULT 0,
                total_output_tokens INTEGER NOT NULL DEFAULT 0,
                total_cached_tokens INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL,
                last_used_at TEXT NOT NULL,
                messages_hash TEXT NOT NULL DEFAULT '',
                last_context_tokens INTEGER NOT NULL DEFAULT 0,
                context_window_size INTEGER NOT NULL DEFAULT 0,
                needs_memory_reinject INTEGER NOT NULL DEFAULT 0
            );

            CREATE INDEX IF NOT EXISTS idx_sessions_prefix_hash ON sessions(prefix_hash);
            CREATE INDEX IF NOT EXISTS idx_sessions_last_used ON sessions(last_used_at);

            CREATE TABLE IF NOT EXISTS session_notes (
                agy_session_id TEXT NOT NULL,
                note_key TEXT NOT NULL,
                content TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (agy_session_id, note_key)
            );
            CREATE INDEX IF NOT EXISTS idx_session_notes_session ON session_notes(agy_session_id);

            CREATE TABLE IF NOT EXISTS compaction_handoffs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                source_session_id TEXT NOT NULL,
                summary_snippet TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_compaction_handoffs_created ON compaction_handoffs(created_at);

            CREATE TABLE IF NOT EXISTS request_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                agy_session_id TEXT NOT NULL,
                model TEXT NOT NULL,
                session_reused INTEGER NOT NULL DEFAULT 0,
                input_tokens INTEGER NOT NULL DEFAULT 0,
                output_tokens INTEGER NOT NULL DEFAULT 0,
                cached_read_tokens INTEGER NOT NULL DEFAULT 0,
                duration_ms INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS batches (
                id TEXT PRIMARY KEY,
                processing_status TEXT NOT NULL,
                created_at TEXT NOT NULL,
                expires_at TEXT NOT NULL,
                ended_at TEXT,
                cancel_initiated_at TEXT
            );

            CREATE TABLE IF NOT EXISTS batch_items (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                batch_id TEXT NOT NULL REFERENCES batches(id) ON DELETE CASCADE,
                custom_id TEXT NOT NULL,
                params_json TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'processing',
                result_json TEXT,
                UNIQUE(batch_id, custom_id)
            );
            "#,
        )?;

        // Idempotent migrations for existing databases created before newer columns existed.
        let existing_cols: std::collections::HashSet<String> = {
            let mut stmt = conn.prepare("PRAGMA table_info(sessions)")?;
            let cols = stmt.query_map([], |r| r.get::<_, String>(1))?;
            let mut set = std::collections::HashSet::new();
            for c in cols {
                set.insert(c?);
            }
            set
        };
        if !existing_cols.contains("messages_hash") {
            conn.execute(
                "ALTER TABLE sessions ADD COLUMN messages_hash TEXT NOT NULL DEFAULT ''",
                [],
            )?;
        }
        if !existing_cols.contains("last_context_tokens") {
            conn.execute(
                "ALTER TABLE sessions ADD COLUMN last_context_tokens INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        if !existing_cols.contains("context_window_size") {
            conn.execute(
                "ALTER TABLE sessions ADD COLUMN context_window_size INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        if !existing_cols.contains("needs_memory_reinject") {
            conn.execute(
                "ALTER TABLE sessions ADD COLUMN needs_memory_reinject INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_sessions_messages_hash ON sessions(messages_hash)",
            [],
        )?;

        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    pub fn find_session_by_prefix(
        &self,
        prefix_hash: &str,
        system_hash: &str,
        tools_hash: &str,
    ) -> Result<Option<SessionRecord>> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            r#"
            SELECT agy_session_id, prefix_hash, system_hash, tools_hash, model_id,
                   mcp_token, message_count, turn_count, total_input_tokens,
                   total_output_tokens, total_cached_tokens, created_at, last_used_at,
                   last_context_tokens, context_window_size, needs_memory_reinject
            FROM sessions
            WHERE prefix_hash = ?1 AND system_hash = ?2 AND tools_hash = ?3
            ORDER BY last_used_at DESC
            LIMIT 1
            "#,
            params![prefix_hash, system_hash, tools_hash],
            row_to_session,
        )
        .optional()
        .map_err(Into::into)
    }

    pub fn find_session_by_messages_hash(
        &self,
        messages_hash: &str,
    ) -> Result<Option<SessionRecord>> {
        if messages_hash.is_empty() {
            return Ok(None);
        }
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            r#"
            SELECT agy_session_id, prefix_hash, system_hash, tools_hash, model_id,
                   mcp_token, message_count, turn_count, total_input_tokens,
                   total_output_tokens, total_cached_tokens, created_at, last_used_at,
                   last_context_tokens, context_window_size, needs_memory_reinject
            FROM sessions
            WHERE messages_hash = ?1
            ORDER BY last_used_at DESC
            LIMIT 1
            "#,
            params![messages_hash],
            row_to_session,
        )
        .optional()
        .map_err(Into::into)
    }

    pub fn get_session(&self, agy_session_id: &str) -> Result<Option<SessionRecord>> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            r#"
            SELECT agy_session_id, prefix_hash, system_hash, tools_hash, model_id,
                   mcp_token, message_count, turn_count, total_input_tokens,
                   total_output_tokens, total_cached_tokens, created_at, last_used_at,
                   last_context_tokens, context_window_size, needs_memory_reinject
            FROM sessions
            WHERE agy_session_id = ?1
            "#,
            params![agy_session_id],
            row_to_session,
        )
        .optional()
        .map_err(Into::into)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn upsert_session(
        &self,
        agy_session_id: &str,
        prefix_hash: &str,
        messages_hash: &str,
        system_hash: &str,
        tools_hash: &str,
        model_id: &str,
        mcp_token: Option<&str>,
        message_count: usize,
        add_input_tokens: u64,
        add_output_tokens: u64,
        add_cached_tokens: u64,
    ) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            r#"
            INSERT INTO sessions (
                agy_session_id, prefix_hash, messages_hash, system_hash, tools_hash, model_id,
                mcp_token, message_count, turn_count, total_input_tokens,
                total_output_tokens, total_cached_tokens, created_at, last_used_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 1, ?9, ?10, ?11, ?12, ?12)
            ON CONFLICT(agy_session_id) DO UPDATE SET
                prefix_hash = excluded.prefix_hash,
                messages_hash = excluded.messages_hash,
                model_id = excluded.model_id,
                mcp_token = COALESCE(excluded.mcp_token, sessions.mcp_token),
                message_count = excluded.message_count,
                turn_count = sessions.turn_count + 1,
                total_input_tokens = sessions.total_input_tokens + excluded.total_input_tokens,
                total_output_tokens = sessions.total_output_tokens + excluded.total_output_tokens,
                total_cached_tokens = sessions.total_cached_tokens + excluded.total_cached_tokens,
                last_used_at = excluded.last_used_at
            "#,
            params![
                agy_session_id,
                prefix_hash,
                messages_hash,
                system_hash,
                tools_hash,
                model_id,
                mcp_token,
                message_count as i64,
                add_input_tokens as i64,
                add_output_tokens as i64,
                add_cached_tokens as i64,
                now
            ],
        )?;
        Ok(())
    }

    pub fn list_sessions(&self, limit: usize) -> Result<Vec<SessionRecord>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            r#"
            SELECT agy_session_id, prefix_hash, system_hash, tools_hash, model_id,
                   mcp_token, message_count, turn_count, total_input_tokens,
                   total_output_tokens, total_cached_tokens, created_at, last_used_at,
                   last_context_tokens, context_window_size, needs_memory_reinject
            FROM sessions
            ORDER BY last_used_at DESC
            LIMIT ?1
            "#,
        )?;
        let rows = stmt.query_map(params![limit as i64], row_to_session)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn update_session_context_state(
        &self,
        agy_session_id: &str,
        last_context_tokens: u64,
        context_window_size: u64,
        needs_memory_reinject: bool,
    ) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            r#"
            UPDATE sessions
            SET last_context_tokens = ?2,
                context_window_size = CASE WHEN ?3 > 0 THEN ?3 ELSE context_window_size END,
                needs_memory_reinject = ?4
            WHERE agy_session_id = ?1
            "#,
            params![
                agy_session_id,
                last_context_tokens as i64,
                context_window_size as i64,
                if needs_memory_reinject { 1 } else { 0 }
            ],
        )?;
        Ok(())
    }

    pub fn delete_session(&self, agy_session_id: &str) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        let _ = conn.execute(
            "DELETE FROM session_notes WHERE agy_session_id = ?1",
            params![agy_session_id],
        );
        let changed = conn.execute(
            "DELETE FROM sessions WHERE agy_session_id = ?1",
            params![agy_session_id],
        )?;
        Ok(changed > 0)
    }

    // ========================================================================
    // Session-Scoped Ephemeral Memory Notes + Compaction Handoffs
    // ========================================================================

    pub fn upsert_session_note(
        &self,
        agy_session_id: &str,
        key: &str,
        content: &str,
    ) -> Result<Vec<SessionNote>> {
        let now = Utc::now().to_rfc3339();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            r#"
            INSERT INTO session_notes (agy_session_id, note_key, content, updated_at)
            VALUES (?1, ?2, ?3, ?4)
            ON CONFLICT(agy_session_id, note_key) DO UPDATE SET
                content = excluded.content,
                updated_at = excluded.updated_at
            "#,
            params![agy_session_id, key, content, now],
        )?;
        list_notes_locked(&conn, agy_session_id)
    }

    pub fn delete_session_note(
        &self,
        agy_session_id: &str,
        key: &str,
    ) -> Result<(bool, Vec<SessionNote>)> {
        let conn = self.conn.lock().unwrap();
        let changed = conn.execute(
            "DELETE FROM session_notes WHERE agy_session_id = ?1 AND note_key = ?2",
            params![agy_session_id, key],
        )?;
        let remaining = list_notes_locked(&conn, agy_session_id)?;
        Ok((changed > 0, remaining))
    }

    pub fn clear_session_notes(&self, agy_session_id: &str) -> Result<usize> {
        let conn = self.conn.lock().unwrap();
        let changed = conn.execute(
            "DELETE FROM session_notes WHERE agy_session_id = ?1",
            params![agy_session_id],
        )?;
        Ok(changed)
    }

    pub fn list_session_notes(&self, agy_session_id: &str) -> Result<Vec<SessionNote>> {
        let conn = self.conn.lock().unwrap();
        list_notes_locked(&conn, agy_session_id)
    }

    pub fn copy_session_notes(
        &self,
        from_session_id: &str,
        to_session_id: &str,
    ) -> Result<Vec<SessionNote>> {
        if from_session_id == to_session_id {
            return self.list_session_notes(to_session_id);
        }
        let conn = self.conn.lock().unwrap();
        let source_notes = list_notes_locked(&conn, from_session_id)?;
        for note in &source_notes {
            conn.execute(
                r#"
                INSERT INTO session_notes (agy_session_id, note_key, content, updated_at)
                VALUES (?1, ?2, ?3, ?4)
                ON CONFLICT(agy_session_id, note_key) DO UPDATE SET
                    content = excluded.content,
                    updated_at = excluded.updated_at
                "#,
                params![to_session_id, note.key, note.content, note.updated_at],
            )?;
        }
        list_notes_locked(&conn, to_session_id)
    }

    pub fn record_compaction_handoff(
        &self,
        source_session_id: &str,
        summary_snippet: &str,
    ) -> Result<()> {
        if summary_snippet.len() < 24 {
            return Ok(());
        }
        let now = Utc::now();
        let now_str = now.to_rfc3339();
        let cutoff = (now - chrono::Duration::hours(48)).to_rfc3339();
        let conn = self.conn.lock().unwrap();
        let _ = conn.execute(
            "DELETE FROM compaction_handoffs WHERE created_at < ?1",
            params![cutoff],
        );
        conn.execute(
            r#"
            INSERT INTO compaction_handoffs (source_session_id, summary_snippet, created_at)
            VALUES (?1, ?2, ?3)
            "#,
            params![source_session_id, summary_snippet, now_str],
        )?;
        Ok(())
    }

    pub fn find_compaction_handoff_match(
        &self,
        normalized_first_message: &str,
    ) -> Result<Option<String>> {
        if normalized_first_message.len() < 24 {
            return Ok(None);
        }
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            r#"
            SELECT source_session_id, summary_snippet
            FROM compaction_handoffs
            ORDER BY id DESC
            LIMIT 64
            "#,
        )?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
        for row in rows {
            let (source_sid, snippet) = row?;
            if snippet.len() >= 24 && normalized_first_message.contains(&snippet) {
                return Ok(Some(source_sid));
            }
        }
        Ok(None)
    }

    pub fn find_idle_sessions(&self, cutoff_rfc3339: &str) -> Result<Vec<String>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt =
            conn.prepare("SELECT agy_session_id FROM sessions WHERE last_used_at < ?1")?;
        let rows = stmt.query_map(params![cutoff_rfc3339], |r| r.get::<_, String>(0))?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_request(
        &self,
        agy_session_id: &str,
        model: &str,
        session_reused: bool,
        input_tokens: u64,
        output_tokens: u64,
        cached_read_tokens: u64,
        duration_ms: u64,
    ) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            r#"
            INSERT INTO request_logs (
                agy_session_id, model, session_reused, input_tokens,
                output_tokens, cached_read_tokens, duration_ms, created_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
            "#,
            params![
                agy_session_id,
                model,
                if session_reused { 1 } else { 0 },
                input_tokens as i64,
                output_tokens as i64,
                cached_read_tokens as i64,
                duration_ms as i64,
                now
            ],
        )?;
        Ok(())
    }

    pub fn stats(&self) -> Result<BridgeStats> {
        let conn = self.conn.lock().unwrap();
        let (total_requests, cache_hit_sessions, total_in, total_out, total_cached): (
            u64,
            u64,
            u64,
            u64,
            u64,
        ) = conn.query_row(
            r#"
            SELECT
                COUNT(*),
                COALESCE(SUM(session_reused), 0),
                COALESCE(SUM(input_tokens), 0),
                COALESCE(SUM(output_tokens), 0),
                COALESCE(SUM(cached_read_tokens), 0)
            FROM request_logs
            "#,
            [],
            |r| {
                Ok((
                    r.get::<_, i64>(0)? as u64,
                    r.get::<_, i64>(1)? as u64,
                    r.get::<_, i64>(2)? as u64,
                    r.get::<_, i64>(3)? as u64,
                    r.get::<_, i64>(4)? as u64,
                ))
            },
        )?;

        let active_sessions_stored: u64 =
            conn.query_row("SELECT COUNT(*) FROM sessions", [], |r| {
                Ok(r.get::<_, i64>(0)? as u64)
            })?;

        let denom = total_in + total_cached;
        let cache_savings_ratio = if denom > 0 {
            total_cached as f64 / denom as f64
        } else {
            0.0
        };

        Ok(BridgeStats {
            total_requests,
            cache_hit_sessions,
            total_input_tokens: total_in,
            total_output_tokens: total_out,
            total_cached_read_tokens: total_cached,
            active_sessions_stored,
            cache_savings_ratio,
        })
    }

    // ========================================================================
    // Message Batches API Persistence
    // ========================================================================

    pub fn create_batch(&self, id: &str, items: &[(String, String)]) -> Result<BatchResponse> {
        let now = Utc::now();
        let created_at = now.to_rfc3339();
        let expires_at = (now + chrono::Duration::hours(24)).to_rfc3339();
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;

        tx.execute(
            r#"
            INSERT INTO batches (id, processing_status, created_at, expires_at)
            VALUES (?1, 'in_progress', ?2, ?3)
            "#,
            params![id, created_at, expires_at],
        )?;

        for (custom_id, params_json) in items {
            tx.execute(
                r#"
                INSERT INTO batch_items (batch_id, custom_id, params_json, status)
                VALUES (?1, ?2, ?3, 'processing')
                "#,
                params![id, custom_id, params_json],
            )?;
        }

        tx.commit()?;
        drop(conn);
        self.get_batch(id)?
            .ok_or_else(|| anyhow::anyhow!("Batch disappeared immediately after insert"))
    }

    pub fn get_batch(&self, id: &str) -> Result<Option<BatchResponse>> {
        let conn = self.conn.lock().unwrap();
        let row = conn
            .query_row(
                r#"
                SELECT id, processing_status, created_at, expires_at, ended_at, cancel_initiated_at
                FROM batches WHERE id = ?1
                "#,
                params![id],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, Option<String>>(4)?,
                        r.get::<_, Option<String>>(5)?,
                    ))
                },
            )
            .optional()?;

        let Some((id, processing_status, created_at, expires_at, ended_at, cancel_initiated_at)) =
            row
        else {
            return Ok(None);
        };

        let counts = query_batch_counts(&conn, &id)?;
        let results_url = if processing_status == "ended" {
            Some(format!("/v1/messages/batches/{id}/results"))
        } else {
            None
        };

        Ok(Some(BatchResponse {
            id,
            kind: "message_batch".to_string(),
            processing_status,
            request_counts: counts,
            ended_at,
            created_at,
            expires_at,
            cancel_initiated_at,
            results_url,
        }))
    }

    pub fn list_batches(&self, limit: usize) -> Result<Vec<BatchResponse>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT id FROM batches ORDER BY created_at DESC LIMIT ?1")?;
        let ids: Vec<String> = stmt
            .query_map(params![limit as i64], |r| r.get(0))?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        drop(stmt);
        drop(conn);

        let mut out = Vec::new();
        for id in ids {
            if let Some(b) = self.get_batch(&id)? {
                out.push(b);
            }
        }
        Ok(out)
    }

    pub fn get_batch_items(&self, batch_id: &str) -> Result<Vec<BatchItemRecord>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT custom_id, params_json, status, result_json FROM batch_items WHERE batch_id = ?1 ORDER BY id ASC",
        )?;
        let rows = stmt.query_map(params![batch_id], |r| {
            Ok(BatchItemRecord {
                custom_id: r.get(0)?,
                params_json: r.get(1)?,
                status: r.get(2)?,
                result_json: r.get(3)?,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn update_batch_item(
        &self,
        batch_id: &str,
        custom_id: &str,
        status: &str,
        result_json: &str,
    ) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            r#"
            UPDATE batch_items
            SET status = ?3, result_json = ?4
            WHERE batch_id = ?1 AND custom_id = ?2
            "#,
            params![batch_id, custom_id, status, result_json],
        )?;
        Ok(())
    }

    pub fn finish_batch(&self, batch_id: &str) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE batches SET processing_status = 'ended', ended_at = ?2 WHERE id = ?1",
            params![batch_id, now],
        )?;
        Ok(())
    }

    pub fn cancel_batch(&self, batch_id: &str) -> Result<Option<BatchResponse>> {
        let now = Utc::now().to_rfc3339();
        {
            let conn = self.conn.lock().unwrap();
            let changed = conn.execute(
                r#"
                UPDATE batches
                SET processing_status = CASE WHEN processing_status = 'ended' THEN 'ended' ELSE 'canceling' END,
                    cancel_initiated_at = COALESCE(cancel_initiated_at, ?2)
                WHERE id = ?1
                "#,
                params![batch_id, now],
            )?;
            if changed == 0 {
                return Ok(None);
            }
            conn.execute(
                r#"
                UPDATE batch_items
                SET status = 'canceled',
                    result_json = COALESCE(result_json, '{"type":"canceled"}')
                WHERE batch_id = ?1 AND status = 'processing'
                "#,
                params![batch_id],
            )?;
            conn.execute(
                "UPDATE batches SET processing_status = 'ended', ended_at = COALESCE(ended_at, ?2) WHERE id = ?1",
                params![batch_id, now],
            )?;
        }
        self.get_batch(batch_id)
    }

    pub fn delete_batch(&self, batch_id: &str) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        let changed = conn.execute("DELETE FROM batches WHERE id = ?1", params![batch_id])?;
        Ok(changed > 0)
    }
}

fn query_batch_counts(conn: &Connection, batch_id: &str) -> Result<BatchRequestCounts> {
    let mut counts = BatchRequestCounts {
        processing: 0,
        succeeded: 0,
        errored: 0,
        canceled: 0,
        expired: 0,
    };
    let mut stmt = conn
        .prepare("SELECT status, COUNT(*) FROM batch_items WHERE batch_id = ?1 GROUP BY status")?;
    let rows = stmt.query_map(params![batch_id], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)? as u64))
    })?;
    for row in rows {
        let (status, n) = row?;
        match status.as_str() {
            "processing" => counts.processing = n,
            "succeeded" => counts.succeeded = n,
            "errored" => counts.errored = n,
            "canceled" => counts.canceled = n,
            "expired" => counts.expired = n,
            _ => {}
        }
    }
    Ok(counts)
}

fn list_notes_locked(conn: &Connection, agy_session_id: &str) -> Result<Vec<SessionNote>> {
    let mut stmt = conn.prepare(
        r#"
        SELECT note_key, content, updated_at
        FROM session_notes
        WHERE agy_session_id = ?1
        ORDER BY updated_at ASC, note_key ASC
        "#,
    )?;
    let rows = stmt.query_map(params![agy_session_id], |r| {
        Ok(SessionNote {
            key: r.get(0)?,
            content: r.get(1)?,
            updated_at: r.get(2)?,
        })
    })?;
    let mut out = Vec::new();
    for r in rows {
        out.push(r?);
    }
    Ok(out)
}

fn row_to_session(r: &rusqlite::Row<'_>) -> rusqlite::Result<SessionRecord> {
    Ok(SessionRecord {
        agy_session_id: r.get(0)?,
        prefix_hash: r.get(1)?,
        system_hash: r.get(2)?,
        tools_hash: r.get(3)?,
        model_id: r.get(4)?,
        mcp_token: r.get(5)?,
        message_count: r.get::<_, i64>(6)? as usize,
        turn_count: r.get::<_, i64>(7)? as u64,
        total_input_tokens: r.get::<_, i64>(8)? as u64,
        total_output_tokens: r.get::<_, i64>(9)? as u64,
        total_cached_tokens: r.get::<_, i64>(10)? as u64,
        created_at: r.get(11)?,
        last_used_at: r.get(12)?,
        last_context_tokens: r.get::<_, i64>(13)? as u64,
        context_window_size: r.get::<_, i64>(14)? as u64,
        needs_memory_reinject: r.get::<_, i64>(15)? != 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn persists_sessions_and_stats() {
        let dir = TempDir::new().unwrap();
        let store = Store::open(&dir.path().join("test.db")).unwrap();

        store
            .upsert_session(
                "sid-1",
                "hash-1",
                "mhash-1",
                "sys-1",
                "tools-0",
                "claude-sonnet-5-5-medium",
                None,
                2,
                1000,
                50,
                0,
            )
            .unwrap();
        let found = store
            .find_session_by_prefix("hash-1", "sys-1", "tools-0")
            .unwrap()
            .unwrap();
        assert_eq!(found.agy_session_id, "sid-1");
        assert_eq!(found.turn_count, 1);
        assert_eq!(
            store
                .find_session_by_messages_hash("mhash-1")
                .unwrap()
                .unwrap()
                .agy_session_id,
            "sid-1"
        );

        store
            .upsert_session(
                "sid-1",
                "hash-2",
                "mhash-2",
                "sys-1",
                "tools-0",
                "claude-sonnet-5-5-medium",
                None,
                4,
                200,
                40,
                900,
            )
            .unwrap();
        let found2 = store
            .find_session_by_prefix("hash-2", "sys-1", "tools-0")
            .unwrap()
            .unwrap();
        assert_eq!(found2.turn_count, 2);
        assert_eq!(found2.total_cached_tokens, 900);

        store
            .update_session_context_state("sid-1", 62_000, 500_000, true)
            .unwrap();
        let found_ctx = store.get_session("sid-1").unwrap().unwrap();
        assert_eq!(found_ctx.last_context_tokens, 62_000);
        assert_eq!(found_ctx.context_window_size, 500_000);
        assert!(found_ctx.needs_memory_reinject);

        store
            .update_session_context_state("sid-1", 75_000, 0, false)
            .unwrap();
        let found_ctx2 = store.get_session("sid-1").unwrap().unwrap();
        assert_eq!(found_ctx2.last_context_tokens, 75_000);
        assert_eq!(found_ctx2.context_window_size, 500_000);
        assert!(!found_ctx2.needs_memory_reinject);

        store
            .record_request("sid-1", "claude-sonnet-4-6", false, 1000, 50, 0, 1200)
            .unwrap();
        store
            .record_request("sid-1", "claude-sonnet-4-6", true, 200, 40, 900, 400)
            .unwrap();
        let stats = store.stats().unwrap();
        assert_eq!(stats.total_requests, 2);
        assert_eq!(stats.cache_hit_sessions, 1);
        assert!(stats.cache_savings_ratio > 0.4);
    }

    #[test]
    fn persists_session_notes_isolation_and_compaction_handoffs() {
        let dir = TempDir::new().unwrap();
        let store = Store::open(&dir.path().join("notes.db")).unwrap();

        let notes = store
            .upsert_session_note("sid-a", "cleanup_wt", "Delete /tmp/wt-44 after merge")
            .unwrap();
        assert_eq!(notes.len(), 1);
        assert_eq!(notes[0].key, "cleanup_wt");

        // Isolated from another session
        assert!(store.list_session_notes("sid-b").unwrap().is_empty());

        // Update existing key in place
        let updated = store
            .upsert_session_note("sid-a", "cleanup_wt", "Delete /tmp/wt-44 and prune cargo")
            .unwrap();
        assert_eq!(updated.len(), 1);
        assert!(updated[0].content.contains("prune cargo"));

        // Compaction handoff matches post-compact summary and copies notes to new session
        let snippet = "1. Primary Request: Refactor auth module and remove temporary worktree /tmp/wt-44 after PR #44 merges.";
        store.record_compaction_handoff("sid-a", snippet).unwrap();

        let continued = format!(
            "This session is being continued from a previous conversation. Summary: {snippet} Next steps: run cargo test."
        );
        let matched = store
            .find_compaction_handoff_match(&continued)
            .unwrap()
            .unwrap();
        assert_eq!(matched, "sid-a");
        assert!(
            store
                .find_compaction_handoff_match("Brand new unrelated chat about CSS layout")
                .unwrap()
                .is_none()
        );

        let copied = store
            .copy_session_notes(&matched, "sid-a-post-compact")
            .unwrap();
        assert_eq!(copied.len(), 1);
        assert_eq!(copied[0].key, "cleanup_wt");

        // Forget on post-compact session removes only from post-compact session
        let (removed, remaining) = store
            .delete_session_note("sid-a-post-compact", "cleanup_wt")
            .unwrap();
        assert!(removed);
        assert!(remaining.is_empty());
    }
}
