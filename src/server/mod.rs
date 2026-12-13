use std::convert::Infallible;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_stream::stream;
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Request, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Value, json};
use tower_http::cors::{Any, CorsLayer};
use tower_http::trace::TraceLayer;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::anthropic::error::ApiError;
use crate::anthropic::tokens::{estimate_request_tokens, estimate_text_tokens};
use crate::anthropic::types::{
    BatchCreateRequest, BatchDeleteResponse, BatchListResponse, BatchResponse,
    ContentBlockDeltaEvent, ContentBlockStartEvent, ContentBlockStopEvent, ContentDelta,
    CountTokensRequest, CountTokensResponse, LegacyCompleteRequest, LegacyCompleteResponse,
    Message, MessageContent, MessageDeltaEvent, MessageDeltaPayload, MessageDeltaUsage,
    MessageStartEvent, MessageStopEvent, MessagesRequest, MessagesResponse, ModelInfo,
    ModelsListResponse, PingEvent, ResponseContentBlock, SseContentBlockStart, StopReason, Usage,
};
use crate::bridge::{
    ActiveTurnStream, BridgeEngine, StopFilterOutput, StopSequenceFilter, TurnStreamItem,
};

#[derive(Clone)]
pub struct AppState {
    pub engine: Arc<BridgeEngine>,
    pub started_at: Instant,
}

pub fn build_router(engine: Arc<BridgeEngine>) -> Router {
    let max_body = engine.config.max_body_bytes;
    let state = AppState {
        engine,
        started_at: Instant::now(),
    };

    let api_routes = Router::new()
        .route("/v1/messages", post(post_messages))
        .route("/v1/messages/count_tokens", post(post_count_tokens))
        .route("/v1/models", get(get_models))
        .route("/models", get(get_models))
        .route("/v1/models/{model_id}", get(get_model_by_id))
        .route(
            "/v1/messages/batches",
            post(post_create_batch).get(get_list_batches),
        )
        .route(
            "/v1/messages/batches/{batch_id}",
            get(get_batch).delete(delete_batch),
        )
        .route(
            "/v1/messages/batches/{batch_id}/results",
            get(get_batch_results),
        )
        .route(
            "/v1/messages/batches/{batch_id}/cancel",
            post(post_cancel_batch),
        )
        .route("/v1/complete", post(post_legacy_complete))
        .route("/usage", get(get_usage))
        .route("/v1/bridge/usage", get(get_usage))
        .route("/metrics", get(get_metrics))
        .route("/v1/bridge/stats", get(get_bridge_stats))
        .route("/v1/bridge/sessions", get(get_bridge_sessions))
        .route(
            "/v1/bridge/sessions/{session_id}",
            delete(delete_bridge_session),
        )
        .layer(middleware::from_fn_with_state(
            state.clone(),
            auth_middleware,
        ));

    let public_routes = Router::new()
        .route("/health", get(get_health))
        .route("/ready", get(get_ready))
        .route("/api/hello", get(get_api_hello).head(get_api_hello))
        .route(
            "/.well-known/oauth-protected-resource",
            get(not_found_quiet),
        )
        .route(
            "/.well-known/oauth-protected-resource/{*rest}",
            get(not_found_quiet),
        )
        .route("/_internal/mcp/{token}", post(post_internal_mcp));

    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any)
        .expose_headers([
            HeaderName::from_static("request-id"),
            HeaderName::from_static("x-agy-session-id"),
            HeaderName::from_static("x-agy-model"),
            HeaderName::from_static("x-agy-session-reused"),
            HeaderName::from_static("x-agy-rate-limited"),
            header::RETRY_AFTER,
        ]);

    Router::new()
        .merge(api_routes)
        .merge(public_routes)
        .fallback(fallback_not_found)
        .with_state(state)
        .layer(DefaultBodyLimit::max(max_body))
        .layer(cors)
        .layer(TraceLayer::new_for_http())
}

async fn fallback_not_found(req: Request<axum::body::Body>) -> Response {
    let method = req.method().clone();
    let uri = req.uri().clone();
    let ua = req
        .headers()
        .get(header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("-");
    warn!(method = %method, uri = %uri, ua = %ua, "Unhandled HTTP endpoint (404)");
    ApiError::not_found(format!("Endpoint `{method} {uri}` not found")).into_response()
}

async fn auth_middleware(
    State(state): State<AppState>,
    req: Request<axum::body::Body>,
    next: Next,
) -> Response {
    if let Some(expected_key) = &state.engine.config.api_key {
        let headers = req.headers();
        let supplied_x_api = headers
            .get("x-api-key")
            .and_then(|v| v.to_str().ok())
            .map(str::trim);
        let supplied_bearer = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| {
                s.strip_prefix("Bearer ")
                    .or_else(|| s.strip_prefix("bearer "))
            })
            .map(str::trim);

        let authorized = supplied_x_api == Some(expected_key.as_str())
            || supplied_bearer == Some(expected_key.as_str());

        if !authorized {
            return ApiError::authentication("Invalid or missing API key").into_response();
        }
    }

    let request_id = format!("req_{}", &Uuid::new_v4().simple().to_string()[..20]);
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let ua = req
        .headers()
        .get(header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("-")
        .to_string();
    let t0 = Instant::now();
    let mut resp = next.run(req).await;
    info!(
        method = %method,
        path = %path,
        status = %resp.status().as_u16(),
        elapsed_ms = t0.elapsed().as_millis() as u64,
        ua = %ua,
        "HTTP request"
    );
    if let Ok(val) = HeaderValue::from_str(&request_id) {
        resp.headers_mut()
            .insert(HeaderName::from_static("request-id"), val);
    }
    resp
}

// ============================================================================
// POST /v1/messages
// ============================================================================

async fn post_messages(
    State(state): State<AppState>,
    body: axum::body::Bytes,
) -> Result<Response, ApiError> {
    let req: MessagesRequest = serde_json::from_slice(&body).map_err(|e| {
        let preview = String::from_utf8_lossy(&body[..body.len().min(400)]);
        warn!(error = %e, body_preview = %preview, "Rejected invalid /v1/messages JSON");
        ApiError::invalid_request(format!("Invalid JSON request body: {e}"))
    })?;

    let is_streaming = req.stream.unwrap_or(false);
    let tail_start = req.messages.len().saturating_sub(4);
    let tail_roles: Vec<&str> = req.messages[tail_start..]
        .iter()
        .map(|m| m.role.as_str())
        .collect();
    let sys_bytes = req
        .system
        .as_ref()
        .map(|s| s.to_plain_text().len())
        .unwrap_or(0);
    info!(
        model = %req.model,
        stream = is_streaming,
        messages = req.messages.len(),
        tail_roles = ?tail_roles,
        sys_bytes = sys_bytes,
        tools = req.tools.as_ref().map(|t| t.len()).unwrap_or(0),
        thinking = ?req.thinking,
        effort = ?req.output_config.as_ref().and_then(|c| c.effort.as_deref()),
        max_tokens = req.max_tokens,
        "POST /v1/messages"
    );

    if is_streaming {
        let turn = state.engine.start_message_turn(req).await?;
        let sid_hdr = turn.agy_session_id.clone();
        let model_hdr = turn.agy_model_id().to_string();
        let reused_hdr = turn.session_reused;
        let sse = build_anthropic_sse_stream(turn, state.engine.clone());

        let mut resp = sse.into_response();
        resp.headers_mut().insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static("no-cache, no-transform"),
        );
        resp.headers_mut().insert(
            HeaderName::from_static("x-accel-buffering"),
            HeaderValue::from_static("no"),
        );
        if let Ok(v) = HeaderValue::from_str(&sid_hdr) {
            resp.headers_mut()
                .insert(HeaderName::from_static("x-agy-session-id"), v);
        }
        if let Ok(v) = HeaderValue::from_str(&model_hdr) {
            resp.headers_mut()
                .insert(HeaderName::from_static("x-agy-model"), v);
        }
        resp.headers_mut().insert(
            HeaderName::from_static("x-agy-session-reused"),
            HeaderValue::from_static(if reused_hdr { "true" } else { "false" }),
        );
        Ok(resp)
    } else {
        let (resp_body, meta) = state
            .engine
            .run_message_non_streaming_with_meta(req)
            .await?;
        let mut resp = (StatusCode::OK, Json(resp_body)).into_response();
        if let Ok(v) = HeaderValue::from_str(&meta.agy_session_id) {
            resp.headers_mut()
                .insert(HeaderName::from_static("x-agy-session-id"), v);
        }
        if let Ok(v) = HeaderValue::from_str(&meta.agy_model_id) {
            resp.headers_mut()
                .insert(HeaderName::from_static("x-agy-model"), v);
        }
        resp.headers_mut().insert(
            HeaderName::from_static("x-agy-session-reused"),
            HeaderValue::from_static(if meta.session_reused { "true" } else { "false" }),
        );
        Ok(resp)
    }
}

fn build_anthropic_sse_stream(
    mut turn: ActiveTurnStream,
    engine: Arc<BridgeEngine>,
) -> Sse<impl futures_util::Stream<Item = Result<Event, Infallible>>> {
    let ping_interval = engine.config.sse_ping_interval;
    let request_timeout = engine.config.request_timeout;

    let s = stream! {
        let mut next_block_idx: usize = 0;
        let mut active_block: Option<(usize, &'static str)> = None; // (index, "thinking" | "text")
        let mut thinking_buf = String::new();
        let mut text_buf = String::new();
        let mut final_blocks: Vec<ResponseContentBlock> = Vec::new();
        let mut stop_filter = StopSequenceFilter::new(turn.stop_sequences.clone());
        let mut emitted_output_tokens: u64 = 0;
        let mut final_stop_reason = StopReason::EndTurn;
        let mut final_stop_seq: Option<String> = None;
        let mut final_usage = Usage::default();
        let mut had_error = false;

        // 1. Emit `message_start`
        let start_ev = MessageStartEvent {
            kind: "message_start",
            message: MessagesResponse {
                id: turn.message_id.clone(),
                kind: "message".to_string(),
                role: "assistant".to_string(),
                content: vec![],
                model: turn.requested_model.clone(),
                stop_reason: None,
                stop_sequence: None,
                usage: Usage {
                    input_tokens: 0,
                    output_tokens: 0,
                    cache_creation_input_tokens: None,
                    cache_read_input_tokens: None,
                },
            },
        };
        yield Ok(sse_json_event("message_start", &start_ev));

        let mut ping_ticker = tokio::time::interval(ping_interval);
        ping_ticker.tick().await; // consume immediate first tick
        let deadline = request_timeout.map(|d| tokio::time::Instant::now() + d);

        loop {
            let next_item = tokio::select! {
                biased;
                item = turn.rx.recv() => item,
                _ = ping_ticker.tick() => {
                    yield Ok(sse_json_event("ping", &PingEvent { kind: "ping" }));
                    continue;
                }
                _ = async {
                    if let Some(dl) = deadline {
                        tokio::time::sleep_until(dl).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    let err = ApiError::overloaded("Stream timed out waiting for agy");
                    yield Ok(Event::default().event("error").data(err.to_sse_json()));
                    had_error = true;
                    break;
                }
            };

            let Some(item) = next_item else {
                break;
            };

            match item {
                TurnStreamItem::ThinkingDelta(delta) => {
                    if !turn.include_thinking || delta.is_empty() {
                        continue;
                    }
                    // If a text block was open, close it first
                    if let Some((idx, kind)) = active_block {
                        if kind != "thinking" {
                            yield Ok(sse_json_event("content_block_stop", &ContentBlockStopEvent {
                                kind: "content_block_stop",
                                index: idx,
                            }));
                            if !text_buf.is_empty() {
                                final_blocks.push(ResponseContentBlock::Text {
                                    text: std::mem::take(&mut text_buf),
                                });
                            }
                            active_block = None;
                        }
                    }
                    let idx = match active_block {
                        Some((idx, "thinking")) => idx,
                        _ => {
                            let idx = next_block_idx;
                            next_block_idx += 1;
                            active_block = Some((idx, "thinking"));
                            yield Ok(sse_json_event("content_block_start", &ContentBlockStartEvent {
                                kind: "content_block_start",
                                index: idx,
                                content_block: SseContentBlockStart::Thinking {
                                    thinking: String::new(),
                                },
                            }));
                            idx
                        }
                    };
                    thinking_buf.push_str(&delta);
                    yield Ok(sse_json_event("content_block_delta", &ContentBlockDeltaEvent {
                        kind: "content_block_delta",
                        index: idx,
                        delta: ContentDelta::ThinkingDelta { thinking: delta },
                    }));
                }
                TurnStreamItem::TextDelta(raw_delta) => {
                    if raw_delta.is_empty() {
                        continue;
                    }
                    let (chunk, matched_seq) = match stop_filter.push(&raw_delta) {
                        StopFilterOutput::Emit(c) => (c, None),
                        StopFilterOutput::Matched { before, sequence } => (before, Some(sequence)),
                    };

                    if !chunk.is_empty() {
                        // Close thinking block if currently open
                        if let Some((idx, "thinking")) = active_block {
                            let sig = format!("agy_sig_{}", &turn.message_id[4..]);
                            yield Ok(sse_json_event("content_block_delta", &ContentBlockDeltaEvent {
                                kind: "content_block_delta",
                                index: idx,
                                delta: ContentDelta::SignatureDelta { signature: sig.clone() },
                            }));
                            yield Ok(sse_json_event("content_block_stop", &ContentBlockStopEvent {
                                kind: "content_block_stop",
                                index: idx,
                            }));
                            final_blocks.push(ResponseContentBlock::Thinking {
                                thinking: std::mem::take(&mut thinking_buf),
                                signature: sig,
                            });
                            active_block = None;
                        }

                        let idx = match active_block {
                            Some((idx, "text")) => idx,
                            _ => {
                                let idx = next_block_idx;
                                next_block_idx += 1;
                                active_block = Some((idx, "text"));
                                yield Ok(sse_json_event("content_block_start", &ContentBlockStartEvent {
                                    kind: "content_block_start",
                                    index: idx,
                                    content_block: SseContentBlockStart::Text {
                                        text: String::new(),
                                    },
                                }));
                                idx
                            }
                        };

                        text_buf.push_str(&chunk);
                        emitted_output_tokens = estimate_text_tokens(&text_buf);
                        yield Ok(sse_json_event("content_block_delta", &ContentBlockDeltaEvent {
                            kind: "content_block_delta",
                            index: idx,
                            delta: ContentDelta::TextDelta { text: chunk },
                        }));

                        if emitted_output_tokens >= turn.max_tokens as u64 {
                            final_stop_reason = StopReason::MaxTokens;
                            engine.acp.cancel_session(&turn.agy_session_id).await;
                            break;
                        }
                    }

                    if let Some(seq) = matched_seq {
                        final_stop_reason = StopReason::StopSequence;
                        final_stop_seq = Some(seq);
                        engine.acp.cancel_session(&turn.agy_session_id).await;
                        break;
                    }
                }
                TurnStreamItem::ToolCalls(calls) => {
                    // Flush any buffered stop-filter tail into text block first
                    let tail = stop_filter.flush();
                    if !tail.is_empty() {
                        if let Some((idx, "thinking")) = active_block {
                            let sig = format!("agy_sig_{}", &turn.message_id[4..]);
                            yield Ok(sse_json_event("content_block_delta", &ContentBlockDeltaEvent {
                                kind: "content_block_delta",
                                index: idx,
                                delta: ContentDelta::SignatureDelta { signature: sig.clone() },
                            }));
                            yield Ok(sse_json_event("content_block_stop", &ContentBlockStopEvent {
                                kind: "content_block_stop",
                                index: idx,
                            }));
                            final_blocks.push(ResponseContentBlock::Thinking {
                                thinking: std::mem::take(&mut thinking_buf),
                                signature: sig,
                            });
                            active_block = None;
                        }
                        let idx = match active_block {
                            Some((idx, "text")) => idx,
                            _ => {
                                let idx = next_block_idx;
                                next_block_idx += 1;
                                active_block = Some((idx, "text"));
                                yield Ok(sse_json_event("content_block_start", &ContentBlockStartEvent {
                                    kind: "content_block_start",
                                    index: idx,
                                    content_block: SseContentBlockStart::Text {
                                        text: String::new(),
                                    },
                                }));
                                idx
                            }
                        };
                        text_buf.push_str(&tail);
                        yield Ok(sse_json_event("content_block_delta", &ContentBlockDeltaEvent {
                            kind: "content_block_delta",
                            index: idx,
                            delta: ContentDelta::TextDelta { text: tail },
                        }));
                    }

                    // Close whichever block was open
                    if let Some((idx, kind)) = active_block.take() {
                        if kind == "thinking" {
                            let sig = format!("agy_sig_{}", &turn.message_id[4..]);
                            yield Ok(sse_json_event("content_block_delta", &ContentBlockDeltaEvent {
                                kind: "content_block_delta",
                                index: idx,
                                delta: ContentDelta::SignatureDelta { signature: sig.clone() },
                            }));
                            final_blocks.push(ResponseContentBlock::Thinking {
                                thinking: std::mem::take(&mut thinking_buf),
                                signature: sig,
                            });
                        } else if !text_buf.is_empty() {
                            final_blocks.push(ResponseContentBlock::Text {
                                text: std::mem::take(&mut text_buf),
                            });
                        }
                        yield Ok(sse_json_event("content_block_stop", &ContentBlockStopEvent {
                            kind: "content_block_stop",
                            index: idx,
                        }));
                    }

                    // Emit each tool_use block
                    for tc in calls {
                        let idx = next_block_idx;
                        next_block_idx += 1;
                        yield Ok(sse_json_event("content_block_start", &ContentBlockStartEvent {
                            kind: "content_block_start",
                            index: idx,
                            content_block: SseContentBlockStart::ToolUse {
                                id: tc.id.clone(),
                                name: tc.name.clone(),
                                input: json!({}),
                            },
                        }));
                        let partial_json = serde_json::to_string(&tc.input).unwrap_or_else(|_| "{}".to_string());
                        emitted_output_tokens += estimate_text_tokens(&partial_json);
                        yield Ok(sse_json_event("content_block_delta", &ContentBlockDeltaEvent {
                            kind: "content_block_delta",
                            index: idx,
                            delta: ContentDelta::InputJsonDelta { partial_json },
                        }));
                        yield Ok(sse_json_event("content_block_stop", &ContentBlockStopEvent {
                            kind: "content_block_stop",
                            index: idx,
                        }));
                        final_blocks.push(ResponseContentBlock::ToolUse {
                            id: tc.id,
                            name: tc.name,
                            input: tc.input,
                        });
                    }

                    final_stop_reason = StopReason::ToolUse;
                    break;
                }
                TurnStreamItem::Finished {
                    stop_reason,
                    stop_sequence,
                    usage,
                } => {
                    let tail = stop_filter.flush();
                    if !tail.is_empty() {
                        if let Some((idx, "thinking")) = active_block {
                            let sig = format!("agy_sig_{}", &turn.message_id[4..]);
                            yield Ok(sse_json_event("content_block_delta", &ContentBlockDeltaEvent {
                                kind: "content_block_delta",
                                index: idx,
                                delta: ContentDelta::SignatureDelta { signature: sig.clone() },
                            }));
                            yield Ok(sse_json_event("content_block_stop", &ContentBlockStopEvent {
                                kind: "content_block_stop",
                                index: idx,
                            }));
                            final_blocks.push(ResponseContentBlock::Thinking {
                                thinking: std::mem::take(&mut thinking_buf),
                                signature: sig,
                            });
                            active_block = None;
                        }
                        let idx = match active_block {
                            Some((idx, "text")) => idx,
                            _ => {
                                let idx = next_block_idx;
                                active_block = Some((idx, "text"));
                                yield Ok(sse_json_event("content_block_start", &ContentBlockStartEvent {
                                    kind: "content_block_start",
                                    index: idx,
                                    content_block: SseContentBlockStart::Text {
                                        text: String::new(),
                                    },
                                }));
                                idx
                            }
                        };
                        text_buf.push_str(&tail);
                        yield Ok(sse_json_event("content_block_delta", &ContentBlockDeltaEvent {
                            kind: "content_block_delta",
                            index: idx,
                            delta: ContentDelta::TextDelta { text: tail },
                        }));
                    }
                    final_stop_reason = stop_reason;
                    final_stop_seq = stop_sequence;
                    final_usage = usage;
                    break;
                }
                TurnStreamItem::Error(err) => {
                    error!(
                        session_id = %turn.agy_session_id,
                        model = %turn.requested_model,
                        error = %err,
                        "SSE stream terminated with error"
                    );
                    yield Ok(Event::default().event("error").data(err.to_sse_json()));
                    had_error = true;
                    break;
                }
            }
        }

        if !had_error {
            // Close any remaining open content block
            if let Some((idx, kind)) = active_block.take() {
                if kind == "thinking" {
                    let sig = format!("agy_sig_{}", &turn.message_id[4..]);
                    yield Ok(sse_json_event("content_block_delta", &ContentBlockDeltaEvent {
                        kind: "content_block_delta",
                        index: idx,
                        delta: ContentDelta::SignatureDelta { signature: sig.clone() },
                    }));
                    final_blocks.push(ResponseContentBlock::Thinking {
                        thinking: std::mem::take(&mut thinking_buf),
                        signature: sig,
                    });
                } else {
                    final_blocks.push(ResponseContentBlock::Text {
                        text: std::mem::take(&mut text_buf),
                    });
                }
                yield Ok(sse_json_event("content_block_stop", &ContentBlockStopEvent {
                    kind: "content_block_stop",
                    index: idx,
                }));
            }

            if final_usage.output_tokens == 0 {
                final_usage.output_tokens = emitted_output_tokens.max(1);
            }

            // Emit `message_delta`
            let msg_delta = MessageDeltaEvent {
                kind: "message_delta",
                delta: MessageDeltaPayload {
                    stop_reason: Some(final_stop_reason),
                    stop_sequence: final_stop_seq,
                },
                usage: MessageDeltaUsage {
                    output_tokens: final_usage.output_tokens,
                    input_tokens: Some(final_usage.input_tokens),
                    cache_creation_input_tokens: final_usage.cache_creation_input_tokens,
                    cache_read_input_tokens: final_usage.cache_read_input_tokens,
                },
            };
            yield Ok(sse_json_event("message_delta", &msg_delta));

            // Emit `message_stop`
            yield Ok(sse_json_event("message_stop", &MessageStopEvent {
                kind: "message_stop",
            }));

            info!(
                session_id = %turn.agy_session_id,
                model = %turn.requested_model,
                stop_reason = ?final_stop_reason,
                input_tokens = final_usage.input_tokens,
                output_tokens = final_usage.output_tokens,
                cached_read = final_usage.cache_read_input_tokens.unwrap_or(0),
                "SSE stream finished"
            );

            turn.mark_finished();
            turn.persist_completion(&final_blocks, final_stop_reason, &final_usage)
                .await;
        } else {
            turn.mark_finished();
        }
    };

    Sse::new(s)
}

fn sse_json_event<T: serde::Serialize>(event_name: &str, payload: &T) -> Event {
    let data = serde_json::to_string(payload).unwrap_or_else(|_| "{}".to_string());
    Event::default().event(event_name).data(data)
}

// ============================================================================
// POST /v1/messages/count_tokens
// ============================================================================

async fn post_count_tokens(
    Json(req): Json<CountTokensRequest>,
) -> Result<Json<CountTokensResponse>, ApiError> {
    if req.messages.is_empty() {
        return Err(ApiError::invalid_request("`messages` must not be empty"));
    }
    let input_tokens = estimate_request_tokens(&req);
    Ok(Json(CountTokensResponse { input_tokens }))
}

// ============================================================================
// GET /v1/models & GET /v1/models/{model_id}
// ============================================================================

#[derive(Debug, Deserialize)]
struct ModelsQuery {
    limit: Option<usize>,
}

async fn get_models(
    State(state): State<AppState>,
    Query(q): Query<ModelsQuery>,
) -> Json<ModelsListResponse> {
    let available = state.engine.acp.available_models().await;
    let mut data = state.engine.mapper.list_models(&available);
    let limit = q.limit.unwrap_or(100).clamp(1, 1000);
    let has_more = data.len() > limit;
    data.truncate(limit);
    let first_id = data.first().map(|m| m.id.clone());
    let last_id = data.last().map(|m| m.id.clone());

    Json(ModelsListResponse {
        object: "list".to_string(),
        data,
        has_more,
        first_id,
        last_id,
    })
}

async fn get_model_by_id(
    State(state): State<AppState>,
    Path(model_id): Path<String>,
) -> Result<Json<ModelInfo>, ApiError> {
    let available = state.engine.acp.available_models().await;
    match state.engine.mapper.get_model(&model_id, &available) {
        Some(m) => Ok(Json(m)),
        None => Err(ApiError::not_found(format!("Model `{model_id}` not found"))),
    }
}

// ============================================================================
// Message Batches API (/v1/messages/batches)
// ============================================================================

async fn post_create_batch(
    State(state): State<AppState>,
    Json(req): Json<BatchCreateRequest>,
) -> Result<Json<BatchResponse>, ApiError> {
    if req.requests.is_empty() {
        return Err(ApiError::invalid_request("`requests` must not be empty"));
    }
    let batch_id = format!("msgbatch_{}", &Uuid::new_v4().simple().to_string()[..24]);
    let mut items = Vec::with_capacity(req.requests.len());
    for item in &req.requests {
        let params_json = serde_json::to_string(&item.params)
            .map_err(|e| ApiError::invalid_request(format!("Invalid batch item params: {e}")))?;
        items.push((item.custom_id.clone(), params_json));
    }

    let batch = state
        .engine
        .store
        .create_batch(&batch_id, &items)
        .map_err(|e| ApiError::internal(format!("Failed to create batch: {e}")))?;

    // Process batch items asynchronously with bounded concurrency
    let engine = state.engine.clone();
    let bid = batch_id.clone();
    tokio::spawn(async move {
        for (custom_id, params_json) in items {
            // Stop if batch was canceled
            if let Ok(Some(b)) = engine.store.get_batch(&bid) {
                if b.cancel_initiated_at.is_some() {
                    break;
                }
            }
            match serde_json::from_str::<MessagesRequest>(&params_json) {
                Ok(mut msg_req) => {
                    msg_req.stream = Some(false);
                    match engine.run_message_non_streaming(msg_req).await {
                        Ok(resp) => {
                            let res = json!({ "type": "succeeded", "message": resp });
                            let _ = engine.store.update_batch_item(
                                &bid,
                                &custom_id,
                                "succeeded",
                                &res.to_string(),
                            );
                        }
                        Err(err) => {
                            let res = json!({
                                "type": "errored",
                                "error": {
                                    "type": "error",
                                    "error": {
                                        "type": err.error_type,
                                        "message": err.message
                                    }
                                }
                            });
                            let _ = engine.store.update_batch_item(
                                &bid,
                                &custom_id,
                                "errored",
                                &res.to_string(),
                            );
                        }
                    }
                }
                Err(e) => {
                    let res = json!({
                        "type": "errored",
                        "error": {
                            "type": "error",
                            "error": { "type": "invalid_request_error", "message": e.to_string() }
                        }
                    });
                    let _ = engine.store.update_batch_item(
                        &bid,
                        &custom_id,
                        "errored",
                        &res.to_string(),
                    );
                }
            }
        }
        let _ = engine.store.finish_batch(&bid);
    });

    Ok(Json(batch))
}

async fn get_list_batches(
    State(state): State<AppState>,
) -> Result<Json<BatchListResponse>, ApiError> {
    let data = state
        .engine
        .store
        .list_batches(50)
        .map_err(|e| ApiError::internal(e.to_string()))?;
    let first_id = data.first().map(|b| b.id.clone());
    let last_id = data.last().map(|b| b.id.clone());
    Ok(Json(BatchListResponse {
        data,
        has_more: false,
        first_id,
        last_id,
    }))
}

async fn get_batch(
    State(state): State<AppState>,
    Path(batch_id): Path<String>,
) -> Result<Json<BatchResponse>, ApiError> {
    match state
        .engine
        .store
        .get_batch(&batch_id)
        .map_err(|e| ApiError::internal(e.to_string()))?
    {
        Some(b) => Ok(Json(b)),
        None => Err(ApiError::not_found(format!("Batch `{batch_id}` not found"))),
    }
}

async fn get_batch_results(
    State(state): State<AppState>,
    Path(batch_id): Path<String>,
) -> Result<Response, ApiError> {
    let batch = state
        .engine
        .store
        .get_batch(&batch_id)
        .map_err(|e| ApiError::internal(e.to_string()))?
        .ok_or_else(|| ApiError::not_found(format!("Batch `{batch_id}` not found")))?;

    if batch.processing_status != "ended" {
        return Err(ApiError::invalid_request(
            "Batch results are only available once processing_status is `ended`",
        ));
    }

    let items = state
        .engine
        .store
        .get_batch_items(&batch_id)
        .map_err(|e| ApiError::internal(e.to_string()))?;

    let mut jsonl = String::new();
    for item in items {
        let result_val: Value = item
            .result_json
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok())
            .unwrap_or_else(|| json!({ "type": item.status }));
        let line = json!({
            "custom_id": item.custom_id,
            "result": result_val,
        });
        jsonl.push_str(&line.to_string());
        jsonl.push('\n');
    }

    Ok((
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/x-jsonl")],
        jsonl,
    )
        .into_response())
}

async fn post_cancel_batch(
    State(state): State<AppState>,
    Path(batch_id): Path<String>,
) -> Result<Json<BatchResponse>, ApiError> {
    match state
        .engine
        .store
        .cancel_batch(&batch_id)
        .map_err(|e| ApiError::internal(e.to_string()))?
    {
        Some(b) => Ok(Json(b)),
        None => Err(ApiError::not_found(format!("Batch `{batch_id}` not found"))),
    }
}

async fn delete_batch(
    State(state): State<AppState>,
    Path(batch_id): Path<String>,
) -> Result<Json<BatchDeleteResponse>, ApiError> {
    let deleted = state
        .engine
        .store
        .delete_batch(&batch_id)
        .map_err(|e| ApiError::internal(e.to_string()))?;
    if !deleted {
        return Err(ApiError::not_found(format!("Batch `{batch_id}` not found")));
    }
    Ok(Json(BatchDeleteResponse {
        id: batch_id,
        kind: "message_batch_deleted".to_string(),
    }))
}

// ============================================================================
// Legacy POST /v1/complete
// ============================================================================

async fn post_legacy_complete(
    State(state): State<AppState>,
    Json(req): Json<LegacyCompleteRequest>,
) -> Result<Response, ApiError> {
    let msg_req = MessagesRequest {
        model: req.model.clone(),
        messages: vec![Message {
            role: "user".to_string(),
            content: MessageContent::Text(req.prompt),
        }],
        max_tokens: req.max_tokens_to_sample,
        system: None,
        stream: Some(false),
        temperature: req.temperature,
        top_p: None,
        top_k: None,
        stop_sequences: req.stop_sequences,
        tools: None,
        tool_choice: None,
        thinking: None,
        output_config: None,
        metadata: None,
        service_tier: None,
    };

    let resp = state.engine.run_message_non_streaming(msg_req).await?;
    let completion = resp
        .content
        .iter()
        .filter_map(|b| match b {
            ResponseContentBlock::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("");

    let stop_reason = match resp.stop_reason {
        Some(StopReason::MaxTokens) => "max_tokens",
        Some(StopReason::StopSequence) => "stop_sequence",
        _ => "stop_sequence",
    }
    .to_string();

    let legacy = LegacyCompleteResponse {
        kind: "completion".to_string(),
        id: format!("compl_{}", &resp.id[4..]),
        completion,
        stop_reason,
        model: req.model,
        stop: resp.stop_sequence,
        log_id: resp.id,
    };

    if req.stream.unwrap_or(false) {
        let data = serde_json::to_string(&legacy).unwrap_or_else(|_| "{}".to_string());
        let s = stream! {
            yield Ok::<Event, Infallible>(Event::default().event("completion").data(data));
        };
        Ok(Sse::new(s).into_response())
    } else {
        Ok((StatusCode::OK, Json(legacy)).into_response())
    }
}

// ============================================================================
// Internal Loopback MCP Endpoint (/_internal/mcp/{token})
// ============================================================================

async fn post_internal_mcp(
    State(state): State<AppState>,
    Path(token): Path<String>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    // Reject requests that came through a non-loopback proxy Host if Host header looks remote
    if let Some(host) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) {
        let host_only = host.split(':').next().unwrap_or("");
        if !matches!(host_only, "127.0.0.1" | "localhost" | "[::1]") {
            warn!(host = %host, "Blocked non-loopback access to internal MCP endpoint");
            return StatusCode::FORBIDDEN.into_response();
        }
    }

    match state.engine.mcp.handle_rpc(&token, body).await {
        Ok(Some(resp)) => (StatusCode::OK, Json(resp)).into_response(),
        Ok(None) => StatusCode::ACCEPTED.into_response(),
        Err(e) => {
            error!(error = %e, "Internal MCP RPC error");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e })),
            )
                .into_response()
        }
    }
}

// ============================================================================
// Health, Readiness & Bridge Management Endpoints
// ============================================================================

async fn get_api_hello() -> StatusCode {
    StatusCode::OK
}

async fn not_found_quiet() -> StatusCode {
    StatusCode::NOT_FOUND
}

async fn get_health(State(state): State<AppState>) -> Json<Value> {
    let agy_alive = state.engine.acp.is_healthy().await;
    Json(json!({
        "status": "ok",
        "service": "agy-bridge",
        "version": env!("CARGO_PKG_VERSION"),
        "agy_alive": agy_alive,
        "agy_restarts": state.engine.acp.restart_count(),
        "uptime_seconds": state.started_at.elapsed().as_secs(),
    }))
}

async fn get_ready(State(state): State<AppState>) -> Response {
    match tokio::time::timeout(Duration::from_secs(10), state.engine.acp.ensure_started()).await {
        Ok(Ok(_)) => (
            StatusCode::OK,
            Json(json!({ "ready": true, "agy_alive": true })),
        )
            .into_response(),
        Ok(Err(e)) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "ready": false, "error": e.to_string() })),
        )
            .into_response(),
        Err(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "ready": false, "error": "Timed out starting agy acp" })),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize, Default)]
struct UsageQuery {
    #[serde(default)]
    refresh: Option<bool>,
    #[serde(default)]
    format: Option<String>,
}

async fn get_usage(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<UsageQuery>,
) -> Result<Response, ApiError> {
    let force_refresh = query.refresh.unwrap_or(false);
    let wants_prom = query
        .format
        .as_deref()
        .map(|f| {
            matches!(
                f.to_ascii_lowercase().as_str(),
                "prometheus" | "prom" | "text"
            )
        })
        .unwrap_or(false)
        || headers
            .get(header::ACCEPT)
            .and_then(|v| v.to_str().ok())
            .map(|a| a.contains("version=0.0.4") || a.contains("application/openmetrics-text"))
            .unwrap_or(false);

    if wants_prom {
        return Ok(render_prometheus_response(&state, force_refresh).await);
    }

    let (snapshot, cached) = state
        .engine
        .usage_cache
        .get(force_refresh)
        .await
        .map_err(|e| {
            ApiError::overloaded(format!("Failed to fetch Antigravity quota usage: {e}"))
        })?;

    let stats = state
        .engine
        .store
        .stats()
        .map_err(|e| ApiError::internal(e.to_string()))?;

    let body = json!({
        "fetched_at": snapshot.fetched_at,
        "cached": cached,
        "cache_ttl_seconds": state.engine.usage_cache.ttl_seconds(),
        "description": snapshot.description,
        "groups": snapshot.groups,
        "buckets": snapshot.buckets,
        "bridge": {
            "uptime_seconds": state.started_at.elapsed().as_secs(),
            "agy_alive": state.engine.acp.is_healthy().await,
            "agy_restarts": state.engine.acp.restart_count(),
            "total_requests": stats.total_requests,
            "cache_hit_sessions": stats.cache_hit_sessions,
            "active_sessions_stored": stats.active_sessions_stored,
            "cache_savings_ratio": stats.cache_savings_ratio,
            "total_input_tokens": stats.total_input_tokens,
            "total_output_tokens": stats.total_output_tokens,
            "total_cached_read_tokens": stats.total_cached_read_tokens,
        }
    });

    Ok((StatusCode::OK, Json(body)).into_response())
}

async fn get_metrics(State(state): State<AppState>, Query(query): Query<UsageQuery>) -> Response {
    render_prometheus_response(&state, query.refresh.unwrap_or(false)).await
}

async fn render_prometheus_response(state: &AppState, force_refresh: bool) -> Response {
    let (quota_opt, scrape_ok) = match state.engine.usage_cache.get(force_refresh).await {
        Ok((snap, _)) => (Some(snap), true),
        Err(e) => {
            warn!(error = %e, "Quota scrape failed during Prometheus metrics export");
            (None, false)
        }
    };
    let stats = state
        .engine
        .store
        .stats()
        .unwrap_or(crate::store::BridgeStats {
            total_requests: 0,
            cache_hit_sessions: 0,
            total_input_tokens: 0,
            total_output_tokens: 0,
            total_cached_read_tokens: 0,
            active_sessions_stored: 0,
            cache_savings_ratio: 0.0,
        });
    let body = crate::usage::render_prometheus_metrics(
        quota_opt.as_ref(),
        scrape_ok,
        &stats,
        state.started_at.elapsed().as_secs(),
        state.engine.acp.is_healthy().await,
        state.engine.acp.restart_count(),
    );
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
        .into_response()
}

async fn get_bridge_stats(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    let stats = state
        .engine
        .store
        .stats()
        .map_err(|e| ApiError::internal(e.to_string()))?;
    Ok(Json(json!({
        "uptime_seconds": state.started_at.elapsed().as_secs(),
        "agy_alive": state.engine.acp.is_healthy().await,
        "agy_restarts": state.engine.acp.restart_count(),
        "stats": stats,
    })))
}

async fn get_bridge_sessions(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    let sessions = state
        .engine
        .store
        .list_sessions(100)
        .map_err(|e| ApiError::internal(e.to_string()))?;
    Ok(Json(json!({ "sessions": sessions })))
}

async fn delete_bridge_session(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    state.engine.acp.close_session(&session_id).await;
    let deleted = state
        .engine
        .store
        .delete_session(&session_id)
        .map_err(|e| ApiError::internal(e.to_string()))?;
    if !deleted {
        return Err(ApiError::not_found(format!(
            "Session `{session_id}` not found"
        )));
    }
    info!(session_id = %session_id, "Deleted bridge session");
    Ok(Json(json!({ "deleted": true, "session_id": session_id })))
}
