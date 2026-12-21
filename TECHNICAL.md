# agy-bridge

Anthropic Claude API–compatible HTTP server written in **100% Rust** that proxies requests to the **Google Antigravity CLI (`agy`)** via its native Agent Client Protocol (`agy acp`), designed as a reliable, token-efficient daily driver for Claude Desktop, Claude Code, Anthropic SDKs, and custom clients.

## Key Features

- **Zero-Drop Reliability & Crash Recovery**: Supervises a warm `agy acp` subprocess over multiplexed JSON-RPC stdio, sends periodic SSE `ping` keepalives, immediately cancels turns (`session/cancel`) if an HTTP client disconnects, and auto-restarts + transparently resumes persisted sessions (`session/resume`) on crashes or restarts.
- **Massive Token & Latency Savings**:
  - Tracks canonical conversation prefix hashes in **SQLite** (ignoring volatile `cache_control` markers and trailing assistant whitespace).
  - On follow-up turns, sends **only the new delta message** to the warm ACP session instead of re-sending full conversation history — achieving **75–95%+ KV-cache hits** (`cache_read_input_tokens`) and sub-second TTFT.
  - Launches `agy acp --include-default-customizations=false` in an isolated empty workspace so built-in skills/rules/repo files don't inflate token counts.
  - Pure API mode by default (`AGY_BRIDGE_ALLOW_BUILTIN_TOOLS=false`) auto-denies built-in host filesystem/shell/browser tool calls.
- **Full Anthropic Claude API Coverage**:
  - `POST /v1/messages` (streaming SSE + non-streaming JSON)
  - `POST /v1/messages/count_tokens`
  - `GET /v1/models` & `GET /v1/models/{model_id}`
  - `POST/GET/DELETE /v1/messages/batches`, `GET /v1/messages/batches/{id}/results`, `POST /v1/messages/batches/{id}/cancel`
  - `POST /v1/complete` (legacy completions)
  - `GET /health`, `GET /ready`, `GET /usage` (JSON + `?format=prometheus`), `GET /metrics` (Prometheus), `GET /v1/bridge/stats`, `GET/DELETE /v1/bridge/sessions`
- **All Anthropic Features Supported**:
  - **Multimodal Vision**: Base64 and remote URL `image` blocks (`png`, `jpeg`, `webp`, `gif`) passed natively via ACP.
  - **Documents**: PDF (`application/pdf` base64/URL), plain text, and nested content `document` blocks passed via ACP embedded resources.
  - **Extended Thinking**: `thinking: { type: "enabled", budget_tokens }` / `adaptive` and `output_config.effort` mapped to ACP `thought_level` and streamed as `thinking_delta` + `signature_delta`.
  - **Native Tool Use (`tool_use` / `tool_result`) & Web Search**: Embeds a loopback Streamable HTTP MCP server (`/_internal/mcp/{token}`) directly inside `agy-bridge`. When `agy` calls a client tool, `agy-bridge` suspends the MCP call, returns an Anthropic `tool_use` block (`stop_reason: "tool_use"`), and seamlessly resumes the exact in-flight turn when the client posts back `tool_result` (supporting parallel tool calls and images in `tool_result`). Anthropic server-side web tools (`web_search_20250305` / `web_fetch_*`) are routed directly to `agy`'s built-in read-only `search_web` / `read_url_content` tools.
  - **Rate-Limit Detection & Diagnostic Headers**: Detects upstream `agy` `429` / `RESOURCE_EXHAUSTED` quota errors (both JSON-RPC errors and plain-text transport errors) and surfaces standard Anthropic `rate_limit_error` responses (`HTTP 429` + `Retry-After` + `x-agy-rate-limited: true` on non-streaming, or SSE `event: error` on streaming) without polluting SQLite session history. Every `/v1/messages` response includes `x-agy-model`, `x-agy-session-id`, and `x-agy-session-reused`.
  - **Real-time `stop_sequences` & `max_tokens`**: UTF-8–safe streaming stop-sequence filter and output token enforcement.

## Architecture

```text
Claude Desktop / Claude Code / Anthropic SDK
          │  HTTP/SSE (Anthropic Messages API)
          ▼
┌──────────────────────────────────────────────────────────┐
│                     agy-bridge (Rust)                    │
│  ┌──────────────┐  ┌─────────────────┐  ┌─────────────┐  │
│  │ Axum Router  │─▶│  BridgeEngine   │─▶│ SQLite Store│  │
│  │ SSE / Auth   │  │ Prefix Matcher  │  │ History/DB  │  │
│  └──────────────┘  └────────┬────────┘  └─────────────┘  │
│                             │                            │
│  ┌──────────────────────┐   │   ┌─────────────────────┐  │
│  │ Internal Loopback    │◀──┼──▶│   AcpSupervisor     │  │
│  │ HTTP MCP Server      │   │   │ Crash Auto-Recovery │  │
│  │ (tool_use suspender) │   │   │ Permission Gate     │  │
│  └──────────▲───────────┘   │   └──────────┬──────────┘  │
└─────────────┼───────────────┼──────────────┼─────────────┘
              │ HTTP MCP      │ JSON-RPC stdio
              └───────────────┴──────────────▼
                        agy acp --stdio
```

## Quick Start (Native)

### Prerequisites

1. Install [Antigravity CLI (`agy`)](https://antigravity.google/docs/getting-started):
   ```bash
   curl -fsSL https://antigravity.google/cli/install.sh | bash
   agy   # sign in once interactively
   ```
2. Build and run `agy-bridge`:
   ```bash
   cargo build --release
   ./target/release/agy-bridge
   ```

The server listens on `http://127.0.0.1:8080` by default.

## Quick Start (Docker)

```bash
# Pull prebuilt multi-arch image from GHCR (or build locally)
docker compose up -d --build
```

If you haven't signed in inside the mounted `~/.gemini` volume yet:

```bash
docker compose exec -it agy-bridge agy acp --login
```

Or pass `GEMINI_API_KEY` (with `{"modelProvider": "gemini"}` in `~/.gemini/antigravity-cli/settings.json`).

## Connecting Clients

### Claude Code

```bash
export ANTHROPIC_BASE_URL=http://127.0.0.1:8080
export ANTHROPIC_API_KEY=local-agy-bridge
claude
```

### Anthropic SDK (TypeScript / Python / curl)

```bash
curl -s http://127.0.0.1:8080/v1/messages \
  -H "content-type: application/json" \
  -H "x-api-key: local-agy-bridge" \
  -H "anthropic-version: 2023-06-01" \
  -d '{
    "model": "claude-sonnet-4-6",
    "max_tokens": 1024,
    "stream": true,
    "messages": [{"role": "user", "content": "Hello!"}]
  }'
```

### Claude Desktop / Third-Party Anthropic Clients

In Claude Desktop, enable Developer Mode (`Help → Troubleshooting → Enable Developer Mode`), open `Developer → Configure Third-Party Inference…`, choose `Gateway`, set `Gateway base URL` to `http://127.0.0.1:8080` (without `/v1`), set any static API key (or match `AGY_BRIDGE_API_KEY`), leave `Models` empty, and click `Apply Changes` → `Save & Restart`. For other third-party clients, point the Anthropic Base URL to `http://127.0.0.1:8080` (or `http://127.0.0.1:8080/v1` if the client appends `/messages`).

## Model Mapping

By default (`AGY_BRIDGE_ALL_MODELS=false`), `GET /v1/models` returns a clean, compact list of only the latest models — no legacy Claude versions and no `-low/-medium/-high/-xhigh` spam:

- **Claude (latest)**: `claude-fable-5-2`, `claude-opus-5-5`, `claude-sonnet-5-5`, `claude-haiku-5-5`
- **Google / Antigravity**: `claude-gemini-4-neon`, `claude-gemini-4-carbon`, `claude-gemini-helium`, `claude-gemini-4-hydrogen`, `claude-agy-orchestrator` (prefixed with `claude-` so Claude Desktop's picker displays them cleanly)

Set `AGY_BRIDGE_ALL_MODELS=true` to expose every raw `agy` variant and legacy Claude alias in `GET /v1/models`. Legacy aliases and exact `agy` slugs are always accepted on `POST /v1/messages` regardless of this setting.

| Requested Model | Default `agy` Target |
| --- | --- |
| `claude-fable-*` | `claude-opus-5-5-high` (or native `claude-fable-*` when available) |
| `claude-opus-*` | `claude-opus-5-5-high` (or `-medium`/`-low` via `thinking`/`effort`) |
| `claude-sonnet-*` | `claude-sonnet-5-5-medium` (or `-high` when `thinking` enabled) |
| `claude-haiku-*` | `gemini-4-carbon-low` (fast & low token cost) |
| `claude-agy-orchestrator` | `gemini-pro-orchestrator-neon` (kept as its own separate model) |
| `gemini-4-neon` / `carbon` / `gemini-helium` / `hydrogen` | Best matching effort variant (controlled by `thinking` / `effort`) |

Override any model or tier (`fable`, `opus`, `sonnet`, `haiku`) via `AGY_BRIDGE_MODEL_MAP` in `.env` (auto-loaded on startup) or environment variables. Base family targets follow the client's `thinking`/`effort` level, while targets with an explicit suffix (e.g. `-low`) remain pinned:

```bash
# Example: Carbon -> Fable, Neon -> Opus, Helium -> Sonnet, Hydrogen Low -> Haiku
# (Orchestrator remains available separately as `claude-agy-orchestrator`)
AGY_BRIDGE_MODEL_MAP='{"fable":"gemini-4-carbon","opus":"gemini-4-neon","sonnet":"gemini-helium","haiku":"gemini-4-hydrogen-low"}'
```

## Configuration

See [`.env.example`](.env.example) for all environment variables (`AGY_BRIDGE_HOST`, `AGY_BRIDGE_PORT`, `AGY_BRIDGE_API_KEY`, `AGY_BRIDGE_PROXY`, `AGY_BRIDGE_NO_PROXY`, `AGY_BRIDGE_DATA_DIR`, `AGY_BRIDGE_MODEL_MAP`, `AGY_BRIDGE_ALLOW_BUILTIN_TOOLS`, `AGY_BRIDGE_SESSION_IDLE_SECS`, `AGY_BRIDGE_SSE_PING_SECS`, etc.). Setting `AGY_BRIDGE_PROXY` (e.g. `http://127.0.0.1:7890` or `socks5://user:pass@host:1080`) injects `HTTP_PROXY`/`HTTPS_PROXY`/`ALL_PROXY` into spawned `agy acp` and `agy usage` subprocesses while automatically keeping `127.0.0.1,localhost,::1` in `NO_PROXY` so internal loopback MCP calls are never proxied.

## Testing

```bash
# Format & lint
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings

# Unit + mock-ACP integration tests (fast, no credentials needed)
cargo build --example mock_acp
cargo test -- --nocapture

# Live end-to-end test against real authenticated `agy` CLI
cargo test --test live_agy -- --ignored --nocapture
```

## Releases & Update Check

- **Automated Releases**: Include `!release: patch`, `!release: minor`, or `!release: major` in a commit message pushed to `main` (or trigger `Build & Release` via `workflow_dispatch`). Starting from `0.0.0`, CI automatically computes the next semver version, updates `Cargo.toml`/`Cargo.lock`, tags `vX.Y.Z`, builds Linux, macOS, and Windows binaries plus multi-arch Docker images (`ghcr.io/zxcloli666/agy-bridge`), and publishes a GitHub Release with `SHA256SUMS.txt`.
- **Startup Update Check**: On boot, `agy-bridge` checks GitHub Releases asynchronously (4s timeout, non-fatal if offline) and logs a notice if a newer version is available. Set `AGY_BRIDGE_CHECK_UPDATES=false` to disable.

## License

MIT — see [LICENSE](LICENSE).
