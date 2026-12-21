<div align="center">

# agy-bridge

**Keep Claude Desktop & Claude Code. Run them on Google Antigravity (`agy`).**

*Anthropic banned your account again? Don't give up Claude Desktop or Claude Code — point them at a local Rust bridge backed by your own Google Antigravity CLI.*

[![CI](https://github.com/zxcloli666/agy-bridge/actions/workflows/ci.yml/badge.svg)](https://github.com/zxcloli666/agy-bridge/actions/workflows/ci.yml)
[![Build & Release](https://github.com/zxcloli666/agy-bridge/actions/workflows/release.yml/badge.svg)](https://github.com/zxcloli666/agy-bridge/actions/workflows/release.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/written%20in-100%25%20Rust-orange.svg)](Cargo.toml)
[![Docker](https://img.shields.io/badge/docker-ghcr.io-2496ED.svg)](https://github.com/zxcloli666/agy-bridge/pkgs/container/agy-bridge)

**English** · [**Русский**](README.ru.md)

[Why this exists](#why-this-exists) · [Quick Start (60s)](#quick-start-in-60-seconds) · [Claude Desktop](#use-with-claude-desktop-no-anthropic-account-needed) · [Claude Code](#use-with-claude-code) · [API & VPS Guide](API.md) · [Model Routing](#custom-model-routing) · [FAQ](#faq) · [Technical Docs](TECHNICAL.md)

</div>

---

## Why this exists

If you've ever been hit with an **Anthropic account ban**, you know the cycle:

1. You wake up to *"Your account has been disabled."*
2. You spin up a fresh account, add a new card, pay again — **banned again** a few days later.
3. You try switching to a plain web chat or another editor, and immediately realize you can't live without **Claude Desktop** and **Claude Code** — the diff view, rewind, compact, subagents, Bash/Read/Edit tools, MCP, and extended thinking.

Meanwhile, **Google Antigravity (`agy`)** gives you rock-solid access to **Gemini 4** (`Neon`, `Carbon`, `Helium`, `Hydrogen`, `Orchestrator`) and **Claude** models without random account bans, with generous context and local CLI authentication.

**`agy-bridge` connects the two in 60 seconds.**

```text
  Claude Desktop / Claude Code / Any Anthropic Client
                         │
                         ▼  http://127.0.0.1:8080/v1/messages
               ┌───────────────────┐
               │    agy-bridge     │  100% local · single Rust binary
               └─────────┬─────────┘
                         │  native persistent session (not one-shot CLI!)
                         ▼
               Google Antigravity (agy)
```

No shady third-party API resellers. No data passing through random servers. Just your own machine, your own Google Antigravity login, and the Claude apps you already love.

---

## What actually works

Most quick-and-dirty Claude API proxies break the moment you open a real coding session. `agy-bridge` is built as a **daily driver**:

| Feature | Status | Why it matters |
| --- | --- | --- |
| **Claude Desktop & Claude Code** | Supported | Works as a native custom Anthropic API / Third-Party Provider |
| **Native Tool Use & MCP** | Supported | `Bash`, `Read`, `Edit`, `Write`, `ToolSearch`, subagents, and parallel tool calls |
| **Live Web Search & Fetch** | Supported | `WebSearch` & `WebFetch` run directly via Antigravity's built-in search |
| **Extended Thinking & Effort** | Supported | Streams live thinking blocks and respects Claude Desktop's `Low / Medium / High / Max` effort |
| **Images & PDFs** | Supported | Drop screenshots, diagrams, and PDF documents straight into chat |
| **Rewind & Compact** | Supported | Rewinding a conversation or compacting history works without hanging |
| **Prompt Caching (80–95%+ hits)** | Supported | Sends only your new message on follow-up turns instead of re-sending the entire chat |
| **Zero History Clutter** | Supported | Keeps bridge sessions isolated so your personal `agy /resume` stays clean |
| **Zero Cloud Middlemen** | Supported | 100% local Rust binary — low RAM, sub-second overhead, auto-recovers on crash |

> Looking for architecture details, ACP protocol internals, SQLite session caching, API endpoints, or tests? Read **[TECHNICAL.md](TECHNICAL.md)**.

---

## Quick Start in 60 Seconds

### 1. Install & sign in to Google Antigravity CLI (`agy`)

```bash
curl -fsSL https://antigravity.google/cli/install.sh | bash
agy   # sign in with your Google account once
```

### 2. Run `agy-bridge`

**Option A — Prebuilt binary (macOS / Linux / Windows):**

Download the latest archive for your OS from [GitHub Releases](https://github.com/zxcloli666/agy-bridge/releases/latest), unpack it, and run `agy-bridge` (or `agy-bridge.exe` on Windows).

Or build from source:

```bash
git clone https://github.com/zxcloli666/agy-bridge.git
cd agy-bridge
cargo build --release
./target/release/agy-bridge
```

**Option B — Docker (multi-arch `amd64` / `arm64`):**

```bash
git clone https://github.com/zxcloli666/agy-bridge.git
cd agy-bridge
docker compose up -d
```

That's it. Your local Anthropic-compatible API is now live at **`http://127.0.0.1:8080`**.

---

## Use with Claude Desktop (No Anthropic Account Needed)

Run the **Code** and **Cowork** tabs inside **Claude Desktop** (macOS 14+ and Windows 10/11) via its built-in **Gateway / Third-Party Inference** mode — no Claude subscription or Anthropic login required:

1. **Install Claude Desktop and stop at the login screen**
   Download from [claude.com/download](https://claude.com/download) and launch it. Do **not** sign in or create an Anthropic account.
2. **Enable Developer Mode**
   - **macOS**: Menu bar → `Help` → `Troubleshooting` → `Enable Developer Mode`
   - **Windows**: Top-left menu (`☰`) → `Help` → `Troubleshooting` → `Enable Developer Mode`

   The app will restart and show a new **Developer** menu.
3. **Open Third-Party Inference settings**
   Go to `Developer` → `Configure Third-Party Inference…`, select **Gateway**, and fill in **Connection** exactly like this (**no `/v1` suffix**):

   ```text
   Inference provider:   Gateway
   Gateway base URL:     http://127.0.0.1:8080
   Gateway API key:      local-agy-bridge
   Credential kind:      Static API key
   Gateway auth scheme:  x-api-key   (Bearer also works)
   ```

   *(If you set `AGY_BRIDGE_API_KEY` in `.env`, paste that value as `Gateway API key`.)*
4. **Leave `Models` empty**
   Claude Desktop automatically fetches `http://127.0.0.1:8080/v1/models` and populates the model picker (`Fable 5.2`, `Opus 5.5`, `Sonnet 5.5`, `Haiku 5.5`, `Gemini 4`, and `Antigravity Orchestrator`).
5. **Apply, restart, and launch in Gateway mode**
   Click **Apply Changes** → **Save & Restart**. On the start screen, choose your configured **inference provider** (not the Anthropic login), open the **Code** tab, pick a local folder, and send a message.

<details>
<summary><strong>Claude Desktop troubleshooting</strong></summary>

- **Still seeing the normal Anthropic sign-in screen?** Fully quit Claude Desktop (`Cmd+Q` on macOS, Task Manager on Windows) and reopen it.
- **`"Gateway was unreachable"`**: Confirm `agy-bridge` is running (`curl http://127.0.0.1:8080/health`) and check that `Gateway base URL` is exactly `http://127.0.0.1:8080` (no `/v1`).
- **`"Error 403: Forbidden"`**: You picked the standard Anthropic login flow — restart and choose your configured Gateway provider instead.
- **Note**: Claude Desktop ignores `ANTHROPIC_BASE_URL` and `~/.claude/settings.json` — those are only for the `claude` CLI.
- **Logs**: `~/Library/Logs/Claude-3p/main.log` (macOS) or `%LOCALAPPDATA%\Claude-3p\Logs\main.log` (Windows).

</details>

---

## Use with Claude Code

Use **Claude Code without an Anthropic account** in any terminal:

```bash
export ANTHROPIC_BASE_URL=http://127.0.0.1:8080
export ANTHROPIC_API_KEY=local-agy-bridge
claude
```

Add those two `export` lines to `~/.zshrc` or `~/.bashrc` to make it permanent.

Works identically with **Anthropic TypeScript / Python SDKs**, **Cursor**, **Cline**, **Roo Code**, or any tool that accepts `ANTHROPIC_BASE_URL`.

---

## Custom Model Routing

Want Claude Desktop's **Fable / Opus / Sonnet / Haiku** slots to route straight to your favorite **Gemini 4** models while keeping **Antigravity Orchestrator** as its own option?

Copy `.env.example` to `.env` — `agy-bridge` loads `.env` automatically on startup:

```env
# Carbon -> Fable, Neon -> Opus, Helium -> Sonnet, Hydrogen Low -> Haiku
# (Antigravity Orchestrator stays available as its own separate model)
AGY_BRIDGE_MODEL_MAP={"fable":"gemini-4-carbon","opus":"gemini-4-neon","sonnet":"gemini-helium","haiku":"gemini-4-hydrogen-low"}
AGY_BRIDGE_DEFAULT_MODEL=gemini-helium-medium
```

| Model selected in Claude UI | Actual backend model | Effort behavior |
| --- | --- | --- |
| **Fable 5.2** | `gemini-4-carbon` | Follows your Effort / Thinking slider |
| **Opus 5.5** | `gemini-4-neon` | Follows your Effort / Thinking slider |
| **Sonnet 5.5** | `gemini-helium` | Follows your Effort / Thinking slider |
| **Haiku 5.5** | `gemini-4-hydrogen-low` | Always pinned to `low` for fast background tasks |
| **Antigravity Orchestrator** | `gemini-pro-orchestrator-neon` | Dedicated orchestrator model |

Need all raw model variants and legacy Claude aliases in the picker? Set `AGY_BRIDGE_ALL_MODELS=true` in `.env`. See [`.env.example`](.env.example) for every option.

---

## FAQ

<details>
<summary><strong>Does this require an Anthropic account or Anthropic API key?</strong></summary>

No. Every request is fulfilled locally through your authenticated Google Antigravity CLI (`agy`). Claude Desktop and Claude Code just talk to `http://127.0.0.1:8080` using the standard Anthropic Messages API format.

</details>

<details>
<summary><strong>Why is it so much cheaper on tokens than basic CLI wrappers?</strong></summary>

Basic wrappers spawn a fresh CLI process on every message and re-send your entire conversation history every single turn. `agy-bridge` keeps warm persistent sessions and tracks conversation history locally, sending **only the new message** on follow-up turns — giving you 80–95%+ prompt cache hits and fast responses.

</details>

<details>
<summary><strong>Can I use Gemini 4 models inside Claude Code and Claude Desktop?</strong></summary>

Yes. Gemini 4 (`Neon`, `Carbon`, `Helium`, `Hydrogen`) and `Antigravity Orchestrator` appear right in the model picker, and you can also map Claude's Fable / Opus / Sonnet / Haiku tiers to any Gemini 4 model via `AGY_BRIDGE_MODEL_MAP` in `.env`.

</details>

<details>
<summary><strong>Will this clutter my personal <code>agy /resume</code> sessions?</strong></summary>

No. By default `agy-bridge` uses an isolated app data directory (`AGY_BRIDGE_APP_DATA_DIR=agy-bridge`), so your bridge traffic stays completely separate from your personal `agy` terminal sessions.

</details>

<details>
<summary><strong>Is my code or chat sent to any third-party proxy server?</strong></summary>

Never. `agy-bridge` runs 100% locally on `127.0.0.1` and talks directly to the `agy` binary on your machine.

</details>

---

## Documentation & License

- **API & Self-Hosting (Docker / VPS / SDKs / 429 handling)**: [API.md](API.md)
- **Architecture, ACP internals, MCP tool bridge & benchmarks**: [TECHNICAL.md](TECHNICAL.md)
- **Configuration reference**: [.env.example](.env.example)
- **License**: [MIT](LICENSE)
