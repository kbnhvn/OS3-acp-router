# OS3-acp-router

A fast, single-binary **Linux** LLM router for **rabbit OS3**, written in Rust (`tokio` + `axum` + `rusqlite`).

It exposes an OpenAI-compatible `/v1/chat/completions` API backed by your existing CLI subscriptions — including **persistent ACP (Agent Client Protocol)** daemons for **Antigravity (`agy`)** and **Mistral Vibe (`vibe-acp`)**, alongside **Codex (`codex app-server`)** and **Claude Code (`claude -p`)**.

> Inspired by and adapted from [`Nesbesss/os3-router`](https://github.com/Nesbesss/os3-router) (MIT).
> Rewritten from scratch in Rust for Linux-only, single-account, minimal-overhead operation: no multi-account rotation, no macOS/Windows wrappers, no self-updater, no telemetry, and no polling loops.

---

## Architecture

```text
rabbit OS3 cloud
  └──▶ rabbit-agent (Linux host)
         └──▶ acp-router (127.0.0.1:11435, ~8 MB RSS)
                ├── agy acp           (persistent ACP stdio + 1 warm idle session)
                ├── vibe-acp          (persistent ACP stdio + 1 warm idle session)
                ├── codex app-server  (persistent JSON-RPC stdio)
                └── claude -p         (stream-json CLI per request)
```

---

## Supported Backends

| Backend | Binary / Transport | Lifecycle | Streaming SSE | Native JSON Schema | Notes |
|---|---|---|---|---|---|
| **`agy`** | `agy acp` (ACP stdio) | Persistent daemon + 1 warm idle session | Yes | Prompt-enforced + repair | Dynamic model catalog (e.g. Gemini 4, Claude via Agy) |
| **`vibe`** | `vibe-acp` (ACP stdio) | Persistent daemon + 1 warm idle session | Yes | Prompt-enforced + repair | Dynamic model catalog; avoids ~3.4 s cold start per turn |
| **`codex`** | `codex app-server` | Persistent JSON-RPC daemon | Yes | Yes (`outputSchema`) | Rate limits, optional built-in image generation handover |
| **`claude`** | `claude -p` (`stream-json`) | Per-request process | Buffered | Yes (`--json-schema`) | Lowest input-token overhead (`--tools ""`), rate limits |

> **Terms of service note:** This router invokes the unmodified official CLIs with your own local login. Check each provider's terms of service to ensure this usage is permitted for your plan, and monitor your 5-hour / weekly limits.

---

## Why Rust / Key Optimizations

- **Single stripped binary (~6.5 MB)** with bundled SQLite and an embedded web dashboard (`include_str!`). ~8 MB RSS idle.
- **Persistent daemons + pre-warmed ACP session**: `vibe-acp` (~3.4 s) and `agy acp` (~0.15 s) stay running, plus 1 idle `session/new` (~1 s) is kept warm and refilled in the background. Follow-up turns reuse the same session (`session/prompt` / `session/resume` / `thread/resume`) for prompt caching.
- **Zero polling loops**: Pure `tokio::select!` across stdio JSON-RPC responses, notifications, idle/max deadlines, concurrency permits (1 slot reserved from `background` calls), and client disconnects (`Drop` immediately triggers `session/cancel`, `turn/interrupt`, or `SIGKILL` on the child process group).
- **Zero redundant image decoding**: Base64 data URIs are passed straight through to Agy, Vibe, and Claude; decoded to temporary files only when `codex app-server` requires `localImage` paths.
- **Single-pass `blake3` session hashing**: Hashes computed in `plan()` are reused in `done()`. Session ownership is stored as an explicit `backend` column in SQLite (no filesystem `glob`).
- **In-memory config & single WAL SQLite connection**: `Arc<RwLock<Config>>` (atomic `0600` writes, zero per-request disk reads) and a single SQLite WAL connection initialized once at startup.
- **Isolated CLI profiles** (keeps OS3 in charge of tool calling and prevents leaking personal MCP servers/skills/rules, while cutting input tokens by 31–50%):
  - **`agy`**: `--gemini-dir <home>/agy-gemini` (`0700`) — symlinks only `antigravity-oauth-token`, writes empty `config/mcp_config.json`.
  - **`vibe`**: `VIBE_HOME=<home>/vibe-home` (`0700`) — symlinks only auth files, writes `config.toml` with `disabled_tools = ["*"]`, `disabled_skills = ["*"]`, `disabled_plugins = ["*"]`, `enable_mcp = false`, `enable_subagents = false`, `include_project_context = false`, `managed_shell_tools_enabled = false`.
  - **`codex`**: disables unused built-in features + `-c web_search="disabled"` + minimal `baseInstructions` in `thread/start` and `thread/resume`.
  - **`claude`**: `--tools "" --setting-sources project --strict-mcp-config --disable-slash-commands`.
- **OS3-aware translation & reliability**:
  - Automatic role routing (`chat`, `worker`, `background`) + per-role fallback on rate limit or sign-out.
  - Incremental `ContentStream` SSE emission on `agy`, `vibe`, and `codex` (with a 160-character hold to avoid committing false-unavailable/not-found replies before self-correction).
  - Self-correction retries for `false_unavailable`, `forced_tool`, invalid tool calls, `not_found`, and computer-use verification.
  - Tool-call repair: unescaped JSON backslashes, `node_id` matching, `computer_use` script/action normalization, missing `feed_image` after `capture.py`, and `report_result_files` handover for Codex-generated images.
  - Built-in **`rabbit-agent` watchdog**: inspects `~/.rabbit-agent/runtime/rabbit-agent.status.json` and `logs/agent.log` for dead LLM tunnels and restarts via `~/.rabbit-agent/install.sh` (with cooldown and optional webhook alert).

---

## Requirements

- Linux (`x86_64` or `aarch64`)
- Rust toolchain (`cargo`, `rustc` 1.85+ / edition 2024) + `cc` (for bundled `rusqlite`)
- At least one signed-in CLI installed (`agy`, `vibe-acp`, `codex`, or `claude`)
- Optional: `curl` (only if using watchdog webhooks), `rabbit-agent` (`~/.rabbit-agent`)

---

## Build & Install

```bash
git clone https://github.com/kbnhvn/OS3-acp-router.git
cd OS3-acp-router
cargo build --release
```

The compiled binary is at `target/release/acp-router`.

Check detected CLIs and `rabbit-agent`:

```bash
./target/release/acp-router doctor
```

Print OS3 connection details (generates an API key on first run):

```bash
./target/release/acp-router setup-info
```

Run in the foreground:

```bash
./target/release/acp-router serve
```

### systemd user service

```bash
install -Dm755 target/release/acp-router ~/.local/bin/acp-router
install -Dm644 deploy/acp-router.service ~/.config/systemd/user/acp-router.service
systemctl --user daemon-reload
systemctl --user enable --now acp-router
```

---

## Connecting rabbit OS3

In **rabbit OS3** → **Settings → API keys** → add provider **`local`**:

| Field | Value |
|---|---|
| Device | This Linux machine |
| Endpoint | `http://127.1:11435/v1` *(rabbit rejects `http://localhost` and `http://127.0.0.1`)* |
| Model ID | e.g. `agy/gemini-4-hydrogen` *(overridden when role routing is enabled)* |
| API key | Output of `acp-router key` |
| Context window | `200000` |

Open the embedded dashboard at **`http://127.0.0.1:11435/`** to inspect live daemon status, rate limits, recent requests/events, rotate the API key, or edit per-role models and fallbacks.

---

## Model Routing & Prefixes

Because multiple backends can expose the same model name (for example, `claude-sonnet-5-5` via both `claude` and `agy`), use explicit `backend/` prefixes:

- `agy/gemini-4-hydrogen`, `agy/gemini-4-neon`, `agy/claude-sonnet-5-5`
- `vibe/mistral-5-0-nano`, `vibe/mistral-5-0-flash`, `vibe/mistral-large-4-0`
- `codex/gpt-6-luna`, `codex/gpt-6-sol`
- `claude/claude-haiku-4-5`, `claude/claude-sonnet-5-5`, `claude/claude-opus-5-5`

An optional trailing effort suffix is also supported when specifying a model directly (e.g. `agy/gemini-4-hydrogen-low`, `codex/gpt-6-sol-xhigh`).

Default roles (editable in the dashboard or `~/.acp-router/config.json`):

| Role | Used for | Default |
|---|---|---|
| `chat` | Main orchestrator chat | `agy/gemini-4-hydrogen` · `medium` |
| `worker` | Background task workers | `agy/gemini-4-neon` · `medium` |
| `background` | Memory/fact extraction, reviews | `vibe/mistral-5-0-nano` · `low` |

---

## CLI Commands

```text
acp-router serve              Run HTTP server + persistent daemons + watchdog
acp-router status             Print rabbit-agent, backend paths, and latest limits
acp-router doctor             Check installed CLIs (with versions) and rabbit-agent
acp-router key [--rotate]     Print or rotate the API key
acp-router setup-info         Print values to paste into rabbit OS3
acp-router --version          Print version
```

---

## Configuration

Stored in `~/.acp-router/config.json` (mode `0600`).
Override the home directory with `ACP_ROUTER_HOME`, and individual keys with `ACP_ROUTER_<KEY>`:

| Key | Default | Description |
|---|---|---|
| `port` | `11435` | HTTP listen port |
| `bind` | `127.0.0.1` | Bind address (`0.0.0.0` for remote access) |
| `api_key` | *(auto)* | Bearer token for `/v1/*` and remote dashboard login |
| `model` | `agy/gemini-4-hydrogen` | Default model when `role_routing` is `false` |
| `effort` | `medium` | Default reasoning effort |
| `role_routing` | `true` | Route `chat` / `worker` / `background` separately |
| `roles` | *(see above)* | Per-role `{ model, effort, backend? }` |
| `fallback` | `{}` | Per-role fallback `{ model, effort, backend? }` used on limit/sign-out |
| `prewarm` | `true` | Start configured persistent daemons and warm ACP sessions on boot |
| `stream_chat` | `true` | Stream text chunks over SSE on `agy`, `vibe`, and `codex` |
| `max_concurrency` | `4` | Concurrent backend calls (1 slot reserved from `background`) |
| `max_images` | `2` | Newest screenshots attached per turn |
| `hang_idle_s` | `90` | Base idle timeout (scaled up for higher effort / `background`) |
| `hang_max_s` | `600` | Hard wall-clock timeout per backend call |
| `codex_images` | `true` | Let Codex generate/edit images instead of OS3's `image_generate` |
| `compact_tokens` | `0` | Optional Codex `model_auto_compact_token_limit` |
| `watchdog` | `true` | Monitor `rabbit-agent` tunnel health |
| `restart_agent` | `true` | Allow watchdog to restart a stuck `rabbit-agent` |
| `webhook` | `""` | Optional `http(s)://` URL for watchdog alerts (e.g. ntfy) |
| `captures` | `false` | Save full request/prompt/response bodies under `captures/` |
| `retention_days` | `7` | SQLite history retention |
| `*_bin` | `""` | Explicit binary overrides (`agy_bin`, `vibe_bin`, `codex_bin`, `claude_bin`) |

---

## HTTP Endpoints

- `POST /v1/chat/completions` (and `/chat/completions`) — OpenAI-compatible chat/tool-calling (JSON + SSE), requires `Authorization: Bearer <api_key>`, 64 MB body limit.
- `GET /v1/models` (and `/models`) — Combined static + dynamically discovered models.
- `GET /health` (and `/v1`) — Liveness + backend status (`?ready=1` for lightweight check).
- `GET /` — Embedded dashboard (loopback only, or authenticated via cookie/Bearer).
- `GET /login?key=<api_key>` — Sets `HttpOnly; SameSite=Strict` session cookie for remote dashboard access.
- `GET/POST /api/*` — Dashboard JSON API (`status`, `models`, `usage`, `requests`, `events`, `doctor`, `config`, `key/rotate`, `agent/restart`, `prewarm`). `POST` requires `X-ACP-Router: 1`.

---

## Security & Privacy

- Listens on `127.0.0.1` by default; `config.json` is written with mode `0600`; isolated CLI profile directories (`agy-gemini`, `vibe-home`) use mode `0700`.
- Constant-time API key comparison (`subtle::ConstantTimeEq`).
- Loopback UI access verifies both peer IP and `Host` header (DNS rebinding protection, allowing short loopback `127.1`).
- `POST /api/*` enforces the custom `X-ACP-Router: 1` header (CSRF protection; CORS does not expose cross-origin reads or allow that header).
- All SQLite queries are parameterized; request bodies/screenshots are **not** stored unless `captures: true`.
- Webhook URLs are restricted to `http://` / `https://` and passed after `--` to `curl` with no shell interpolation.
- ACP agent permission requests (`session/request_permission`) and client RPCs (`fs/*`, `terminal/*`) are rejected immediately (`cancelled` / `-32601`).
- Zero router telemetry (`agy` is started with `--disable-telemetry`). Note: upstream `vibe-acp` may emit its own Sentry shutdown flush if enabled by Mistral Vibe.
- **Remote access caveat:** `/login?key=...` passes the API key in a query string over HTTP (standard for local/LAN usage); prefer SSH port forwarding or a TLS reverse proxy if exposing beyond localhost. Also note that `POST /api/config` allows updating `*_bin` executable paths for local/authenticated users.

---

## License & Credits

MIT License — see [LICENSE](LICENSE).

Original OS3 protocol translation, tool-repair heuristics, prompt nudges, and `rabbit-agent` watchdog design from [`Nesbesss/os3-router`](https://github.com/Nesbesss/os3-router) (`Copyright (c) 2026 Nesbesss`).
