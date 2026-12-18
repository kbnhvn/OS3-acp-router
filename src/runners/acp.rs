use parking_lot::Mutex as SyncMutex;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{Mutex as AsyncMutex, mpsc, oneshot};
use tokio::time::Instant;
use tracing::{debug, info, warn};

use crate::config::{Config, VERSION, expand_tilde};
use crate::roles::{ModelCatalog, backend_binary};
use crate::types::{Backend, ModelInfo, RunnerError, Usage};

use super::{RunRequest, RunResult, idle_limit, kill_process_group, raise_fd_limit};

const VIBE_ISOLATED_CONFIG: &str = r#"disabled_tools = ["*"]
disabled_skills = ["*"]
disabled_plugins = ["*"]
enable_mcp = false
enable_subagents = false
include_project_context = false
managed_shell_tools_enabled = false
"#;

fn ensure_symlink(src: &Path, dst: &Path) {
    if !src.exists() {
        return;
    }
    if let Ok(target) = fs::read_link(dst) {
        if target == src {
            return;
        }
    }
    if fs::symlink_metadata(dst).is_ok() {
        let _ = fs::remove_file(dst);
    }
    if let Err(e) = symlink(src, dst) {
        warn!(src = %src.display(), dst = %dst.display(), "symlink failed: {e}");
    }
}

/// Prepare an isolated CLI profile directory inside `<router_home>` that links ONLY the user's
/// auth files, stripping personal MCP servers, skills, rules, and built-in tools.
fn prepare_isolated_profile(backend: Backend, router_home: &Path) -> (Vec<String>, Vec<(String, String)>) {
    match backend {
        Backend::Agy => {
            let gdir = router_home.join("agy-gemini");
            let cli_dir = gdir.join("antigravity-cli");
            let cfg_dir = gdir.join("config");
            let _ = fs::create_dir_all(&cli_dir);
            let _ = fs::create_dir_all(&cfg_dir);
            let _ = fs::set_permissions(&gdir, fs::Permissions::from_mode(0o700));
            let src_token = expand_tilde("~/.gemini/antigravity-cli/antigravity-oauth-token");
            ensure_symlink(&src_token, &cli_dir.join("antigravity-oauth-token"));
            let mcp_path = cfg_dir.join("mcp_config.json");
            if fs::read_to_string(&mcp_path).ok().as_deref() != Some("{}") {
                let _ = fs::write(&mcp_path, "{}");
            }
            (
                vec!["--gemini-dir".into(), gdir.to_string_lossy().to_string()],
                Vec::new(),
            )
        }
        Backend::Vibe => {
            let vdir = router_home.join("vibe-home");
            let _ = fs::create_dir_all(&vdir);
            let _ = fs::set_permissions(&vdir, fs::Permissions::from_mode(0o700));
            let src_vibe = std::env::var("VIBE_HOME")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .map(|s| expand_tilde(s.trim()))
                .unwrap_or_else(|| expand_tilde("~/.vibe"));
            for name in [
                ".env",
                "auth_mechanism.json",
                "whoami_cache.json",
                "model_catalog_cache.json",
                "cache.toml",
            ] {
                ensure_symlink(&src_vibe.join(name), &vdir.join(name));
            }
            let cfg_path = vdir.join("config.toml");
            if fs::read_to_string(&cfg_path).ok().as_deref() != Some(VIBE_ISOLATED_CONFIG) {
                let _ = fs::write(&cfg_path, VIBE_ISOLATED_CONFIG);
            }
            (
                Vec::new(),
                vec![("VIBE_HOME".into(), vdir.to_string_lossy().to_string())],
            )
        }
        _ => (Vec::new(), Vec::new()),
    }
}

struct AcpCaps {
    resume: bool,
    load: bool,
    close: bool,
}

struct ConfigMeta {
    model_id: String,
    thought_id: Option<String>,
    /// Available mode to prefer when disabling unattended tool execution ("ask" or "default").
    safe_mode_id: Option<(String, String)>,
}

struct AcpSessionInfo {
    session_id: String,
}

struct AcpClient {
    backend: Backend,
    bin_path: PathBuf,
    pid: u32,
    alive: Arc<AtomicBool>,
    next_id: AtomicU64,
    stdin: AsyncMutex<ChildStdin>,
    pending: Arc<SyncMutex<HashMap<u64, oneshot::Sender<Value>>>>,
    subs: Arc<SyncMutex<HashMap<String, mpsc::UnboundedSender<Value>>>>,
    loaded: SyncMutex<HashSet<String>>,
    session_cfg: SyncMutex<HashMap<String, (String, String)>>,
    caps: SyncMutex<AcpCaps>,
    config_meta: SyncMutex<Option<ConfigMeta>>,
    warm: SyncMutex<Option<AcpSessionInfo>>,
    work_dir: PathBuf,
    catalog: ModelCatalog,
    _child: AsyncMutex<Child>,
}

impl AcpClient {
    async fn spawn(
        backend: Backend,
        bin_path: PathBuf,
        args: &[String],
        work_dir: PathBuf,
        catalog: ModelCatalog,
    ) -> Result<Arc<Self>, RunnerError> {
        let _ = std::fs::create_dir_all(&work_dir);
        raise_fd_limit(10240);

        let router_home = work_dir.parent().unwrap_or(&work_dir);
        let (iso_args, iso_env) = prepare_isolated_profile(backend, router_home);

        let mut cmd = Command::new(&bin_path);
        cmd.args(args)
            .args(&iso_args)
            .envs(iso_env)
            .current_dir(&work_dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        unsafe {
            cmd.pre_exec(|| {
                libc::setsid();
                Ok(())
            });
        }
        // Ensure sibling binaries (e.g. node/uv) remain reachable
        if let Some(parent) = bin_path.parent() {
            let cur_path = std::env::var("PATH").unwrap_or_default();
            cmd.env("PATH", format!("{}:{}", parent.display(), cur_path));
        }

        let mut child = cmd
            .spawn()
            .map_err(|e| RunnerError::Other(format!("spawn {} ({}): {e}", backend, bin_path.display())))?;
        let pid = child.id().unwrap_or(0);
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| RunnerError::Other(format!("{backend}: missing stdin")))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| RunnerError::Other(format!("{backend}: missing stdout")))?;
        let stderr = child.stderr.take();

        let alive = Arc::new(AtomicBool::new(true));
        let pending: Arc<SyncMutex<HashMap<u64, oneshot::Sender<Value>>>> =
            Arc::new(SyncMutex::new(HashMap::new()));
        let subs: Arc<SyncMutex<HashMap<String, mpsc::UnboundedSender<Value>>>> =
            Arc::new(SyncMutex::new(HashMap::new()));

        let client = Arc::new(Self {
            backend,
            bin_path,
            pid,
            alive: alive.clone(),
            next_id: AtomicU64::new(1),
            stdin: AsyncMutex::new(stdin),
            pending: pending.clone(),
            subs: subs.clone(),
            loaded: SyncMutex::new(HashSet::new()),
            session_cfg: SyncMutex::new(HashMap::new()),
            caps: SyncMutex::new(AcpCaps {
                resume: false,
                load: false,
                close: false,
            }),
            config_meta: SyncMutex::new(None),
            warm: SyncMutex::new(None),
            work_dir,
            catalog,
            _child: AsyncMutex::new(child),
        });

        // Drain stderr so the child can never block on a full pipe.
        if let Some(se) = stderr {
            let b = backend;
            tokio::spawn(async move {
                let mut lines = BufReader::new(se).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    if !line.trim().is_empty() {
                        debug!(target: "acp_stderr", backend = %b, "{line}");
                    }
                }
            });
        }

        // Single event-driven reader task multiplexing JSON-RPC responses & session notifications.
        let reader_client = Arc::downgrade(&client);
        tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let Ok(msg) = serde_json::from_str::<Value>(trimmed) else {
                    continue;
                };
                let has_id = msg.get("id").and_then(Value::as_u64);
                let has_method = msg.get("method").and_then(Value::as_str);

                if let Some(id) = has_id {
                    if msg.get("result").is_some() || msg.get("error").is_some() {
                        if let Some(tx) = pending.lock().remove(&id) {
                            let _ = tx.send(msg);
                        }
                        continue;
                    }
                    if let Some(method) = has_method {
                        // Agent -> client RPC (e.g. session/request_permission, fs/*, terminal/*).
                        // The router never runs local tools: reject/cancel immediately.
                        if let Some(c) = reader_client.upgrade() {
                            let resp = if method == "session/request_permission" {
                                json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": { "outcome": { "outcome": "cancelled" } }
                                })
                            } else {
                                json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "error": { "code": -32601, "message": "tools disabled: this router executes no local tools" }
                                })
                            };
                            let _ = c.send_raw(&resp).await;
                        }
                        continue;
                    }
                }

                if let Some(sid) = msg
                    .get("params")
                    .and_then(|p| p.get("sessionId"))
                    .and_then(Value::as_str)
                {
                    if let Some(tx) = subs.lock().get(sid).cloned() {
                        let _ = tx.send(msg);
                    }
                }
            }
            alive.store(false, Ordering::SeqCst);
            pending.lock().clear(); // drops all oneshot senders -> callers wake with RecvError
            subs.lock().clear(); // drops all unbounded senders -> callers wake with None
        });

        // ACP initialize handshake
        let init_res = client
            .request(
                "initialize",
                json!({
                    "protocolVersion": 1,
                    "clientCapabilities": {},
                    "clientInfo": { "name": "acp-router", "version": VERSION }
                }),
                Duration::from_secs(30),
            )
            .await;

        let init = match init_res {
            Ok(v) => v,
            Err(e) => {
                client.stop().await;
                return Err(e);
            }
        };

        if let Some(ac) = init.get("agentCapabilities") {
            let sc = ac
                .get("sessionCapabilities")
                .or_else(|| ac.get("session_capabilities"));
            let mut caps = client.caps.lock();
            caps.load = ac
                .get("loadSession")
                .or_else(|| ac.get("load_session"))
                .and_then(Value::as_bool)
                .unwrap_or(false)
                || sc.and_then(|x| x.get("load")).is_some();
            caps.resume = sc.and_then(|x| x.get("resume")).is_some();
            caps.close = sc.and_then(|x| x.get("close")).is_some();
        }

        info!(backend = %backend, pid, "persistent ACP daemon initialized");
        Ok(client)
    }

    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }

    async fn send_raw(&self, obj: &Value) -> Result<(), RunnerError> {
        let mut line = serde_json::to_string(obj).map_err(|e| RunnerError::Other(e.to_string()))?;
        line.push('\n');
        let mut stdin = self.stdin.lock().await;
        stdin
            .write_all(line.as_bytes())
            .await
            .map_err(|e| RunnerError::Other(format!("{} stdin write: {e}", self.backend)))?;
        stdin
            .flush()
            .await
            .map_err(|e| RunnerError::Other(format!("{} stdin flush: {e}", self.backend)))?;
        Ok(())
    }

    async fn notify(&self, method: &str, params: Value) -> Result<(), RunnerError> {
        self.send_raw(&json!({ "jsonrpc": "2.0", "method": method, "params": params }))
            .await
    }

    async fn start_request(
        &self,
        method: &str,
        params: Value,
    ) -> Result<(u64, oneshot::Receiver<Value>), RunnerError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.pending.lock().insert(id, tx);
        if let Err(e) = self
            .send_raw(&json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }))
            .await
        {
            self.pending.lock().remove(&id);
            return Err(e);
        }
        Ok((id, rx))
    }

    async fn request(&self, method: &str, params: Value, timeout: Duration) -> Result<Value, RunnerError> {
        let (id, rx) = self.start_request(method, params).await?;
        let res = match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(v)) => v,
            Ok(Err(_)) => return Err(RunnerError::Other(format!("{}: daemon exited during {method}", self.backend))),
            Err(_) => {
                self.pending.lock().remove(&id);
                return Err(RunnerError::Other(format!("{}: timeout on {method}", self.backend)));
            }
        };
        if let Some(err) = res.get("error") {
            let msg = err
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("unknown ACP error")
                .to_string();
            return Err(classify_acp_error(self.backend, &msg));
        }
        Ok(res.get("result").cloned().unwrap_or(Value::Null))
    }

    async fn new_session(&self) -> Result<AcpSessionInfo, RunnerError> {
        let res = self
            .request(
                "session/new",
                json!({
                    "cwd": self.work_dir.to_string_lossy(),
                    "mcpServers": []
                }),
                Duration::from_secs(30),
            )
            .await?;
        let sid = res
            .get("sessionId")
            .and_then(Value::as_str)
            .ok_or_else(|| RunnerError::Other(format!("{}: session/new missing sessionId", self.backend)))?
            .to_string();

        let (cur_model, cur_thought) = self.ingest_config_options(&res);

        // Prefer "ask" / "default" mode so the agent never auto-runs tools silently.
        let safe_mode = self
            .config_meta
            .lock()
            .as_ref()
            .and_then(|m| m.safe_mode_id.clone());
        if let Some((cfg_id, val)) = safe_mode {
            let cur_mode = res
                .get("modes")
                .and_then(|m| m.get("currentModeId"))
                .and_then(Value::as_str)
                .unwrap_or("");
            if cur_mode != val {
                let _ = self
                    .request(
                        "session/set_config_option",
                        json!({ "sessionId": sid, "configId": cfg_id, "value": val }),
                        Duration::from_secs(10),
                    )
                    .await;
            }
        }

        self.loaded.lock().insert(sid.clone());
        self.session_cfg
            .lock()
            .insert(sid.clone(), (cur_model.clone(), cur_thought.clone()));

        Ok(AcpSessionInfo { session_id: sid })
    }

    fn ingest_config_options(&self, res: &Value) -> (String, String) {
        let mut cur_model = String::new();
        let mut cur_thought = String::new();

        let Some(opts) = res.get("configOptions").and_then(Value::as_array) else {
            return (cur_model, cur_thought);
        };

        let mut model_id = "model".to_string();
        let mut thought_id: Option<String> = None;
        let mut global_efforts: Vec<String> = Vec::new();
        let mut default_effort = "medium".to_string();
        let mut safe_mode_id: Option<(String, String)> = None;
        let mut raw_models: Vec<&Value> = Vec::new();

        for opt in opts {
            let id = opt.get("id").and_then(Value::as_str).unwrap_or("");
            let cat = opt.get("category").and_then(Value::as_str).unwrap_or("");
            let cur = opt.get("currentValue").and_then(Value::as_str).unwrap_or("");
            if cat == "thought_level" {
                thought_id = Some(id.to_string());
                cur_thought = cur.to_string();
                if !cur.is_empty() {
                    default_effort = cur.to_string();
                }
                if let Some(arr) = opt.get("options").and_then(Value::as_array) {
                    global_efforts = arr
                        .iter()
                        .filter_map(|o| o.get("value").and_then(Value::as_str).map(str::to_string))
                        .collect();
                }
            } else if cat == "model" || id == "model" {
                model_id = id.to_string();
                cur_model = cur.to_string();
                if let Some(arr) = opt.get("options").and_then(Value::as_array) {
                    raw_models = arr.iter().collect();
                }
            } else if cat == "mode" || id == "mode" {
                if let Some(arr) = opt.get("options").and_then(Value::as_array) {
                    let vals: Vec<&str> = arr
                        .iter()
                        .filter_map(|o| o.get("value").and_then(Value::as_str))
                        .collect();
                    if vals.contains(&"ask") {
                        safe_mode_id = Some((id.to_string(), "ask".into()));
                    } else if vals.contains(&"default") {
                        safe_mode_id = Some((id.to_string(), "default".into()));
                    }
                }
            }
        }

        if !raw_models.is_empty() {
            let mut models = Vec::with_capacity(raw_models.len());
            for m in raw_models {
                let Some(slug) = m.get("value").and_then(Value::as_str) else {
                    continue;
                };
                let name = m.get("name").and_then(Value::as_str).unwrap_or(slug);
                let per_model_efforts: Vec<String> = m
                    .get("_meta")
                    .and_then(|x| x.get("thinking_levels"))
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|v| v.as_str().map(str::to_string))
                            .collect()
                    })
                    .unwrap_or_default();
                let efforts = if !per_model_efforts.is_empty() {
                    per_model_efforts
                } else if !global_efforts.is_empty() {
                    global_efforts.clone()
                } else {
                    vec!["low".into(), "medium".into(), "high".into()]
                };
                let def = if efforts.contains(&default_effort) {
                    default_effort.clone()
                } else {
                    efforts.first().cloned().unwrap_or_else(|| "medium".into())
                };
                models.push(ModelInfo {
                    id: format!("{}/{slug}", self.backend),
                    slug: slug.to_string(),
                    name: name.to_string(),
                    description: format!("{} · {}", self.backend.display_name(), slug),
                    efforts,
                    default_effort: def,
                    backend: self.backend,
                });
            }
            self.catalog.set_backend_models(self.backend, models);
        }

        *self.config_meta.lock() = Some(ConfigMeta {
            model_id,
            thought_id,
            safe_mode_id,
        });

        (cur_model, cur_thought)
    }

    async fn configure_session(&self, sid: &str, slug: &str, effort: &str) {
        let (prev_m, prev_e) = self
            .session_cfg
            .lock()
            .get(sid)
            .cloned()
            .unwrap_or_default();
        let (model_cfg_id, thought_cfg_id) = {
            let meta = self.config_meta.lock();
            match meta.as_ref() {
                Some(m) => (m.model_id.clone(), m.thought_id.clone()),
                None => ("model".into(), Some("thought_level".into())),
            }
        };

        let mut new_m = prev_m.clone();
        let mut new_e = prev_e.clone();

        if !slug.is_empty() && slug != prev_m {
            match self
                .request(
                    "session/set_config_option",
                    json!({ "sessionId": sid, "configId": model_cfg_id, "value": slug }),
                    Duration::from_secs(15),
                )
                .await
            {
                Ok(_) => new_m = slug.to_string(),
                Err(e) => warn!(backend = %self.backend, slug, "set model failed: {e}"),
            }
        }

        if let Some(tid) = thought_cfg_id {
            if !effort.is_empty() && (effort != prev_e || new_m != prev_m) {
                match self
                    .request(
                        "session/set_config_option",
                        json!({ "sessionId": sid, "configId": tid, "value": effort }),
                        Duration::from_secs(10),
                    )
                    .await
                {
                    Ok(_) => new_e = effort.to_string(),
                    Err(e) => debug!(backend = %self.backend, effort, "set thought_level ignored: {e}"),
                }
            }
        }

        self.session_cfg.lock().insert(sid.to_string(), (new_m, new_e));
    }

    async fn ensure_session(self: &Arc<Self>, resume: Option<&str>) -> Result<String, RunnerError> {
        if let Some(sid) = resume {
            if self.loaded.lock().contains(sid) {
                return Ok(sid.to_string());
            }
            let (can_resume, can_load) = {
                let c = self.caps.lock();
                (c.resume, c.load)
            };
            let params = json!({
                "sessionId": sid,
                "cwd": self.work_dir.to_string_lossy(),
                "mcpServers": []
            });
            if can_resume {
                if self
                    .request("session/resume", params.clone(), Duration::from_secs(20))
                    .await
                    .is_ok()
                {
                    self.loaded.lock().insert(sid.to_string());
                    return Ok(sid.to_string());
                }
            }
            if can_load {
                self.request("session/load", params, Duration::from_secs(25))
                    .await?;
                self.loaded.lock().insert(sid.to_string());
                return Ok(sid.to_string());
            }
            return Err(RunnerError::Other(format!(
                "{}: session {sid} not loaded and resume unsupported",
                self.backend
            )));
        }

        // Pop a pre-warmed idle session if available (saves ~1s session/new!).
        let popped = self.warm.lock().take();
        if let Some(info) = popped {
            // Refill warm slot in background without blocking the request.
            let me = Arc::clone(self);
            tokio::spawn(async move {
                me.refill_warm().await;
            });
            return Ok(info.session_id);
        }

        let info = self.new_session().await?;
        Ok(info.session_id)
    }

    async fn refill_warm(self: &Arc<Self>) {
        if !self.is_alive() || self.warm.lock().is_some() {
            return;
        }
        match self.new_session().await {
            Ok(info) => {
                let sid = info.session_id.clone();
                let prev = {
                    let mut w = self.warm.lock();
                    if w.is_none() {
                        *w = Some(info);
                        None
                    } else {
                        Some(sid)
                    }
                };
                if let Some(extra) = prev {
                    self.close_session(&extra).await;
                }
            }
            Err(e) => debug!(backend = %self.backend, "warm session refill skipped: {e}"),
        }
    }

    async fn close_session(&self, sid: &str) {
        self.loaded.lock().remove(sid);
        self.session_cfg.lock().remove(sid);
        if !self.is_alive() {
            return;
        }
        let can_close = self.caps.lock().close;
        if can_close {
            let _ = self
                .request("session/close", json!({ "sessionId": sid }), Duration::from_secs(5))
                .await;
        }
    }

    async fn stop(&self) {
        self.alive.store(false, Ordering::SeqCst);
        kill_process_group(self.pid);
        let mut child = self._child.lock().await;
        let _ = child.wait().await;
    }
}

fn classify_acp_error(backend: Backend, msg: &str) -> RunnerError {
    let low = msg.to_ascii_lowercase();
    if low.contains("not logged in")
        || low.contains("unauthenticated")
        || low.contains("unauthorized")
        || low.contains("login") && low.contains("required")
        || low.contains("sign in")
    {
        return RunnerError::SignedOut(msg.to_string());
    }
    if low.contains("quota")
        || low.contains("rate limit")
        || low.contains("usage limit")
        || low.contains("resource_exhausted")
        || low.contains("429")
    {
        return RunnerError::UsageLimit {
            msg: msg.to_string(),
            resets: String::new(),
            plan: false,
        };
    }
    if low.contains("not supported") || low.contains("not included") || low.contains("not available") && low.contains("plan") {
        return RunnerError::UsageLimit {
            msg: msg.to_string(),
            resets: String::new(),
            plan: true,
        };
    }
    RunnerError::Other(format!("{backend}: {msg}"))
}

fn extract_usage(val: &Value) -> Option<Usage> {
    // Check standard ACP `result.usage` or `_meta.antigravity.turnUsage` or vibe `usage_update._meta`
    let u = val
        .get("usage")
        .or_else(|| val.get("_meta").and_then(|m| m.get("antigravity")).and_then(|a| a.get("turnUsage")))
        .or_else(|| {
            let m = val.get("_meta")?;
            if m.get("promptTokens").is_some() || m.get("completionTokens").is_some() {
                Some(m)
            } else {
                None
            }
        })?;

    let input = u
        .get("inputTokens")
        .or_else(|| u.get("promptTokens"))
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let output = u
        .get("outputTokens")
        .or_else(|| u.get("completionTokens"))
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let cached = u
        .get("cachedReadTokens")
        .or_else(|| u.get("cachedTokens"))
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let reasoning = u
        .get("thoughtTokens")
        .or_else(|| u.get("reasoningTokens"))
        .and_then(Value::as_i64)
        .unwrap_or(0);

    if input == 0 && output == 0 && cached == 0 && reasoning == 0 {
        None
    } else {
        Some(Usage {
            input_tokens: input,
            cached_input_tokens: cached,
            output_tokens: output,
            reasoning_output_tokens: reasoning,
        })
    }
}

#[derive(Clone)]
pub struct AcpManager {
    backend: Backend,
    args: Vec<String>,
    work_dir: PathBuf,
    catalog: ModelCatalog,
    client: Arc<SyncMutex<Option<Arc<AcpClient>>>>,
    start_lock: Arc<AsyncMutex<()>>,
}

impl AcpManager {
    pub fn new(backend: Backend, args: Vec<String>, work_dir: PathBuf, catalog: ModelCatalog) -> Self {
        Self {
            backend,
            args,
            work_dir,
            catalog,
            client: Arc::new(SyncMutex::new(None)),
            start_lock: Arc::new(AsyncMutex::new(())),
        }
    }

    pub fn is_alive(&self) -> bool {
        self.client
            .lock()
            .as_ref()
            .is_some_and(|c| c.is_alive())
    }

    async fn get_client(&self, cfg: &Config) -> Result<Arc<AcpClient>, RunnerError> {
        let bin = backend_binary(cfg, self.backend).ok_or_else(|| {
            RunnerError::Other(format!("{} CLI not found on PATH or standard Linux dirs", self.backend))
        })?;
        if let Some(c) = self.client.lock().as_ref().cloned() {
            if c.is_alive() && c.bin_path == bin {
                return Ok(c);
            }
        }
        let _guard = self.start_lock.lock().await;
        if let Some(c) = self.client.lock().as_ref().cloned() {
            if c.is_alive() && c.bin_path == bin {
                return Ok(c);
            }
        }
        let c = AcpClient::spawn(self.backend, bin, &self.args, self.work_dir.clone(), self.catalog.clone()).await?;
        *self.client.lock() = Some(c.clone());
        Ok(c)
    }

    pub async fn prewarm(&self, cfg: &Config) {
        match self.get_client(cfg).await {
            Ok(c) => c.refill_warm().await,
            Err(e) => warn!(backend = %self.backend, "prewarm failed: {e}"),
        }
    }

    pub async fn close_session(&self, sid: &str) {
        let client = self.client.lock().as_ref().cloned();
        if let Some(c) = client {
            c.close_session(sid).await;
        }
    }

    pub async fn stop(&self) {
        let c = self.client.lock().take();
        if let Some(c) = c {
            c.stop().await;
        }
    }

    pub async fn run(&self, cfg: &Config, req: RunRequest<'_>) -> Result<RunResult, RunnerError> {
        let client = self.get_client(cfg).await?;
        let sid = client.ensure_session(req.resume).await?;
        let is_new = req.resume.is_none();

        client.configure_session(&sid, req.slug, req.effort).await;

        let (sub_tx, mut sub_rx) = mpsc::unbounded_channel();
        client.subs.lock().insert(sid.clone(), sub_tx);

        // Build ACP prompt blocks (raw base64 images passed directly — zero decode/re-encode!).
        let mut blocks = Vec::with_capacity(req.images.len() + 1);
        for img in req.images {
            blocks.push(json!({
                "type": "image",
                "data": img.base64,
                "mimeType": img.mime
            }));
        }
        blocks.push(json!({ "type": "text", "text": req.prompt }));

        let (rpc_id, mut prompt_rx) = match client
            .start_request("session/prompt", json!({ "sessionId": sid, "prompt": blocks }))
            .await
        {
            Ok(x) => x,
            Err(e) => {
                client.subs.lock().remove(&sid);
                return Err(e);
            }
        };

        let idle_dur = idle_limit(cfg, req.effort, req.role);
        let max_dur = Duration::from_secs(cfg.hang_max_s.max(30));
        let start = Instant::now();
        let max_deadline = start + max_dur;
        let mut idle_deadline = start + idle_dur;

        let mut text = String::new();
        let mut usage = Usage::default();
        let mut rpc_resp: Option<Value> = None;
        let mut err_out: Option<RunnerError> = None;

        let process_note = |note: Value,
                            text: &mut String,
                            usage: &mut Usage,
                            on_text: &Option<mpsc::UnboundedSender<String>>,
                            idle_deadline: &mut Instant| {
            let Some(update) = note.get("params").and_then(|p| p.get("update")) else {
                return;
            };
            let kind = update.get("sessionUpdate").and_then(Value::as_str).unwrap_or("");
            match kind {
                "agent_message_chunk" => {
                    *idle_deadline = Instant::now() + idle_dur;
                    if let Some(chunk) = update
                        .get("content")
                        .and_then(|c| c.get("text"))
                        .and_then(Value::as_str)
                    {
                        if !chunk.is_empty() {
                            text.push_str(chunk);
                            if let Some(tx) = on_text {
                                let _ = tx.send(chunk.to_string());
                            }
                        }
                    }
                }
                "agent_thought_chunk" | "tool_call" | "tool_call_update" => {
                    *idle_deadline = Instant::now() + idle_dur;
                }
                "usage_update" => {
                    *idle_deadline = Instant::now() + idle_dur;
                    if let Some(u) = extract_usage(update) {
                        *usage = u;
                    }
                }
                _ => {}
            }
        };

        loop {
            tokio::select! {
                biased;
                _ = req.cancel.cancelled() => {
                    let _ = client.notify("session/cancel", json!({ "sessionId": sid })).await;
                    client.pending.lock().remove(&rpc_id);
                    err_out = Some(RunnerError::ClientGone);
                    break;
                }
                res = &mut prompt_rx => {
                    match res {
                        Ok(v) => rpc_resp = Some(v),
                        Err(_) => err_out = Some(RunnerError::Other(format!("{}: daemon exited during prompt", self.backend))),
                    }
                    break;
                }
                note = sub_rx.recv() => {
                    match note {
                        Some(n) => process_note(n, &mut text, &mut usage, &req.on_text, &mut idle_deadline),
                        None => {
                            err_out = Some(RunnerError::Other(format!("{}: notification channel closed", self.backend)));
                            break;
                        }
                    }
                }
                _ = tokio::time::sleep_until(idle_deadline) => {
                    let _ = client.notify("session/cancel", json!({ "sessionId": sid })).await;
                    client.pending.lock().remove(&rpc_id);
                    err_out = Some(RunnerError::Hung(format!(
                        "{} idle {}s (total {}s)",
                        self.backend,
                        idle_dur.as_secs(),
                        start.elapsed().as_secs()
                    )));
                    break;
                }
                _ = tokio::time::sleep_until(max_deadline) => {
                    let _ = client.notify("session/cancel", json!({ "sessionId": sid })).await;
                    client.pending.lock().remove(&rpc_id);
                    err_out = Some(RunnerError::Hung(format!(
                        "{} exceeded max {}s",
                        self.backend,
                        max_dur.as_secs()
                    )));
                    break;
                }
            }
        }

        // Drain any notifications queued just before the final RPC response.
        while let Ok(n) = sub_rx.try_recv() {
            process_note(n, &mut text, &mut usage, &req.on_text, &mut idle_deadline);
        }
        client.subs.lock().remove(&sid);

        if is_new && !req.keep {
            let c = client.clone();
            let s = sid.clone();
            tokio::spawn(async move {
                c.close_session(&s).await;
            });
        }

        if let Some(e) = err_out {
            return Err(e);
        }

        let resp = rpc_resp.unwrap_or(Value::Null);
        if let Some(err) = resp.get("error") {
            let msg = err
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("ACP prompt error");
            return Err(classify_acp_error(self.backend, msg));
        }

        if let Some(result) = resp.get("result") {
            if let Some(u) = extract_usage(result) {
                usage = u;
            }
        }

        if text.is_empty() {
            return Err(RunnerError::Other(format!("{}: empty response from ACP prompt", self.backend)));
        }

        Ok(RunResult {
            text,
            usage,
            thread: if req.keep || !is_new { Some(sid) } else { None },
            limits: None,
        })
    }
}
