use base64::Engine as _;
use parking_lot::Mutex as SyncMutex;
use regex::Regex;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::io::Write as _;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tempfile::NamedTempFile;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{Mutex as AsyncMutex, mpsc, oneshot};
use tokio::time::Instant;
use tracing::{debug, info, warn};

use crate::config::{Config, VERSION};
use crate::roles::backend_binary;
use crate::store::Store;
use crate::types::{Backend, LimitWindow, RateLimits, RunnerError, Usage, now_secs};

use super::{RunRequest, RunResult, idle_limit, kill_process_group, raise_fd_limit};

const DISABLED_FEATURES: &[&str] = &[
    "computer_use",
    "browser_use",
    "browser_use_external",
    "in_app_browser",
    "multi_agent",
    "image_generation",
    "goals",
    "memories",
    "plugins",
    "apps",
    "hooks",
    "shell_tool",
    "unified_exec",
    "sleep_tool",
    "tool_suggest",
    "code_mode_host",
    "view_image",
    "shell_snapshot",
    "in_app_local_automation",
    "defer_goal_tools",
];

const BASE_INSTRUCTIONS: &str = "You are a concise decision engine for an external assistant application. The application executes all tools listed in the prompt and sends you their results. Follow the prompt instructions and output schema exactly.";

fn re_reset() -> &'static Regex {
    static R: OnceLock<Regex> = OnceLock::new();
    R.get_or_init(|| Regex::new(r#"(?i)try again (?:at|in) ([^."\\]+)"#).unwrap())
}

fn re_plan() -> &'static Regex {
    static R: OnceLock<Regex> = OnceLock::new();
    R.get_or_init(|| {
        Regex::new(r"(?i)not supported when using codex with a chatgpt account|not (?:included|available) (?:in|on|with) your (?:plan|subscription)").unwrap()
    })
}

fn re_auth() -> &'static Regex {
    static R: OnceLock<Regex> = OnceLock::new();
    R.get_or_init(|| {
        Regex::new(r"(?i)not logged in|please log in|codex login|authentication_error|invalid.*token|token.*expired|signed out|refresh token").unwrap()
    })
}

fn parse_limits(rl: &Value) -> Option<RateLimits> {
    let win = |k: &str| -> Option<LimitWindow> {
        let x = rl.get(k)?;
        let pct = x.get("usedPercent")?.as_f64()?;
        Some(LimitWindow {
            used_percent: pct,
            resets_at: x.get("resetsAt").and_then(Value::as_f64),
            window_minutes: x.get("windowDurationMins").and_then(Value::as_i64),
        })
    };
    let primary = win("primary");
    let secondary = win("secondary");
    if primary.is_none() && secondary.is_none() {
        None
    } else {
        Some(RateLimits { primary, secondary })
    }
}

struct CodexServer {
    bin_path: PathBuf,
    pid: u32,
    alive: Arc<AtomicBool>,
    next_id: AtomicU64,
    stdin: AsyncMutex<ChildStdin>,
    pending: Arc<SyncMutex<HashMap<u64, oneshot::Sender<Value>>>>,
    subs: Arc<SyncMutex<HashMap<String, mpsc::UnboundedSender<Value>>>>,
    loaded: SyncMutex<HashSet<String>>,
    limits: Arc<SyncMutex<(Option<RateLimits>, f64)>>,
    _child: AsyncMutex<Child>,
}

impl CodexServer {
    async fn spawn(bin_path: PathBuf, work_dir: &PathBuf, disabled: &[String]) -> Result<Arc<Self>, RunnerError> {
        let _ = std::fs::create_dir_all(work_dir);
        raise_fd_limit(10240);

        let mut args = vec!["app-server".to_string()];
        for f in disabled {
            args.push("--disable".into());
            args.push(f.clone());
        }
        args.push("-c".into());
        args.push("mcp_servers={}".into());
        args.push("-c".into());
        args.push("web_search=\"disabled\"".into());

        let mut cmd = Command::new(&bin_path);
        cmd.args(&args)
            .current_dir(work_dir)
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

        let mut child = cmd
            .spawn()
            .map_err(|e| RunnerError::Other(format!("spawn codex app-server: {e}")))?;
        let pid = child.id().unwrap_or(0);
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| RunnerError::Other("codex: missing stdin".into()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| RunnerError::Other("codex: missing stdout".into()))?;
        let stderr = child.stderr.take();

        let alive = Arc::new(AtomicBool::new(true));
        let pending: Arc<SyncMutex<HashMap<u64, oneshot::Sender<Value>>>> =
            Arc::new(SyncMutex::new(HashMap::new()));
        let subs: Arc<SyncMutex<HashMap<String, mpsc::UnboundedSender<Value>>>> =
            Arc::new(SyncMutex::new(HashMap::new()));
        let limits: Arc<SyncMutex<(Option<RateLimits>, f64)>> =
            Arc::new(SyncMutex::new((None, 0.0)));

        let srv = Arc::new(Self {
            bin_path,
            pid,
            alive: alive.clone(),
            next_id: AtomicU64::new(1),
            stdin: AsyncMutex::new(stdin),
            pending: pending.clone(),
            subs: subs.clone(),
            loaded: SyncMutex::new(HashSet::new()),
            limits: limits.clone(),
            _child: AsyncMutex::new(child),
        });

        if let Some(se) = stderr {
            tokio::spawn(async move {
                let mut lines = BufReader::new(se).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    if !line.trim().is_empty() {
                        debug!(target: "codex_stderr", "{line}");
                    }
                }
            });
        }

        let weak = Arc::downgrade(&srv);
        tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let Ok(m) = serde_json::from_str::<Value>(line.trim()) else {
                    continue;
                };
                if let Some(id) = m.get("id").and_then(Value::as_u64) {
                    if m.get("result").is_some() || m.get("error").is_some() {
                        if let Some(tx) = pending.lock().remove(&id) {
                            let _ = tx.send(m);
                        }
                        continue;
                    }
                    if m.get("method").is_some() {
                        if let Some(s) = weak.upgrade() {
                            let _ = s
                                .send_raw(&json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "error": { "code": -32601, "message": "not supported" }
                                }))
                                .await;
                        }
                        continue;
                    }
                }
                let method = m.get("method").and_then(Value::as_str).unwrap_or("");
                if method == "account/rateLimits/updated" {
                    if let Some(rl) = m.get("params").and_then(|p| p.get("rateLimits")).and_then(parse_limits) {
                        *limits.lock() = (Some(rl), now_secs());
                    }
                } else if !method.is_empty() {
                    if let Some(tid) = m.get("params").and_then(|p| p.get("threadId")).and_then(Value::as_str) {
                        if let Some(tx) = subs.lock().get(tid).cloned() {
                            let _ = tx.send(m);
                        }
                    }
                }
            }
            alive.store(false, Ordering::SeqCst);
            pending.lock().clear();
            subs.lock().clear();
        });

        if let Err(e) = srv
            .request(
                "initialize",
                json!({ "clientInfo": { "name": "acp-router", "version": VERSION } }),
                Duration::from_secs(30),
            )
            .await
        {
            srv.stop().await;
            return Err(e);
        }
        let _ = srv.send_raw(&json!({ "jsonrpc": "2.0", "method": "initialized" })).await;
        info!(pid, "persistent codex app-server initialized");
        Ok(srv)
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
            .map_err(|e| RunnerError::Other(format!("codex stdin: {e}")))?;
        stdin
            .flush()
            .await
            .map_err(|e| RunnerError::Other(format!("codex stdin flush: {e}")))?;
        Ok(())
    }

    async fn request(&self, method: &str, params: Value, timeout: Duration) -> Result<Value, RunnerError> {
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
        let m = match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(v)) => v,
            Ok(Err(_)) => return Err(RunnerError::Other("app-server exited".into())),
            Err(_) => {
                self.pending.lock().remove(&id);
                return Err(RunnerError::Other(format!("app-server: no answer to {method}")));
            }
        };
        if let Some(err) = m.get("error") {
            let msg = err
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("app-server error");
            return Err(RunnerError::Other(format!("app-server {method}: {msg}")));
        }
        Ok(m.get("result").cloned().unwrap_or(Value::Null))
    }

    async fn rate_limits(&self) -> Option<RateLimits> {
        let (cached, ts) = self.limits.lock().clone();
        if cached.is_some() && now_secs() - ts <= 300.0 {
            return cached;
        }
        if let Ok(res) = self
            .request("account/rateLimits/read", json!({}), Duration::from_secs(15))
            .await
        {
            let rl = res.get("rateLimits").and_then(parse_limits);
            *self.limits.lock() = (rl.clone(), now_secs());
            return rl;
        }
        cached
    }

    async fn stop(&self) {
        self.alive.store(false, Ordering::SeqCst);
        kill_process_group(self.pid);
        let mut child = self._child.lock().await;
        let _ = child.wait().await;
    }
}

fn out_of_files(msg: &str) -> bool {
    let low = msg.to_ascii_lowercase();
    low.contains("too many open files") || low.contains("os error 24")
}

#[derive(Clone)]
pub struct CodexManager {
    work_dir: PathBuf,
    store: Store,
    server: Arc<SyncMutex<Option<Arc<CodexServer>>>>,
    known_features: Arc<SyncMutex<Option<HashSet<String>>>>,
    start_lock: Arc<AsyncMutex<()>>,
}

impl CodexManager {
    pub fn new(work_dir: PathBuf, store: Store) -> Self {
        Self {
            work_dir,
            store,
            server: Arc::new(SyncMutex::new(None)),
            known_features: Arc::new(SyncMutex::new(None)),
            start_lock: Arc::new(AsyncMutex::new(())),
        }
    }

    pub fn is_alive(&self) -> bool {
        self.server
            .lock()
            .as_ref()
            .is_some_and(|s| s.is_alive())
    }

    async fn disabled_features(&self, bin: &PathBuf) -> Vec<String> {
        let known = if let Some(k) = self.known_features.lock().clone() {
            k
        } else {
            let out = Command::new(bin)
                .args(["features", "list"])
                .current_dir(&self.work_dir)
                .output()
                .await;
            let set: HashSet<String> = match out {
                Ok(o) => String::from_utf8_lossy(&o.stdout)
                    .lines()
                    .filter_map(|l| l.split_whitespace().next().map(str::to_string))
                    .collect(),
                Err(_) => HashSet::new(),
            };
            *self.known_features.lock() = Some(set.clone());
            set
        };
        // Keep image_generation enabled at process level and restrict per thread via thread config.
        DISABLED_FEATURES
            .iter()
            .filter(|&&f| f != "image_generation" && (known.is_empty() || known.contains(f)))
            .map(|&f| f.to_string())
            .collect()
    }

    async fn get_server(&self, cfg: &Config) -> Result<Arc<CodexServer>, RunnerError> {
        let bin = backend_binary(cfg, Backend::Codex)
            .ok_or_else(|| RunnerError::Other("codex CLI not found".into()))?;
        if let Some(s) = self.server.lock().as_ref().cloned() {
            if s.is_alive() && s.bin_path == bin {
                return Ok(s);
            }
        }
        let _guard = self.start_lock.lock().await;
        if let Some(s) = self.server.lock().as_ref().cloned() {
            if s.is_alive() && s.bin_path == bin {
                return Ok(s);
            }
        }
        let disabled = self.disabled_features(&bin).await;
        let s = CodexServer::spawn(bin, &self.work_dir, &disabled).await?;
        *self.server.lock() = Some(s.clone());
        Ok(s)
    }

    pub async fn prewarm(&self, cfg: &Config) {
        if let Err(e) = self.get_server(cfg).await {
            warn!("codex prewarm failed: {e}");
        }
    }

    pub async fn close_thread(&self, tid: &str) {
        let srv = self.server.lock().as_ref().cloned();
        if let Some(s) = srv {
            s.loaded.lock().remove(tid);
            if s.is_alive() {
                let _ = s
                    .request("thread/unsubscribe", json!({ "threadId": tid }), Duration::from_secs(10))
                    .await;
            }
        }
    }

    async fn restart(&self, old: &Arc<CodexServer>) {
        let should_stop = {
            let mut slot = self.server.lock();
            if slot.as_ref().is_some_and(|s| Arc::ptr_eq(s, old)) {
                *slot = None;
                true
            } else {
                false
            }
        };
        if should_stop {
            old.stop().await;
        }
    }

    pub async fn stop(&self) {
        let s = self.server.lock().take();
        if let Some(s) = s {
            s.stop().await;
        }
    }

    pub async fn run(&self, cfg: &Config, req: RunRequest<'_>) -> Result<RunResult, RunnerError> {
        let srv = self.get_server(cfg).await?;
        match self.run_on(&srv, cfg, &req).await {
            Ok(r) => Ok(r),
            Err(RunnerError::Other(msg)) if out_of_files(&msg) => {
                self.store.event(
                    "appserver",
                    &format!("Codex ran out of open files, restarting: {}", &msg[..msg.len().min(120)]),
                    None,
                    "codex",
                    "warn",
                    None,
                );
                self.restart(&srv).await;
                let fresh = self.get_server(cfg).await?;
                self.run_on(&fresh, cfg, &req).await
            }
            Err(e) => Err(e),
        }
    }

    async fn run_on(
        &self,
        srv: &Arc<CodexServer>,
        cfg: &Config,
        req: &RunRequest<'_>,
    ) -> Result<RunResult, RunnerError> {
        // Materialize images lazily as temp files ONLY for codex app-server.
        let mut temp_files: Vec<NamedTempFile> = Vec::with_capacity(req.images.len());
        for img in req.images {
            let decoded = base64::engine::general_purpose::STANDARD
                .decode(img.base64.trim())
                .map_err(|e| RunnerError::Other(format!("invalid image base64: {e}")))?;
            let mut tf = tempfile::Builder::new()
                .suffix(&format!(".{}", img.ext))
                .tempfile()
                .map_err(|e| RunnerError::Other(format!("tempfile: {e}")))?;
            tf.write_all(&decoded)
                .map_err(|e| RunnerError::Other(format!("write image: {e}")))?;
            temp_files.push(tf);
        }

        let mut thread_cfg = json!({ "features.image_generation": req.image_gen });
        if cfg.compact_tokens > 0 {
            thread_cfg["model_auto_compact_token_limit"] = json!(cfg.compact_tokens);
        }

        let tid = if let Some(r_tid) = req.resume {
            if !srv.loaded.lock().contains(r_tid) {
                srv.request(
                    "thread/resume",
                    json!({
                        "threadId": r_tid,
                        "model": req.slug,
                        "cwd": self.work_dir.to_string_lossy(),
                        "sandbox": "read-only",
                        "approvalPolicy": "never",
                        "baseInstructions": BASE_INSTRUCTIONS,
                        "config": thread_cfg,
                    }),
                    Duration::from_secs(60),
                )
                .await?;
                srv.loaded.lock().insert(r_tid.to_string());
            }
            r_tid.to_string()
        } else {
            let res = srv
                .request(
                    "thread/start",
                    json!({
                        "model": req.slug,
                        "cwd": self.work_dir.to_string_lossy(),
                        "sandbox": "read-only",
                        "approvalPolicy": "never",
                        "ephemeral": !req.keep,
                        "baseInstructions": BASE_INSTRUCTIONS,
                        "config": thread_cfg,
                    }),
                    Duration::from_secs(60),
                )
                .await?;
            let id = res
                .get("thread")
                .and_then(|t| t.get("id"))
                .and_then(Value::as_str)
                .ok_or_else(|| RunnerError::Other("codex: thread/start missing id".into()))?
                .to_string();
            srv.loaded.lock().insert(id.clone());
            id
        };

        let (tx, mut rx) = mpsc::unbounded_channel();
        srv.subs.lock().insert(tid.clone(), tx);

        let mut inp = vec![json!({ "type": "text", "text": req.prompt })];
        for tf in &temp_files {
            inp.push(json!({ "type": "localImage", "path": tf.path().to_string_lossy() }));
        }

        let turn = match srv
            .request(
                "turn/start",
                json!({
                    "threadId": tid,
                    "input": inp,
                    "outputSchema": req.schema,
                    "effort": req.effort,
                    "model": req.slug,
                }),
                Duration::from_secs(60),
            )
            .await
        {
            Ok(t) => t,
            Err(e) => {
                srv.subs.lock().remove(&tid);
                return Err(e);
            }
        };
        let turn_id = turn
            .get("turn")
            .and_then(|t| t.get("id"))
            .and_then(Value::as_str)
            .map(str::to_string);

        let idle_dur = idle_limit(cfg, req.effort, req.role);
        let max_dur = Duration::from_secs(cfg.hang_max_s.max(30));
        let start = Instant::now();
        let max_deadline = start + max_dur;
        let mut idle_deadline = start + idle_dur;

        let mut msgs: Vec<String> = Vec::new();
        let mut deltas = String::new();
        let mut errs: Vec<String> = Vec::new();
        let mut usage = Usage::default();
        let mut before: Option<[i64; 4]> = None;
        let mut status: Option<String> = None;
        let mut err_out: Option<RunnerError> = None;

        while status.is_none() {
            tokio::select! {
                biased;
                _ = req.cancel.cancelled() => {
                    let _ = srv.request("turn/interrupt", json!({ "threadId": tid, "turnId": turn_id }), Duration::from_secs(5)).await;
                    err_out = Some(RunnerError::ClientGone);
                    break;
                }
                msg = rx.recv() => {
                    let Some(m) = msg else {
                        err_out = Some(RunnerError::Other("app-server exited during the turn".into()));
                        break;
                    };
                    let meth = m.get("method").and_then(Value::as_str).unwrap_or("");
                    let p = m.get("params").cloned().unwrap_or(Value::Null);
                    if meth.starts_with("item/") || meth.starts_with("turn/") || meth == "thread/tokenUsage/updated" {
                        idle_deadline = Instant::now() + idle_dur;
                    }
                    match meth {
                        "item/agentMessage/delta" => {
                            if let Some(d) = p.get("delta").and_then(Value::as_str) {
                                deltas.push_str(d);
                                if let Some(ref s) = req.on_text {
                                    let _ = s.send(d.to_string());
                                }
                            }
                        }
                        "item/completed" => {
                            if p.get("item").and_then(|i| i.get("type")).and_then(Value::as_str) == Some("agentMessage") {
                                if let Some(t) = p.get("item").and_then(|i| i.get("text")).and_then(Value::as_str) {
                                    msgs.push(t.to_string());
                                }
                            }
                        }
                        "thread/tokenUsage/updated" => {
                            if let Some(tu) = p.get("tokenUsage") {
                                let get4 = |v: Option<&Value>| -> [i64; 4] {
                                    let Some(o) = v else { return [0; 4]; };
                                    [
                                        o.get("inputTokens").and_then(Value::as_i64).unwrap_or(0),
                                        o.get("cachedInputTokens").and_then(Value::as_i64).unwrap_or(0),
                                        o.get("outputTokens").and_then(Value::as_i64).unwrap_or(0),
                                        o.get("reasoningOutputTokens").and_then(Value::as_i64).unwrap_or(0),
                                    ]
                                };
                                let tot = get4(tu.get("total"));
                                let lst = get4(tu.get("last"));
                                let b = before.get_or_insert([
                                    tot[0] - lst[0],
                                    tot[1] - lst[1],
                                    tot[2] - lst[2],
                                    tot[3] - lst[3],
                                ]);
                                let d = if tu.get("total").is_some() {
                                    [tot[0] - b[0], tot[1] - b[1], tot[2] - b[2], tot[3] - b[3]]
                                } else {
                                    lst
                                };
                                usage = Usage {
                                    input_tokens: d[0],
                                    cached_input_tokens: d[1],
                                    output_tokens: d[2],
                                    reasoning_output_tokens: d[3],
                                };
                            }
                        }
                        "error" => {
                            if !p.get("willRetry").and_then(Value::as_bool).unwrap_or(false) {
                                let em = p.get("error").and_then(|e| e.get("message")).and_then(Value::as_str).unwrap_or("error");
                                errs.push(em.to_string());
                            }
                        }
                        "turn/completed" => {
                            let t = p.get("turn").cloned().unwrap_or(Value::Null);
                            status = Some(t.get("status").and_then(Value::as_str).unwrap_or("completed").to_string());
                            if let Some(em) = t.get("error").and_then(|e| e.get("message")).and_then(Value::as_str) {
                                errs.push(em.to_string());
                            }
                        }
                        _ => {}
                    }
                }
                _ = tokio::time::sleep_until(idle_deadline) => {
                    let _ = srv.request("turn/interrupt", json!({ "threadId": tid, "turnId": turn_id }), Duration::from_secs(5)).await;
                    err_out = Some(RunnerError::Hung(format!(
                        "codex idle {}s (total {}s)",
                        idle_dur.as_secs(),
                        start.elapsed().as_secs()
                    )));
                    break;
                }
                _ = tokio::time::sleep_until(max_deadline) => {
                    let _ = srv.request("turn/interrupt", json!({ "threadId": tid, "turnId": turn_id }), Duration::from_secs(5)).await;
                    err_out = Some(RunnerError::Hung(format!(
                        "codex exceeded max {}s",
                        max_dur.as_secs()
                    )));
                    break;
                }
            }
        }

        srv.subs.lock().remove(&tid);
        if !req.keep && req.resume.is_none() {
            srv.loaded.lock().remove(&tid);
            let s = srv.clone();
            let t = tid.clone();
            tokio::spawn(async move {
                let _ = s
                    .request("thread/unsubscribe", json!({ "threadId": t }), Duration::from_secs(10))
                    .await;
            });
        }

        if let Some(e) = err_out {
            return Err(e);
        }

        let text = if !msgs.is_empty() {
            msgs.join("\n")
        } else {
            deltas
        };
        if text.is_empty() {
            let msg = if errs.is_empty() {
                format!("no output from codex (turn {:?})", status)
            } else {
                errs.join(" | ")
            };
            if re_plan().is_match(&msg) {
                return Err(RunnerError::UsageLimit {
                    msg,
                    resets: String::new(),
                    plan: true,
                });
            }
            if re_auth().is_match(&msg) {
                return Err(RunnerError::SignedOut(msg));
            }
            if msg.to_ascii_lowercase().contains("usage limit") {
                let resets = re_reset()
                    .captures(&msg)
                    .map(|c| c[1].trim().to_string())
                    .unwrap_or_default();
                return Err(RunnerError::UsageLimit {
                    msg,
                    resets,
                    plan: false,
                });
            }
            return Err(RunnerError::Other(msg));
        }

        let limits = srv.rate_limits().await;
        Ok(RunResult {
            text,
            usage,
            thread: Some(tid),
            limits,
        })
    }
}
