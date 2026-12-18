use parking_lot::Mutex;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
use uuid::Uuid;

use crate::config::{Config, ConfigStore};
use crate::prompt::{self as P, ContentStream, Images};
use crate::repair;
use crate::roles::{self, ModelCatalog, ResolvedModel};
use crate::runners::{RunRequest, RunnerPool};
use crate::sessions::{self, SessionManager};
use crate::store::Store;
use crate::types::{Backend, Role, RunnerError, Usage, now_secs};

#[derive(Clone)]
pub struct AppState {
    pub cfg: ConfigStore,
    pub store: Store,
    pub sessions: SessionManager,
    pub catalog: ModelCatalog,
    pub runners: RunnerPool,
}

#[derive(Debug)]
pub struct TurnOutput {
    pub requested: String,
    pub message: Value,
    pub finish_reason: String,
    pub streamed: String,
    pub usage: Usage,
}

#[derive(Debug)]
pub enum TurnError {
    ClientGone,
    Engine(String),
}

pub struct Turn {
    state: AppState,
    cfg: Config,
    body: Value,
    role: Role,
    requested: String,
    os3_effort: Option<String>,
    resolved: ResolvedModel,
    fell_back: bool,
    msgs: Vec<Value>,
    tools: Vec<Value>,
    task: Option<String>,
    forced: Option<String>,
    node_src: String,
    rid: i64,
    tid: Option<String>,
    tracked: bool,
    started: f64,
    cancel: CancellationToken,
    stream_sink: Option<mpsc::UnboundedSender<String>>,
    streamed: String,
    first_out: Option<f64>,
    total_usage: Usage,
    result_kind: String,
    result_calls: Vec<String>,
}

impl Turn {
    pub fn new(
        state: AppState,
        cfg: Config,
        body: Value,
        body_bytes: usize,
        source: &str,
        cancel: CancellationToken,
        stream_sink: Option<mpsc::UnboundedSender<String>>,
    ) -> Self {
        let role = roles::classify(&body);
        let requested = body
            .get("model")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(&cfg.model)
            .to_string();
        let os3_effort = roles::requested_effort(&body);
        let msgs = body
            .get("messages")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let has_images = P::has_any_image(&msgs);

        let mut resolved = roles::pick(
            &cfg,
            &state.catalog,
            role,
            &requested,
            os3_effort.as_deref(),
            has_images,
        );
        let mut fell_back = false;
        if out_of_limits(&state.store, resolved.backend) {
            if let Some(fb) =
                fallback_model(&cfg, &state.catalog, &state.store, role, os3_effort.as_deref(), resolved.backend, &resolved.slug, false)
            {
                resolved = fb;
                fell_back = true;
            }
        }

        let mut tools = body
            .get("tools")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        if let Some(fns) = body.get("functions").and_then(Value::as_array) {
            tools = fns.iter().map(|f| json!({ "function": f })).collect();
        }
        let task = if msgs.is_empty() {
            None
        } else {
            Some(sessions::task_key(&msgs, &tools))
        };
        let forced = if tools.is_empty() {
            None
        } else {
            P::forced_tool(&body)
        };
        let node_src = msgs
            .iter()
            .filter(|m| m.get("role").and_then(Value::as_str) == Some("system"))
            .map(|m| P::text_of(m.get("content"), None))
            .collect::<Vec<_>>()
            .join("\n");

        let rid = state.store.request_start(
            task.as_deref(),
            source,
            &resolved.display_id(),
            resolved.backend.as_str(),
            body.get("stream").and_then(Value::as_bool).unwrap_or(false),
            tools.len(),
            msgs.len(),
            body_bytes,
            role.as_str(),
        );

        Self {
            state,
            cfg,
            body,
            role,
            requested,
            os3_effort,
            resolved,
            fell_back,
            msgs,
            tools,
            task,
            forced,
            node_src,
            rid,
            tid: None,
            tracked: false,
            started: now_secs(),
            cancel,
            stream_sink,
            streamed: String::new(),
            first_out: None,
            total_usage: Usage::default(),
            result_kind: String::new(),
            result_calls: Vec::new(),
        }
    }

    pub fn rid(&self) -> i64 {
        self.rid
    }

    pub fn task(&self) -> Option<&str> {
        self.task.as_deref()
    }

    fn ev(&self, kind: &str, msg: &str, level: &str) {
        let t = self.task.as_deref().unwrap_or("-");
        if level == "error" || level == "warn" {
            warn!("[{t}] {kind}: {msg}");
        } else {
            info!("[{t}] {kind}: {msg}");
        }
        self.state
            .store
            .event(kind, msg, self.task.as_deref(), "router", level, None);
    }

    fn own_images(&self) -> bool {
        self.resolved.backend == Backend::Codex
            && self.cfg.codex_images
            && self.tools.iter().any(|t| {
                t.get("function")
                    .unwrap_or(t)
                    .get("name")
                    .and_then(Value::as_str)
                    == Some("image_generate")
            })
    }

    fn new_generated_images(&self) -> Vec<String> {
        let Some(ref tid) = self.tid else {
            return Vec::new();
        };
        let dir = roles::codex_home().join("generated_images").join(tid);
        let Ok(entries) = fs::read_dir(dir) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for e in entries.flatten() {
            let p = e.path();
            if let Ok(meta) = e.metadata() {
                if let Ok(mt) = meta.modified() {
                    let secs = mt
                        .duration_since(UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_secs_f64();
                    if secs >= self.started - 1.0 {
                        out.push(p.to_string_lossy().to_string());
                    }
                }
            }
        }
        out.sort();
        out
    }

    fn hand_over_images(&self, d: Value) -> Value {
        if !self.own_images() {
            return d;
        }
        let new = self.new_generated_images();
        if new.is_empty() {
            return d;
        }
        let calls: Vec<Value> = if d.get("kind").and_then(Value::as_str) == Some("tool_call") {
            d.get("calls")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .filter(|c| c.get("tool").and_then(Value::as_str).is_some())
                .collect()
        } else {
            Vec::new()
        };
        let mut given: HashSet<String> = HashSet::new();
        for c in &calls {
            if c.get("tool").and_then(Value::as_str) == Some("report_result_files") {
                if let Some(a_str) = c.get("arguments_json").and_then(Value::as_str) {
                    if let Ok(args) = repair::load_args(a_str) {
                        if let Some(fs_arr) = args.get("files").and_then(Value::as_array) {
                            for f in fs_arr {
                                if let Some(p) = f.get("path").and_then(Value::as_str).or_else(|| f.as_str()) {
                                    given.insert(p.to_string());
                                }
                            }
                        }
                    }
                }
            }
        }
        let missing: Vec<String> = new.into_iter().filter(|f| !given.contains(f)).collect();
        if missing.is_empty() {
            return d;
        }
        let spec = self.tools.iter().find_map(|t| {
            let f = t.get("function").unwrap_or(t);
            (f.get("name").and_then(Value::as_str) == Some("report_result_files")).then_some(f)
        });
        let items_type = spec
            .and_then(|s| s.get("parameters"))
            .and_then(|p| p.get("properties"))
            .and_then(|p| p.get("files"))
            .and_then(|f| f.get("items"))
            .and_then(|i| i.get("type"))
            .and_then(Value::as_str);

        let files_val = if items_type == Some("object") {
            let Some(node) = repair::local_node(&self.node_src) else {
                self.ev("images_not_handed_over", "no local node id in node list", "warn");
                return d;
            };
            Value::Array(
                missing
                    .iter()
                    .map(|f| json!({ "node_id": node, "path": f, "deliverToUser": true }))
                    .collect(),
            )
        } else {
            Value::Array(missing.iter().cloned().map(Value::String).collect())
        };

        self.ev(
            "images_handed_over",
            &format!("{} generated image(s) added to report_result_files", missing.len()),
            "info",
        );
        let mut all_calls = calls;
        all_calls.push(json!({
            "tool": "report_result_files",
            "arguments_json": json!({ "files": files_val }).to_string()
        }));
        json!({ "kind": "tool_call", "content": "", "calls": all_calls })
    }

    fn build_prompt(&self, full: bool, delta_start: Option<usize>) -> (Images, String) {
        let src: &[Value] = if full {
            &self.msgs
        } else {
            let idx = delta_start.unwrap_or(0).min(self.msgs.len());
            &self.msgs[idx..]
        };
        let mut imgs = Images::new(src, self.cfg.max_images);
        let strict_json = !self.tools.is_empty() && !self.resolved.backend.supports_native_schema();
        let mut p = P::flatten(
            src,
            &self.tools,
            Some(&mut imgs),
            full,
            if full { None } else { Some(&self.msgs) },
            self.own_images(),
            strict_json,
        );
        if let Some(ref f) = self.forced {
            p.push_str(&P::force_nudge(f));
        }
        if !self.tools.is_empty() {
            let streak = P::observe_streak(&self.msgs);
            if streak >= P::LOOP_LIMIT {
                p.push_str(&P::loop_nudge(streak));
                self.ev("loop_nudge", &format!("{streak} observe-only turns, nudging to act"), "info");
            }
            if P::unconfirmed(&self.msgs) {
                p.push_str(P::UNCONFIRMED_NUDGE);
                self.ev("unconfirmed_nudge", "RESULT_UNCONFIRMED: asking for fresh evidence", "info");
            }
            let probes = P::probe_streak(&self.msgs);
            if probes >= P::PROBE_LIMIT && probes % 4 == 0 {
                p.push_str(&P::probe_nudge(probes));
                self.ev("probe_nudge", &format!("{probes} browser probes without screenshot"), "info");
            }
        }
        (imgs, p)
    }

    async fn call_backend(
        &mut self,
        prompt: &str,
        images: &[crate::types::ImageData],
        resume: Option<&str>,
        keep: bool,
        allow_stream: bool,
    ) -> Result<(String, Option<String>), RunnerError> {
        let should_stream = allow_stream
            && self.stream_sink.is_some()
            && self.streamed.is_empty()
            && self.cfg.stream_chat
            && self.resolved.backend.supports_streaming()
            && (self.tools.is_empty()
                || (matches!(self.role, Role::Chat | Role::Worker)
                    && self.forced.is_none()
                    && !P::used_computer(&self.msgs)));

        let stream_state = Arc::new(Mutex::new((String::new(), None::<f64>)));
        let (on_text, fwd_handle) = if should_stream {
            let (raw_tx, mut raw_rx) = mpsc::unbounded_channel::<String>();
            let sink = self.stream_sink.clone().unwrap();
            let cancel = self.cancel.clone();
            let st = stream_state.clone();
            let has_tools = !self.tools.is_empty();
            let names: Vec<String> = self
                .tools
                .iter()
                .filter_map(|t| t.get("function").unwrap_or(t).get("name").and_then(Value::as_str).map(str::to_string))
                .collect();
            let handle = tokio::spawn(async move {
                let mut cs = if has_tools {
                    ContentStream::new_json()
                } else {
                    ContentStream::new_raw()
                };
                while let Some(delta) = raw_rx.recv().await {
                    let emit = cs.feed(&delta, |t| {
                        !t.trim().is_empty()
                            && !P::claims_unavailable(t, &names)
                            && !P::claims_not_found(t)
                    });
                    if let Some(chunk) = emit {
                        {
                            let mut g = st.lock();
                            if g.1.is_none() {
                                g.1 = Some(now_secs());
                            }
                            g.0.push_str(&chunk);
                        }
                        if sink.send(chunk).is_err() {
                            cancel.cancel();
                            break;
                        }
                    }
                }
            });
            (Some(raw_tx), Some(handle))
        } else {
            (None, None)
        };

        let schema = if !self.tools.is_empty() && self.resolved.backend.supports_native_schema() {
            Some(P::tool_schema())
        } else {
            None
        };

        let res = self
            .state
            .runners
            .run(
                &self.cfg,
                RunRequest {
                    backend: self.resolved.backend,
                    slug: &self.resolved.slug,
                    effort: &self.resolved.effort,
                    prompt,
                    schema,
                    images,
                    resume,
                    keep,
                    role: self.role,
                    image_gen: self.own_images(),
                    on_text,
                    cancel: self.cancel.clone(),
                },
            )
            .await;

        if let Some(h) = fwd_handle {
            let _ = h.await;
            let (s, fo) = stream_state.lock().clone();
            if !s.is_empty() {
                self.streamed = s;
                self.first_out = fo;
            }
        }

        let out = res?;
        self.total_usage.input_tokens += out.usage.input_tokens;
        self.total_usage.cached_input_tokens += out.usage.cached_input_tokens;
        self.total_usage.output_tokens += out.usage.output_tokens;
        self.total_usage.reasoning_output_tokens += out.usage.reasoning_output_tokens;
        self.state.store.add_tokens(self.rid, &out.usage);
        if let Some(ref rl) = out.limits {
            self.state
                .store
                .add_limits(rl, self.resolved.backend.as_str());
        }
        Ok((out.text, out.thread))
    }

    async fn extra_call(
        &mut self,
        name: &str,
        prompt_resume: &str,
        prompt_fresh: &str,
        images: &[crate::types::ImageData],
    ) -> Result<Option<(String, Option<String>)>, RunnerError> {
        let res = if let (Some(tid), true) = (self.tid.clone(), self.tracked) {
            self.call_backend(prompt_resume, &[], Some(&tid), true, false).await
        } else {
            self.call_backend(prompt_fresh, images, None, self.tracked, false).await
        };
        match res {
            Ok(pair) => Ok(Some(pair)),
            Err(RunnerError::ClientGone) => Err(RunnerError::ClientGone),
            Err(e) => {
                let msg = e.to_string();
                let short = &msg[..msg.floor_char_boundary(msg.len().min(160))];
                self.ev(
                    &format!("{name}_failed"),
                    &format!("{short}; keeping original answer"),
                    "warn",
                );
                Ok(None)
            }
        }
    }

    pub async fn run(mut self) -> Result<TurnOutput, TurnError> {
        let (tracked, mut thread, thread_backend, mut delta_start, via_anchor, hashes) =
            if !self.tools.is_empty() && !self.msgs.is_empty() {
                if let Some(ref k) = self.task {
                    let p = self.state.sessions.plan(&self.state.store, k, &self.msgs);
                    (p.tracked, p.thread, p.thread_backend, p.delta_start, p.via_anchor, p.hashes)
                } else {
                    (false, None, None, None, false, Vec::new())
                }
            } else {
                (false, None, None, None, false, Vec::new())
            };
        self.tracked = tracked;

        if thread.is_some() && thread_backend.is_some_and(|tb| tb != self.resolved.backend) {
            self.ev(
                "thread_dropped",
                &format!(
                    "thread belongs to another backend ({:?}): {} starts fresh",
                    thread_backend, self.resolved.backend
                ),
                "info",
            );
            thread = None;
            delta_start = None;
        }

        let (mut images, mut prompt) = self.build_prompt(thread.is_none(), delta_start);
        if prompt.is_empty() {
            self.finish_session(hashes, false, None);
            return Err(TurnError::Engine("no messages".into()));
        }

        let mut mode = if thread.is_none() {
            "fresh"
        } else if via_anchor {
            "resume·anchor"
        } else {
            "resume"
        };

        let first_res = self
            .call_backend(&prompt, &images.files, thread.as_deref(), self.tracked, true)
            .await;

        let main_res: Result<(String, Option<String>), RunnerError> = match first_res {
            Ok(v) => Ok(v),
            Err(RunnerError::ClientGone) => Err(RunnerError::ClientGone),
            Err(RunnerError::UsageLimit { msg, resets, plan }) => {
                if let Some(fb) = fallback_model(
                    &self.cfg,
                    &self.state.catalog,
                    &self.state.store,
                    self.role,
                    self.os3_effort.as_deref(),
                    self.resolved.backend,
                    &self.resolved.slug,
                    plan,
                ) {
                    let prev_b = self.resolved.backend;
                    self.state
                        .store
                        .kv_set(&format!("limited:{prev_b}"), &json!(now_secs() + 900.0));
                    self.ev(
                        "fallback",
                        &format!(
                            "{} limit reached: {} switched to {}{}",
                            prev_b.display_name(),
                            self.role.label(),
                            fb.display_id(),
                            if resets.is_empty() { String::new() } else { format!(" (resets at {resets})") }
                        ),
                        "warn",
                    );
                    self.resolved = fb;
                    self.fell_back = true;
                    (images, prompt) = self.build_prompt(true, None);
                    mode = "fallback";
                    self.call_backend(&prompt, &images.files, None, self.tracked, false)
                        .await
                } else {
                    Err(RunnerError::UsageLimit { msg, resets, plan })
                }
            }
            Err(RunnerError::SignedOut(msg)) => {
                if let Some(fb) = fallback_model(
                    &self.cfg,
                    &self.state.catalog,
                    &self.state.store,
                    self.role,
                    self.os3_effort.as_deref(),
                    self.resolved.backend,
                    &self.resolved.slug,
                    false,
                ) {
                    let prev_b = self.resolved.backend;
                    self.state
                        .store
                        .kv_set(&format!("limited:{prev_b}"), &json!(now_secs() + 900.0));
                    self.ev(
                        "fallback",
                        &format!(
                            "{} signed out: {} switched to {}",
                            prev_b.display_name(),
                            self.role.label(),
                            fb.display_id()
                        ),
                        "warn",
                    );
                    self.resolved = fb;
                    self.fell_back = true;
                    (images, prompt) = self.build_prompt(true, None);
                    mode = "fallback";
                    self.call_backend(&prompt, &images.files, None, self.tracked, false)
                        .await
                } else {
                    Err(RunnerError::SignedOut(msg))
                }
            }
            Err(e) => {
                let is_hung = matches!(e, RunnerError::Hung(_));
                if !thread.is_some() && !is_hung {
                    Err(e)
                } else {
                    let es = e.to_string();
                    self.ev(
                        "retry",
                        &format!("{}; retrying fresh", &es[..es.floor_char_boundary(es.len().min(120))]),
                        "warn",
                    );
                    (images, prompt) = self.build_prompt(true, None);
                    mode = "fresh(retry)";
                    self.call_backend(&prompt, &images.files, None, self.tracked, false)
                        .await
                }
            }
        };

        let final_mode = if self.fell_back && mode != "fallback" {
            format!("{mode}·fallback")
        } else {
            mode.to_string()
        };

        match main_res {
            Ok((mut raw, tid)) => {
                self.tid = tid;
                if !self.tools.is_empty() {
                    match self.corrections(raw.clone(), &prompt, &images.files).await {
                        Ok(r) => raw = r,
                        Err(RunnerError::ClientGone) => {
                            self.ev("client_gone", "client hung up during correction", "warn");
                            self.finish_session(hashes, false, None);
                            self.state.store.request_end(
                                self.rid,
                                "gone",
                                None,
                                Some(&final_mode),
                                images.files.len(),
                                Some(&self.resolved.display_id()),
                                Some(self.resolved.backend.as_str()),
                                self.first_out,
                                None,
                                None,
                            );
                            return Err(TurnError::ClientGone);
                        }
                        Err(_) => {}
                    }
                }
                match self.to_message(&raw) {
                    Ok((msg, finish)) => {
                        self.capture(&prompt, Some(&raw));
                        self.finish_session(hashes, true, Some(&msg));
                        self.state.store.request_end(
                            self.rid,
                            "ok",
                            None,
                            Some(&final_mode),
                            images.files.len(),
                            Some(&self.resolved.display_id()),
                            Some(self.resolved.backend.as_str()),
                            self.first_out,
                            Some(&self.result_kind),
                            Some(&self.result_calls),
                        );
                        Ok(TurnOutput {
                            requested: self.requested,
                            message: msg,
                            finish_reason: finish,
                            streamed: self.streamed,
                            usage: self.total_usage,
                        })
                    }
                    Err(e) => {
                        self.capture(&prompt, Some(&raw));
                        self.finish_session(hashes, false, None);
                        self.ev("error", &e, "error");
                        self.state.store.request_end(
                            self.rid,
                            "error",
                            Some(&e[..e.floor_char_boundary(e.len().min(500))]),
                            Some(&final_mode),
                            images.files.len(),
                            Some(&self.resolved.display_id()),
                            Some(self.resolved.backend.as_str()),
                            self.first_out,
                            None,
                            None,
                        );
                        Err(TurnError::Engine(e))
                    }
                }
            }
            Err(RunnerError::SignedOut(msg)) => {
                self.ev("usage_limit", &msg[..msg.floor_char_boundary(msg.len().min(200))], "error");
                let hint = match self.resolved.backend {
                    Backend::Claude => "run `claude`, then `/login`",
                    Backend::Codex => "run `codex login`",
                    Backend::Agy => "run `agy login`",
                    Backend::Vibe => "run `vibe-acp --setup`",
                };
                let text = format!(
                    "⚠️ {} is signed out. In a terminal, {hint}. Nothing was done.",
                    self.resolved.backend.display_name()
                );
                let out_msg = json!({ "role": "assistant", "content": text });
                self.finish_session(hashes, false, None);
                self.state.store.request_end(
                    self.rid,
                    "limit",
                    None,
                    Some(&final_mode),
                    images.files.len(),
                    Some(&self.resolved.display_id()),
                    Some(self.resolved.backend.as_str()),
                    self.first_out,
                    Some("text"),
                    None,
                );
                Ok(TurnOutput {
                    requested: self.requested,
                    message: out_msg,
                    finish_reason: "stop".into(),
                    streamed: String::new(),
                    usage: self.total_usage,
                })
            }
            Err(RunnerError::UsageLimit { msg, resets, plan }) => {
                self.ev("usage_limit", &msg[..msg.floor_char_boundary(msg.len().min(200))], "error");
                let text = if plan {
                    format!(
                        "⚠️ {} is not included in your {} plan: {}. Pick another model in the dashboard.",
                        self.resolved.slug,
                        self.resolved.backend.display_name(),
                        &msg[..msg.floor_char_boundary(msg.len().min(200))]
                    )
                } else {
                    self.state.store.kv_set(
                        "usage_limit",
                        &json!({ "ts": now_secs(), "resets": resets, "backend": self.resolved.backend.as_str() }),
                    );
                    let when = if resets.is_empty() {
                        String::new()
                    } else {
                        format!(" — resets at {resets}")
                    };
                    format!(
                        "⚠️ {} usage limit reached{when}. Nothing was done; try again after the reset.",
                        self.resolved.backend.display_name()
                    )
                };
                let out_msg = json!({ "role": "assistant", "content": text });
                self.finish_session(hashes, false, None);
                self.state.store.request_end(
                    self.rid,
                    "limit",
                    None,
                    Some(&final_mode),
                    images.files.len(),
                    Some(&self.resolved.display_id()),
                    Some(self.resolved.backend.as_str()),
                    self.first_out,
                    Some("text"),
                    None,
                );
                Ok(TurnOutput {
                    requested: self.requested,
                    message: out_msg,
                    finish_reason: "stop".into(),
                    streamed: String::new(),
                    usage: self.total_usage,
                })
            }
            Err(RunnerError::ClientGone) => {
                self.ev("client_gone", "client hung up, backend cancelled", "warn");
                self.finish_session(hashes, false, None);
                self.state.store.request_end(
                    self.rid,
                    "gone",
                    None,
                    Some(&final_mode),
                    images.files.len(),
                    Some(&self.resolved.display_id()),
                    Some(self.resolved.backend.as_str()),
                    self.first_out,
                    None,
                    None,
                );
                Err(TurnError::ClientGone)
            }
            Err(e) => {
                let es = e.to_string();
                self.ev("error", &es[..es.floor_char_boundary(es.len().min(300))], "error");
                self.capture(&prompt, None);
                self.finish_session(hashes, false, None);
                self.state.store.request_end(
                    self.rid,
                    "error",
                    Some(&es[..es.floor_char_boundary(es.len().min(500))]),
                    Some(&final_mode),
                    images.files.len(),
                    Some(&self.resolved.display_id()),
                    Some(self.resolved.backend.as_str()),
                    self.first_out,
                    None,
                    None,
                );
                Err(TurnError::Engine(es))
            }
        }
    }

    fn finish_session(&self, hashes: Vec<String>, ok: bool, reply: Option<&Value>) {
        if self.tracked {
            if let Some(ref k) = self.task {
                self.state.sessions.done(
                    &self.state.store,
                    k,
                    self.resolved.backend,
                    self.tid.as_deref(),
                    &self.msgs,
                    hashes,
                    ok,
                    reply,
                );
            }
        }
    }

    async fn corrections(
        &mut self,
        mut raw: String,
        prompt: &str,
        images: &[crate::types::ImageData],
    ) -> Result<String, RunnerError> {
        if !self.streamed.is_empty() {
            return Ok(raw);
        }
        let names: Vec<String> = self
            .tools
            .iter()
            .filter_map(|t| t.get("function").unwrap_or(t).get("name").and_then(Value::as_str).map(str::to_string))
            .collect();

        let d = P::parse_decision(&raw).unwrap_or(Value::Null);
        if d.get("kind").and_then(Value::as_str) == Some("final") {
            let content = d.get("content").and_then(Value::as_str).unwrap_or("");
            if P::claims_unavailable(content, &names) {
                self.ev("false_unavailable", &content[..content.floor_char_boundary(content.len().min(160))], "info");
                if let Some((r, t)) = self
                    .extra_call("false_unavailable", P::RETRY_NUDGE.trim(), &format!("{prompt}{}", P::RETRY_NUDGE), images)
                    .await?
                {
                    raw = r;
                    if t.is_some() {
                        self.tid = t;
                    }
                }
            }
        }

        if let Some(ref forced) = self.forced.clone() {
            let cur_kind = P::parse_decision(&raw)
                .and_then(|v| v.get("kind").and_then(Value::as_str).map(str::to_string));
            if cur_kind.as_deref() != Some("tool_call") {
                self.ev("forced_tool", &format!("{forced} required; retrying once"), "warn");
                let nudge = P::force_nudge(forced);
                if let Some((r, t)) = self
                    .extra_call("forced_tool", nudge.trim(), &format!("{prompt}{nudge}"), images)
                    .await?
                {
                    if P::parse_decision(&r).and_then(|v| v.get("kind").and_then(Value::as_str).map(str::to_string)).as_deref() == Some("tool_call") {
                        raw = r;
                        if t.is_some() {
                            self.tid = t;
                        }
                    }
                }
            }
        }

        let own_img = self.own_images();
        let mut problems = repair::decision_problems(
            &P::parse_decision(&raw).unwrap_or(Value::Null),
            &self.tools,
            &self.node_src,
            own_img,
        );
        for _ in 0..2 {
            if problems.is_empty() {
                break;
            }
            let blank = P::parse_decision(&raw).and_then(|v| v.get("kind").and_then(Value::as_str).map(str::to_string)).as_deref() == Some("final");
            let note = if blank {
                P::EMPTY_NUDGE.to_string()
            } else {
                P::validate_nudge(&problems)
            };
            let joined = problems.join("; ");
            self.ev(
                if blank { "empty_response" } else { "invalid_calls" },
                &joined[..joined.floor_char_boundary(joined.len().min(300))],
                "warn",
            );
            let fresh = format!(
                "{prompt}\n\nYour reply was: {}{note}",
                &raw[..raw.floor_char_boundary(raw.len().min(4000))]
            );
            let Some((r, t)) = self.extra_call("fix", note.trim(), &fresh, images).await? else {
                break;
            };
            let left = repair::decision_problems(
                &P::parse_decision(&r).unwrap_or(Value::Null),
                &self.tools,
                &self.node_src,
                own_img,
            );
            self.ev("fix_result", &format!("{} -> {} problem(s)", problems.len(), left.len()), "info");
            if left.len() < problems.len() {
                raw = r;
                if t.is_some() {
                    self.tid = t;
                }
                problems = left;
            }
        }

        let mut d = P::parse_decision(&raw).unwrap_or(Value::Null);
        if d.get("kind").and_then(Value::as_str) == Some("final") && P::used_browser(&self.msgs) {
            let content = d.get("content").and_then(Value::as_str).unwrap_or("");
            if P::claims_not_found(content) {
                let fresh = format!(
                    "{prompt}\n\nYour draft final answer was: {}{}",
                    &content[..content.floor_char_boundary(content.len().min(2000))],
                    P::NOT_FOUND_NUDGE
                );
                if let Some((r, t)) = self
                    .extra_call("not_found", P::NOT_FOUND_NUDGE.trim(), &fresh, images)
                    .await?
                {
                    let d2 = P::parse_decision(&r).unwrap_or(Value::Null);
                    let k2 = d2.get("kind").and_then(Value::as_str).unwrap_or("");
                    if matches!(k2, "final" | "tool_call")
                        && repair::decision_problems(&d2, &self.tools, &self.node_src, own_img).is_empty()
                    {
                        raw = r;
                        if t.is_some() {
                            self.tid = t;
                        }
                        d = d2;
                    }
                }
            }
        }

        if d.get("kind").and_then(Value::as_str) == Some("final") && P::used_computer(&self.msgs) {
            let content = d.get("content").and_then(Value::as_str).unwrap_or("");
            let fresh = format!(
                "{prompt}\n\nYour draft final answer was: {}{}",
                &content[..content.floor_char_boundary(content.len().min(2000))],
                P::VERIFY_NUDGE
            );
            if let Some((r, t)) = self
                .extra_call("verify", P::VERIFY_NUDGE.trim(), &fresh, images)
                .await?
            {
                let d2 = P::parse_decision(&r).unwrap_or(Value::Null);
                let k2 = d2.get("kind").and_then(Value::as_str).unwrap_or("");
                if matches!(k2, "final" | "tool_call")
                    && repair::decision_problems(&d2, &self.tools, &self.node_src, own_img).is_empty()
                {
                    raw = r;
                    if t.is_some() {
                        self.tid = t;
                    }
                }
            }
        }

        Ok(raw)
    }

    fn to_message(&mut self, raw: &str) -> Result<(Value, String), String> {
        self.result_kind = "text".into();
        self.result_calls.clear();
        if self.tools.is_empty() {
            return Ok((json!({ "role": "assistant", "content": raw }), "stop".into()));
        }
        let d = self.hand_over_images(P::parse_decision(raw).unwrap_or(Value::Null));
        let calls: Vec<Value> = if let Some(arr) = d.get("calls").and_then(Value::as_array) {
            arr.iter()
                .filter(|c| c.get("tool").and_then(Value::as_str).is_some())
                .cloned()
                .collect()
        } else if d.get("tool").and_then(Value::as_str).is_some() {
            vec![d.clone()]
        } else {
            Vec::new()
        };

        if d.get("kind").and_then(Value::as_str) != Some("tool_call") || calls.is_empty() {
            self.result_kind = "final".into();
            let content = d
                .get("content")
                .and_then(Value::as_str)
                .unwrap_or(raw);
            if content.trim().is_empty() {
                return Err("model returned an empty final answer after correction retries".into());
            }
            return Ok((json!({ "role": "assistant", "content": content }), "stop".into()));
        }

        let by_name: HashMap<&str, &Value> = self
            .tools
            .iter()
            .filter_map(|t| {
                let f = t.get("function").unwrap_or(t);
                f.get("name").and_then(Value::as_str).map(|n| (n, f))
            })
            .collect();

        let mut out = Vec::with_capacity(calls.len());
        for c in calls {
            let name = c.get("tool").and_then(Value::as_str).unwrap_or("").to_string();
            let raw_args = match c.get("arguments_json") {
                Some(Value::String(s)) if !s.is_empty() => s.clone(),
                Some(other) if !other.is_null() => other.to_string(),
                _ => "{}".into(),
            };
            let final_args = match repair::load_args(&raw_args) {
                Ok(parsed) => {
                    if let Some(map) = parsed.as_object().cloned() {
                        let before = Value::Object(map.clone()).to_string();
                        let fixed = repair::fix_computer_use(
                            &name,
                            repair::fix_node_id(map, by_name.get(name.as_str()).copied(), &self.node_src),
                        );
                        let after = Value::Object(fixed).to_string();
                        if after != before {
                            self.ev(
                                "call_fixed",
                                &format!(
                                    "{name}: {} -> {}",
                                    &before[..before.floor_char_boundary(before.len().min(100))],
                                    &after[..after.floor_char_boundary(after.len().min(100))]
                                ),
                                "info",
                            );
                        }
                        after
                    } else {
                        parsed.to_string()
                    }
                }
                Err(e) => {
                    self.ev("unparseable_args", &format!("{name}: {e}"), "warn");
                    raw_args
                }
            };
            let id = format!("call_{}", &Uuid::new_v4().simple().to_string()[..24]);
            out.push(json!({
                "id": id,
                "type": "function",
                "function": { "name": name, "arguments": final_args }
            }));
        }

        let before_n = out.len();
        out = repair::add_missing_feed(out, &self.tools);
        if out.len() > before_n {
            self.ev("feed_added", "capture without feed_image, added feed_image", "info");
        }
        self.result_kind = "tool_call".into();
        self.result_calls = out
            .iter()
            .filter_map(|tc| tc.get("function").and_then(|f| f.get("name")).and_then(Value::as_str).map(str::to_string))
            .collect();

        Ok((
            json!({ "role": "assistant", "content": Value::Null, "tool_calls": out }),
            "tool_calls".into(),
        ))
    }

    fn capture(&self, prompt: &str, raw: Option<&str>) {
        if !self.cfg.captures {
            return;
        }
        let dir = self
            .state
            .cfg
            .home()
            .join("captures")
            .join(self.task.as_deref().unwrap_or("none"));
        if fs::create_dir_all(&dir).is_err() {
            return;
        }
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let path = dir.join(format!("{ts}-{}.json", self.rid));
        let payload = json!({ "request": self.body, "prompt": prompt, "raw": raw });
        let _ = fs::write(path, payload.to_string());
    }
}

pub fn out_of_limits(store: &Store, backend: Backend) -> bool {
    store
        .kv_get(&format!("limited:{backend}"))
        .and_then(|v| v.as_f64())
        .is_some_and(|t| t > now_secs())
}

#[allow(clippy::too_many_arguments)]
fn fallback_model(
    cfg: &Config,
    catalog: &ModelCatalog,
    store: &Store,
    role: Role,
    os3_effort: Option<&str>,
    cur_backend: Backend,
    cur_slug: &str,
    plan_error: bool,
) -> Option<ResolvedModel> {
    if plan_error {
        return None;
    }
    let fb = roles::pick_fallback(cfg, catalog, role, os3_effort)?;
    if fb.backend == cur_backend && fb.slug == cur_slug {
        return None;
    }
    if fb.backend != cur_backend && out_of_limits(store, fb.backend) {
        return None;
    }
    Some(fb)
}
