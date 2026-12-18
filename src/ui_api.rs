use chrono::{DateTime, Local};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::process::Command;

use crate::config::{Config, RoleTarget, VERSION, expand_tilde};
use crate::engine::{AppState, out_of_limits};
use crate::roles::{self, backend_binary};
use crate::types::{Backend, Role, now_secs};
use crate::watchdog;

pub struct ApiResponse {
    pub status: u16,
    pub body: Value,
}

impl ApiResponse {
    fn ok(body: Value) -> Self {
        Self { status: 200, body }
    }
    fn err(status: u16, msg: impl Into<String>) -> Self {
        Self {
            status,
            body: json!({ "error": msg.into() }),
        }
    }
}

pub fn backend_status(state: &AppState, cfg: &Config) -> Value {
    let mut map = serde_json::Map::new();
    for b in Backend::ALL {
        let path = backend_binary(cfg, b);
        map.insert(
            b.as_str().to_string(),
            json!({
                "installed": path.is_some(),
                "path": path.map(|p| p.to_string_lossy().to_string()),
                "daemon_alive": state.runners.is_daemon_alive(b),
                "limited": out_of_limits(&state.store, b),
                "display_name": b.display_name(),
            }),
        );
    }
    Value::Object(map)
}

pub fn doctor(cfg: &Config) -> Vec<Value> {
    let mut checks = Vec::new();
    for b in Backend::ALL {
        let path = backend_binary(cfg, b);
        let detail = if let Some(ref p) = path {
            let ver = probe_version(p, b);
            match ver {
                Some(v) => format!("{} ({v})", p.display()),
                None => p.display().to_string(),
            }
        } else {
            "not found on PATH or ~/.local/bin".into()
        };
        checks.push(json!({
            "check": format!("{} installed", b.display_name()),
            "ok": path.is_some(),
            "detail": detail
        }));
    }
    let a = watchdog::agent_status();
    checks.push(json!({
        "check": "rabbit-agent installed",
        "ok": watchdog::agent_installed(),
        "detail": if watchdog::agent_installed() { "~/.rabbit-agent" } else { "not installed" }
    }));
    checks.push(json!({
        "check": "rabbit-agent connected",
        "ok": a.as_ref().is_some_and(|x| x.running && x.status.as_deref() == Some("connected")),
        "detail": a.as_ref().map(|x| format!(
            "{} pid {} v{}",
            x.status.as_deref().unwrap_or("?"),
            x.pid.unwrap_or(0),
            x.version.as_deref().unwrap_or("?")
        )).unwrap_or_else(|| "no status file".into())
    }));
    checks
}

fn probe_version(path: &std::path::Path, backend: Backend) -> Option<String> {
    let arg = match backend {
        Backend::Vibe => "-v",
        _ => "--version",
    };
    let out = Command::new(path).arg(arg).output().ok()?;
    let txt = String::from_utf8_lossy(&out.stdout).trim().to_string();
    let line = txt.lines().next()?.trim().to_string();
    if line.is_empty() { None } else { Some(line) }
}

fn clean_roles(val: &Value, cfg: &Config, state: &AppState) -> HashMap<String, RoleTarget> {
    let mut out = HashMap::new();
    let Some(obj) = val.as_object() else {
        return out;
    };
    for role in Role::ALL {
        let Some(r) = obj.get(role.as_str()).and_then(Value::as_object) else {
            continue;
        };
        let model = r
            .get("model")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if model.is_empty() || model.len() > 96 {
            continue;
        }
        if !model
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | '/'))
        {
            continue;
        }
        let backend_opt = r
            .get("backend")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let (exp_b, slug, _) = roles::parse_model_spec(&model);
        let inst = roles::InstalledBackends::detect(cfg);
        let b = exp_b
            .or_else(|| backend_opt.as_deref().and_then(|s| s.parse().ok()))
            .unwrap_or_else(|| roles::infer_backend(&slug, &inst));
        let raw_eff = r
            .get("effort")
            .and_then(Value::as_str)
            .unwrap_or("medium")
            .trim();
        let effort = state.catalog.fit_effort(cfg, b, &slug, raw_eff);
        out.insert(
            role.as_str().to_string(),
            RoleTarget {
                model,
                effort,
                backend: Some(b.as_str().to_string()),
            },
        );
    }
    out
}

pub async fn handle(
    state: &AppState,
    method: &str,
    path: &str,
    data: Value,
    query: &HashMap<String, String>,
) -> ApiResponse {
    let cfg = state.cfg.get();
    match (method, path) {
        ("GET", "status") => {
            let lims = state.store.latest_limits();
            let (_, last_ts, req_count) = state.store.request_summary();
            let last_str = last_ts
                .and_then(|t| DateTime::from_timestamp(t as i64, 0))
                .map(|dt| dt.with_timezone(&Local).format("%H:%M:%S").to_string());
            let fallback_active: Vec<&str> = Backend::ALL
                .into_iter()
                .filter(|b| out_of_limits(&state.store, *b))
                .map(Backend::as_str)
                .collect();
            ApiResponse::ok(json!({
                "version": VERSION,
                "pid": std::process::id(),
                "time": now_secs(),
                "backends": backend_status(state, &cfg),
                "limits_all": lims,
                "fallback_active": fallback_active,
                "usage_limit": state.store.kv_get("usage_limit"),
                "agent": watchdog::agent_status(),
                "watchdog": state.store.kv_get("watchdog_last").unwrap_or_else(|| json!({})),
                "running": state.store.running_count(),
                "total_requests": req_count,
                "last_request": last_str,
                "endpoint": format!("http://127.1:{}/v1", cfg.port),
            }))
        }
        ("GET", "models") => ApiResponse::ok(json!(state.catalog.all(&cfg))),
        ("GET", "usage") => {
            let hours: f64 = query
                .get("hours")
                .and_then(|s| s.parse().ok())
                .unwrap_or(24.0);
            ApiResponse::ok(state.store.usage_stats(hours))
        }
        ("GET", "requests") => {
            let limit: usize = query
                .get("limit")
                .and_then(|s| s.parse().ok())
                .unwrap_or(100)
                .min(500);
            ApiResponse::ok(json!(state.store.recent_requests(limit)))
        }
        ("GET", "events") => {
            let source = query.get("source").map(String::as_str).unwrap_or("");
            let limit: usize = query
                .get("limit")
                .and_then(|s| s.parse().ok())
                .unwrap_or(200)
                .min(500);
            ApiResponse::ok(json!(state.store.recent_events(source, limit)))
        }
        ("GET", "doctor") => {
            let mut checks = tokio::task::spawn_blocking(move || doctor(&cfg))
                .await
                .unwrap_or_default();
            let (_, last, n) = state.store.request_summary();
            let last_s = last
                .and_then(|t| DateTime::from_timestamp(t as i64, 0))
                .map(|dt| dt.with_timezone(&Local).format("%H:%M:%S").to_string())
                .unwrap_or_default();
            checks.push(json!({
                "check": "OS3 has called this router",
                "ok": n > 0,
                "detail": if n > 0 { format!("{n} requests (last {last_s})") } else { "not yet".into() }
            }));
            ApiResponse::ok(json!(checks))
        }
        ("GET", "config") => ApiResponse::ok(serde_json::to_value(&cfg).unwrap_or(Value::Null)),
        ("POST", "config") => {
            let Some(mut obj) = data.as_object().cloned() else {
                return ApiResponse::err(400, "body must be JSON object");
            };
            const EDITABLE: &[&str] = &[
                "model",
                "effort",
                "bind",
                "port",
                "captures",
                "retention_days",
                "webhook",
                "watchdog",
                "restart_agent",
                "fallback",
                "codex_bin",
                "claude_bin",
                "agy_bin",
                "vibe_bin",
                "prewarm",
                "stream_chat",
                "compact_tokens",
                "codex_images",
                "max_concurrency",
                "max_images",
                "hang_idle_s",
                "hang_max_s",
                "role_routing",
                "roles",
            ];
            obj.retain(|k, _| EDITABLE.contains(&k.as_str()));

            for bin_key in ["codex_bin", "claude_bin", "agy_bin", "vibe_bin"] {
                if let Some(v) = obj.get(bin_key).and_then(Value::as_str) {
                    let trimmed = v.trim();
                    if !trimmed.is_empty() {
                        let p = expand_tilde(trimmed);
                        if !p.is_file() {
                            return ApiResponse::err(400, format!("no such file: {}", p.display()));
                        }
                        obj.insert(bin_key.into(), Value::String(p.to_string_lossy().to_string()));
                    } else {
                        obj.insert(bin_key.into(), Value::String(String::new()));
                    }
                }
            }

            if let Some(wh) = obj.get("webhook").and_then(Value::as_str) {
                let t = wh.trim();
                if !t.is_empty() && !t.starts_with("http://") && !t.starts_with("https://") {
                    return ApiResponse::err(400, "webhook must start with http:// or https://");
                }
                obj.insert("webhook".into(), Value::String(t.to_string()));
            }

            if let Some(r_val) = obj.remove("roles") {
                let mut merged = cfg.roles.clone();
                merged.extend(clean_roles(&r_val, &cfg, state));
                obj.insert("roles".into(), serde_json::to_value(merged).unwrap_or(Value::Null));
            }
            if let Some(fb_val) = obj.remove("fallback") {
                let cleaned = clean_roles(&fb_val, &cfg, state);
                obj.insert("fallback".into(), serde_json::to_value(cleaned).unwrap_or(Value::Null));
            }

            let restart_needed = obj.contains_key("bind") || obj.contains_key("port");
            let changed: Vec<String> = obj.keys().cloned().collect();
            match state.cfg.save_patch(Value::Object(obj)) {
                Ok(new_cfg) => {
                    state.store.event(
                        "config",
                        &format!("changed: {}", changed.join(", ")),
                        None,
                        "ui",
                        "info",
                        None,
                    );
                    ApiResponse::ok(json!({
                        "ok": true,
                        "restart_needed": restart_needed,
                        "model": new_cfg.model
                    }))
                }
                Err(e) => ApiResponse::err(400, e),
            }
        }
        ("POST", "key/rotate") => match state.cfg.rotate_key() {
            Ok(new_cfg) => {
                state.store.event(
                    "key_rotated",
                    "API key rotated — update it in OS3",
                    None,
                    "ui",
                    "warn",
                    None,
                );
                ApiResponse::ok(json!({ "api_key": new_cfg.api_key }))
            }
            Err(e) => ApiResponse::err(500, e),
        },
        ("POST", "agent/restart") => {
            let (ok, msg) = watchdog::restart_agent().await;
            state.store.event(
                "restart_agent",
                &format!("{msg} (from UI)"),
                None,
                "ui",
                if ok { "info" } else { "error" },
                None,
            );
            ApiResponse::ok(json!({ "ok": ok, "message": msg }))
        }
        ("POST", "prewarm") => {
            state.runners.prewarm(cfg);
            ApiResponse::ok(json!({ "ok": true }))
        }
        _ => ApiResponse::err(404, format!("unknown endpoint {method} /api/{path}")),
    }
}
