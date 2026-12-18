use chrono::DateTime;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::path::PathBuf;
use std::str::FromStr;
use std::time::{Duration, UNIX_EPOCH};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::config::{Config, expand_tilde};
use crate::engine::AppState;
use crate::roles::BACKGROUND_MARKERS;
use crate::store::win_label;
use crate::types::{Backend, now_secs};

const TICK_S: u64 = 15;
const QUIET_S: f64 = 120.0;
const RESTART_COOLDOWN_S: f64 = 600.0;
const DISCONNECTED_S: f64 = 180.0;
const DEDUPE_S: f64 = 600.0;

const SLOW_TOOLS: &[&str] = &[
    "wait",
    "ask_user",
    "create_task",
    "steer_task",
    "schedule_add",
    "schedule_update",
    "phone_call",
    "phone_call_status",
    "answer_worker_question",
];

fn agent_dir() -> PathBuf {
    expand_tilde("~/.rabbit-agent")
}

pub fn agent_installed() -> bool {
    agent_dir().is_dir()
}

pub fn pid_alive(pid: i64) -> bool {
    if pid <= 0 {
        return false;
    }
    unsafe { libc::kill(pid as libc::pid_t, 0) == 0 }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AgentStatus {
    pub status: Option<String>,
    pub pid: Option<i64>,
    pub version: Option<String>,
    #[serde(rename = "nodeId")]
    pub node_id: Option<String>,
    #[serde(rename = "updatedAt")]
    pub updated_at: Option<String>,
    #[serde(default)]
    pub running: bool,
}

pub fn agent_status() -> Option<AgentStatus> {
    let p = agent_dir().join("runtime").join("rabbit-agent.status.json");
    let bytes = fs::read(p).ok()?;
    let mut s: AgentStatus = serde_json::from_slice(&bytes).ok()?;
    s.running = s.pid.is_some_and(pid_alive);
    Some(s)
}

fn status_age_s(s: &Option<AgentStatus>) -> f64 {
    let p = agent_dir().join("runtime").join("rabbit-agent.status.json");
    let mut changed = fs::metadata(&p)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0);
    if let Some(st) = s {
        if let Some(ref upd) = st.updated_at {
            if let Ok(dt) = DateTime::parse_from_rfc3339(upd) {
                changed = dt.timestamp_millis() as f64 / 1000.0;
            }
        }
    }
    if changed <= 0.0 {
        0.0
    } else {
        (now_secs() - changed).max(0.0)
    }
}

fn tail_lines(path: &PathBuf, max_bytes: u64) -> Vec<String> {
    let Ok(mut f) = File::open(path) else {
        return Vec::new();
    };
    let len = f.metadata().map(|m| m.len()).unwrap_or(0);
    if len > max_bytes {
        let _ = f.seek(SeekFrom::Start(len - max_bytes));
    }
    let mut buf = Vec::new();
    if f.read_to_end(&mut buf).is_err() {
        return Vec::new();
    }
    String::from_utf8_lossy(&buf)
        .lines()
        .map(str::to_string)
        .collect()
}

fn log_tail(since_ts: f64, components: &[&str]) -> Vec<(f64, Value)> {
    let log_path = agent_dir().join("logs").join("agent.log");
    let mut lines = tail_lines(&log_path, 300_000);
    if let Some(second) = lines.get(1) {
        if let Ok(v) = serde_json::from_str::<Value>(second) {
            if let Some(ts) = v.get("timestamp").and_then(Value::as_str).and_then(parse_iso_ts) {
                if since_ts > 0.0 && ts > since_ts {
                    let prev = tail_lines(&agent_dir().join("logs").join("agent.1.log"), 300_000);
                    let mut combined = prev;
                    combined.extend(lines);
                    lines = combined;
                }
            }
        }
    }
    let mut out = Vec::new();
    for line in lines {
        let Ok(v) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        let Some(ts) = v.get("timestamp").and_then(Value::as_str).and_then(parse_iso_ts) else {
            continue;
        };
        if ts < since_ts {
            continue;
        }
        let comp = v.get("component").and_then(Value::as_str).unwrap_or("");
        if !components.is_empty() && !components.contains(&comp) {
            continue;
        }
        out.push((ts, v));
    }
    out
}

fn parse_iso_ts(s: &str) -> Option<f64> {
    DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|dt| dt.timestamp_millis() as f64 / 1000.0)
}

pub async fn restart_agent() -> (bool, String) {
    if !agent_installed() {
        return (false, "rabbit-agent not installed".into());
    }
    let old_pid = agent_status().and_then(|s| s.pid);
    if let Some(pid) = old_pid {
        if pid_alive(pid) {
            unsafe {
                libc::kill(pid as libc::pid_t, libc::SIGTERM);
            }
            for _ in 0..30 {
                if !pid_alive(pid) {
                    break;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
    let install_sh = agent_dir().join("install.sh");
    let out = tokio::time::timeout(
        Duration::from_secs(300),
        Command::new("bash").arg(&install_sh).output(),
    )
    .await;
    match out {
        Ok(Ok(o)) if o.status.success() => {}
        Ok(Ok(o)) => {
            let err = String::from_utf8_lossy(&o.stderr);
            let tail = &err[err.floor_char_boundary(err.len().saturating_sub(300))..];
            return (false, format!("install.sh failed: {}", tail.trim()));
        }
        Ok(Err(e)) => return (false, format!("failed to run install.sh: {e}")),
        Err(_) => return (false, "install.sh timed out after 300s".into()),
    }

    for _ in 0..120 {
        if let Some(st) = agent_status() {
            if st.running && st.pid != old_pid && st.status.as_deref() == Some("connected") {
                return (true, format!("rabbit-agent restarted (pid {})", st.pid.unwrap_or(0)));
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    (false, "rabbit-agent did not come back as connected within 120s".into())
}

async fn post_webhook(url: &str, msg: &str) {
    let url = url.trim();
    if url.is_empty() || (!url.starts_with("http://") && !url.starts_with("https://")) {
        return;
    }
    let Ok(mut child) = Command::new("curl")
        .args(["-fsS", "-m", "10", "-X", "POST", "--data-binary", "@-", "--", url])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
    else {
        return;
    };
    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(format!("acp-router: {msg}").as_bytes()).await;
    }
    let _ = child.wait().await;
}

struct Finding {
    kind: &'static str,
    level: &'static str,
    restart: bool,
    msg: String,
}

async fn tick(state: &AppState, cfg: &Config) {
    let now = now_secs();
    let resp = state.store.last_response();
    let since = resp.as_ref().map(|r| r.done_ts).unwrap_or(now - 900.0);
    let agent = agent_status();
    let agent_pid = agent.as_ref().and_then(|a| a.pid);

    let events: Vec<(f64, Value)> = log_tail(
        since - 5.0,
        &["exec", "guardian", "ws", "tunnel", "tunnel-ws", "main"],
    )
    .into_iter()
    .filter(|(_, e)| {
        let ep = e.get("pid").and_then(Value::as_i64);
        ep.is_none() || agent_pid.is_none() || ep == agent_pid
    })
    .collect();

    let execs = events
        .iter()
        .filter(|(ts, e)| {
            *ts > since
                && matches!(e.get("component").and_then(Value::as_str), Some("exec" | "guardian"))
                && e.get("message").and_then(Value::as_str).is_some_and(|m| m.contains("completed"))
        })
        .count();

    let abort_ago = events
        .iter()
        .find(|(ts, e)| {
            *ts > since
                && e.get("message").and_then(Value::as_str).is_some_and(|m| m.contains("release_all"))
        })
        .map(|(ts, _)| (now - ts).max(0.0));

    let failed_ts = events
        .iter()
        .filter(|(ts, e)| {
            *ts > since
                && e.get("component").and_then(Value::as_str) == Some("tunnel-ws")
                && e.get("meta").and_then(|m| m.get("errorCode")).and_then(Value::as_str)
                    == Some("TUNNEL_SESSION_ERROR")
        })
        .map(|(ts, _)| *ts)
        .fold(0.0_f64, f64::max);

    let connected_ts = events
        .iter()
        .filter(|(_, e)| {
            e.get("component").and_then(Value::as_str) == Some("tunnel")
                && e.get("message")
                    .and_then(Value::as_str)
                    .is_some_and(|m| m.contains("Tunnel pool connected"))
        })
        .map(|(ts, _)| *ts)
        .fold(0.0_f64, f64::max);

    let transport_err_ago = if failed_ts > 0.0 && connected_ts < failed_ts {
        Some((now - failed_ts).max(0.0))
    } else {
        None
    };

    let last_req_ago = state.store.last_request_ts().map(|t| (now - t).max(0.0));
    let mut findings = Vec::new();

    if let Some(ref r) = resp {
        let ago = (now - r.done_ts).max(0.0);
        let one_shot = !r.calls.is_empty()
            && r.calls.iter().all(|c| BACKGROUND_MARKERS.contains(&c.as_str()));
        let waiting = r.result == "tool_call"
            && !one_shot
            && last_req_ago.unwrap_or(0.0) >= ago - 2.0;

        if waiting && agent.as_ref().is_some_and(|a| a.running) {
            let quick = !r.calls.iter().any(|c| SLOW_TOOLS.contains(&c.as_str()));
            if abort_ago.is_some_and(|a| a >= 45.0) {
                findings.push(Finding {
                    kind: "tunnel_dead",
                    level: "error",
                    restart: true,
                    msg: "OS3 aborted task after tool call and never called back: LLM tunnel likely dead".into(),
                });
            } else if quick && execs > 0 && ago > QUIET_S {
                let preview = r.calls.iter().take(4).cloned().collect::<Vec<_>>().join(", ");
                findings.push(Finding {
                    kind: "tunnel_dead",
                    level: "error",
                    restart: true,
                    msg: format!("agent ran tool calls ({preview}) but no follow-up for {}s: LLM tunnel likely dead", ago as i64),
                });
            } else if quick && transport_err_ago.is_some_and(|a| a >= QUIET_S) {
                findings.push(Finding {
                    kind: "tunnel_dead",
                    level: "error",
                    restart: true,
                    msg: "rabbit-agent reported TUNNEL_SESSION_ERROR after tool reply; no follow-up arrived".into(),
                });
            } else if quick && ago > QUIET_S * 2.0 {
                let preview = r.calls.iter().take(4).cloned().collect::<Vec<_>>().join(", ");
                findings.push(Finding {
                    kind: "stalled",
                    level: "warn",
                    restart: false,
                    msg: format!("no follow-up for {}s after {preview}", ago as i64),
                });
            }
        }
    }

    if let Some(ref a) = agent {
        if !a.running && agent_installed() {
            findings.push(Finding {
                kind: "agent_down",
                level: "error",
                restart: true,
                msg: "rabbit-agent is not running".into(),
            });
        } else if a.status.as_deref() != Some("connected") && a.status.is_some() {
            let age = status_age_s(&agent);
            if age >= DISCONNECTED_S {
                findings.push(Finding {
                    kind: "agent_down",
                    level: "error",
                    restart: true,
                    msg: format!(
                        "rabbit-agent {} for {} min",
                        a.status.as_deref().unwrap_or("disconnected"),
                        (age / 60.0) as i64
                    ),
                });
            }
        }
    }

    for (b, lim) in state.store.latest_limits() {
        for (pct, reset, win, dflt) in [
            (lim.p_pct, lim.p_reset, lim.p_window, "5-hour"),
            (lim.s_pct, lim.s_reset, lim.s_window, "weekly"),
        ] {
            if let Some(p) = pct {
                if p >= 90.0 && !reset.is_some_and(|r| r < now) {
                    findings.push(Finding {
                        kind: "limit_high",
                        level: "warn",
                        restart: false,
                        msg: format!("{b} {} limit at {:.0}%", win_label(win, dflt), p),
                    });
                }
            }
        }
    }

    let hangs = state
        .store
        .count_events_since(&["retry", "fix_failed", "verify_failed"], None, now - 1800.0);
    if hangs >= 3 {
        findings.push(Finding {
            kind: "backend_unstable",
            level: "warn",
            restart: false,
            msg: format!("{hangs} model hangs/failed retries in 30 min"),
        });
    }

    let acted_for = state.store.kv_get("acted_for").and_then(|v| v.as_i64());
    let mut findings_json = Vec::new();
    for f in findings {
        findings_json.push(json!({ "kind": f.kind, "level": f.level, "msg": f.msg }));
        if f.kind == "tunnel_dead" && resp.as_ref().is_some_and(|r| Some(r.id) == acted_for) {
            continue;
        }
        let dedupe = if f.kind == "limit_high" { 3.0 * 3600.0 } else { DEDUPE_S };
        if !f.restart && state.store.recent_event_exists("watchdog", f.kind, dedupe) {
            continue;
        }
        let mut acted: Option<String> = None;
        if f.restart && cfg.restart_agent {
            if state
                .store
                .recent_event_exists("watchdog", "restart_agent", RESTART_COOLDOWN_S)
            {
                acted = Some("skipped: restarted less than 10 min ago".into());
            } else {
                warn!("watchdog restarting rabbit-agent: {}", f.msg);
                let (ok, msg) = restart_agent().await;
                state.store.event(
                    "restart_agent",
                    &msg,
                    None,
                    "watchdog",
                    if ok { "info" } else { "error" },
                    None,
                );
                if ok && f.kind == "tunnel_dead" {
                    if let Some(ref r) = resp {
                        state.store.kv_set("acted_for", &json!(r.id));
                    }
                }
                acted = Some(msg);
            }
        }
        let full_msg = match &acted {
            Some(a) => format!("{} -> {a}", f.msg),
            None => f.msg.clone(),
        };
        state.store.event(
            f.kind,
            &full_msg,
            resp.as_ref().and_then(|r| r.task.as_deref()),
            "watchdog",
            f.level,
            None,
        );
        if f.level == "error" || acted.is_some() {
            post_webhook(&cfg.webhook, &full_msg).await;
        }
    }

    state.store.kv_set(
        "watchdog_last",
        &json!({ "ts": now, "findings": findings_json, "agent": agent }),
    );
}

pub async fn run_loop(state: AppState, cancel: CancellationToken) {
    let mut last_prune = 0.0_f64;
    let mut last_sweep = 0.0_f64;
    info!("watchdog background task started");
    loop {
        let cfg = state.cfg.get();
        if cfg.watchdog {
            tick(&state, &cfg).await;
        }
        let now = now_secs();
        if now - last_sweep > 600.0 {
            for (b_str, tid) in state.sessions.sweep(&state.store) {
                if let Ok(b) = Backend::from_str(&b_str) {
                    state.runners.close_session(b, &tid).await;
                }
            }
            last_sweep = now;
        }
        if now - last_prune > 3600.0 {
            state.store.prune(cfg.retention_days);
            last_prune = now;
        }
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = tokio::time::sleep(Duration::from_secs(TICK_S)) => {}
        }
    }
}
