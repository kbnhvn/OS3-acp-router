use chrono::{DateTime, Local};
use regex::Regex;
use serde_json::{Value, json};
use std::path::Path;
use std::process::Stdio;
use std::sync::OnceLock;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::time::Instant;

use crate::config::Config;
use crate::roles::backend_binary;
use crate::types::{Backend, LimitWindow, RateLimits, RunnerError, Usage};

use super::{RunRequest, RunResult, idle_limit, kill_process_group};

const SYSTEM: &str = "You are the decision engine of an app. The app runs the tools listed in the prompt and sends you their results. Answer only through the structured output.";

fn re_auth() -> &'static Regex {
    static R: OnceLock<Regex> = OnceLock::new();
    R.get_or_init(|| {
        Regex::new(r"(?i)not logged in|run /login|invalid api key|oauth token .{0,40}expired|authentication_error").unwrap()
    })
}

fn re_model() -> &'static Regex {
    static R: OnceLock<Regex> = OnceLock::new();
    R.get_or_init(|| Regex::new(r"(?i)issue with the selected model|may not have access").unwrap())
}

fn map_effort(e: &str) -> &str {
    match e {
        "minimal" | "none" | "off" => "low",
        "ultra" => "max",
        other if !other.is_empty() => other,
        _ => "medium",
    }
}

fn parse_limits(info: &Value) -> Option<RateLimits> {
    let w = info.get("unifiedWindows")?;
    let win = |k: &str, minutes: i64| -> Option<LimitWindow> {
        let x = w.get(k)?;
        let u = x.get("utilization")?.as_f64()?;
        Some(LimitWindow {
            used_percent: (u * 1000.0).round() / 10.0,
            resets_at: x.get("resetsAt").and_then(Value::as_f64),
            window_minutes: Some(minutes),
        })
    };
    let primary = win("five_hour", 300);
    let secondary = win("seven_day", 10080);
    if primary.is_none() && secondary.is_none() {
        None
    } else {
        Some(RateLimits { primary, secondary })
    }
}

pub async fn run(cfg: &Config, work_dir: &Path, req: RunRequest<'_>) -> Result<RunResult, RunnerError> {
    let bin = backend_binary(cfg, Backend::Claude)
        .ok_or_else(|| RunnerError::Other("claude CLI not found".into()))?;
    let _ = std::fs::create_dir_all(work_dir);

    let mut args = vec![
        "-p".into(),
        "--model".into(),
        req.slug.to_string(),
        "--effort".into(),
        map_effort(req.effort).to_string(),
        "--input-format".into(),
        "stream-json".into(),
        "--output-format".into(),
        "stream-json".into(),
        "--verbose".into(),
        "--include-partial-messages".into(),
        "--tools".into(),
        String::new(),
        "--setting-sources".into(),
        "project".into(),
        "--strict-mcp-config".into(),
        "--disable-slash-commands".into(),
        "--system-prompt".into(),
        SYSTEM.into(),
    ];
    if let Some(schema) = req.schema {
        args.push("--json-schema".into());
        args.push(schema.to_string());
    }
    if let Some(r) = req.resume {
        args.push("--resume".into());
        args.push(r.to_string());
    } else if !req.keep {
        args.push("--no-session-persistence".into());
    }

    let mut cmd = Command::new(&bin);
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
    if let Some(parent) = bin.parent() {
        let real_parent = std::fs::canonicalize(&bin)
            .ok()
            .and_then(|p| p.parent().map(Path::to_path_buf));
        let cur = std::env::var("PATH").unwrap_or_default();
        let path_val = match real_parent {
            Some(rp) => format!("{}:{}:{}", rp.display(), parent.display(), cur),
            None => format!("{}:{}", parent.display(), cur),
        };
        cmd.env("PATH", path_val);
    }

    let mut child = cmd
        .spawn()
        .map_err(|e| RunnerError::Other(format!("spawn claude: {e}")))?;
    let pid = child.id().unwrap_or(0);
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| RunnerError::Other("claude: missing stdin".into()))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| RunnerError::Other("claude: missing stdout".into()))?;
    let stderr = child.stderr.take();

    // Send input payload (raw base64 images directly — zero decode/re-encode).
    let mut content = Vec::with_capacity(req.images.len() + 1);
    for img in req.images {
        let media = match img.ext.as_str() {
            "jpg" | "jpeg" => "image/jpeg",
            "webp" => "image/webp",
            "gif" => "image/gif",
            _ => "image/png",
        };
        content.push(json!({
            "type": "image",
            "source": { "type": "base64", "media_type": media, "data": img.base64 }
        }));
    }
    content.push(json!({ "type": "text", "text": req.prompt }));
    let payload = format!(
        "{}\n",
        json!({ "type": "user", "message": { "role": "user", "content": content } })
    );
    tokio::spawn(async move {
        let _ = stdin.write_all(payload.as_bytes()).await;
        let _ = stdin.shutdown().await;
    });

    let err_buf = std::sync::Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
    if let Some(se) = stderr {
        let eb = err_buf.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new(se).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let mut g = eb.lock();
                g.push(line);
                if g.len() > 50 {
                    let drop_n = g.len() - 50;
                    g.drain(..drop_n);
                }
            }
        });
    }

    let idle_dur = idle_limit(cfg, req.effort, req.role);
    let max_dur = Duration::from_secs(cfg.hang_max_s.max(30));
    let start = Instant::now();
    let max_deadline = start + max_dur;
    let mut idle_deadline = start + idle_dur;

    let mut lines = BufReader::new(stdout).lines();
    let mut thread = req.resume.map(str::to_string);
    let mut result: Option<Value> = None;
    let mut rl: Option<RateLimits> = None;
    let mut info = Value::Null;

    loop {
        tokio::select! {
            biased;
            _ = req.cancel.cancelled() => {
                kill_process_group(pid);
                let _ = child.wait().await;
                return Err(RunnerError::ClientGone);
            }
            line_res = lines.next_line() => {
                let line = match line_res {
                    Ok(Some(l)) => l,
                    _ => break,
                };
                let t = line.trim();
                if !t.starts_with('{') {
                    continue;
                }
                idle_deadline = Instant::now() + idle_dur;
                if t.contains("\"stream_event\"") {
                    continue;
                }
                let Ok(e) = serde_json::from_str::<Value>(t) else {
                    continue;
                };
                if thread.is_none() {
                    if let Some(sid) = e.get("session_id").and_then(Value::as_str) {
                        thread = Some(sid.to_string());
                    }
                }
                match e.get("type").and_then(Value::as_str) {
                    Some("result") => {
                        result = Some(e);
                        break;
                    }
                    Some("rate_limit_event") => {
                        if let Some(ri) = e.get("rate_limit_info") {
                            info = ri.clone();
                            if let Some(parsed) = parse_limits(ri) {
                                rl = Some(parsed);
                            }
                        }
                    }
                    _ => {}
                }
            }
            _ = tokio::time::sleep_until(idle_deadline) => {
                kill_process_group(pid);
                let _ = child.wait().await;
                return Err(RunnerError::Hung(format!(
                    "claude idle {}s (total {}s)",
                    idle_dur.as_secs(),
                    start.elapsed().as_secs()
                )));
            }
            _ = tokio::time::sleep_until(max_deadline) => {
                kill_process_group(pid);
                let _ = child.wait().await;
                return Err(RunnerError::Hung(format!(
                    "claude exceeded max {}s",
                    max_dur.as_secs()
                )));
            }
        }
    }

    // claude -p with stream-json input stays alive after printing result; stop it cleanly.
    kill_process_group(pid);
    let _ = child.wait().await;

    let usage = result
        .as_ref()
        .and_then(|r| r.get("usage"))
        .map(|u| {
            let cached = u.get("cache_read_input_tokens").and_then(Value::as_i64).unwrap_or(0);
            Usage {
                input_tokens: u.get("input_tokens").and_then(Value::as_i64).unwrap_or(0)
                    + u.get("cache_creation_input_tokens").and_then(Value::as_i64).unwrap_or(0)
                    + cached,
                cached_input_tokens: cached,
                output_tokens: u.get("output_tokens").and_then(Value::as_i64).unwrap_or(0),
                reasoning_output_tokens: u
                    .get("output_tokens_details")
                    .and_then(|d| d.get("thinking_tokens"))
                    .and_then(Value::as_i64)
                    .unwrap_or(0),
            }
        })
        .unwrap_or_default();

    if let Some(ref r) = result {
        if !r.get("is_error").and_then(Value::as_bool).unwrap_or(false) {
            let text = if let Some(so) = r.get("structured_output").filter(|v| !v.is_null()) {
                so.to_string()
            } else {
                r.get("result")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string()
            };
            return Ok(RunResult {
                text,
                usage,
                thread,
                limits: rl,
            });
        }
    }

    let msg = result
        .as_ref()
        .and_then(|r| {
            r.get("result")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .or_else(|| {
                    r.get("errors").and_then(Value::as_array).map(|arr| {
                        arr.iter()
                            .map(|x| x.as_str().map(str::to_string).unwrap_or_else(|| x.to_string()))
                            .collect::<Vec<_>>()
                            .join(" | ")
                    })
                })
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| {
            let joined = err_buf.lock().join("\n");
            let s = if joined.is_empty() {
                "no output from claude".to_string()
            } else {
                joined
            };
            let start = s.floor_char_boundary(s.len().saturating_sub(600));
            s[start..].to_string()
        });

    let low = msg.to_ascii_lowercase();
    if low.contains("usage credits")
        || (low.contains("not available") && low.contains("model"))
        || re_model().is_match(&msg)
    {
        return Err(RunnerError::UsageLimit {
            msg,
            resets: String::new(),
            plan: true,
        });
    }
    if re_auth().is_match(&msg) {
        return Err(RunnerError::SignedOut(msg));
    }
    if info.get("status").and_then(Value::as_str) == Some("rejected")
        || (low.contains("limit") && (low.contains("usage") || low.contains("reset")))
    {
        let resets = info
            .get("resetsAt")
            .and_then(Value::as_i64)
            .and_then(|ts| DateTime::from_timestamp(ts, 0))
            .map(|dt| dt.with_timezone(&Local).format("%H:%M").to_string())
            .unwrap_or_default();
        return Err(RunnerError::UsageLimit {
            msg,
            resets,
            plan: false,
        });
    }
    Err(RunnerError::Other(msg))
}
