use regex::Regex;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::OnceLock;

use crate::types::ImageData;

pub const LOOP_LIMIT: usize = 3;
pub const PROBE_LIMIT: usize = 8;
const OBSERVE_SCRIPTS: &[&str] = &["capture.py", "probe.py"];
const VISUAL_TOOLS: &[&str] = &["dummy_system_image", "feed_image"];

pub const RETRY_NUDGE: &str = "\n\nCORRECTION: your previous draft answered that a tool, device or computer control is unavailable. That is wrong: the application's tools are not in your built-in tool list; you call them by answering with kind=\"tool_call\" and the tool name in `calls`. Every application tool listed above is available and connected, and a successful tool result means it works. Do not report unavailability. Continue the task now with tool calls. Only give a final answer if a tool call above actually returned an error, and then quote that error verbatim.";

const BROWSER_GUIDE: &str = "Working in web pages: if reading the page text comes back empty, partial or unrelated (Excel, Word or PowerPoint Online, Google Docs/Sheets, canvas apps, embedded frames, other tabs of a workbook), do not keep probing the page code. Look at a screenshot and work like a person: click the visible control that leads to the content (sheet tabs at the bottom of a spreadsheet, menu items, sections, 'show more'), scroll, or use the app's own search (Ctrl+F), then look again. For Office Online files, File > Download a copy and read the file with the shell. Before you say something isn't there, check every tab/section and the newest screenshot. With dummy_system: keep the order session open -> cdp probe -> cdp connect; every page command (targets, send, observe, screenshot, batch) then uses the connection id that cdp connect returned. Skipping connect makes the tool block the whole task. Report a result (report_business_result) right after the successful page view that shows it. If a later page action failed or its outcome is unknown, first take a fresh successful look (observe or screenshot) at the page showing the result and report with that new handle; the application rejects an older handle once a later step was uncertain.";

pub const UNCONFIRMED_NUDGE: &str = "\n\nThe application did NOT accept your result (RESULT_UNCONFIRMED): a page step after your evidence failed or its outcome is unknown, so the older handle no longer counts. Do not give up and do not repeat actions that changed anything. Take one fresh, successful read-only look at the page that shows the result (observe or screenshot, reloading the page first if needed), then call report_business_result again with the NEW handle. The user is waiting for this answer.";

pub const NOT_FOUND_NUDGE: &str = "\n\nBEFORE YOU GIVE UP: your draft says something could not be found. People can usually see it. Check the newest screenshot carefully (take one if you have none). Look in other tabs, sheets, sections, collapsed items and further down the page, try the app's own search (Ctrl+F), and click through like a person would. Continue with tool calls if any of that is left to try; only reply kind=\"final\" once you have really checked, and then say exactly where you looked.";

pub const VERIFY_NUDGE: &str = "\n\nBEFORE YOU FINISH: check your draft final answer against the task, part by part, using the newest screenshot. Is every requested step visibly done (e.g. a file actually saved under the exact name and location, a value actually shown, a dialog actually closed)? Is every reported value plausible (sanity-check numbers and read the right field)? If the newest screenshot is older than your last action, capture and look again first. If anything is not done or not verified, continue with tool calls now. Only if everything is verified, reply with kind=\"final\" and the final answer (corrected if needed).";

const IMAGE_GUIDE: &str = "Creating images: you have your own built-in image generation, and it is free for the user. When the task asks for an image (draw, generate, make a picture, edit a photo), create it with your built-in image generation. NEVER call the application's image_generate tool: it needs a paid provider the user does not have. Your image tool saves the image on this machine and tells you its file path. Then give it to the user: call report_result_files with that file (its path on this machine's node, deliverToUser true, in the format the tool describes) and say in your final answer what you made.";

pub const EMPTY_NUDGE: &str = "\n\nYour previous final answer was blank. The application cannot accept an empty reply. Return a concise, non-empty final answer based on the conversation, or valid tool calls if work remains. Do not claim that unperformed work succeeded.";

pub fn force_nudge(which: &str) -> String {
    let label = if which == "*" {
        "any tool".to_string()
    } else {
        format!("call `{which}`")
    };
    format!(
        "\n\nREQUIRED: the app requires a tool call in this reply ({label}). Answer with kind=\"tool_call\"; the tool is available."
    )
}

pub fn loop_nudge(n: usize) -> String {
    format!(
        "\n\nLOOP WARNING: your last {n} turns only captured/looked at the screen without acting. The newest attached image IS the current screen; looking again will not show anything new. Decide now from what it shows: take the next concrete action (click, type, scroll, key) in this turn, or if you truly cannot proceed, give a final answer that states exactly what is missing. Do not capture again before acting."
    )
}

pub fn probe_nudge(n: usize) -> String {
    format!(
        "\n\nCHECK YOUR APPROACH: your last {n} steps probed the web page without looking at it. If what you need isn't in the page text, take a screenshot now (dummy_system_image), find it visually and click there (e.g. the right sheet tab, section or menu item) instead of more code probes."
    )
}

pub fn validate_nudge(problems: &[String]) -> String {
    let list = problems
        .iter()
        .take(8)
        .map(|p| format!("- {p}"))
        .collect::<Vec<_>>()
        .join("\n");
    format!(
        "\n\nYour previous reply's tool calls were NOT executed, because the app would reject them:\n{list}\nReply again with the same intent and corrected calls."
    )
}

pub fn tool_schema() -> &'static Value {
    static S: OnceLock<Value> = OnceLock::new();
    S.get_or_init(|| {
        json!({
            "type": "object",
            "properties": {
                "kind": {"type": "string", "enum": ["tool_call", "final"]},
                "calls": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "tool": {"type": "string"},
                            "arguments_json": {"type": "string"}
                        },
                        "required": ["tool", "arguments_json"],
                        "additionalProperties": false
                    }
                },
                "content": {"type": "string"}
            },
            "required": ["kind", "calls", "content"],
            "additionalProperties": false
        })
    })
}

fn re_false_unavailable() -> &'static Regex {
    static R: OnceLock<Regex> = OnceLock::new();
    R.get_or_init(|| {
        Regex::new(
            r"(?i)(n[\u{2019}']?t|not|no longer) (be )?(available|accessible|enabled|connected)|unavailable|(no|without) access to|(couldn[\u{2019}']?t|could not|cannot|can[\u{2019}']?t) (access|reach|use|control)|(do|does)(n[\u{2019}']?t| not) have (an? |the |any )?`?[\w.-]*`? ?(tool|function|access)|(there is |there[\u{2019}']s )?no `?[\w.-]+`? (tool|function) (available|here|in this)",
        )
        .unwrap()
    })
}

fn re_neg() -> &'static Regex {
    static R: OnceLock<Regex> = OnceLock::new();
    R.get_or_init(|| {
        Regex::new(
            r"(?i)\b(can[\u{2019}']?t|cannot|unable|don[\u{2019}']?t|doesn[\u{2019}']?t|not|no|isn[\u{2019}']?t|aren[\u{2019}']?t|without)\b",
        )
        .unwrap()
    })
}

fn re_denial() -> &'static Regex {
    static R: OnceLock<Regex> = OnceLock::new();
    R.get_or_init(|| {
        Regex::new(
            r"(?i)\b(?:doesn[\u{2019}']?t|does not|don[\u{2019}']?t|do not|didn[\u{2019}']?t|did not) (?:mean|show|prove|establish|imply)\b[^.!?;\n]{0,160}?\b(?:unavailable|(?:not|no longer) (?:available|accessible|enabled|connected))\b",
        )
        .unwrap()
    })
}

fn re_not_found() -> &'static Regex {
    static R: OnceLock<Regex> = OnceLock::new();
    R.get_or_init(|| {
        Regex::new(
            r"(?i)(couldn[\u{2019}']?t|could not|cannot|can[\u{2019}']?t|unable to|wasn[\u{2019}']?t able to|did ?n[\u{2019}']?o?t|failed to) (find|locate|see|spot|read|access the content)|not (found|visible|present|listed|there)|(does|do)(n[\u{2019}']?t| not) (appear|exist|show)|niet (gevonden|vinden|zien|te vinden|zichtbaar)|kon .{0,40} niet|nergens",
        )
        .unwrap()
    })
}

fn is_ident_char(c: char) -> bool {
    c.is_alphanumeric() || c == '_' || c == '-'
}

pub fn claims_unavailable(content: &str, tool_names: &[String]) -> bool {
    let cleaned = re_denial().replace_all(content, "");
    if re_false_unavailable().is_match(&cleaned) {
        return true;
    }
    if cleaned.is_empty() || !re_neg().is_match(&cleaned) {
        return false;
    }
    for n in tool_names {
        if n.len() <= 2 {
            continue;
        }
        let mut start = 0;
        while let Some(rel) = cleaned[start..].find(n.as_str()) {
            let pos = start + rel;
            let end = pos + n.len();
            let before_ok = cleaned[..pos]
                .chars()
                .rev()
                .find(|&c| c != '`')
                .is_none_or(|c| !is_ident_char(c));
            let after_ok = cleaned[end..]
                .chars()
                .find(|&c| c != '`')
                .is_none_or(|c| !is_ident_char(c));
            if before_ok && after_ok {
                let lo = cleaned.floor_char_boundary(pos.saturating_sub(60));
                let hi = cleaned.ceil_char_boundary((end + 60).min(cleaned.len()));
                if re_neg().is_match(&cleaned[lo..hi]) {
                    return true;
                }
            }
            start = end;
        }
    }
    false
}

pub fn claims_not_found(content: &str) -> bool {
    re_not_found().is_match(content)
}

pub fn used_browser(msgs: &[Value]) -> bool {
    msgs.iter().any(|m| {
        m.get("tool_calls")
            .and_then(Value::as_array)
            .is_some_and(|cs| {
                cs.iter().any(|c| {
                    let name = c
                        .get("function")
                        .and_then(|f| f.get("name"))
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    name.starts_with("dummy_system") || name == "computer_use"
                })
            })
    })
}

pub fn used_computer(msgs: &[Value]) -> bool {
    msgs.iter().any(|m| {
        m.get("tool_calls")
            .and_then(Value::as_array)
            .is_some_and(|cs| {
                cs.iter().any(|c| {
                    c.get("function")
                        .and_then(|f| f.get("name"))
                        .and_then(Value::as_str)
                        == Some("computer_use")
                })
            })
    })
}

pub fn unconfirmed(msgs: &[Value]) -> bool {
    for m in msgs.iter().rev() {
        match m.get("role").and_then(Value::as_str) {
            Some("assistant") => return false,
            Some("tool") => {
                if text_of(m.get("content"), None).contains("RESULT_UNCONFIRMED") {
                    return true;
                }
            }
            _ => {}
        }
    }
    false
}

pub fn probe_streak(msgs: &[Value]) -> usize {
    let mut n = 0;
    for m in msgs.iter().rev() {
        if m.get("role").and_then(Value::as_str) != Some("assistant") {
            continue;
        }
        let Some(calls) = m.get("tool_calls").and_then(Value::as_array) else {
            break;
        };
        if calls.is_empty() {
            break;
        }
        let names: Vec<&str> = calls
            .iter()
            .map(|c| {
                c.get("function")
                    .and_then(|f| f.get("name"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
            })
            .collect();
        if names.iter().any(|x| VISUAL_TOOLS.contains(x)) {
            break;
        }
        if !names.iter().all(|x| x.starts_with("dummy_system")) {
            break;
        }
        n += 1;
    }
    n
}

pub fn observe_streak(msgs: &[Value]) -> usize {
    let mut n = 0;
    for m in msgs.iter().rev() {
        if m.get("role").and_then(Value::as_str) != Some("assistant") {
            continue;
        }
        let Some(calls) = m.get("tool_calls").and_then(Value::as_array) else {
            break;
        };
        if calls.is_empty() {
            break;
        }
        for c in calls {
            let fn_obj = c.get("function");
            let name = fn_obj
                .and_then(|f| f.get("name"))
                .and_then(Value::as_str)
                .unwrap_or("");
            let script = fn_obj
                .and_then(|f| f.get("arguments"))
                .and_then(Value::as_str)
                .and_then(|s| serde_json::from_str::<Value>(s).ok())
                .and_then(|v| v.get("script").and_then(Value::as_str).map(str::to_string))
                .unwrap_or_default();
            if !(matches!(name, "feed_image" | "wait") || OBSERVE_SCRIPTS.contains(&script.as_str()))
            {
                return n;
            }
        }
        n += 1;
    }
    n
}

pub fn forced_tool(body: &Value) -> Option<String> {
    let tc = body.get("tool_choice")?;
    if tc.as_str() == Some("required") {
        return Some("*".into());
    }
    if let Some(obj) = tc.as_object() {
        return obj
            .get("function")
            .and_then(|f| f.get("name"))
            .or_else(|| obj.get("name"))
            .and_then(Value::as_str)
            .map(str::to_string);
    }
    None
}

fn image_data_uri(part: &Value) -> Option<(&str, &str)> {
    let url = part
        .get("image_url")
        .or_else(|| part.get("url"))
        .and_then(|u| {
            u.as_str()
                .or_else(|| u.get("url").and_then(Value::as_str))
        })?;
    let rest = url.strip_prefix("data:image/")?;
    let (subtype, b64) = rest.split_once(";base64,")?;
    if subtype.is_empty() || b64.is_empty() {
        return None;
    }
    Some((subtype, b64))
}

pub fn has_any_image(msgs: &[Value]) -> bool {
    msgs.iter().any(|m| {
        m.get("content")
            .and_then(Value::as_array)
            .is_some_and(|parts| parts.iter().any(|p| image_data_uri(p).is_some()))
    })
}

pub struct Images {
    first_kept: usize,
    seen: usize,
    pub files: Vec<ImageData>,
}

impl Images {
    /// Zero-decode scan to count image parts; only the newest `max_images` are copied out.
    pub fn new(messages: &[Value], max_images: usize) -> Self {
        let total = messages
            .iter()
            .filter_map(|m| m.get("content").and_then(Value::as_array))
            .flat_map(|parts| parts.iter())
            .filter(|p| image_data_uri(p).is_some())
            .count();
        Self {
            first_kept: total.saturating_sub(max_images),
            seen: 0,
            files: Vec::new(),
        }
    }

    pub fn placeholder(&mut self, part: &Value) -> String {
        let Some((subtype, b64)) = image_data_uri(part) else {
            return "[image: not attached]".into();
        };
        let idx = self.seen;
        self.seen += 1;
        if idx < self.first_kept {
            return "[older image omitted]".into();
        }
        let ext = if subtype == "jpeg" { "jpg" } else { subtype };
        let mime = format!("image/{subtype}");
        self.files.push(ImageData {
            ext: ext.to_string(),
            mime,
            base64: b64.to_string(),
        });
        let n = self.files.len();
        format!("[image #{n} attached: see attached image {n}]")
    }
}

pub fn text_of(content: Option<&Value>, mut images: Option<&mut Images>) -> String {
    let Some(c) = content else {
        return String::new();
    };
    if let Some(s) = c.as_str() {
        return s.to_string();
    }
    let Some(parts) = c.as_array() else {
        return String::new();
    };
    let mut out = Vec::new();
    for p in parts {
        let Some(ty) = p.get("type").and_then(Value::as_str) else {
            continue;
        };
        if ty == "text" {
            out.push(p.get("text").and_then(Value::as_str).unwrap_or("").to_string());
        } else if matches!(ty, "image_url" | "input_image" | "image") {
            if let Some(imgs) = images.as_deref_mut() {
                out.push(imgs.placeholder(p));
            }
        }
    }
    out.join("\n")
}

pub fn flatten(
    messages: &[Value],
    tools: &[Value],
    mut images: Option<&mut Images>,
    header: bool,
    all_messages: Option<&[Value]>,
    own_images: bool,
    strict_json_reminder: bool,
) -> String {
    let mut out: Vec<String> = Vec::new();
    if !tools.is_empty() && header {
        out.push(
            "You are acting as the tool-calling backend for an external assistant application. The application executes the tools and owns the user relationship; you only decide the next step. Never refuse because you personally lack access to a device, app or service, and never tell the user to do it manually — if a listed tool covers the request, call it. Adopt any persona given in the system message."
                .into(),
        );
        let mut lines = Vec::with_capacity(tools.len());
        let mut has_dummy = false;
        for t in tools {
            let f = t.get("function").unwrap_or(t);
            let name = f.get("name").and_then(Value::as_str).unwrap_or("");
            if name.starts_with("dummy_system") {
                has_dummy = true;
            }
            let desc = f.get("description").and_then(Value::as_str).unwrap_or("");
            let params = f.get("parameters").cloned().unwrap_or_else(|| json!({}));
            lines.push(format!("- {name}: {desc}\n  parameters: {params}"));
        }
        if has_dummy {
            out.push(BROWSER_GUIDE.into());
        }
        if own_images {
            out.push(IMAGE_GUIDE.into());
        }
        out.push(format!(
            "The application's tools are listed below. They are NOT part of your own built-in tool list, so you will not see them there: you call one by answering with kind=\"tool_call\" and its name in `calls`, and the application runs it. Every tool below is available.\nApplication tools:\n{}",
            lines.join("\n")
        ));
    }

    let mut call_names: HashMap<&str, &str> = HashMap::new();
    for m in all_messages.unwrap_or(messages) {
        if let Some(cs) = m.get("tool_calls").and_then(Value::as_array) {
            for c in cs {
                if let (Some(id), Some(name)) = (
                    c.get("id").and_then(Value::as_str),
                    c.get("function").and_then(|f| f.get("name")).and_then(Value::as_str),
                ) {
                    call_names.insert(id, name);
                }
            }
        }
    }

    for m in messages {
        let role = m.get("role").and_then(Value::as_str).unwrap_or("user");
        if role == "tool" {
            let name = m
                .get("name")
                .and_then(Value::as_str)
                .or_else(|| {
                    m.get("tool_call_id")
                        .and_then(Value::as_str)
                        .and_then(|id| call_names.get(id).copied())
                })
                .unwrap_or("");
            let body = text_of(m.get("content"), images.as_deref_mut());
            out.push(format!("[tool result: {name}]\n{body}"));
            continue;
        }
        if let Some(calls) = m.get("tool_calls").and_then(Value::as_array) {
            if !calls.is_empty() {
                if !header {
                    continue;
                }
                for c in calls {
                    let f = c.get("function");
                    let name = f.and_then(|x| x.get("name")).and_then(Value::as_str).unwrap_or("");
                    let args = f.and_then(|x| x.get("arguments")).and_then(Value::as_str).unwrap_or("{}");
                    out.push(format!("[you called {name} with {args}]"));
                }
                continue;
            }
        }
        let body = text_of(m.get("content"), images.as_deref_mut());
        if !body.is_empty() {
            out.push(format!("[{role}]\n{body}"));
        }
    }

    if !tools.is_empty() {
        let json_only = if strict_json_reminder {
            " IMPORTANT: Reply with ONLY the single raw JSON object (no markdown fences, no prose before or after, exact keys: kind, calls, content)."
        } else {
            ""
        };
        if !header {
            out.insert(0, "New events since your last reply (tool results and screenshots):".into());
            let img_note = if own_images {
                " (your built-in image generation excepted)"
            } else {
                ""
            };
            out.push(format!(
                "Same rules as before: every action is a tool_call to the application{img_note}; you have no local environment. All listed tools are live: never claim one is unavailable without having tried it. Decide the next step: kind=\"tool_call\" with calls, or kind=\"final\" with your answer; arguments_json must be strictly valid JSON.{json_only}"
            ));
            return out.join("\n\n").trim().to_string();
        }
        let names = tools
            .iter()
            .filter_map(|t| t.get("function").unwrap_or(t).get("name").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join(", ");
        let img_prefix = if own_images {
            "Your built-in image generation is the one exception: use it for images. "
        } else {
            ""
        };
        out.push(format!(
            "{img_prefix}You have NO local environment: never run commands, read files or inspect anything yourself, and ignore any sandbox or read-only filesystem you notice — that is not the user's device. Every action must be a tool_call to the application.\nThese tools are live and connected right now: {names}. They work; never claim they are unavailable. Before giving a final answer that says something could not be done, you must have actually tried the relevant tool and seen it fail.\n\nDecide the next step. To call tools, reply with kind=\"tool_call\", content=\"\" and calls=[{{tool:<tool name>, arguments_json:<JSON string of the arguments>}}, ...]. All calls in one reply form ONE turn and run in the order given; use several calls whenever the instructions say things must happen in the same turn (e.g. act, wait, capture a screenshot and feed_image it, all in one reply). Attached images are the screenshots/images referenced as [image #N] in the conversation; the highest number is the newest. If a tool result above already answers the user, or no tool is needed, reply with kind=\"final\", content=<your answer>, calls=[]. Final answer content must not be blank: the application rejects empty replies. Repeating an earlier call is fine when the conversation asks for it. arguments_json must be strictly valid JSON: escape every backslash in string values as \\\\ (e.g. a shell \\( becomes \\\\( ) and newlines as \\n.{json_only}"
        ));
    }

    out.join("\n\n").trim().to_string()
}

pub fn parse_decision(raw: &str) -> Option<Value> {
    let mut s = raw.trim();
    if let Some(rest) = s.strip_prefix("```") {
        let rest = rest.trim_start_matches(|c: char| c.is_ascii_alphabetic());
        let rest = rest.strip_prefix('\n').unwrap_or(rest);
        s = rest.strip_suffix("```").unwrap_or(rest).trim();
    }
    for (i, ch) in s.char_indices() {
        if ch != '{' {
            continue;
        }
        let mut de = serde_json::Deserializer::from_str(&s[i..]).into_iter::<Value>();
        if let Some(Ok(obj)) = de.next() {
            if obj.is_object() && obj.get("kind").is_some() {
                return Some(obj);
            }
        }
    }
    None
}

/// Incrementally extracts `"content"` from a streaming decision JSON `{"kind":"final","calls":[],"content":"..."}`
/// (with a 160-char hold so correction cases aren't streamed prematurely), or passes raw text directly when `raw_mode` is true.
pub struct ContentStream {
    raw_mode: bool,
    raw: String,
    pos: usize,
    state: StreamState,
    held: String,
    sent: bool,
    hold_chars: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StreamState {
    Scan,
    Text,
    Done,
    Off,
}

impl ContentStream {
    pub const HOLD: usize = 160;

    pub fn new_json() -> Self {
        Self {
            raw_mode: false,
            raw: String::new(),
            pos: 0,
            state: StreamState::Scan,
            held: String::new(),
            sent: false,
            hold_chars: Self::HOLD,
        }
    }

    pub fn new_raw() -> Self {
        Self {
            raw_mode: true,
            raw: String::new(),
            pos: 0,
            state: StreamState::Text,
            held: String::new(),
            sent: false,
            hold_chars: 0,
        }
    }

    pub fn feed<F>(&mut self, delta: &str, ok: F) -> Option<String>
    where
        F: Fn(&str) -> bool,
    {
        if self.raw_mode {
            if delta.is_empty() {
                return None;
            }
            self.sent = true;
            return Some(delta.to_string());
        }
        if matches!(self.state, StreamState::Off | StreamState::Done) {
            return None;
        }
        self.raw.push_str(delta);

        if self.state == StreamState::Scan {
            static RE_KIND: OnceLock<Regex> = OnceLock::new();
            static RE_CONTENT: OnceLock<Regex> = OnceLock::new();
            let rk = RE_KIND.get_or_init(|| Regex::new(r#""kind"\s*:\s*"(\w+)""#).unwrap());
            let rc = RE_CONTENT.get_or_init(|| Regex::new(r#""content"\s*:\s*""#).unwrap());
            let k = rk.captures(&self.raw);
            if let Some(ref cap) = k {
                if &cap[1] != "final" {
                    self.state = StreamState::Off;
                    return None;
                }
            }
            let c = rc.find(&self.raw);
            match (k, c) {
                (Some(_), Some(m)) => {
                    self.pos = m.end();
                    self.state = StreamState::Text;
                }
                _ => return None,
            }
        }

        let bytes = self.raw.as_bytes();
        let mut i = self.pos;
        let mut out = String::new();
        while i < bytes.len() {
            let b = bytes[i];
            if b == b'\\' {
                if i + 1 >= bytes.len() {
                    break;
                }
                let e = bytes[i + 1];
                if e == b'u' {
                    if i + 6 > bytes.len() {
                        break;
                    }
                    let hex_str = std::str::from_utf8(&bytes[i + 2..i + 6]).unwrap_or("0000");
                    let cp = u32::from_str_radix(hex_str, 16).unwrap_or(0xFFFD);
                    if (0xD800..0xDC00).contains(&cp) {
                        if i + 12 > bytes.len() {
                            break;
                        }
                        if &bytes[i + 6..i + 8] == b"\\u" {
                            let lo_str = std::str::from_utf8(&bytes[i + 8..i + 12]).unwrap_or("0000");
                            let lo = u32::from_str_radix(lo_str, 16).unwrap_or(0xDC00);
                            if (0xDC00..0xE000).contains(&lo) {
                                let full = 0x10000 + ((cp - 0xD800) << 10) + (lo - 0xDC00);
                                out.push(char::from_u32(full).unwrap_or('\u{FFFD}'));
                                i += 12;
                                continue;
                            }
                        }
                    }
                    out.push(char::from_u32(cp).unwrap_or('\u{FFFD}'));
                    i += 6;
                    continue;
                }
                out.push(match e {
                    b'n' => '\n',
                    b't' => '\t',
                    b'r' => '\r',
                    b'b' => '\x08',
                    b'f' => '\x0c',
                    other => other as char,
                });
                i += 2;
                continue;
            }
            if b == b'"' {
                self.state = StreamState::Done;
                i += 1;
                break;
            }
            let ch = self.raw[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
        }
        self.pos = i;

        if !self.sent {
            self.held.push_str(&out);
            if self.held.chars().count() < self.hold_chars && self.state != StreamState::Done {
                return None;
            }
            if self.held.is_empty() || !ok(&self.held) {
                self.state = StreamState::Off;
                return None;
            }
            self.sent = true;
            return Some(std::mem::take(&mut self.held));
        }

        if out.is_empty() { None } else { Some(out) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_decision_fenced_and_prose() {
        let raw = "Sure!\n```json\n{\"kind\":\"final\",\"calls\":[],\"content\":\"hi\"}\n```";
        let d = parse_decision(raw).unwrap();
        assert_eq!(d["kind"], "final");
        assert_eq!(d["content"], "hi");
    }

    #[test]
    fn test_content_stream_surrogate_and_hold() {
        let mut cs = ContentStream::new_json();
        cs.hold_chars = 5;
        assert_eq!(cs.feed(r#"{"kind":"final","calls":[],"content":"Hi "#, |_| true), None);
        assert_eq!(cs.feed(r#"\uD83D"#, |_| true), None);
        assert_eq!(cs.feed(r#"\uDE00 there"}"#, |_| true), Some("Hi \u{1F600} there".into()));
    }

    #[test]
    fn test_claims_unavailable_denial_ignored() {
        assert!(!claims_unavailable("That doesn't mean the tool is unavailable.", &[]));
        assert!(claims_unavailable("The shell tool is not available here.", &["shell".into()]));
    }
}
