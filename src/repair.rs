use regex::Regex;
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::sync::OnceLock;
use uuid::Uuid;

const DLAM_SCRIPTS: &[&str] = &["probe.py", "capture.py", "act.py"];

/// Parse tool args JSON; if invalid due to unescaped backslashes (e.g. `\(` in shell),
/// double any backslash not starting a valid JSON escape and retry.
pub fn load_args(a: &str) -> Result<Value, String> {
    if let Ok(v) = serde_json::from_str::<Value>(a) {
        return Ok(v);
    }
    let mut fixed = String::with_capacity(a.len() + 16);
    let bytes = a.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' {
            if i + 1 < bytes.len() {
                let next = bytes[i + 1];
                if matches!(next, b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' | b'u') {
                    fixed.push('\\');
                    fixed.push(next as char);
                    i += 2;
                    continue;
                }
            }
            fixed.push_str("\\\\");
            i += 1;
        } else {
            let ch = a[i..].chars().next().unwrap();
            fixed.push(ch);
            i += ch.len_utf8();
        }
    }
    serde_json::from_str::<Value>(&fixed).map_err(|e| e.to_string())
}

fn norm(v: &str) -> String {
    v.chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

fn re_node() -> &'static Regex {
    static R: OnceLock<Regex> = OnceLock::new();
    R.get_or_init(|| {
        Regex::new(r#"(?s)<node id="([^"]+)" name="([^"]*)"([^>]*)>(.*?)</node>"#).unwrap()
    })
}

fn re_node_any() -> &'static Regex {
    static R: OnceLock<Regex> = OnceLock::new();
    R.get_or_init(|| Regex::new(r#"(?s)<node id="([^"]+)"([^>]*)>(.*?)</node>"#).unwrap())
}

fn re_host() -> &'static Regex {
    static R: OnceLock<Regex> = OnceLock::new();
    R.get_or_init(|| Regex::new(r"<hostname>([^<]+)</hostname>").unwrap())
}

pub fn fix_node_id(mut args: Map<String, Value>, tool: Option<&Value>, prompt: &str) -> Map<String, Value> {
    let has_node_param = tool
        .and_then(|t| t.get("parameters"))
        .and_then(|p| p.get("properties"))
        .and_then(|p| p.get("node_id"))
        .is_some();
    if !has_node_param {
        return args;
    }

    let mut nodes: HashMap<String, [String; 2]> = HashMap::new();
    for cap in re_node().captures_iter(prompt) {
        let id = cap[1].to_string();
        let name = cap[2].to_string();
        let host = re_host()
            .captures(&cap[4])
            .map(|h| h[1].to_string())
            .unwrap_or_default();
        nodes.insert(id, [name, host]);
    }
    if nodes.is_empty() {
        return args;
    }

    let v = args
        .get("node_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    if nodes.contains_key(&v) {
        return args;
    }
    if !v.is_empty() {
        let key = norm(&v);
        if !key.is_empty() {
            let hits: Vec<&String> = nodes
                .iter()
                .filter(|(id, keys)| {
                    keys.iter()
                        .map(String::as_str)
                        .chain(std::iter::once(id.as_str()))
                        .any(|k| {
                            let nk = norm(k);
                            nk == key || nk.split("local").next() == Some(key.as_str())
                        })
                })
                .map(|(id, _)| id)
                .collect();
            if hits.len() == 1 {
                args.insert("node_id".into(), Value::String(hits[0].clone()));
                return args;
            }
        }
        let near: Vec<&String> = nodes
            .keys()
            .filter(|id| {
                id.len() == v.len()
                    && id
                        .bytes()
                        .zip(v.bytes())
                        .filter(|(a, b)| a != b)
                        .count()
                        <= 3
            })
            .collect();
        if near.len() == 1 {
            args.insert("node_id".into(), Value::String(near[0].clone()));
            return args;
        }
    } else if nodes.len() == 1 {
        let only = nodes.keys().next().unwrap().clone();
        args.insert("node_id".into(), Value::String(only));
    }
    args
}

pub fn local_node(prompt: &str) -> Option<String> {
    let me = hostname()
        .split('.')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    let nodes: Vec<(String, String, String)> = re_node_any()
        .captures_iter(prompt)
        .map(|cap| {
            let host = re_host()
                .captures(&cap[3])
                .map(|h| h[1].to_string())
                .unwrap_or_default();
            (cap[1].to_string(), cap[2].to_string(), host)
        })
        .collect();
    for (nid, _, host) in &nodes {
        if !host.is_empty() && host.split('.').next().unwrap_or("").eq_ignore_ascii_case(&me) {
            return Some(nid.clone());
        }
    }
    for (nid, attrs, _) in &nodes {
        if attrs.contains("default=\"true\"") {
            return Some(nid.clone());
        }
    }
    if nodes.len() == 1 {
        Some(nodes[0].0.clone())
    } else {
        None
    }
}

fn hostname() -> String {
    let mut buf = [0u8; 256];
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) };
    if rc == 0 {
        let len = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
        String::from_utf8_lossy(&buf[..len]).to_string()
    } else {
        String::new()
    }
}

pub fn fix_computer_use(name: &str, mut args: Map<String, Value>) -> Map<String, Value> {
    if name != "computer_use" {
        return args;
    }
    let script = args
        .get("script")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    if script.is_empty() || DLAM_SCRIPTS.contains(&script.as_str()) {
        return args;
    }
    let base = script.rsplit('/').next().unwrap_or(&script);
    if DLAM_SCRIPTS.contains(&base) {
        args.insert("script".into(), Value::String(base.to_string()));
    } else if DLAM_SCRIPTS.contains(&format!("{base}.py").as_str()) {
        args.insert("script".into(), Value::String(format!("{base}.py")));
    } else {
        let mut new_args = vec![Value::String(base.to_string())];
        if let Some(prev) = args.get("args").and_then(Value::as_array) {
            new_args.extend(prev.iter().cloned());
        }
        args.insert("script".into(), Value::String("act.py".into()));
        args.insert("args".into(), Value::Array(new_args));
    }
    args
}

fn schema_problems(val: &Value, schema: &Value, path: &str) -> Vec<String> {
    let Some(sobj) = schema.as_object() else {
        return Vec::new();
    };
    if let Some(t) = sobj.get("type").and_then(Value::as_str) {
        let ok = match t {
            "string" => val.is_string(),
            "integer" => val.is_i64() || val.is_u64(),
            "number" => val.is_number(),
            "boolean" => val.is_boolean(),
            "array" => val.is_array(),
            "object" => val.is_object(),
            _ => true,
        };
        if !ok {
            return vec![format!("{path} must be {t}")];
        }
    }
    if let Some(en) = sobj.get("enum").and_then(Value::as_array) {
        if !en.contains(val) {
            return vec![format!("{path} must be one of {en:?}")];
        }
    }
    let mut out = Vec::new();
    if let Some(obj) = val.as_object() {
        let props = sobj.get("properties").and_then(Value::as_object);
        if let Some(req) = sobj.get("required").and_then(Value::as_array) {
            for r in req.iter().filter_map(Value::as_str) {
                if !obj.contains_key(r) {
                    out.push(format!("{path}.{r} is required"));
                }
            }
        }
        if let Some(props) = props {
            for (k, v) in obj {
                if let Some(ps) = props.get(k) {
                    out.extend(schema_problems(v, ps, &format!("{path}.{k}")));
                }
            }
        }
    } else if let Some(arr) = val.as_array() {
        if let Some(items) = sobj.get("items") {
            if items.is_object() {
                for (i, v) in arr.iter().enumerate() {
                    out.extend(schema_problems(v, items, &format!("{path}[{i}]")));
                }
            }
        }
    }
    out
}

pub fn call_problems(name: &str, args: &Value, tool: Option<&Value>) -> Vec<String> {
    let Some(tool) = tool else {
        return vec![format!("there is no tool named {name:?}")];
    };
    let Some(obj) = args.as_object() else {
        return vec![format!("{name}: arguments must be a JSON object")];
    };
    let params = tool.get("parameters").cloned().unwrap_or_else(|| json!({}));
    let mut probs: Vec<String> = schema_problems(args, &params, "$")
        .into_iter()
        .map(|p| p.replacen('$', name, 1))
        .collect();

    if name == "computer_use" {
        let script = obj.get("script").and_then(Value::as_str).unwrap_or("");
        let argv = obj.get("args").and_then(Value::as_array);
        if script == "capture.py" {
            let valid = argv.is_some_and(|a| {
                a.iter()
                    .position(|x| x.as_str() == Some("--out"))
                    .and_then(|i| a.get(i + 1))
                    .and_then(Value::as_str)
                    .is_some_and(|p| p.starts_with('/'))
            });
            if !valid {
                probs.push("computer_use capture.py needs args [\"--out\", <absolute screenshotPath>]".into());
            }
        } else if script == "probe.py" && argv.is_some_and(|a| !a.is_empty()) {
            probs.push("computer_use probe.py takes no args".into());
        }
    }
    probs
}

pub fn decision_problems(d: &Value, tools: &[Value], node_src: &str, own_images: bool) -> Vec<String> {
    let kind = d.get("kind").and_then(Value::as_str).unwrap_or("");
    if kind == "final" {
        let ok = d
            .get("content")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty());
        if !ok {
            return vec!["final answer content is blank; provide a non-empty answer or valid tool calls".into()];
        }
        return Vec::new();
    }
    if kind != "tool_call" {
        if !tools.is_empty() && kind.is_empty() {
            return vec!["response is not a valid JSON decision with \"kind\": \"tool_call\" or \"final\"".into()];
        }
        return Vec::new();
    }

    let calls: Vec<&Value> = if let Some(arr) = d.get("calls").and_then(Value::as_array) {
        arr.iter().filter(|c| c.is_object()).collect()
    } else if d.get("tool").is_some() {
        vec![d]
    } else {
        Vec::new()
    };
    if calls.is_empty() {
        return vec!["kind is tool_call but calls is empty".into()];
    }

    let by_name: HashMap<&str, &Value> = tools
        .iter()
        .filter_map(|t| {
            let f = t.get("function").unwrap_or(t);
            f.get("name").and_then(Value::as_str).map(|n| (n, f))
        })
        .collect();

    let mut out = Vec::new();
    for c in calls {
        let name = c.get("tool").and_then(Value::as_str).unwrap_or("");
        let tool = by_name.get(name).copied();
        let raw_args = c.get("arguments_json");
        let parsed = match raw_args {
            Some(Value::String(s)) => load_args(if s.is_empty() { "{}" } else { s }),
            Some(other) if other.is_object() => Ok(other.clone()),
            None | Some(Value::Null) => Ok(json!({})),
            Some(other) => Ok(other.clone()),
        };
        let mut args = match parsed {
            Ok(v) => v,
            Err(e) => {
                out.push(format!("{name}: arguments_json is not valid JSON ({e})"));
                continue;
            }
        };
        if let Some(map) = args.as_object().cloned() {
            let fixed = fix_computer_use(name, fix_node_id(map, tool, node_src));
            args = Value::Object(fixed);
        }
        out.extend(call_problems(name, &args, tool));
        if own_images && name == "image_generate" {
            out.push(
                "image_generate: don't call it (it needs a paid image provider). Create the image with your own built-in image generation instead, then call report_result_files with its saved path".into(),
            );
        }
    }
    out
}

pub fn add_missing_feed(mut out_calls: Vec<Value>, tools: &[Value]) -> Vec<Value> {
    let has_feed = tools
        .iter()
        .any(|t| t.get("function").unwrap_or(t).get("name").and_then(Value::as_str) == Some("feed_image"));
    if !has_feed {
        return out_calls;
    }
    let mut last_cap: Option<(usize, String, Value)> = None;
    for (i, c) in out_calls.iter().enumerate() {
        let name = c
            .get("function")
            .and_then(|f| f.get("name"))
            .and_then(Value::as_str)
            .unwrap_or("");
        if name != "computer_use" {
            continue;
        }
        let Some(args_s) = c.get("function").and_then(|f| f.get("arguments")).and_then(Value::as_str) else {
            continue;
        };
        let Ok(a) = serde_json::from_str::<Value>(args_s) else {
            continue;
        };
        if a.get("script").and_then(Value::as_str) != Some("capture.py") {
            continue;
        }
        if let Some(argv) = a.get("args").and_then(Value::as_array) {
            if let Some(idx) = argv.iter().position(|x| x.as_str() == Some("--out")) {
                if let Some(path) = argv.get(idx + 1).and_then(Value::as_str) {
                    last_cap = Some((
                        i,
                        path.to_string(),
                        a.get("node_id").cloned().unwrap_or(Value::Null),
                    ));
                }
            }
        }
    }
    let Some((i, path, node)) = last_cap else {
        return out_calls;
    };
    let already = out_calls[i + 1..].iter().any(|c| {
        c.get("function")
            .and_then(|f| f.get("name"))
            .and_then(Value::as_str)
            == Some("feed_image")
    });
    if already {
        return out_calls;
    }
    let id = format!("call_{}", &Uuid::new_v4().simple().to_string()[..24]);
    out_calls.push(json!({
        "id": id,
        "type": "function",
        "function": {
            "name": "feed_image",
            "arguments": json!({"reference": path, "node_id": node}).to_string()
        }
    }));
    out_calls
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_load_args_backslash_repair() {
        let v = load_args(r#"{"cmd": "echo \(hi\)"}"#).unwrap();
        assert_eq!(v["cmd"], r"echo \(hi\)");
    }

    #[test]
    fn test_fix_computer_use() {
        let m: Map<String, Value> =
            serde_json::from_value(json!({"script": "left_click", "args": ["10", "20"]})).unwrap();
        let fixed = fix_computer_use("computer_use", m);
        assert_eq!(fixed["script"], "act.py");
        assert_eq!(fixed["args"], json!(["left_click", "10", "20"]));
    }
}
