use parking_lot::Mutex;
use serde_json::{Value, json};
use std::collections::HashSet;
use std::str::FromStr;
use std::sync::Arc;

use crate::store::Store;
use crate::types::Backend;

pub const TTL_S: f64 = 3.0 * 3600.0;

fn hash_canonical(v: &Value) -> String {
    let mut hasher = blake3::Hasher::new();
    write_canonical(v, &mut hasher);
    hasher.finalize().to_hex().to_string()
}

fn write_canonical(v: &Value, h: &mut blake3::Hasher) {
    match v {
        Value::Null => {
            h.update(b"n");
        }
        Value::Bool(b) => {
            h.update(if *b { b"t" } else { b"f" });
        }
        Value::Number(n) => {
            h.update(b"d");
            h.update(n.to_string().as_bytes());
        }
        Value::String(s) => {
            h.update(b"s");
            h.update(&(s.len() as u64).to_le_bytes());
            h.update(s.as_bytes());
        }
        Value::Array(arr) => {
            h.update(b"a");
            h.update(&(arr.len() as u64).to_le_bytes());
            for x in arr {
                write_canonical(x, h);
            }
        }
        Value::Object(map) => {
            h.update(b"o");
            h.update(&(map.len() as u64).to_le_bytes());
            let mut keys: Vec<&str> = map.keys().map(String::as_str).collect();
            keys.sort_unstable();
            for k in keys {
                h.update(&(k.len() as u64).to_le_bytes());
                h.update(k.as_bytes());
                write_canonical(&map[k], h);
            }
        }
    }
}

pub fn task_key(messages: &[Value], tools: &[Value]) -> String {
    let mut names: Vec<&str> = tools
        .iter()
        .filter_map(|t| t.get("function").unwrap_or(t).get("name").and_then(Value::as_str))
        .collect();
    names.sort_unstable();
    let head: Vec<Value> = messages.iter().take(2).cloned().collect();
    let v = json!([head, names]);
    hash_canonical(&v)[..16].to_string()
}

fn plain_text(content: Option<&Value>) -> String {
    let Some(c) = content else {
        return String::new();
    };
    if let Some(s) = c.as_str() {
        return s.trim().to_string();
    }
    if let Some(arr) = c.as_array() {
        return arr
            .iter()
            .filter_map(|p| p.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join(" ")
            .trim()
            .to_string();
    }
    String::new()
}

pub fn anchor_of(reply: &Value) -> Option<Value> {
    let obj = reply.as_object()?;
    if let Some(cs) = obj.get("tool_calls").and_then(Value::as_array) {
        let ids: Vec<String> = cs
            .iter()
            .filter_map(|c| c.get("id").and_then(Value::as_str).map(str::to_string))
            .collect();
        if !ids.is_empty() {
            return Some(json!({ "ids": ids }));
        }
    }
    let text = plain_text(obj.get("content"));
    if !text.is_empty() {
        Some(json!({ "text": hash_canonical(&Value::String(text)) }))
    } else {
        None
    }
}

fn find_anchor(messages: &[Value], anchor: Option<&Value>) -> Option<usize> {
    let a = anchor?.as_object()?;
    for i in (2..messages.len()).rev() {
        let m = &messages[i];
        if m.get("role").and_then(Value::as_str) != Some("assistant") {
            continue;
        }
        let ok = if let Some(ids) = a.get("ids").and_then(Value::as_array) {
            let have: HashSet<&str> = m
                .get("tool_calls")
                .and_then(Value::as_array)
                .map(|cs| {
                    cs.iter()
                        .filter_map(|c| c.get("id").and_then(Value::as_str))
                        .collect()
                })
                .unwrap_or_default();
            !have.is_empty()
                && ids
                    .iter()
                    .filter_map(Value::as_str)
                    .all(|id| have.contains(id))
        } else if let Some(t) = a.get("text").and_then(Value::as_str) {
            hash_canonical(&Value::String(plain_text(m.get("content")))) == t
        } else {
            false
        };
        return if ok && i + 1 < messages.len() {
            Some(i)
        } else {
            None
        };
    }
    None
}

pub struct SessionPlan {
    pub tracked: bool,
    pub thread: Option<String>,
    pub thread_backend: Option<Backend>,
    pub delta_start: Option<usize>,
    pub via_anchor: bool,
    /// Pre-computed message hashes reused verbatim in `done()` (no double hashing!).
    pub hashes: Vec<String>,
}

#[derive(Clone, Default)]
pub struct SessionManager {
    busy: Arc<Mutex<HashSet<String>>>,
}

impl SessionManager {
    pub fn plan(&self, store: &Store, key: &str, messages: &[Value]) -> SessionPlan {
        {
            let mut busy = self.busy.lock();
            if busy.contains(key) {
                return SessionPlan {
                    tracked: false,
                    thread: None,
                    thread_backend: None,
                    delta_start: None,
                    via_anchor: false,
                    hashes: Vec::new(),
                };
            }
            busy.insert(key.to_string());
        }

        let hashes: Vec<String> = messages.iter().map(hash_canonical).collect();
        if let Some(s) = store.session_get(key) {
            let known = &s.hashes;
            let stripped: Vec<&str> = known
                .iter()
                .map(|x| x.strip_prefix("u:").unwrap_or(x.as_str()))
                .collect();
            let tb = Backend::from_str(&s.backend).ok();

            if hashes.len() > known.len()
                && hashes
                    .iter()
                    .take(known.len())
                    .zip(stripped.iter())
                    .all(|(a, b)| a == b)
            {
                return SessionPlan {
                    tracked: true,
                    thread: Some(s.thread),
                    thread_backend: tb,
                    delta_start: Some(known.len()),
                    via_anchor: false,
                    hashes,
                };
            }

            if !known.is_empty()
                && known.last().is_some_and(|x| x.starts_with("u:"))
                && hashes.len() >= known.len()
                && hashes
                    .iter()
                    .take(known.len() - 1)
                    .zip(known.iter().take(known.len() - 1))
                    .all(|(a, b)| a == b)
            {
                return SessionPlan {
                    tracked: true,
                    thread: Some(s.thread),
                    thread_backend: tb,
                    delta_start: Some(known.len() - 1),
                    via_anchor: false,
                    hashes,
                };
            }

            if let Some(a_idx) = find_anchor(messages, s.anchor.as_ref()) {
                return SessionPlan {
                    tracked: true,
                    thread: Some(s.thread),
                    thread_backend: tb,
                    delta_start: Some(a_idx),
                    via_anchor: true,
                    hashes,
                };
            }

            let same_prefix = stripped
                .iter()
                .zip(hashes.iter())
                .take_while(|(a, b)| **a == b.as_str())
                .count();
            store.event(
                "session_miss",
                &format!(
                    "kept {} messages, now {}; same prefix {}",
                    known.len(),
                    hashes.len(),
                    same_prefix
                ),
                Some(key),
                "sessions",
                "info",
                None,
            );
        }

        SessionPlan {
            tracked: true,
            thread: None,
            thread_backend: None,
            delta_start: None,
            via_anchor: false,
            hashes,
        }
    }

    pub fn done(
        &self,
        store: &Store,
        key: &str,
        backend: Backend,
        thread: Option<&str>,
        messages: &[Value],
        mut hashes: Vec<String>,
        ok: bool,
        reply: Option<&Value>,
    ) {
        self.busy.lock().remove(key);
        if ok {
            if let Some(tid) = thread {
                if hashes.len() != messages.len() {
                    hashes = messages.iter().map(hash_canonical).collect();
                }
                if messages
                    .last()
                    .and_then(|m| m.get("role"))
                    .and_then(Value::as_str)
                    == Some("user")
                {
                    if let Some(last) = hashes.last_mut() {
                        if !last.starts_with("u:") {
                            *last = format!("u:{last}");
                        }
                    }
                }
                let anchor = reply.and_then(anchor_of);
                store.session_put(key, backend.as_str(), tid, &hashes, anchor.as_ref());
            }
        } else {
            store.session_drop(key);
        }
    }

    pub fn is_busy(&self, key: &str) -> bool {
        self.busy.lock().contains(key)
    }

    pub fn sweep(&self, store: &Store) -> Vec<(String, String)> {
        let stale = store.sessions_stale(TTL_S);
        let mut dropped = Vec::new();
        for (key, backend, thread) in stale {
            if self.is_busy(&key) {
                continue;
            }
            store.session_drop(&key);
            dropped.push((backend, thread));
        }
        dropped
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_session_plan_resume_and_volatile_tail() {
        let store = Store::open_memory();
        let mgr = SessionManager::default();
        let msgs1 = vec![
            json!({"role": "system", "content": "sys"}),
            json!({"role": "user", "content": "hello"}),
            json!({"role": "user", "content": "time: 12:00"}),
        ];
        let k = task_key(&msgs1, &[]);
        let p1 = mgr.plan(&store, &k, &msgs1);
        assert!(p1.tracked && p1.thread.is_none());
        let reply = json!({"role": "assistant", "content": "hi there"});
        mgr.done(&store, &k, Backend::Agy, Some("sid-1"), &msgs1, p1.hashes, true, Some(&reply));

        // Replace volatile trailing user message
        let msgs2 = vec![
            json!({"role": "system", "content": "sys"}),
            json!({"role": "user", "content": "hello"}),
            json!({"role": "user", "content": "time: 12:01"}),
        ];
        let p2 = mgr.plan(&store, &k, &msgs2);
        assert_eq!(p2.thread.as_deref(), Some("sid-1"));
        assert_eq!(p2.delta_start, Some(2));
        assert_eq!(p2.thread_backend, Some(Backend::Agy));
    }
}
