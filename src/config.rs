use parking_lot::RwLock;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::types::Backend;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RoleTarget {
    pub model: String,
    #[serde(default = "default_effort")]
    pub effort: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend: Option<String>,
}

fn default_port() -> u16 {
    11435
}
fn default_bind() -> String {
    "127.0.0.1".into()
}
fn default_model() -> String {
    "agy/gemini-4-hydrogen".into()
}
fn default_models() -> Vec<String> {
    vec![
        "agy/gemini-4-hydrogen".into(),
        "agy/gemini-4-neon".into(),
        "vibe/mistral-5-0-nano".into(),
        "codex/gpt-6-luna".into(),
    ]
}
fn default_effort() -> String {
    "medium".into()
}
fn default_true() -> bool {
    true
}
fn default_max_concurrency() -> usize {
    4
}
fn default_max_images() -> usize {
    2
}
fn default_hang_idle_s() -> u64 {
    90
}
fn default_hang_max_s() -> u64 {
    600
}
fn default_retention_days() -> u64 {
    7
}
fn default_roles() -> HashMap<String, RoleTarget> {
    let mut m = HashMap::new();
    m.insert(
        "chat".into(),
        RoleTarget {
            model: "agy/gemini-4-hydrogen".into(),
            effort: "medium".into(),
            backend: Some("agy".into()),
        },
    );
    m.insert(
        "worker".into(),
        RoleTarget {
            model: "agy/gemini-4-neon".into(),
            effort: "medium".into(),
            backend: Some("agy".into()),
        },
    );
    m.insert(
        "background".into(),
        RoleTarget {
            model: "vibe/mistral-5-0-nano".into(),
            effort: "low".into(),
            backend: Some("vibe".into()),
        },
    );
    m
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    #[serde(default = "default_port")]
    pub port: u16,
    #[serde(default = "default_bind")]
    pub bind: String,
    pub api_key: String,
    #[serde(default = "default_model")]
    pub model: String,
    #[serde(default = "default_models")]
    pub models: Vec<String>,
    #[serde(default = "default_effort")]
    pub effort: String,
    #[serde(default = "default_true")]
    pub role_routing: bool,
    #[serde(default = "default_roles")]
    pub roles: HashMap<String, RoleTarget>,
    #[serde(default)]
    pub fallback: HashMap<String, RoleTarget>,
    pub codex_bin: String,
    pub claude_bin: String,
    pub agy_bin: String,
    pub vibe_bin: String,
    #[serde(default = "default_true")]
    pub prewarm: bool,
    #[serde(default = "default_max_concurrency")]
    pub max_concurrency: usize,
    #[serde(default = "default_max_images")]
    pub max_images: usize,
    #[serde(default = "default_hang_idle_s")]
    pub hang_idle_s: u64,
    #[serde(default = "default_hang_max_s")]
    pub hang_max_s: u64,
    pub captures: bool,
    #[serde(default = "default_retention_days")]
    pub retention_days: u64,
    pub webhook: String,
    #[serde(default = "default_true")]
    pub watchdog: bool,
    #[serde(default = "default_true")]
    pub restart_agent: bool,
    #[serde(default = "default_true")]
    pub codex_images: bool,
    #[serde(default = "default_true")]
    pub stream_chat: bool,
    pub compact_tokens: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            port: default_port(),
            bind: default_bind(),
            api_key: String::new(),
            model: default_model(),
            models: default_models(),
            effort: default_effort(),
            role_routing: true,
            roles: default_roles(),
            fallback: HashMap::new(),
            codex_bin: String::new(),
            claude_bin: String::new(),
            agy_bin: String::new(),
            vibe_bin: String::new(),
            prewarm: true,
            max_concurrency: default_max_concurrency(),
            max_images: default_max_images(),
            hang_idle_s: default_hang_idle_s(),
            hang_max_s: default_hang_max_s(),
            captures: false,
            retention_days: default_retention_days(),
            webhook: String::new(),
            watchdog: true,
            restart_agent: true,
            codex_images: true,
            stream_chat: true,
            compact_tokens: 0,
        }
    }
}

impl Config {
    pub fn bin_override(&self, backend: Backend) -> Option<&str> {
        let s = match backend {
            Backend::Codex => &self.codex_bin,
            Backend::Claude => &self.claude_bin,
            Backend::Agy => &self.agy_bin,
            Backend::Vibe => &self.vibe_bin,
        };
        let t = s.trim();
        if t.is_empty() { None } else { Some(t) }
    }

    pub fn apply_env(&mut self) {
        let env_str = |k: &str| std::env::var(format!("ACP_ROUTER_{k}")).ok();
        if let Some(v) = env_str("PORT").and_then(|s| s.parse().ok()) {
            self.port = v;
        }
        if let Some(v) = env_str("BIND") {
            self.bind = v;
        }
        if let Some(v) = env_str("API_KEY") {
            self.api_key = v;
        }
        if let Some(v) = env_str("MODEL") {
            self.model = v;
        }
        if let Some(v) = env_str("EFFORT") {
            self.effort = v;
        }
        if let Some(v) = env_str("ROLE_ROUTING").and_then(|s| s.parse().ok()) {
            self.role_routing = v;
        }
        if let Some(v) = env_str("CODEX_BIN") {
            self.codex_bin = v;
        }
        if let Some(v) = env_str("CLAUDE_BIN") {
            self.claude_bin = v;
        }
        if let Some(v) = env_str("AGY_BIN") {
            self.agy_bin = v;
        }
        if let Some(v) = env_str("VIBE_BIN") {
            self.vibe_bin = v;
        }
        if let Some(v) = env_str("PREWARM").and_then(|s| s.parse().ok()) {
            self.prewarm = v;
        }
        if let Some(v) = env_str("MAX_CONCURRENCY").and_then(|s| s.parse().ok()) {
            self.max_concurrency = v;
        }
        if let Some(v) = env_str("MAX_IMAGES").and_then(|s| s.parse().ok()) {
            self.max_images = v;
        }
        if let Some(v) = env_str("HANG_IDLE_S").and_then(|s| s.parse().ok()) {
            self.hang_idle_s = v;
        }
        if let Some(v) = env_str("HANG_MAX_S").and_then(|s| s.parse().ok()) {
            self.hang_max_s = v;
        }
        if let Some(v) = env_str("CAPTURES").and_then(|s| s.parse().ok()) {
            self.captures = v;
        }
        if let Some(v) = env_str("WATCHDOG").and_then(|s| s.parse().ok()) {
            self.watchdog = v;
        }
        if let Some(v) = env_str("RESTART_AGENT").and_then(|s| s.parse().ok()) {
            self.restart_agent = v;
        }
        if let Some(v) = env_str("STREAM_CHAT").and_then(|s| s.parse().ok()) {
            self.stream_chat = v;
        }
        if let Some(v) = env_str("CODEX_IMAGES").and_then(|s| s.parse().ok()) {
            self.codex_images = v;
        }
        if let Some(v) = env_str("WEBHOOK") {
            self.webhook = v;
        }
    }
}

pub fn expand_tilde(path: &str) -> PathBuf {
    if let Some(rest) = path.strip_prefix("~/") {
        if let Ok(home) = std::env::var("HOME") {
            return PathBuf::from(home).join(rest);
        }
    } else if path == "~" {
        if let Ok(home) = std::env::var("HOME") {
            return PathBuf::from(home);
        }
    }
    PathBuf::from(path)
}

pub fn home_dir() -> PathBuf {
    if let Ok(v) = std::env::var("ACP_ROUTER_HOME") {
        if !v.trim().is_empty() {
            return expand_tilde(v.trim());
        }
    }
    expand_tilde("~/.acp-router")
}

pub fn new_api_key() -> String {
    let mut buf = [0u8; 16];
    rand::rng().fill_bytes(&mut buf);
    format!("ar-{}", hex::encode(buf))
}

#[derive(Clone)]
pub struct ConfigStore {
    home: PathBuf,
    path: PathBuf,
    inner: Arc<RwLock<Config>>,
}

impl ConfigStore {
    pub fn open(home: PathBuf) -> Self {
        let path = home.join("config.json");
        let mut cfg = Self::read_file(&path);
        cfg.apply_env();
        Self {
            home,
            path,
            inner: Arc::new(RwLock::new(cfg)),
        }
    }

    pub fn home(&self) -> &Path {
        &self.home
    }

    pub fn work_dir(&self) -> PathBuf {
        self.home.join("work")
    }

    pub fn get(&self) -> Config {
        self.inner.read().clone()
    }

    pub fn ensure_key(&self) -> Config {
        let cur = self.get();
        if !cur.api_key.is_empty() {
            return cur;
        }
        self.save_patch(serde_json::json!({ "api_key": new_api_key() }))
            .unwrap_or_else(|_| self.get())
    }

    pub fn rotate_key(&self) -> Result<Config, String> {
        self.save_patch(serde_json::json!({ "api_key": new_api_key() }))
    }

    pub fn save_patch(&self, patch: Value) -> Result<Config, String> {
        let mut cur_val = serde_json::to_value(Self::read_file(&self.path))
            .map_err(|e| format!("serialize config: {e}"))?;
        let obj = cur_val
            .as_object_mut()
            .ok_or_else(|| "config must be an object".to_string())?;

        if let Value::Object(p) = patch {
            let defaults = serde_json::to_value(Config::default()).unwrap_or(Value::Null);
            let allowed: &Map<String, Value> = defaults.as_object().unwrap();
            for (k, v) in p {
                if allowed.contains_key(&k) {
                    obj.insert(k, v);
                }
            }
        }

        let persisted: Config =
            serde_json::from_value(cur_val.clone()).map_err(|e| format!("invalid config: {e}"))?;

        fs::create_dir_all(&self.home).map_err(|e| format!("mkdir home: {e}"))?;
        let tmp = self.home.join("config.json.tmp");
        let bytes = serde_json::to_vec_pretty(&persisted).map_err(|e| e.to_string())?;
        fs::write(&tmp, bytes).map_err(|e| format!("write config: {e}"))?;
        let _ = fs::set_permissions(&tmp, fs::Permissions::from_mode(0o600));
        fs::rename(&tmp, &self.path).map_err(|e| format!("rename config: {e}"))?;

        let mut active = persisted;
        active.apply_env();
        *self.inner.write() = active.clone();
        Ok(active)
    }

    fn read_file(path: &Path) -> Config {
        match fs::read(path) {
            Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or_default(),
            Err(_) => Config::default(),
        }
    }
}
