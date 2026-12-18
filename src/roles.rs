use parking_lot::RwLock;
use serde_json::Value;
use std::collections::HashMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;

use crate::config::{Config, expand_tilde};
use crate::types::{Backend, ModelInfo, Role};

pub const EFFORT_ORDER: &[&str] = &[
    "off", "none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra",
];

const CHAT_TOOLS: &[&str] = &[
    "create_task",
    "notify_before_act",
    "steer_task",
    "cancel_task",
    "report_task_on",
    "render_ui",
];

const WORKER_TOOLS: &[&str] = &[
    "computer_use",
    "computer_use_prepare",
    "shell",
    "file_read",
    "file_write",
    "file_edit",
    "dummy_system",
    "feed_image",
];

pub const BACKGROUND_MARKERS: &[&str] = &[
    "emit_facts",
    "emit_merged_soul",
    "extract_file_signals",
    "report_missed_action",
    "report_correction",
];

const LINUX_BIN_DIRS: &[&str] = &[
    "~/.local/bin",
    "~/.claude/local",
    "~/.npm-global/bin",
    "~/.bun/bin",
    "~/.volta/bin",
    "~/.cargo/bin",
    "~/bin",
    "/usr/local/bin",
    "/usr/bin",
];

pub fn classify(body: &Value) -> Role {
    let tools: Vec<&str> = body
        .get("tools")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|t| t.get("function").unwrap_or(t).get("name").and_then(Value::as_str))
                .collect()
        })
        .unwrap_or_default();

    let mut system = String::new();
    if let Some(msgs) = body.get("messages").and_then(Value::as_array) {
        for m in msgs {
            if m.get("role").and_then(Value::as_str) == Some("system") {
                if let Some(s) = m.get("content").and_then(Value::as_str) {
                    system = s.to_string();
                } else if let Some(parts) = m.get("content").and_then(Value::as_array) {
                    for p in parts {
                        if let Some(t) = p.get("text").and_then(Value::as_str) {
                            if !system.is_empty() {
                                system.push(' ');
                            }
                            system.push_str(t);
                        }
                    }
                }
                break;
            }
        }
    }

    let has_chat = tools.iter().any(|t| CHAT_TOOLS.contains(t));
    let has_worker = tools.iter().any(|t| WORKER_TOOLS.contains(t));
    let has_bg = tools.iter().any(|t| BACKGROUND_MARKERS.contains(t));

    if system.to_ascii_lowercase().contains("worker agent") || (has_worker && !has_chat) {
        Role::Worker
    } else if has_chat {
        Role::Chat
    } else if has_bg {
        Role::Background
    } else if !tools.is_empty() {
        Role::Chat
    } else {
        Role::Background
    }
}

pub fn requested_effort(body: &Value) -> Option<String> {
    let e = body
        .get("reasoning_effort")
        .and_then(Value::as_str)
        .or_else(|| {
            body.get("reasoning")
                .and_then(|r| r.get("effort"))
                .and_then(Value::as_str)
        })?;
    let low = e.trim().to_ascii_lowercase();
    if EFFORT_ORDER.contains(&low.as_str()) {
        Some(low)
    } else {
        None
    }
}

/// Parse an optional `backend/` prefix and optional trailing `-<effort>` suffix.
pub fn parse_model_spec(spec: &str) -> (Option<Backend>, String, Option<String>) {
    let s = spec.trim();
    let (explicit_backend, rest) = if let Some((pfx, r)) = s.split_once('/') {
        match Backend::from_str(pfx) {
            Ok(b) => (Some(b), r.trim()),
            Err(()) => (None, s),
        }
    } else {
        (None, s)
    };

    for suffix in [
        "-xhigh", "-ultra", "-max", "-high", "-medium", "-low", "-minimal", "-none", "-off",
    ] {
        if let Some(slug) = rest.strip_suffix(suffix) {
            if !slug.is_empty() {
                return (explicit_backend, slug.to_string(), Some(suffix[1..].to_string()));
            }
        }
    }
    (explicit_backend, rest.to_string(), None)
}

pub fn is_executable(p: &Path) -> bool {
    p.is_file()
        && fs::metadata(p)
            .map(|m| m.permissions().mode() & 0o111 != 0)
            .unwrap_or(false)
}

pub fn find_binary(explicit: Option<&str>, name: &str) -> Option<PathBuf> {
    if let Some(exp) = explicit {
        let p = expand_tilde(exp);
        if is_executable(&p) {
            return Some(p);
        }
        if !exp.contains('/') {
            if let Some(found) = which_in_path(exp) {
                return Some(found);
            }
        }
    }
    if let Some(found) = which_in_path(name) {
        return Some(found);
    }
    for dir in LINUX_BIN_DIRS {
        let p = expand_tilde(dir).join(name);
        if is_executable(&p) {
            return Some(p);
        }
    }
    None
}

fn which_in_path(name: &str) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let p = dir.join(name);
        if is_executable(&p) {
            return Some(p);
        }
    }
    None
}

pub fn binary_name(backend: Backend) -> &'static str {
    match backend {
        Backend::Codex => "codex",
        Backend::Claude => "claude",
        Backend::Agy => "agy",
        Backend::Vibe => "vibe-acp",
    }
}

pub fn backend_binary(cfg: &Config, backend: Backend) -> Option<PathBuf> {
    find_binary(cfg.bin_override(backend), binary_name(backend))
}

#[derive(Debug, Clone, Copy, Default)]
pub struct InstalledBackends {
    pub codex: bool,
    pub claude: bool,
    pub agy: bool,
    pub vibe: bool,
}

impl InstalledBackends {
    pub fn detect(cfg: &Config) -> Self {
        Self {
            codex: backend_binary(cfg, Backend::Codex).is_some(),
            claude: backend_binary(cfg, Backend::Claude).is_some(),
            agy: backend_binary(cfg, Backend::Agy).is_some(),
            vibe: backend_binary(cfg, Backend::Vibe).is_some(),
        }
    }

    pub fn has(&self, b: Backend) -> bool {
        match b {
            Backend::Codex => self.codex,
            Backend::Claude => self.claude,
            Backend::Agy => self.agy,
            Backend::Vibe => self.vibe,
        }
    }
}

pub fn infer_backend(slug: &str, installed: &InstalledBackends) -> Backend {
    let m = slug.to_ascii_lowercase();
    if m.starts_with("gemini") {
        return Backend::Agy;
    }
    if m.starts_with("mistral")
        || m.starts_with("ministral")
        || m.starts_with("codestral")
        || m.starts_with("devstral")
        || m.starts_with("magistral")
        || m.starts_with("zai-")
        || m.starts_with("deepseek")
    {
        return Backend::Vibe;
    }
    if m.starts_with("gpt-")
        || m.starts_with("o1")
        || m.starts_with("o3")
        || m.starts_with("o4")
        || m.starts_with("codex")
    {
        return Backend::Codex;
    }
    let first = m.split('-').next().unwrap_or("");
    if m.starts_with("claude") || matches!(first, "sonnet" | "opus" | "haiku" | "fable") {
        return if installed.claude {
            Backend::Claude
        } else if installed.agy {
            Backend::Agy
        } else {
            Backend::Claude
        };
    }
    if installed.agy {
        Backend::Agy
    } else if installed.codex {
        Backend::Codex
    } else if installed.vibe {
        Backend::Vibe
    } else {
        Backend::Claude
    }
}

#[derive(Debug, Clone)]
pub struct ResolvedModel {
    pub backend: Backend,
    pub slug: String,
    pub effort: String,
}

impl ResolvedModel {
    /// Canonical display string, e.g. `agy/gemini-4-hydrogen-medium`.
    pub fn display_id(&self) -> String {
        if self.effort.is_empty() {
            format!("{}/{}", self.backend, self.slug)
        } else {
            format!("{}/{}-{}", self.backend, self.slug, self.effort)
        }
    }
}

#[derive(Clone, Default)]
pub struct ModelCatalog {
    dynamic: Arc<RwLock<HashMap<Backend, Vec<ModelInfo>>>>,
}

impl ModelCatalog {
    pub fn set_backend_models(&self, backend: Backend, models: Vec<ModelInfo>) {
        if !models.is_empty() {
            self.dynamic.write().insert(backend, models);
        }
    }

    pub fn all(&self, cfg: &Config) -> Vec<ModelInfo> {
        let inst = InstalledBackends::detect(cfg);
        let dyn_map = self.dynamic.read();
        let mut out = Vec::new();

        if inst.agy {
            if let Some(ms) = dyn_map.get(&Backend::Agy) {
                out.extend(ms.iter().cloned());
            } else {
                out.extend(fallback_agy_models());
            }
        }
        if inst.vibe {
            if let Some(ms) = dyn_map.get(&Backend::Vibe) {
                out.extend(ms.iter().cloned());
            } else {
                out.extend(fallback_vibe_models());
            }
        }
        if inst.codex {
            out.extend(codex_models());
        }
        if inst.claude {
            out.extend(claude_models());
        }
        out
    }

    pub fn fit_effort(&self, cfg: &Config, backend: Backend, slug: &str, effort: &str) -> String {
        let all = self.all(cfg);
        let Some(m) = all.iter().find(|x| x.backend == backend && x.slug == slug) else {
            return effort.to_string();
        };
        if m.efforts.iter().any(|e| e == effort) {
            return effort.to_string();
        }
        let Some(idx) = EFFORT_ORDER.iter().position(|&e| e == effort) else {
            return m.default_effort.clone();
        };
        m.efforts
            .iter()
            .min_by_key(|e| {
                EFFORT_ORDER
                    .iter()
                    .position(|&x| x == e.as_str())
                    .map(|i| i.abs_diff(idx))
                    .unwrap_or(99)
            })
            .cloned()
            .unwrap_or_else(|| m.default_effort.clone())
    }
}

pub fn pick(
    cfg: &Config,
    catalog: &ModelCatalog,
    role: Role,
    requested: &str,
    os3_effort: Option<&str>,
    images: bool,
) -> ResolvedModel {
    let inst = InstalledBackends::detect(cfg);

    if !cfg.role_routing {
        let raw = if requested.is_empty() {
            &cfg.model
        } else {
            requested
        };
        let (exp_b, slug, suffix_e) = parse_model_spec(raw);
        let backend = exp_b.unwrap_or_else(|| infer_backend(&slug, &inst));
        let eff = suffix_e
            .or_else(|| os3_effort.map(str::to_string))
            .unwrap_or_else(|| cfg.effort.clone());
        let effort = catalog.fit_effort(cfg, backend, &slug, &eff);
        return ResolvedModel {
            backend,
            slug,
            effort,
        };
    }

    let role_target = cfg.roles.get(role.as_str());
    let effective_target = if images && role == Role::Background {
        cfg.roles.get("worker").or(role_target)
    } else {
        role_target
    };

    let raw_model = effective_target
        .map(|t| t.model.as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or(if requested.is_empty() {
            &cfg.model
        } else {
            requested
        });

    let target_backend = effective_target
        .and_then(|t| t.backend.as_deref())
        .and_then(|s| Backend::from_str(s).ok());

    let (exp_b, slug, suffix_e) = parse_model_spec(raw_model);
    let backend = exp_b
        .or(target_backend)
        .unwrap_or_else(|| infer_backend(&slug, &inst));

    let role_eff = role_target
        .map(|t| t.effort.as_str())
        .filter(|s| !s.is_empty());

    let eff = if role == Role::Background {
        role_eff
            .or(os3_effort)
            .or(suffix_e.as_deref())
            .unwrap_or(&cfg.effort)
    } else {
        os3_effort
            .or(role_eff)
            .or(suffix_e.as_deref())
            .unwrap_or(&cfg.effort)
    };

    let effort = catalog.fit_effort(cfg, backend, &slug, eff);
    ResolvedModel {
        backend,
        slug,
        effort,
    }
}

pub fn pick_fallback(
    cfg: &Config,
    catalog: &ModelCatalog,
    role: Role,
    os3_effort: Option<&str>,
) -> Option<ResolvedModel> {
    let inst = InstalledBackends::detect(cfg);
    let fb = cfg.fallback.get(role.as_str())?;
    if fb.model.trim().is_empty() {
        return None;
    }
    let (exp_b, slug, suffix_e) = parse_model_spec(&fb.model);
    let target_b = fb.backend.as_deref().and_then(|s| Backend::from_str(s).ok());
    let backend = exp_b
        .or(target_b)
        .unwrap_or_else(|| infer_backend(&slug, &inst));
    if !inst.has(backend) {
        return None;
    }
    let fb_eff = if fb.effort.is_empty() {
        None
    } else {
        Some(fb.effort.as_str())
    };
    let eff = if role == Role::Background {
        fb_eff.or(os3_effort).or(suffix_e.as_deref()).unwrap_or(&cfg.effort)
    } else {
        os3_effort.or(fb_eff).or(suffix_e.as_deref()).unwrap_or(&cfg.effort)
    };
    let effort = catalog.fit_effort(cfg, backend, &slug, eff);
    Some(ResolvedModel {
        backend,
        slug,
        effort,
    })
}

pub fn configured_backends(cfg: &Config) -> Vec<Backend> {
    let inst = InstalledBackends::detect(cfg);
    let mut set = Vec::new();
    let mut push = |b: Backend| {
        if inst.has(b) && !set.contains(&b) {
            set.push(b);
        }
    };
    if cfg.role_routing {
        for t in cfg.roles.values() {
            let (eb, slug, _) = parse_model_spec(&t.model);
            let tb = t.backend.as_deref().and_then(|s| Backend::from_str(s).ok());
            push(eb.or(tb).unwrap_or_else(|| infer_backend(&slug, &inst)));
        }
    } else {
        let (eb, slug, _) = parse_model_spec(&cfg.model);
        push(eb.unwrap_or_else(|| infer_backend(&slug, &inst)));
    }
    set
}

pub fn codex_home() -> PathBuf {
    if let Ok(v) = std::env::var("CODEX_HOME") {
        if !v.trim().is_empty() {
            return expand_tilde(v.trim());
        }
    }
    expand_tilde("~/.codex")
}

pub fn codex_models() -> Vec<ModelInfo> {
    let path = codex_home().join("models_cache.json");
    if let Ok(bytes) = fs::read(path) {
        if let Ok(val) = serde_json::from_slice::<Value>(&bytes) {
            if let Some(arr) = val.get("models").and_then(Value::as_array) {
                let ms: Vec<ModelInfo> = arr
                    .iter()
                    .filter(|m| {
                        m.get("visibility").and_then(Value::as_str).unwrap_or("list") == "list"
                    })
                    .filter_map(|m| {
                        let slug = m.get("slug").and_then(Value::as_str)?.to_string();
                        if slug.is_empty() {
                            return None;
                        }
                        let name = m
                            .get("display_name")
                            .and_then(Value::as_str)
                            .unwrap_or(&slug)
                            .to_string();
                        let description = m
                            .get("description")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        let mut efforts: Vec<String> = m
                            .get("supported_reasoning_levels")
                            .and_then(Value::as_array)
                            .map(|ls| {
                                ls.iter()
                                    .filter_map(|e| e.get("effort").and_then(Value::as_str).map(str::to_string))
                                    .collect()
                            })
                            .unwrap_or_default();
                        if efforts.is_empty() {
                            efforts.push("medium".into());
                        }
                        let default_effort = m
                            .get("default_reasoning_level")
                            .and_then(Value::as_str)
                            .unwrap_or("medium")
                            .to_string();
                        Some(ModelInfo {
                            id: format!("codex/{slug}"),
                            slug,
                            name,
                            description,
                            efforts,
                            default_effort,
                            backend: Backend::Codex,
                        })
                    })
                    .collect();
                if !ms.is_empty() {
                    return ms;
                }
            }
        }
    }
    vec![
        ModelInfo {
            id: "codex/gpt-6-luna".into(),
            slug: "gpt-6-luna".into(),
            name: "GPT-6-Luna".into(),
            description: "Codex · fast and affordable model.".into(),
            efforts: vec!["low".into(), "medium".into(), "high".into(), "xhigh".into(), "max".into()],
            default_effort: "medium".into(),
            backend: Backend::Codex,
        },
        ModelInfo {
            id: "codex/gpt-6-sol".into(),
            slug: "gpt-6-sol".into(),
            name: "GPT-6-Sol".into(),
            description: "Codex · workhorse model.".into(),
            efforts: vec![
                "low".into(),
                "medium".into(),
                "high".into(),
                "xhigh".into(),
                "max".into(),
                "ultra".into(),
            ],
            default_effort: "medium".into(),
            backend: Backend::Codex,
        },
    ]
}

fn claude_models() -> Vec<ModelInfo> {
    let e: Vec<String> = ["low", "medium", "high", "xhigh", "max"]
        .into_iter()
        .map(str::to_string)
        .collect();
    vec![
        ModelInfo {
            id: "claude/claude-sonnet-5-5".into(),
            slug: "claude-sonnet-5-5".into(),
            name: "Claude Sonnet 5.5".into(),
            description: "Claude Code · fast and capable.".into(),
            efforts: e.clone(),
            default_effort: "medium".into(),
            backend: Backend::Claude,
        },
        ModelInfo {
            id: "claude/claude-opus-5-5".into(),
            slug: "claude-opus-5-5".into(),
            name: "Claude Opus 5.5".into(),
            description: "Claude Code · most capable.".into(),
            efforts: e,
            default_effort: "medium".into(),
            backend: Backend::Claude,
        },
        ModelInfo {
            id: "claude/claude-haiku-4-5".into(),
            slug: "claude-haiku-4-5".into(),
            name: "Claude Haiku 4.5".into(),
            description: "Claude Code · fastest and lightest.".into(),
            efforts: vec!["low".into(), "medium".into(), "high".into()],
            default_effort: "low".into(),
            backend: Backend::Claude,
        },
    ]
}

fn fallback_agy_models() -> Vec<ModelInfo> {
    let e: Vec<String> = ["low", "medium", "high", "xhigh"]
        .into_iter()
        .map(str::to_string)
        .collect();
    vec![
        ModelInfo {
            id: "agy/gemini-4-neon".into(),
            slug: "gemini-4-neon".into(),
            name: "Gemini 4 Neon".into(),
            description: "Antigravity ACP".into(),
            efforts: e.clone(),
            default_effort: "high".into(),
            backend: Backend::Agy,
        },
        ModelInfo {
            id: "agy/gemini-4-hydrogen".into(),
            slug: "gemini-4-hydrogen".into(),
            name: "Gemini 4 Hydrogen".into(),
            description: "Antigravity ACP · fast worker".into(),
            efforts: e,
            default_effort: "medium".into(),
            backend: Backend::Agy,
        },
        ModelInfo {
            id: "agy/gemini-4-carbon".into(),
            slug: "gemini-4-carbon".into(),
            name: "Gemini 4 Carbon".into(),
            description: "Antigravity ACP · deep reasoning".into(),
            efforts: vec!["low".into(), "medium".into(), "high".into()],
            default_effort: "high".into(),
            backend: Backend::Agy,
        },
        ModelInfo {
            id: "agy/claude-sonnet-5-5".into(),
            slug: "claude-sonnet-5-5".into(),
            name: "Claude Sonnet 5.5 (Agy)".into(),
            description: "Antigravity ACP".into(),
            efforts: vec!["low".into(), "medium".into(), "high".into()],
            default_effort: "medium".into(),
            backend: Backend::Agy,
        },
        ModelInfo {
            id: "agy/claude-opus-5-5".into(),
            slug: "claude-opus-5-5".into(),
            name: "Claude Opus 5.5 (Agy)".into(),
            description: "Antigravity ACP".into(),
            efforts: vec!["low".into(), "medium".into(), "high".into()],
            default_effort: "medium".into(),
            backend: Backend::Agy,
        },
    ]
}

fn fallback_vibe_models() -> Vec<ModelInfo> {
    vec![
        ModelInfo {
            id: "vibe/mistral-5-0-nano".into(),
            slug: "mistral-5-0-nano".into(),
            name: "Mistral 5 Nano".into(),
            description: "Mistral Vibe ACP · ultra-fast".into(),
            efforts: vec!["low".into(), "high".into(), "max".into()],
            default_effort: "low".into(),
            backend: Backend::Vibe,
        },
        ModelInfo {
            id: "vibe/mistral-5-0-flash".into(),
            slug: "mistral-5-0-flash".into(),
            name: "Mistral 5 Flash".into(),
            description: "Mistral Vibe ACP".into(),
            efforts: vec!["low".into(), "high".into(), "max".into()],
            default_effort: "high".into(),
            backend: Backend::Vibe,
        },
        ModelInfo {
            id: "vibe/mistral-large-4-0".into(),
            slug: "mistral-large-4-0".into(),
            name: "Mistral Large 4".into(),
            description: "Mistral Vibe ACP".into(),
            efforts: vec!["low".into(), "medium".into(), "high".into()],
            default_effort: "medium".into(),
            backend: Backend::Vibe,
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_model_spec() {
        assert_eq!(
            parse_model_spec("agy/gemini-4-hydrogen-low"),
            (Some(Backend::Agy), "gemini-4-hydrogen".into(), Some("low".into()))
        );
        assert_eq!(
            parse_model_spec("gpt-6-sol-xhigh"),
            (None, "gpt-6-sol".into(), Some("xhigh".into()))
        );
        assert_eq!(
            parse_model_spec("vibe/mistral-5-0-nano"),
            (Some(Backend::Vibe), "mistral-5-0-nano".into(), None)
        );
    }

    #[test]
    fn test_classify_roles() {
        assert_eq!(
            classify(&serde_json::json!({"tools": [{"function": {"name": "create_task"}}]})),
            Role::Chat
        );
        assert_eq!(
            classify(&serde_json::json!({"tools": [{"function": {"name": "computer_use"}}]})),
            Role::Worker
        );
        assert_eq!(
            classify(&serde_json::json!({"tools": [{"function": {"name": "emit_facts"}}]})),
            Role::Background
        );
        assert_eq!(classify(&serde_json::json!({"messages": []})), Role::Background);
    }
}
