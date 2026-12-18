use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;

pub fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Backend {
    Codex,
    Claude,
    Agy,
    Vibe,
}

impl Backend {
    pub const ALL: [Backend; 4] = [Backend::Codex, Backend::Claude, Backend::Agy, Backend::Vibe];

    pub fn as_str(self) -> &'static str {
        match self {
            Backend::Codex => "codex",
            Backend::Claude => "claude",
            Backend::Agy => "agy",
            Backend::Vibe => "vibe",
        }
    }

    pub fn display_name(self) -> &'static str {
        match self {
            Backend::Codex => "Codex",
            Backend::Claude => "Claude Code",
            Backend::Agy => "Antigravity (ACP)",
            Backend::Vibe => "Mistral Vibe (ACP)",
        }
    }

    pub fn supports_streaming(self) -> bool {
        matches!(self, Backend::Codex | Backend::Agy | Backend::Vibe)
    }

    pub fn supports_native_schema(self) -> bool {
        matches!(self, Backend::Codex | Backend::Claude)
    }
}

impl fmt::Display for Backend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Backend {
    type Err = ();
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "codex" | "openai" => Ok(Backend::Codex),
            "claude" | "anthropic" => Ok(Backend::Claude),
            "agy" | "antigravity" => Ok(Backend::Agy),
            "vibe" | "mistral" => Ok(Backend::Vibe),
            _ => Err(()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Chat,
    Worker,
    Background,
}

impl Role {
    pub const ALL: [Role; 3] = [Role::Chat, Role::Worker, Role::Background];

    pub fn as_str(self) -> &'static str {
        match self {
            Role::Chat => "chat",
            Role::Worker => "worker",
            Role::Background => "background",
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Role::Chat => "Small (main chat)",
            Role::Worker => "Standard (workers)",
            Role::Background => "Background",
        }
    }
}

impl fmt::Display for Role {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Role {
    type Err = ();
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "chat" => Ok(Role::Chat),
            "worker" => Ok(Role::Worker),
            "background" => Ok(Role::Background),
            _ => Err(()),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Usage {
    pub input_tokens: i64,
    pub cached_input_tokens: i64,
    pub output_tokens: i64,
    pub reasoning_output_tokens: i64,
}

impl Usage {
    pub fn is_empty(&self) -> bool {
        self.input_tokens == 0
            && self.cached_input_tokens == 0
            && self.output_tokens == 0
            && self.reasoning_output_tokens == 0
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LimitWindow {
    pub used_percent: f64,
    pub resets_at: Option<f64>,
    pub window_minutes: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RateLimits {
    pub primary: Option<LimitWindow>,
    pub secondary: Option<LimitWindow>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelInfo {
    /// Canonical id (e.g. `agy/gemini-4-hydrogen` or `codex/gpt-6-luna`).
    pub id: String,
    pub slug: String,
    pub name: String,
    pub description: String,
    pub efforts: Vec<String>,
    pub default_effort: String,
    pub backend: Backend,
}

#[derive(Debug, Clone)]
pub struct ImageData {
    pub ext: String,
    pub mime: String,
    /// Raw base64 payload (decoded lazily only when Codex needs a local file).
    pub base64: String,
}

#[derive(Debug, Error)]
pub enum RunnerError {
    #[error("client disconnected")]
    ClientGone,

    #[error("backend hung: {0}")]
    Hung(String),

    #[error("{msg}")]
    UsageLimit {
        msg: String,
        resets: String,
        plan: bool,
    },

    #[error("{0}")]
    SignedOut(String),

    #[error("{0}")]
    Other(String),
}
