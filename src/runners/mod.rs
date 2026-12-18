pub mod acp;
pub mod claude;
pub mod codex;

use parking_lot::Mutex;
use serde_json::Value;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio_util::sync::CancellationToken;

use crate::config::Config;
use crate::roles::{ModelCatalog, configured_backends};
use crate::store::Store;
use crate::types::{Backend, ImageData, RateLimits, Role, RunnerError, Usage};

pub struct RunRequest<'a> {
    pub backend: Backend,
    pub slug: &'a str,
    pub effort: &'a str,
    pub prompt: &'a str,
    pub schema: Option<&'a Value>,
    pub images: &'a [ImageData],
    pub resume: Option<&'a str>,
    pub keep: bool,
    pub role: Role,
    pub image_gen: bool,
    pub on_text: Option<mpsc::UnboundedSender<String>>,
    pub cancel: CancellationToken,
}

#[derive(Debug, Clone)]
pub struct RunResult {
    pub text: String,
    pub usage: Usage,
    pub thread: Option<String>,
    pub limits: Option<RateLimits>,
}

pub fn idle_limit(cfg: &Config, effort: &str, role: Role) -> Duration {
    let mut mult: f64 = match effort {
        "high" => 2.0,
        "xhigh" | "max" | "ultra" => 10.0 / 3.0,
        _ => 1.0,
    };
    if role == Role::Background {
        mult = mult.max(10.0 / 3.0);
    }
    Duration::from_secs_f64((cfg.hang_idle_s.max(5) as f64) * mult)
}

pub fn raise_fd_limit(want: u64) {
    unsafe {
        let mut rl = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut rl) != 0 {
            return;
        }
        for target in [want, 4096] {
            let n = if rl.rlim_max == libc::RLIM_INFINITY {
                target
            } else {
                target.min(rl.rlim_max)
            };
            if n <= rl.rlim_cur {
                return;
            }
            let next = libc::rlimit {
                rlim_cur: n,
                rlim_max: rl.rlim_max,
            };
            if libc::setrlimit(libc::RLIMIT_NOFILE, &next) == 0 {
                return;
            }
        }
    }
}

pub fn kill_process_group(pid: u32) {
    if pid > 0 {
        unsafe {
            libc::killpg(pid as libc::pid_t, libc::SIGKILL);
        }
    }
}

struct GateState {
    n: usize,
    shared: Arc<Semaphore>,
    bg: Arc<Semaphore>,
}

#[derive(Clone)]
pub struct ConcurrencyGate {
    inner: Arc<Mutex<GateState>>,
}

impl Default for ConcurrencyGate {
    fn default() -> Self {
        Self::new(4)
    }
}

impl ConcurrencyGate {
    pub fn new(n: usize) -> Self {
        let n = n.max(1);
        Self {
            inner: Arc::new(Mutex::new(GateState {
                n,
                shared: Arc::new(Semaphore::new(n)),
                bg: Arc::new(Semaphore::new((n - 1).max(1))),
            })),
        }
    }

    pub async fn acquire(
        &self,
        max_n: usize,
        role: Role,
        cancel: &CancellationToken,
    ) -> Result<Vec<OwnedSemaphorePermit>, RunnerError> {
        let max_n = max_n.max(1);
        let (bg, shared) = {
            let mut g = self.inner.lock();
            if g.n != max_n {
                g.n = max_n;
                g.shared = Arc::new(Semaphore::new(max_n));
                g.bg = Arc::new(Semaphore::new((max_n - 1).max(1)));
            }
            (
                if role == Role::Background {
                    Some(g.bg.clone())
                } else {
                    None
                },
                g.shared.clone(),
            )
        };

        let mut permits = Vec::with_capacity(2);
        if let Some(bg_sem) = bg {
            let p = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(RunnerError::ClientGone),
                res = bg_sem.acquire_owned() => res.map_err(|_| RunnerError::Other("semaphore closed".into()))?,
            };
            permits.push(p);
        }
        let p = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(RunnerError::ClientGone),
            res = shared.acquire_owned() => res.map_err(|_| RunnerError::Other("semaphore closed".into()))?,
        };
        permits.push(p);
        Ok(permits)
    }
}

#[derive(Clone)]
pub struct RunnerPool {
    pub agy: acp::AcpManager,
    pub vibe: acp::AcpManager,
    pub codex: codex::CodexManager,
    gate: ConcurrencyGate,
    work_dir: PathBuf,
}

impl RunnerPool {
    pub fn new(work_dir: PathBuf, catalog: ModelCatalog, store: Store, max_concurrency: usize) -> Self {
        let _ = std::fs::create_dir_all(&work_dir);
        Self {
            agy: acp::AcpManager::new(
                Backend::Agy,
                vec![
                    "acp".into(),
                    "--disable-telemetry".into(),
                    "--include-default-customizations=false".into(),
                ],
                work_dir.clone(),
                catalog.clone(),
            ),
            vibe: acp::AcpManager::new(Backend::Vibe, vec![], work_dir.clone(), catalog),
            codex: codex::CodexManager::new(work_dir.clone(), store),
            gate: ConcurrencyGate::new(max_concurrency),
            work_dir,
        }
    }

    pub async fn run(&self, cfg: &Config, req: RunRequest<'_>) -> Result<RunResult, RunnerError> {
        let _permits = self
            .gate
            .acquire(cfg.max_concurrency, req.role, &req.cancel)
            .await?;

        match req.backend {
            Backend::Agy => self.agy.run(cfg, req).await,
            Backend::Vibe => self.vibe.run(cfg, req).await,
            Backend::Codex => self.codex.run(cfg, req).await,
            Backend::Claude => claude::run(cfg, &self.work_dir, req).await,
        }
    }

    pub fn prewarm(&self, cfg: Config) {
        if !cfg.prewarm {
            return;
        }
        let targets = configured_backends(&cfg);
        for b in targets {
            let pool = self.clone();
            let c = cfg.clone();
            tokio::spawn(async move {
                match b {
                    Backend::Agy => pool.agy.prewarm(&c).await,
                    Backend::Vibe => pool.vibe.prewarm(&c).await,
                    Backend::Codex => pool.codex.prewarm(&c).await,
                    Backend::Claude => {}
                }
            });
        }
    }

    pub async fn close_session(&self, backend: Backend, thread: &str) {
        match backend {
            Backend::Agy => self.agy.close_session(thread).await,
            Backend::Vibe => self.vibe.close_session(thread).await,
            Backend::Codex => self.codex.close_thread(thread).await,
            Backend::Claude => {}
        }
    }

    pub fn is_daemon_alive(&self, backend: Backend) -> Option<bool> {
        match backend {
            Backend::Agy => Some(self.agy.is_alive()),
            Backend::Vibe => Some(self.vibe.is_alive()),
            Backend::Codex => Some(self.codex.is_alive()),
            Backend::Claude => None,
        }
    }

    pub async fn stop_all(&self) {
        self.agy.stop().await;
        self.vibe.stop().await;
        self.codex.stop().await;
    }
}
