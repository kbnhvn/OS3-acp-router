mod config;
mod engine;
mod prompt;
mod repair;
mod roles;
mod runners;
mod server;
mod sessions;
mod store;
mod types;
mod ui_api;
mod watchdog;

use std::net::SocketAddr;
use std::process::ExitCode;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

use crate::config::{ConfigStore, VERSION, home_dir};
use crate::engine::AppState;
use crate::roles::ModelCatalog;
use crate::runners::RunnerPool;
use crate::sessions::SessionManager;
use crate::store::{Store, win_label};

const USAGE: &str = r#"acp-router — Linux LLM router for rabbit OS3 (ACP: Agy/Vibe, Codex app-server, Claude CLI)

Usage: acp-router <command>

Commands:
  serve              run the HTTP server + persistent daemons + watchdog
  status             print rabbit-agent, backends, and recent usage limits
  doctor             check installed CLIs and rabbit-agent connectivity
  key [--rotate]     print (or rotate) the API key
  setup-info         print the values to paste into rabbit OS3
  --version          print version
"#;

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let cmd = args.first().map(String::as_str).unwrap_or("help");

    match cmd {
        "--version" | "-V" | "version" => {
            println!("acp-router {VERSION}");
            ExitCode::SUCCESS
        }
        "help" | "--help" | "-h" => {
            print!("{USAGE}");
            ExitCode::SUCCESS
        }
        "serve" => run_serve().await,
        "key" => {
            let cs = ConfigStore::open(home_dir());
            if args.iter().any(|a| a == "--rotate") {
                match cs.rotate_key() {
                    Ok(c) => {
                        println!("{}", c.api_key);
                        ExitCode::SUCCESS
                    }
                    Err(e) => {
                        eprintln!("error: {e}");
                        ExitCode::FAILURE
                    }
                }
            } else {
                println!("{}", cs.ensure_key().api_key);
                ExitCode::SUCCESS
            }
        }
        "setup-info" => {
            let cs = ConfigStore::open(home_dir());
            let cfg = cs.ensure_key();
            println!(
                "In rabbit OS3: Settings -> API keys -> provider \"local\":\n  \
                 device          this machine\n  \
                 endpoint        http://127.1:{}/v1   (rabbit blocks 'localhost')\n  \
                 model id        {}\n  \
                 api key         {}\n  \
                 context window  200000\n\n\
                 Dashboard: http://127.0.0.1:{}/",
                cfg.port, cfg.model, cfg.api_key, cfg.port
            );
            ExitCode::SUCCESS
        }
        "doctor" => {
            let cs = ConfigStore::open(home_dir());
            let cfg = cs.get();
            let checks = ui_api::doctor(&cfg);
            let mut any_bad = false;
            for c in checks {
                let ok = c.get("ok").and_then(|v| v.as_bool()).unwrap_or(false);
                let name = c.get("check").and_then(|v| v.as_str()).unwrap_or("");
                let detail = c.get("detail").and_then(|v| v.as_str()).unwrap_or("");
                println!("  {} {}: {}", if ok { "✓" } else { "✗" }, name, detail);
                if !ok && name.starts_with("rabbit-agent") {
                    any_bad = true;
                }
            }
            if any_bad {
                ExitCode::FAILURE
            } else {
                ExitCode::SUCCESS
            }
        }
        "status" => {
            let home = home_dir();
            let cs = ConfigStore::open(home.clone());
            let cfg = cs.get();
            println!("acp-router {VERSION}  home: {}", home.display());
            if let Some(a) = watchdog::agent_status() {
                println!(
                    "rabbit-agent: {} (pid {}, running={}, v{})",
                    a.status.as_deref().unwrap_or("?"),
                    a.pid.unwrap_or(0),
                    a.running,
                    a.version.as_deref().unwrap_or("?")
                );
            } else {
                println!("rabbit-agent: not installed");
            }
            for b in types::Backend::ALL {
                let p = roles::backend_binary(&cfg, b);
                println!(
                    "  {:8} {}",
                    b.as_str(),
                    p.map(|x| x.display().to_string())
                        .unwrap_or_else(|| "missing".into())
                );
            }
            if let Ok(store) = Store::open(&home) {
                for (b, l) in store.latest_limits() {
                    let mut parts = Vec::new();
                    if let Some(p) = l.p_pct {
                        parts.push(format!("{}: {:.0}%", win_label(l.p_window, "5-hour"), p));
                    }
                    if let Some(s) = l.s_pct {
                        parts.push(format!("{}: {:.0}%", win_label(l.s_window, "weekly"), s));
                    }
                    println!("limits[{b}]: {}", parts.join(" · "));
                }
            }
            ExitCode::SUCCESS
        }
        other => {
            eprintln!("unknown command: {other}\n");
            print!("{USAGE}");
            ExitCode::from(2)
        }
    }
}

async fn run_serve() -> ExitCode {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,acp_stderr=warn,codex_stderr=warn"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .compact()
        .init();

    runners::raise_fd_limit(10240);

    let home = home_dir();
    let cfg_store = ConfigStore::open(home.clone());
    let cfg = cfg_store.ensure_key();
    let store = match Store::open(&home) {
        Ok(s) => s,
        Err(e) => {
            error!("failed to open sqlite store: {e}");
            return ExitCode::FAILURE;
        }
    };

    let catalog = ModelCatalog::default();
    let runners = RunnerPool::new(cfg_store.work_dir(), catalog.clone(), store.clone(), cfg.max_concurrency);
    let state = AppState {
        cfg: cfg_store,
        store: store.clone(),
        sessions: SessionManager::default(),
        catalog,
        runners: runners.clone(),
    };

    let addr_str = format!("{}:{}", cfg.bind, cfg.port);
    let listener = match TcpListener::bind(&addr_str).await {
        Ok(l) => l,
        Err(e) => {
            error!("failed to bind {addr_str}: {e}");
            return ExitCode::FAILURE;
        }
    };

    let pid = std::process::id();
    info!("acp-router {VERSION} (pid {pid}) listening on http://{addr_str}");
    store.event(
        "service_start",
        &format!("acp-router {VERSION} pid {pid} on {addr_str}"),
        None,
        "server",
        "info",
        None,
    );

    // Pre-warm configured persistent daemons (agy acp, vibe-acp, codex app-server) in background.
    runners.prewarm(cfg);

    let cancel = CancellationToken::new();
    let wd_handle = tokio::spawn(watchdog::run_loop(state.clone(), cancel.clone()));

    let app = server::router(state).into_make_service_with_connect_info::<SocketAddr>();
    let serve_res = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await;

    info!("shutting down...");
    cancel.cancel();
    let _ = wd_handle.await;
    runners.stop_all().await;

    match serve_res {
        Ok(()) => {
            info!("stopped cleanly");
            ExitCode::SUCCESS
        }
        Err(e) => {
            error!("server error: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    let terminate = async {
        if let Ok(mut sig) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            sig.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}
