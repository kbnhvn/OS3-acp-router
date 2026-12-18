use axum::body::Bytes;
use axum::extract::{ConnectInfo, DefaultBodyLimit, Path as AxumPath, Query, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, options, post};
use axum::{Json, Router};
use futures_core::Stream;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use subtle::ConstantTimeEq;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::config::{Config, VERSION};
use crate::engine::{AppState, Turn, TurnError};
use crate::ui_api;

const INDEX_HTML: &str = include_str!("../ui/index.html");

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/v1/chat/completions", post(chat_completions).options(cors_options))
        .route("/chat/completions", post(chat_completions).options(cors_options))
        .route("/v1/models", get(list_models).options(cors_options))
        .route("/models", get(list_models).options(cors_options))
        .route("/health", get(health))
        .route("/v1", get(health))
        .route("/login", get(login))
        .route("/", get(index))
        .route("/ui", get(index))
        .route("/index.html", get(index))
        .route("/api/{*path}", get(api_dispatch).post(api_dispatch))
        .route("/{*path}", options(cors_options))
        .layer(DefaultBodyLimit::max(64 * 1024 * 1024))
        .with_state(state)
}

fn ct_eq(a: &str, b: &str) -> bool {
    a.as_bytes().len() == b.as_bytes().len() && bool::from(a.as_bytes().ct_eq(b.as_bytes()))
}

fn api_key_ok(headers: &HeaderMap, cfg: &Config) -> bool {
    if cfg.api_key.is_empty() {
        return false;
    }
    let Some(got) = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let expected = format!("Bearer {}", cfg.api_key);
    ct_eq(got, &expected)
}

fn loopback_host(host: &str) -> bool {
    let h = host.trim().to_ascii_lowercase();
    let h = if let Some(rest) = h.strip_prefix('[') {
        rest.split(']').next().unwrap_or("")
    } else if h.matches(':').count() == 1 {
        h.split(':').next().unwrap_or("")
    } else {
        h.as_str()
    };
    if h.is_empty() || h == "localhost" || h == "::1" || h.ends_with(".localhost") {
        return true;
    }
    if let Ok(ip) = h.parse::<Ipv4Addr>() {
        return ip.octets()[0] == 127;
    }
    // Short loopback forms like "127.1" used by rabbit OS3 to bypass localhost firewall rule.
    if h == "127.1" || h.starts_with("127.") {
        return h.split('.').all(|p| p.parse::<u8>().is_ok()) && h.split('.').count() <= 4;
    }
    false
}

fn is_local(addr: IpAddr, headers: &HeaderMap) -> bool {
    let ip_ok = match addr {
        IpAddr::V4(v4) => v4.is_loopback(),
        IpAddr::V6(v6) => v6.is_loopback() || v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback()),
    };
    if !ip_ok {
        return false;
    }
    let host = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    loopback_host(host)
}

fn ui_ok(addr: IpAddr, headers: &HeaderMap, cfg: &Config) -> bool {
    if is_local(addr, headers) {
        return true;
    }
    if api_key_ok(headers, cfg) {
        return true;
    }
    if cfg.api_key.is_empty() {
        return false;
    }
    let cookie = headers
        .get(header::COOKIE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    for part in cookie.split(';') {
        if let Some((k, v)) = part.trim().split_once('=') {
            if k == "acprouter" && ct_eq(v, &cfg.api_key) {
                return true;
            }
        }
    }
    false
}

async fn cors_options() -> Response {
    (
        StatusCode::NO_CONTENT,
        [
            (header::ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*")),
            (
                header::ACCESS_CONTROL_ALLOW_HEADERS,
                HeaderValue::from_static("Authorization, Content-Type"),
            ),
            (
                header::ACCESS_CONTROL_ALLOW_METHODS,
                HeaderValue::from_static("GET, POST, OPTIONS"),
            ),
        ],
    )
        .into_response()
}

async fn health(
    State(state): State<AppState>,
    Query(q): Query<HashMap<String, String>>,
) -> Json<Value> {
    if q.get("ready").map(String::as_str) == Some("1") {
        return Json(json!({
            "status": "ok",
            "version": VERSION,
            "pid": std::process::id(),
        }));
    }
    let cfg = state.cfg.get();
    Json(json!({
        "status": "ok",
        "version": VERSION,
        "pid": std::process::id(),
        "backends": ui_api::backend_status(&state, &cfg),
    }))
}

async fn list_models(State(state): State<AppState>) -> Json<Value> {
    let cfg = state.cfg.get();
    let mut seen = HashSet::new();
    let mut data = Vec::new();
    for id in cfg
        .models
        .iter()
        .cloned()
        .chain(state.catalog.all(&cfg).into_iter().map(|m| m.id))
    {
        if seen.insert(id.clone()) {
            data.push(json!({
                "id": id,
                "object": "model",
                "created": 0,
                "owned_by": "acp-router",
            }));
        }
    }
    Json(json!({ "object": "list", "data": data }))
}

async fn login(
    State(state): State<AppState>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let cfg = state.cfg.get();
    let key = q.get("key").map(String::as_str).unwrap_or("");
    if cfg.api_key.is_empty() || !ct_eq(key, &cfg.api_key) {
        return (StatusCode::UNAUTHORIZED, "wrong key").into_response();
    }
    let cookie = format!(
        "acprouter={}; HttpOnly; SameSite=Strict; Path=/; Max-Age=2592000",
        cfg.api_key
    );
    let mut resp = (StatusCode::FOUND, [(header::LOCATION, "/")]).into_response();
    if let Ok(val) = HeaderValue::from_str(&cookie) {
        resp.headers_mut().insert(header::SET_COOKIE, val);
    }
    resp
}

async fn index(
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Response {
    let cfg = state.cfg.get();
    if !ui_ok(addr.ip(), &headers, &cfg) {
        return (
            StatusCode::UNAUTHORIZED,
            "unauthorized: open on localhost, or log in once via /login?key=<api key>",
        )
            .into_response();
    }
    Html(INDEX_HTML).into_response()
}

async fn api_dispatch(
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    State(state): State<AppState>,
    method: Method,
    headers: HeaderMap,
    AxumPath(path): AxumPath<String>,
    Query(q): Query<HashMap<String, String>>,
    body: Bytes,
) -> Response {
    let cfg = state.cfg.get();
    if !ui_ok(addr.ip(), &headers, &cfg) {
        return (StatusCode::UNAUTHORIZED, Json(json!({ "error": "unauthorized" }))).into_response();
    }
    if method == Method::POST {
        let csrf = headers
            .get("x-acp-router")
            .or_else(|| headers.get("x-codex-os3"))
            .and_then(|v| v.to_str().ok());
        if csrf != Some("1") {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({ "error": "missing X-ACP-Router header" })),
            )
                .into_response();
        }
    }
    let data = if method == Method::POST && !body.is_empty() {
        match serde_json::from_slice::<Value>(&body) {
            Ok(v) => v,
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": format!("invalid JSON: {e}") })),
                )
                    .into_response();
            }
        }
    } else {
        json!({})
    };
    let resp = ui_api::handle(&state, method.as_str(), path.trim_start_matches('/'), data, &q).await;
    let status = StatusCode::from_u16(resp.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    (status, Json(resp.body)).into_response()
}

struct DropCancelStream {
    rx: mpsc::UnboundedReceiver<Result<Event, Infallible>>,
    cancel: CancellationToken,
    done: bool,
}

impl Stream for DropCancelStream {
    type Item = Result<Event, Infallible>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.rx.poll_recv(cx) {
            Poll::Ready(None) => {
                self.done = true;
                Poll::Ready(None)
            }
            other => other,
        }
    }
}

impl Drop for DropCancelStream {
    fn drop(&mut self) {
        if !self.done {
            self.cancel.cancel();
        }
    }
}

struct NonStreamCancelGuard {
    cancel: CancellationToken,
    done: bool,
}

impl Drop for NonStreamCancelGuard {
    fn drop(&mut self) {
        if !self.done {
            self.cancel.cancel();
        }
    }
}

async fn chat_completions(
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    State(state): State<AppState>,
    headers: HeaderMap,
    raw_body: Bytes,
) -> Response {
    let cfg = state.cfg.get();
    if !api_key_ok(&headers, &cfg) {
        let got = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .trim_start_matches("Bearer ")
            .trim();
        let key_end = if got.len() >= 8 {
            &got[got.len() - 4..]
        } else if got.is_empty() {
            "none"
        } else {
            "?"
        };
        state
            .store
            .kv_set("auth_fail", &json!({ "ts": crate::types::now_secs(), "key_end": key_end }));
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": { "message": "wrong api key" } })),
        )
            .into_response();
    }

    let nbytes = raw_body.len();
    let body: Value = match serde_json::from_slice::<Value>(&raw_body) {
        Ok(v) if v.is_object() => v,
        Ok(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": { "message": "request body must be a JSON object" } })),
            )
                .into_response();
        }
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": { "message": format!("invalid JSON: {e}") } })),
            )
                .into_response();
        }
    };

    let stream = body.get("stream").and_then(Value::as_bool).unwrap_or(false);
    let cid = format!("chatcmpl-{}", &Uuid::new_v4().simple().to_string()[..24]);
    let created = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let source = addr.ip().to_string();
    let cancel = CancellationToken::new();

    if !stream {
        let mut guard = NonStreamCancelGuard {
            cancel: cancel.clone(),
            done: false,
        };
        let turn = Turn::new(state.clone(), cfg, body, nbytes, &source, cancel, None);
        let rid = turn.rid();
        let task = turn.task().map(str::to_string);
        match turn.run().await {
            Ok(out) => {
                guard.done = true;
                state.store.event(
                    "response_sent",
                    &format!("request {rid}: response completed"),
                    task.as_deref(),
                    "http",
                    "info",
                    None,
                );
                let resp = json!({
                    "id": cid,
                    "object": "chat.completion",
                    "created": created,
                    "model": out.requested,
                    "usage": {
                        "prompt_tokens": out.usage.input_tokens,
                        "completion_tokens": out.usage.output_tokens,
                        "total_tokens": out.usage.input_tokens + out.usage.output_tokens,
                    },
                    "choices": [{
                        "index": 0,
                        "finish_reason": out.finish_reason,
                        "message": out.message,
                    }]
                });
                (StatusCode::OK, Json(resp)).into_response()
            }
            Err(TurnError::ClientGone) => {
                guard.done = true;
                StatusCode::from_u16(499).unwrap_or(StatusCode::REQUEST_TIMEOUT).into_response()
            }
            Err(TurnError::Engine(msg)) => {
                guard.done = true;
                (
                    StatusCode::BAD_GATEWAY,
                    Json(json!({ "error": { "message": msg, "type": "router_error" } })),
                )
                    .into_response()
            }
        }
    } else {
        let (sse_tx, sse_rx) = mpsc::unbounded_channel::<Result<Event, Infallible>>();
        let (text_tx, mut text_rx) = mpsc::unbounded_channel::<String>();
        let requested_model = body
            .get("model")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(&cfg.model)
            .to_string();

        let make_chunk = {
            let cid = cid.clone();
            let model = requested_model.clone();
            move |delta: Value, fin: Option<&str>| -> Result<Event, Infallible> {
                let payload = json!({
                    "id": cid,
                    "object": "chat.completion.chunk",
                    "created": created,
                    "model": model,
                    "choices": [{ "index": 0, "delta": delta, "finish_reason": fin }]
                });
                Ok(Event::default().data(payload.to_string()))
            }
        };

        // Open stream immediately with an empty assistant role chunk so SDK clients don't stall.
        let _ = sse_tx.send(make_chunk(json!({ "role": "assistant", "content": "" }), None));

        let turn_cancel = cancel.clone();
        let store_clone = state.store.clone();
        let turn = Turn::new(state, cfg, body, nbytes, &source, turn_cancel.clone(), Some(text_tx));
        let rid = turn.rid();
        let task = turn.task().map(str::to_string);

        tokio::spawn(async move {
            let mut turn_fut = std::pin::pin!(turn.run());
            let result = loop {
                tokio::select! {
                    biased;
                    chunk = text_rx.recv() => {
                        if let Some(txt) = chunk {
                            if sse_tx.send(make_chunk(json!({ "content": txt }), None)).is_err() {
                                turn_cancel.cancel();
                            }
                        } else {
                            break (&mut turn_fut).await;
                        }
                    }
                    res = &mut turn_fut => {
                        break res;
                    }
                }
            };
            // Drain any final streamed chunks before sending the tail/finish chunk.
            while let Ok(txt) = text_rx.try_recv() {
                if sse_tx.send(make_chunk(json!({ "content": txt }), None)).is_err() {
                    turn_cancel.cancel();
                    break;
                }
            }

            let delivered = match result {
                Ok(out) => {
                    let mut first = serde_json::Map::new();
                    if let Some(tcs) = out.message.get("tool_calls").and_then(Value::as_array) {
                        let indexed: Vec<Value> = tcs
                            .iter()
                            .enumerate()
                            .map(|(i, tc)| {
                                let mut o = tc.as_object().cloned().unwrap_or_default();
                                o.insert("index".into(), json!(i));
                                Value::Object(o)
                            })
                            .collect();
                        first.insert("tool_calls".into(), Value::Array(indexed));
                    } else {
                        let content = out
                            .message
                            .get("content")
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        let rest = if !out.streamed.is_empty() {
                            if let Some(r) = content.strip_prefix(&out.streamed) {
                                r
                            } else {
                                store_clone.event(
                                    "stream_mismatch",
                                    "final answer changed after streaming began",
                                    task.as_deref(),
                                    "http",
                                    "warn",
                                    None,
                                );
                                ""
                            }
                        } else {
                            content
                        };
                        if !rest.is_empty() || out.streamed.is_empty() {
                            first.insert("content".into(), Value::String(rest.to_string()));
                        }
                    }
                    let mut ok = true;
                    if !first.is_empty() {
                        ok &= sse_tx.send(make_chunk(Value::Object(first), None)).is_ok();
                    }
                    ok &= sse_tx
                        .send(make_chunk(json!({}), Some(&out.finish_reason)))
                        .is_ok();
                    ok &= sse_tx.send(Ok(Event::default().data("[DONE]"))).is_ok();
                    if ok {
                        store_clone.event(
                            "response_sent",
                            &format!("request {rid}: stream completed"),
                            task.as_deref(),
                            "http",
                            "info",
                            None,
                        );
                    }
                    ok
                }
                Err(TurnError::ClientGone) => true,
                Err(TurnError::Engine(msg)) => {
                    let err = json!({ "error": { "message": msg, "type": "router_error" } });
                    let _ = sse_tx.send(Ok(Event::default().data(err.to_string())));
                    let _ = sse_tx.send(Ok(Event::default().data("[DONE]")));
                    true
                }
            };

            if !delivered {
                store_clone.request_mark_gone(rid, "response delivery failed");
            }
        });

        let stream = DropCancelStream {
            rx: sse_rx,
            cancel,
            done: false,
        };
        Sse::new(stream)
            .keep_alive(KeepAlive::new().interval(Duration::from_secs(5)).text("ping"))
            .into_response()
    }
}
