use parking_lot::Mutex;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use crate::types::{RateLimits, Usage, now_secs};

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS requests (
    id INTEGER PRIMARY KEY,
    ts REAL NOT NULL,
    done_ts REAL,
    task TEXT,
    source TEXT,
    model TEXT,
    backend TEXT,
    stream INTEGER NOT NULL DEFAULT 0,
    tools INTEGER NOT NULL DEFAULT 0,
    msgs INTEGER NOT NULL DEFAULT 0,
    bytes INTEGER NOT NULL DEFAULT 0,
    imgs INTEGER NOT NULL DEFAULT 0,
    mode TEXT,
    status TEXT NOT NULL,
    error TEXT,
    result TEXT,
    calls TEXT,
    in_tok INTEGER DEFAULT 0,
    cached_tok INTEGER DEFAULT 0,
    out_tok INTEGER DEFAULT 0,
    reason_tok INTEGER DEFAULT 0,
    role TEXT,
    first_ts REAL
);
CREATE INDEX IF NOT EXISTS req_ts ON requests(ts);
CREATE INDEX IF NOT EXISTS req_task ON requests(task);

CREATE TABLE IF NOT EXISTS limits (
    ts REAL NOT NULL,
    p_pct REAL,
    p_reset REAL,
    p_window INTEGER,
    s_pct REAL,
    s_reset REAL,
    s_window INTEGER,
    backend TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS lim_backend_ts ON limits(backend, ts);

CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY,
    ts REAL NOT NULL,
    task TEXT,
    source TEXT NOT NULL,
    kind TEXT NOT NULL,
    level TEXT NOT NULL,
    msg TEXT NOT NULL,
    data TEXT
);
CREATE INDEX IF NOT EXISTS ev_ts ON events(ts);

CREATE TABLE IF NOT EXISTS sessions (
    key TEXT PRIMARY KEY,
    backend TEXT NOT NULL,
    thread TEXT NOT NULL,
    hashes TEXT NOT NULL,
    anchor TEXT,
    used REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS kv (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);
"#;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionRow {
    pub key: String,
    pub backend: String,
    pub thread: String,
    pub hashes: Vec<String>,
    pub anchor: Option<Value>,
    pub used: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct LimitRow {
    pub ts: f64,
    pub p_pct: Option<f64>,
    pub p_reset: Option<f64>,
    pub p_window: Option<i64>,
    pub s_pct: Option<f64>,
    pub s_reset: Option<f64>,
    pub s_window: Option<i64>,
    pub backend: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct RequestRow {
    pub id: i64,
    pub ts: f64,
    pub done_ts: Option<f64>,
    pub first_ts: Option<f64>,
    pub task: Option<String>,
    pub source: Option<String>,
    pub model: Option<String>,
    pub backend: Option<String>,
    pub role: Option<String>,
    pub stream: bool,
    pub tools: i64,
    pub msgs: i64,
    pub bytes: i64,
    pub imgs: i64,
    pub mode: Option<String>,
    pub status: String,
    pub error: Option<String>,
    pub result: Option<String>,
    pub calls: Option<String>,
    pub in_tok: i64,
    pub cached_tok: i64,
    pub out_tok: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct EventRow {
    pub id: i64,
    pub ts: f64,
    pub task: Option<String>,
    pub source: String,
    pub kind: String,
    pub level: String,
    pub msg: String,
    pub data: Option<String>,
}

#[derive(Debug, Clone)]
pub struct LastResponse {
    pub id: i64,
    pub done_ts: f64,
    pub result: String,
    pub calls: Vec<String>,
    pub task: Option<String>,
}

#[derive(Clone)]
pub struct Store {
    conn: Arc<Mutex<Connection>>,
}

impl Store {
    pub fn open(home: &Path) -> Result<Self, String> {
        fs::create_dir_all(home).map_err(|e| format!("mkdir {}: {e}", home.display()))?;
        let db_path = home.join("state.db");
        let conn = Connection::open(&db_path).map_err(|e| format!("open sqlite: {e}"))?;
        Self::init(&conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    #[cfg(test)]
    pub fn open_memory() -> Self {
        let conn = Connection::open_in_memory().expect("in-memory sqlite");
        Self::init(&conn).expect("init schema");
        Self {
            conn: Arc::new(Mutex::new(conn)),
        }
    }

    fn init(conn: &Connection) -> Result<(), String> {
        conn.execute_batch(
            "PRAGMA busy_timeout = 30000;
             PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA temp_store = MEMORY;
             PRAGMA cache_size = -8000;",
        )
        .map_err(|e| format!("sqlite pragma: {e}"))?;
        conn.execute_batch(SCHEMA)
            .map_err(|e| format!("sqlite schema: {e}"))?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn request_start(
        &self,
        task: Option<&str>,
        source: &str,
        model: &str,
        backend: &str,
        stream: bool,
        tools: usize,
        msgs: usize,
        nbytes: usize,
        role: &str,
    ) -> i64 {
        let c = self.conn.lock();
        let _ = c.execute(
            "INSERT INTO requests(ts,task,source,model,backend,stream,tools,msgs,bytes,status,role)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,'running',?10)",
            params![
                now_secs(),
                task,
                source,
                model,
                backend,
                i32::from(stream),
                tools as i64,
                msgs as i64,
                nbytes as i64,
                role
            ],
        );
        c.last_insert_rowid()
    }

    #[allow(clippy::too_many_arguments)]
    pub fn request_end(
        &self,
        rid: i64,
        status: &str,
        error: Option<&str>,
        mode: Option<&str>,
        imgs: usize,
        model: Option<&str>,
        backend: Option<&str>,
        first_ts: Option<f64>,
        result: Option<&str>,
        calls: Option<&[String]>,
    ) {
        let calls_json = calls.and_then(|c| serde_json::to_string(c).ok());
        let c = self.conn.lock();
        let _ = c.execute(
            "UPDATE requests SET
                done_ts = ?1,
                status = ?2,
                error = COALESCE(?3, error),
                mode = COALESCE(?4, mode),
                imgs = ?5,
                model = COALESCE(?6, model),
                backend = COALESCE(?7, backend),
                first_ts = COALESCE(?8, first_ts),
                result = COALESCE(?9, result),
                calls = COALESCE(?10, calls)
             WHERE id = ?11",
            params![
                now_secs(),
                status,
                error,
                mode,
                imgs as i64,
                model,
                backend,
                first_ts,
                result,
                calls_json,
                rid
            ],
        );
    }

    pub fn request_mark_gone(&self, rid: i64, error: &str) {
        let c = self.conn.lock();
        let _ = c.execute(
            "UPDATE requests SET done_ts = ?1, status = 'gone', error = ?2 WHERE id = ?3",
            params![now_secs(), error, rid],
        );
    }

    pub fn add_tokens(&self, rid: i64, u: &Usage) {
        if u.is_empty() {
            return;
        }
        let c = self.conn.lock();
        let _ = c.execute(
            "UPDATE requests SET
                in_tok = COALESCE(in_tok,0) + ?1,
                cached_tok = COALESCE(cached_tok,0) + ?2,
                out_tok = COALESCE(out_tok,0) + ?3,
                reason_tok = COALESCE(reason_tok,0) + ?4
             WHERE id = ?5",
            params![
                u.input_tokens,
                u.cached_input_tokens,
                u.output_tokens,
                u.reasoning_output_tokens,
                rid
            ],
        );
    }

    pub fn add_limits(&self, rl: &RateLimits, backend: &str) {
        let mut wins: Vec<(f64, Option<f64>, i64)> = Vec::new();
        for (w, default_m) in [(&rl.primary, 300), (&rl.secondary, 10080)] {
            if let Some(w) = w {
                wins.push((w.used_percent, w.resets_at, w.window_minutes.unwrap_or(default_m)));
            }
        }
        if wins.is_empty() {
            return;
        }
        wins.sort_by_key(|w| w.2);
        let short: Vec<_> = wins.iter().filter(|w| w.2 < 3 * 1440).copied().collect();
        let long: Vec<_> = wins.iter().filter(|w| w.2 >= 3 * 1440).copied().collect();
        let p = short.first().copied();
        let s = long
            .last()
            .copied()
            .or_else(|| if short.len() > 1 { short.last().copied() } else { None });
        let c = self.conn.lock();
        let _ = c.execute(
            "INSERT INTO limits(ts,p_pct,p_reset,p_window,s_pct,s_reset,s_window,backend)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
            params![
                now_secs(),
                p.map(|x| x.0),
                p.and_then(|x| x.1),
                p.map(|x| x.2),
                s.map(|x| x.0),
                s.and_then(|x| x.1),
                s.map(|x| x.2),
                backend
            ],
        );
    }

    pub fn latest_limits(&self) -> HashMap<String, LimitRow> {
        let c = self.conn.lock();
        let mut out = HashMap::new();
        let Ok(mut stmt) = c.prepare(
            "SELECT l.ts, l.p_pct, l.p_reset, l.p_window, l.s_pct, l.s_reset, l.s_window, l.backend
             FROM limits l
             JOIN (SELECT backend, MAX(ts) t FROM limits GROUP BY backend) m
               ON l.backend = m.backend AND l.ts = m.t",
        ) else {
            return out;
        };
        if let Ok(rows) = stmt.query_map([], |r| {
            Ok(LimitRow {
                ts: r.get(0)?,
                p_pct: r.get(1)?,
                p_reset: r.get(2)?,
                p_window: r.get(3)?,
                s_pct: r.get(4)?,
                s_reset: r.get(5)?,
                s_window: r.get(6)?,
                backend: r.get(7)?,
            })
        }) {
            for row in rows.flatten() {
                out.insert(row.backend.clone(), row);
            }
        }
        out
    }

    pub fn event(
        &self,
        kind: &str,
        msg: &str,
        task: Option<&str>,
        source: &str,
        level: &str,
        data: Option<&Value>,
    ) {
        let data_s = data.and_then(|d| serde_json::to_string(d).ok());
        let c = self.conn.lock();
        let _ = c.execute(
            "INSERT INTO events(ts,task,source,kind,level,msg,data) VALUES(?1,?2,?3,?4,?5,?6,?7)",
            params![now_secs(), task, source, kind, level, msg, data_s],
        );
    }

    pub fn session_get(&self, key: &str) -> Option<SessionRow> {
        let c = self.conn.lock();
        c.query_row(
            "SELECT key, backend, thread, hashes, anchor, used FROM sessions WHERE key = ?1",
            params![key],
            |r| {
                let hashes_s: String = r.get(3)?;
                let anchor_s: Option<String> = r.get(4)?;
                Ok(SessionRow {
                    key: r.get(0)?,
                    backend: r.get(1)?,
                    thread: r.get(2)?,
                    hashes: serde_json::from_str(&hashes_s).unwrap_or_default(),
                    anchor: anchor_s.and_then(|s| serde_json::from_str(&s).ok()),
                    used: r.get(5)?,
                })
            },
        )
        .optional()
        .ok()
        .flatten()
    }

    pub fn session_put(
        &self,
        key: &str,
        backend: &str,
        thread: &str,
        hashes: &[String],
        anchor: Option<&Value>,
    ) {
        let hashes_s = serde_json::to_string(hashes).unwrap_or_else(|_| "[]".into());
        let anchor_s = anchor.and_then(|a| serde_json::to_string(a).ok());
        let c = self.conn.lock();
        let _ = c.execute(
            "INSERT OR REPLACE INTO sessions(key, backend, thread, hashes, anchor, used)
             VALUES(?1, ?2, ?3, ?4, ?5, ?6)",
            params![key, backend, thread, hashes_s, anchor_s, now_secs()],
        );
    }

    pub fn session_drop(&self, key: &str) {
        let c = self.conn.lock();
        let _ = c.execute("DELETE FROM sessions WHERE key = ?1", params![key]);
    }

    pub fn sessions_stale(&self, ttl_s: f64) -> Vec<(String, String, String)> {
        let c = self.conn.lock();
        let cut = now_secs() - ttl_s;
        let Ok(mut stmt) = c.prepare("SELECT key, backend, thread FROM sessions WHERE used < ?1")
        else {
            return Vec::new();
        };
        stmt.query_map(params![cut], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .ok()
            .map(|it| it.flatten().collect())
            .unwrap_or_default()
    }

    pub fn kv_get(&self, k: &str) -> Option<Value> {
        let c = self.conn.lock();
        let s: String = c
            .query_row("SELECT v FROM kv WHERE k = ?1", params![k], |r| r.get(0))
            .optional()
            .ok()
            .flatten()?;
        serde_json::from_str(&s).ok()
    }

    pub fn kv_set(&self, k: &str, v: &Value) {
        let s = serde_json::to_string(v).unwrap_or_else(|_| "null".into());
        let c = self.conn.lock();
        let _ = c.execute(
            "INSERT OR REPLACE INTO kv(k, v) VALUES(?1, ?2)",
            params![k, s],
        );
    }

    pub fn prune(&self, retention_days: u64) {
        let cut = now_secs() - (retention_days.max(1) as f64) * 86400.0;
        let c = self.conn.lock();
        let _ = c.execute("DELETE FROM requests WHERE ts < ?1", params![cut]);
        let _ = c.execute("DELETE FROM limits WHERE ts < ?1", params![cut]);
        let _ = c.execute("DELETE FROM events WHERE ts < ?1", params![cut]);
    }

    pub fn running_count(&self) -> i64 {
        let c = self.conn.lock();
        c.query_row(
            "SELECT COUNT(*) FROM requests WHERE status = 'running' AND ts > ?1",
            params![now_secs() - 900.0],
            |r| r.get(0),
        )
        .unwrap_or(0)
    }

    pub fn request_summary(&self) -> (Option<f64>, Option<f64>, i64) {
        let c = self.conn.lock();
        c.query_row(
            "SELECT MIN(ts), MAX(ts), COUNT(*) FROM requests",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap_or((None, None, 0))
    }

    pub fn recent_requests(&self, limit: usize) -> Vec<RequestRow> {
        let c = self.conn.lock();
        let Ok(mut stmt) = c.prepare(
            "SELECT id, ts, done_ts, first_ts, task, source, model, backend, role, stream,
                    tools, msgs, bytes, imgs, mode, status, error, result, calls,
                    COALESCE(in_tok,0), COALESCE(cached_tok,0), COALESCE(out_tok,0)
             FROM requests ORDER BY ts DESC LIMIT ?1",
        ) else {
            return Vec::new();
        };
        stmt.query_map(params![limit as i64], |r| {
            Ok(RequestRow {
                id: r.get(0)?,
                ts: r.get(1)?,
                done_ts: r.get(2)?,
                first_ts: r.get(3)?,
                task: r.get(4)?,
                source: r.get(5)?,
                model: r.get(6)?,
                backend: r.get(7)?,
                role: r.get(8)?,
                stream: r.get::<_, i64>(9)? != 0,
                tools: r.get(10)?,
                msgs: r.get(11)?,
                bytes: r.get(12)?,
                imgs: r.get(13)?,
                mode: r.get(14)?,
                status: r.get(15)?,
                error: r.get(16)?,
                result: r.get(17)?,
                calls: r.get(18)?,
                in_tok: r.get(19)?,
                cached_tok: r.get(20)?,
                out_tok: r.get(21)?,
            })
        })
        .ok()
        .map(|it| it.flatten().collect())
        .unwrap_or_default()
    }

    pub fn recent_events(&self, source: &str, limit: usize) -> Vec<EventRow> {
        let c = self.conn.lock();
        let Ok(mut stmt) = c.prepare(
            "SELECT id, ts, task, source, kind, level, msg, data
             FROM events WHERE (?1 = '' OR source = ?1) ORDER BY ts DESC LIMIT ?2",
        ) else {
            return Vec::new();
        };
        stmt.query_map(params![source, limit as i64], |r| {
            Ok(EventRow {
                id: r.get(0)?,
                ts: r.get(1)?,
                task: r.get(2)?,
                source: r.get(3)?,
                kind: r.get(4)?,
                level: r.get(5)?,
                msg: r.get(6)?,
                data: r.get(7)?,
            })
        })
        .ok()
        .map(|it| it.flatten().collect())
        .unwrap_or_default()
    }

    pub fn usage_stats(&self, hours: f64) -> Value {
        let since = now_secs() - hours.max(1.0) * 3600.0;
        let bucket = if hours <= 48.0 { 3600_i64 } else { 86400_i64 };
        let c = self.conn.lock();

        let (n, i, cached, o): (i64, i64, i64, i64) = c
            .query_row(
                "SELECT COUNT(*), COALESCE(SUM(in_tok),0), COALESCE(SUM(cached_tok),0), COALESCE(SUM(out_tok),0)
                 FROM requests WHERE ts > ?1",
                params![since],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap_or((0, 0, 0, 0));

        let mut by_role = Vec::new();
        if let Ok(mut stmt) = c.prepare(
            "SELECT COALESCE(role,'?'), COUNT(*), COALESCE(SUM(in_tok),0), COALESCE(SUM(out_tok),0)
             FROM requests WHERE ts > ?1 GROUP BY role ORDER BY SUM(in_tok) DESC",
        ) {
            if let Ok(rows) = stmt.query_map(params![since], |r| {
                Ok(serde_json::json!({
                    "role": r.get::<_, String>(0)?,
                    "n": r.get::<_, i64>(1)?,
                    "i": r.get::<_, i64>(2)?,
                    "o": r.get::<_, i64>(3)?,
                }))
            }) {
                by_role = rows.flatten().collect();
            }
        }

        let mut by_backend = Vec::new();
        if let Ok(mut stmt) = c.prepare(
            "SELECT COALESCE(backend,'?'), COUNT(*), COALESCE(SUM(in_tok),0), COALESCE(SUM(cached_tok),0), COALESCE(SUM(out_tok),0)
             FROM requests WHERE ts > ?1 GROUP BY backend ORDER BY COUNT(*) DESC",
        ) {
            if let Ok(rows) = stmt.query_map(params![since], |r| {
                Ok(serde_json::json!({
                    "backend": r.get::<_, String>(0)?,
                    "n": r.get::<_, i64>(1)?,
                    "i": r.get::<_, i64>(2)?,
                    "c": r.get::<_, i64>(3)?,
                    "o": r.get::<_, i64>(4)?,
                }))
            }) {
                by_backend = rows.flatten().collect();
            }
        }

        serde_json::json!({
            "bucket": bucket,
            "total": { "n": n, "i": i, "c": cached, "o": o },
            "by_role": by_role,
            "by_backend": by_backend,
        })
    }

    pub fn last_response(&self) -> Option<LastResponse> {
        let c = self.conn.lock();
        c.query_row(
            "SELECT id, done_ts, COALESCE(result,''), calls, task
             FROM requests WHERE status IN ('ok','limit') AND source != 'selftest' AND done_ts IS NOT NULL
             ORDER BY done_ts DESC LIMIT 1",
            [],
            |r| {
                let calls_s: Option<String> = r.get(3)?;
                let calls = calls_s
                    .and_then(|s| serde_json::from_str(&s).ok())
                    .unwrap_or_default();
                Ok(LastResponse {
                    id: r.get(0)?,
                    done_ts: r.get(1)?,
                    result: r.get(2)?,
                    calls,
                    task: r.get(4)?,
                })
            },
        )
        .optional()
        .ok()
        .flatten()
    }

    pub fn last_request_ts(&self) -> Option<f64> {
        let c = self.conn.lock();
        let (t, d, running): (Option<f64>, Option<f64>, i64) = c
            .query_row(
                "SELECT MAX(ts), MAX(done_ts), COALESCE(SUM(status='running' AND ts > ?1), 0)
                 FROM requests WHERE source != 'selftest'",
                params![now_secs() - 900.0],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .ok()?;
        if running > 0 {
            Some(now_secs())
        } else {
            let m = t.unwrap_or(0.0).max(d.unwrap_or(0.0));
            if m > 0.0 { Some(m) } else { None }
        }
    }

    pub fn recent_event_exists(&self, source: &str, kind: &str, within_s: f64) -> bool {
        let c = self.conn.lock();
        let ts: Option<f64> = c
            .query_row(
                "SELECT MAX(ts) FROM events WHERE source = ?1 AND kind = ?2",
                params![source, kind],
                |r| r.get(0),
            )
            .ok()
            .flatten();
        ts.is_some_and(|t| now_secs() - t < within_s)
    }

    pub fn count_events_since(&self, kinds: &[&str], level: Option<&str>, since: f64) -> i64 {
        let c = self.conn.lock();
        if let Some(lvl) = level {
            return c
                .query_row(
                    "SELECT COUNT(*) FROM events WHERE level = ?1 AND ts > ?2",
                    params![lvl, since],
                    |r| r.get(0),
                )
                .unwrap_or(0);
        }
        if kinds.is_empty() {
            return 0;
        }
        let placeholders = vec!["?"; kinds.len()].join(",");
        let sql = format!(
            "SELECT COUNT(*) FROM events WHERE kind IN ({placeholders}) AND ts > ?"
        );
        let Ok(mut stmt) = c.prepare(&sql) else {
            return 0;
        };
        let mut p: Vec<rusqlite::types::Value> = kinds
            .iter()
            .map(|k| rusqlite::types::Value::Text((*k).to_string()))
            .collect();
        p.push(rusqlite::types::Value::Real(since));
        stmt.query_row(rusqlite::params_from_iter(p), |r| r.get(0))
            .unwrap_or(0)
    }
}

pub fn win_label(minutes: Option<i64>, default: &str) -> String {
    let Some(m) = minutes else {
        return default.to_string();
    };
    if m <= 0 {
        return default.to_string();
    }
    if m < 1440 {
        format!("{}-hour", (m as f64 / 60.0).round() as i64)
    } else if m < 3 * 1440 {
        "daily".into()
    } else if m < 20 * 1440 {
        "weekly".into()
    } else {
        "monthly".into()
    }
}
