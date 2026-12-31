//! The manifest records every trace that `gen` sent, in SQLite, so that the query
//! suite can compute expected results with SQL.
//!
//! Schema:
//!
//! - `meta(key, value)`: run parameters and the generator summary as JSON.
//! - `names(id, name)`: the dictionary of span names.
//! - `traces`: one row per trace. `acked_ns` is the wall-clock time at which the last
//!   chunk of the trace was acknowledged, NULL if that never happened. `failed` is 1 when
//!   any push that carried part of the trace failed, so the server may hold a partial trace.
//! - `span_groups`: distinct `(service, name, error, http_status)` per trace with the span
//!   count and the maximum span duration of the group. `service` indexes
//!   [`crate::workload::SERVICES`].
//! - `trace_attrs`: distinct `(key, value)` per trace for the keys in
//!   [`crate::workload::LOOKUP_KEYS`].

use std::collections::HashMap;
use std::path::Path;
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::thread::JoinHandle;

use anyhow::{Context, Result};
use rusqlite::{Connection, OpenFlags, params};

use crate::workload::TraceInfo;

const SCHEMA: &str = "
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE names (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
CREATE TABLE traces (
    id INTEGER PRIMARY KEY,
    trace_id TEXT NOT NULL,
    start_ns INTEGER NOT NULL,
    end_ns INTEGER NOT NULL,
    root_name INTEGER NOT NULL,
    span_count INTEGER NOT NULL,
    services INTEGER NOT NULL,
    acked_ns INTEGER,
    failed INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE span_groups (
    trace INTEGER NOT NULL,
    service INTEGER NOT NULL,
    name INTEGER NOT NULL,
    error INTEGER NOT NULL,
    http_status INTEGER,
    count INTEGER NOT NULL,
    max_duration_ns INTEGER NOT NULL
);
CREATE TABLE trace_attrs (trace INTEGER NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL);
";

const INDEXES: &str = "
CREATE UNIQUE INDEX traces_trace_id ON traces (trace_id);
CREATE INDEX span_groups_trace ON span_groups (trace);
CREATE INDEX trace_attrs_kv ON trace_attrs (key, value);
CREATE INDEX trace_attrs_trace ON trace_attrs (trace);
";

pub enum Msg {
    Trace(Box<TraceInfo>),
    /// One push finished. `chunks` holds one trace ID per chunk the push carried.
    Pushed { chunks: Vec<[u8; 16]>, ok: bool, at_ns: u64 },
    Meta(String, String),
}

pub struct ManifestWriter {
    tx: SyncSender<Msg>,
    handle: JoinHandle<Result<()>>,
}

struct Pending {
    row: i64,
    remaining: u32,
    failed: bool,
}

impl ManifestWriter {
    /// Creates a new manifest at `path`, replacing any existing one.
    pub fn create(path: &Path) -> Result<Self> {
        for suffix in ["", "-wal", "-shm", "-journal"] {
            let p = format!("{}{suffix}", path.display());
            if Path::new(&p).exists() {
                std::fs::remove_file(&p).with_context(|| format!("removing old manifest file {p}"))?;
            }
        }
        let conn = Connection::open(path).with_context(|| format!("creating manifest {}", path.display()))?;
        conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF;")?;
        conn.execute_batch(SCHEMA)?;
        let (tx, rx) = sync_channel(65_536);
        let handle = std::thread::Builder::new().name("manifest".into()).spawn(move || write_loop(conn, rx))?;
        Ok(Self { tx, handle })
    }

    pub fn sender(&self) -> SyncSender<Msg> {
        self.tx.clone()
    }

    /// Waits for every sender to be dropped, then indexes the manifest.
    pub fn finish(self) -> Result<()> {
        drop(self.tx);
        self.handle.join().map_err(|_| anyhow::anyhow!("manifest writer panicked"))?
    }
}

fn write_loop(mut conn: Connection, rx: Receiver<Msg>) -> Result<()> {
    let mut pending: HashMap<[u8; 16], Pending> = HashMap::new();
    let mut names: HashMap<String, i64> = HashMap::new();
    while let Ok(first) = rx.recv() {
        let tx = conn.transaction()?;
        {
            let mut ins_trace = tx.prepare_cached(
                "INSERT INTO traces (trace_id, start_ns, end_ns, root_name, span_count, services) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            )?;
            let mut ins_group = tx.prepare_cached(
                "INSERT INTO span_groups (trace, service, name, error, http_status, count, max_duration_ns) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            )?;
            let mut ins_attr = tx.prepare_cached("INSERT INTO trace_attrs (trace, key, value) VALUES (?1, ?2, ?3)")?;
            let mut ins_name = tx.prepare_cached("INSERT INTO names (name) VALUES (?1)")?;
            let mut done = tx.prepare_cached("UPDATE traces SET acked_ns = ?2, failed = ?3 WHERE id = ?1")?;
            let mut ins_meta = tx.prepare_cached("INSERT OR REPLACE INTO meta (key, value) VALUES (?1, ?2)")?;
            let mut name_id = |name: &str| -> Result<i64> {
                if let Some(id) = names.get(name) {
                    return Ok(*id);
                }
                ins_name.execute([name])?;
                let id = tx.last_insert_rowid();
                names.insert(name.to_string(), id);
                Ok(id)
            };
            let mut msg = Some(first);
            let mut n = 0;
            while let Some(m) = msg.take() {
                match m {
                    Msg::Trace(t) => {
                        let root_name = name_id(&t.root_name)?;
                        ins_trace.execute(params![hex::encode(t.trace_id), t.start_ns as i64, t.end_ns as i64, root_name, t.span_count, t.services])?;
                        let row = tx.last_insert_rowid();
                        for g in &t.groups {
                            let name = name_id(&g.name)?;
                            ins_group.execute(params![row, g.service, name, g.error, g.http_status, g.count, g.max_duration_ns as i64])?;
                        }
                        for (k, v) in &t.attrs {
                            ins_attr.execute(params![row, k, v])?;
                        }
                        pending.insert(t.trace_id, Pending { row, remaining: t.chunks, failed: false });
                    }
                    Msg::Pushed { chunks, ok, at_ns } => {
                        for id in chunks {
                            let Some(p) = pending.get_mut(&id) else { continue };
                            p.failed |= !ok;
                            p.remaining -= 1;
                            if p.remaining == 0 {
                                done.execute(params![p.row, at_ns as i64, p.failed])?;
                                pending.remove(&id);
                            }
                        }
                    }
                    Msg::Meta(k, v) => {
                        ins_meta.execute([k, v])?;
                    }
                }
                n += 1;
                if n < 20_000 {
                    msg = rx.try_recv().ok();
                }
            }
        }
        tx.commit()?;
    }
    // Traces whose pushes never all completed keep acked_ns NULL. Mark them failed so
    // the query suite does not expect them.
    let tx = conn.transaction()?;
    for p in pending.values() {
        tx.execute("UPDATE traces SET failed = 1 WHERE id = ?1", [p.row])?;
    }
    tx.commit()?;
    conn.execute_batch(INDEXES)?;
    conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE); ANALYZE;")?;
    Ok(())
}

pub fn open_read(path: &Path) -> Result<Connection> {
    Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX)
        .with_context(|| format!("opening manifest {}", path.display()))
}
