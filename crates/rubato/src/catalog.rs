//! The node's catalog: its segments and its tag dictionary, in SQLite.
//!
//! The catalog is derived data. Every segment's index file holds the same
//! metadata and tags, so the store's opening restores a lost catalog from
//! the segment directory.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use rusqlite::{Connection, OpenFlags, params};

use crate::segment::{IndexValue, SegmentMeta, TagSet};

pub struct Catalog {
    conn: Connection,
}

/// Values kept per tag key in the catalog's dictionary. A key that exceeds
/// it, or overflows in any segment, is marked as overflowing and keeps no values.
const TAG_VALUES_PER_KEY: i64 = 1000;

impl Catalog {
    /// Opens the catalog. `vfs` names the SQLite VFS; on NFS this must be
    /// `unix-excl`, which holds one lock for the life of the connection.
    pub fn open(path: &Path, vfs: Option<&str>) -> Result<Catalog> {
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn = match vfs {
            Some(v) => Connection::open_with_flags_and_vfs(path, flags, v)?,
            None => Connection::open_with_flags(path, flags)?,
        };
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = FULL;
             PRAGMA temp_store = MEMORY;
             CREATE TABLE IF NOT EXISTS segments (
                 id TEXT PRIMARY KEY, level INT, min_ns INT, max_ns INT, traces INT, spans INT,
                 data_bytes INT, index_bytes INT, created_ns INT, deleted_ns INT);
             CREATE TABLE IF NOT EXISTS tag_keys (
                 scope INT, key TEXT, overflow INT, last_seen_ns INT, first_seen_ns INT NOT NULL DEFAULT 0,
                 PRIMARY KEY (scope, key)) WITHOUT ROWID;
             CREATE TABLE IF NOT EXISTS tag_values (
                 scope INT, key TEXT, value, last_seen_ns INT, first_seen_ns INT NOT NULL DEFAULT 0,
                 PRIMARY KEY (scope, key, value)) WITHOUT ROWID;",
        )
        .with_context(|| format!("opening catalog {}", path.display()))?;
        // Catalogs written before first-seen times were kept: their entries
        // count as seen from the start.
        for table in ["tag_keys", "tag_values"] {
            let has: i64 = conn.query_row(&format!("SELECT count(*) FROM pragma_table_info('{table}') WHERE name = 'first_seen_ns'"), [], |r| r.get(0))?;
            if has == 0 {
                conn.execute_batch(&format!("ALTER TABLE {table} ADD COLUMN first_seen_ns INT NOT NULL DEFAULT 0"))?;
            }
        }
        Ok(Catalog { conn })
    }

    /// Every segment ID the catalog has a row for, live or deleted.
    pub fn known_ids(&self) -> Result<std::collections::HashSet<String>> {
        let mut st = self.conn.prepare("SELECT id FROM segments")?;
        let rows = st.query_map([], |r| r.get(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Adds `added` and marks `removed` deleted in one transaction.
    pub fn commit_segments(&mut self, added: &[(SegmentMeta, TagSet)], removed: &[String], now_ns: u64) -> Result<()> {
        let tx = self.conn.transaction()?;
        {
            let mut ins = tx.prepare("INSERT OR REPLACE INTO segments VALUES (?,?,?,?,?,?,?,?,?,NULL)")?;
            let mut key_up = tx.prepare(
                "INSERT INTO tag_keys (scope, key, overflow, last_seen_ns, first_seen_ns) VALUES (?1,?2,?3,?4,?5) ON CONFLICT DO UPDATE
                 SET overflow = max(overflow, excluded.overflow), last_seen_ns = max(last_seen_ns, excluded.last_seen_ns),
                     first_seen_ns = min(first_seen_ns, excluded.first_seen_ns)
                 RETURNING overflow",
            )?;
            let mut val_up = tx.prepare(
                "INSERT INTO tag_values (scope, key, value, last_seen_ns, first_seen_ns) VALUES (?,?,?,?,?) ON CONFLICT DO UPDATE
                 SET last_seen_ns = max(last_seen_ns, excluded.last_seen_ns), first_seen_ns = min(first_seen_ns, excluded.first_seen_ns)",
            )?;
            let mut count = tx.prepare("SELECT count(*) FROM tag_values WHERE scope = ? AND key = ?")?;
            let mut mark = tx.prepare("UPDATE tag_keys SET overflow = 1 WHERE scope = ? AND key = ?")?;
            let mut drop_vals = tx.prepare("DELETE FROM tag_values WHERE scope = ? AND key = ?")?;
            for (m, tags) in added {
                ins.execute(params![
                    m.id,
                    m.level,
                    m.min_ns as i64,
                    m.max_ns as i64,
                    m.traces as i64,
                    m.spans as i64,
                    m.data_bytes as i64,
                    m.index_bytes as i64,
                    m.created_ns as i64
                ])?;
                for ((sc, key), tv) in tags {
                    let (first, seen) = (m.min_ns as i64, m.max_ns as i64);
                    let overflow: i64 = key_up.query_row(params![sc, key, tv.overflow as i64, seen, first], |r| r.get(0))?;
                    if overflow != 0 {
                        drop_vals.execute(params![sc, key])?;
                        continue;
                    }
                    for v in &tv.values {
                        val_up.execute(params![sc, key, v, seen, first])?;
                    }
                    if !tv.values.is_empty() && count.query_row(params![sc, key], |r| r.get::<_, i64>(0))? > TAG_VALUES_PER_KEY {
                        mark.execute(params![sc, key])?;
                        drop_vals.execute(params![sc, key])?;
                    }
                }
            }
            let mut del = tx.prepare("UPDATE segments SET deleted_ns = ? WHERE id = ?")?;
            for id in removed {
                del.execute(params![now_ns as i64, id])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Segments not marked deleted.
    pub fn live_segments(&self) -> Result<Vec<SegmentMeta>> {
        let mut st = self.conn.prepare(
            "SELECT id, level, min_ns, max_ns, traces, spans, data_bytes, index_bytes, created_ns
             FROM segments WHERE deleted_ns IS NULL ORDER BY created_ns",
        )?;
        let rows = st.query_map([], |r| {
            Ok(SegmentMeta {
                id: r.get(0)?,
                level: r.get(1)?,
                min_ns: r.get::<_, i64>(2)? as u64,
                max_ns: r.get::<_, i64>(3)? as u64,
                traces: r.get::<_, i64>(4)? as u64,
                spans: r.get::<_, i64>(5)? as u64,
                data_bytes: r.get::<_, i64>(6)? as u64,
                index_bytes: r.get::<_, i64>(7)? as u64,
                created_ns: r.get::<_, i64>(8)? as u64,
                replaces: Vec::new(),
                ancestors: Vec::new(),
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Segments marked deleted before `before_ns`, whose files can go.
    pub fn deleted_before(&self, before_ns: u64) -> Result<Vec<String>> {
        let mut st = self.conn.prepare("SELECT id FROM segments WHERE deleted_ns IS NOT NULL AND deleted_ns < ?")?;
        let rows = st.query_map(params![before_ns as i64], |r| r.get(0))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Bytes of the segments deleted but not yet forgotten: their files may
    /// remain on disk.
    pub fn deleted_bytes(&self) -> Result<u64> {
        let n: i64 = self.conn.query_row("SELECT coalesce(sum(data_bytes + coalesce(index_bytes, 0)), 0) FROM segments WHERE deleted_ns IS NOT NULL", [], |r| r.get(0))?;
        Ok(n.max(0) as u64)
    }

    pub fn forget(&mut self, ids: &[String]) -> Result<()> {
        let tx = self.conn.transaction()?;
        for id in ids {
            tx.execute("DELETE FROM segments WHERE id = ?", params![id])?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Tag names per scope seen within `window`, inclusive nanoseconds.
    pub fn tag_names(&self, window: (u64, u64)) -> Result<Vec<(i64, String)>> {
        let mut st = self.conn.prepare("SELECT scope, key FROM tag_keys WHERE last_seen_ns >= ? AND first_seen_ns <= ? ORDER BY scope, key")?;
        let rows = st.query_map(params![window.0 as i64, window.1.min(i64::MAX as u64) as i64], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Values of a tag seen within `window`, inclusive nanoseconds. `scope`
    /// of `None` matches all scopes.
    pub fn tag_values(&self, scope: Option<i64>, key: &str, window: (u64, u64)) -> Result<Vec<IndexValue>> {
        let mut st = self.conn.prepare(
            "SELECT DISTINCT value FROM tag_values WHERE (?1 IS NULL OR scope = ?1) AND key = ?2 AND last_seen_ns >= ?3
             AND first_seen_ns <= ?5 ORDER BY last_seen_ns DESC LIMIT ?4",
        )?;
        let rows = st.query_map(params![scope, key, window.0 as i64, TAG_VALUES_PER_KEY, window.1.min(i64::MAX as u64) as i64], |r| {
            Ok(IndexValue::from_sql(r.get_ref(0)?))
        })?;
        let values = rows.collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(values.into_iter().flatten().collect())
    }

    /// Removes tag entries not seen since `before_ns`.
    pub fn expire_tags(&mut self, before_ns: u64) -> Result<usize> {
        let n = self.conn.execute("DELETE FROM tag_values WHERE last_seen_ns < ?", params![before_ns as i64])?;
        Ok(n + self.conn.execute("DELETE FROM tag_keys WHERE last_seen_ns < ?", params![before_ns as i64])?)
    }
}

/// Lists complete segments in `dir` (those with an index file) and the
/// leftovers of interrupted writes: temporary files, and data files whose
/// index was never renamed into place.
pub fn scan_segment_dir(dir: &Path) -> Result<(Vec<String>, Vec<PathBuf>)> {
    let mut ids = Vec::new();
    let mut tmp = Vec::new();
    let mut data = Vec::new();
    // Only a missing directory holds no segments. Any other error, such as
    // EIO or ESTALE, fails the scan, so that a view of the directory counts
    // as failed and the answer as partial, rather than as empty.
    let entries = match crate::rt::fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok((ids, tmp)),
        Err(e) => return Err(e).with_context(|| format!("reading {}", dir.display())),
    };
    for e in entries {
        let p = e.with_context(|| format!("reading {}", dir.display()))?.path();
        let name = p.file_name().and_then(|n| n.to_str()).unwrap_or_default().to_string();
        if name.ends_with(".tmp") {
            tmp.push(p);
        } else if let Some(id) = name.strip_suffix(".idx") {
            ids.push(id.to_string());
        } else if let Some(id) = name.strip_suffix(".data") {
            data.push((id.to_string(), p));
        }
    }
    ids.sort();
    tmp.extend(data.into_iter().filter(|(id, _)| ids.binary_search(id).is_err()).map(|(_, p)| p));
    Ok((ids, tmp))
}

/// The IDs that any of `metas` replaces and that are themselves among `metas`,
/// in order, so that the catalog removes them in the same order every time.
pub fn replaced_ids<'a>(metas: impl Iterator<Item = &'a SegmentMeta> + Clone) -> std::collections::BTreeSet<String> {
    let present: std::collections::HashSet<&str> = metas.clone().map(|m| m.id.as_str()).collect();
    metas.flat_map(|m| m.covers()).filter(|id| present.contains(id.as_str())).cloned().collect()
}
