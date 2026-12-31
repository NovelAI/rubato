//! Immutable segments: a data file of zstd blocks and a read-only SQLite index.
//!
//! A data block, before compression, is a directory followed by payloads. The
//! directory is a `u32` trace count and, per trace, the 16-byte trace ID,
//! start and end time in nanoseconds (`u64` each), and the payload length
//! (`u32`). Each payload is an encoded `TracesData` holding one trace.
//!
//! From format 3 on, a trace with an error span is written to an error block,
//! which holds only such traces, and every other trace to a plain block. The
//! traces of the plain blocks are sorted by trace ID across those blocks, and
//! so are the traces of the error blocks: a segment is two sorted streams. A
//! format 2 segment has no error blocks and is one sorted stream.
//!
//! The index file holds the segment's metadata, the block table, a trace ID
//! table, postings for indexed attributes, block sets for summary attributes,
//! and attribute names and values for tag discovery. A segment is complete
//! when its index file exists under its final name.
//!
//! A block set lists the blocks whose spans hold one value of a summary
//! attribute. From format 4 on, the index stores each set as one encoded
//! `BlockSet` per attribute and value (`block_sets`), so a lookup reads one
//! row whatever the number of blocks. Formats 2 and 3 store one row per block
//! and value (`block_values`), which costs a lookup about 0.33 µs per block.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, Span, span::SpanKind, status::StatusCode};
use parking_lot::Mutex;
use rusqlite::{Connection, OpenFlags, params};

use crate::otlp::{self, Fragment, TraceId};
use crate::rt::fs::{self, File};

/// The format this version writes. Format 3 adds error blocks and the
/// `blocks.errors` column; format 4 stores block sets in `block_sets`.
// TODO: blocks and index files carry no checksum, unlike WAL records;
// corruption on the volume shows up as decode errors per query. A checksum
// per block in the block table would localize it.
pub const FORMAT_VERSION: i64 = 4;
/// The oldest format this version reads.
pub const MIN_FORMAT_VERSION: i64 = 2;

/// The value under which a block whose value set for an attribute
/// overflowed is recorded: a BLOB, which no attribute value is, so the key
/// column can hold it. NULL cannot be stored there.
const OVERFLOW_MARKER: &[u8] = &[0];

/// A set of block numbers of one segment, as a bitmap.
#[derive(Debug, Clone, Default)]
pub struct BlockSet(Vec<u64>);

impl FromIterator<u32> for BlockSet {
    fn from_iter<I: IntoIterator<Item = u32>>(it: I) -> BlockSet {
        let mut s = BlockSet::default();
        for b in it {
            s.insert(b);
        }
        s
    }
}

/// Tags of the two encodings of a block set.
const SET_BITMAP: u8 = 0;
const SET_DELTAS: u8 = 1;

impl BlockSet {
    pub fn insert(&mut self, b: u32) {
        let w = b as usize / 64;
        if w >= self.0.len() {
            self.0.resize(w + 1, 0);
        }
        self.0[w] |= 1 << (b % 64);
    }

    pub fn contains(&self, b: u32) -> bool {
        self.0.get(b as usize / 64).is_some_and(|w| w & (1 << (b % 64)) != 0)
    }

    pub fn is_empty(&self) -> bool {
        self.0.iter().all(|w| *w == 0)
    }

    pub fn and(&self, o: &BlockSet) -> BlockSet {
        BlockSet(self.0.iter().zip(&o.0).map(|(a, b)| a & b).collect())
    }

    pub fn or(&self, o: &BlockSet) -> BlockSet {
        let (short, long) = if self.0.len() <= o.0.len() { (&self.0, &o.0) } else { (&o.0, &self.0) };
        let mut out = long.clone();
        for (x, y) in out.iter_mut().zip(short) {
            *x |= y;
        }
        BlockSet(out)
    }

    /// The blocks in ascending order.
    pub fn iter(&self) -> impl Iterator<Item = u32> + '_ {
        self.0.iter().enumerate().flat_map(|(i, w)| {
            let mut w = *w;
            std::iter::from_fn(move || {
                (w != 0).then(|| {
                    let b = w.trailing_zeros();
                    w &= w - 1;
                    i as u32 * 64 + b
                })
            })
        })
    }

    /// Encodes the set as the smaller of a bitmap (tag 0, then the bitmap's
    /// bytes, little-endian words, without trailing zero bytes) and a list
    /// (tag 1, then each block's distance from the previous one, the first
    /// from 0, as LEB128).
    pub fn encode(&self) -> Vec<u8> {
        let mut deltas = vec![SET_DELTAS];
        let mut prev = 0;
        for b in self.iter() {
            let mut d = b - prev;
            prev = b;
            loop {
                let byte = (d & 0x7f) as u8;
                d >>= 7;
                if d == 0 {
                    deltas.push(byte);
                    break;
                }
                deltas.push(byte | 0x80);
            }
        }
        let bitmap_len = 1 + self.0.iter().rposition(|w| *w != 0).map_or(0, |i| i * 8 + 8 - self.0[i].leading_zeros() as usize / 8);
        if deltas.len() <= bitmap_len {
            return deltas;
        }
        let mut bitmap = vec![SET_BITMAP];
        bitmap.extend(self.0.iter().flat_map(|w| w.to_le_bytes()));
        bitmap.truncate(bitmap_len);
        bitmap
    }

    /// Decodes an encoded set of a segment with `blocks` blocks. A block
    /// number past the last block fails, as damage would cause.
    pub fn decode(b: &[u8], blocks: u32) -> Result<BlockSet> {
        let (tag, rest) = b.split_first().context("empty block set")?;
        let mut s = BlockSet::default();
        match *tag {
            SET_BITMAP => {
                anyhow::ensure!(rest.len() <= (blocks as usize).div_ceil(8), "block set bitmap of {} bytes for {blocks} blocks", rest.len());
                s.0 = rest
                    .chunks(8)
                    .map(|c| {
                        let mut w = [0u8; 8];
                        w[..c.len()].copy_from_slice(c);
                        u64::from_le_bytes(w)
                    })
                    .collect();
                anyhow::ensure!(s.iter().all(|b| b < blocks), "block set past block {blocks}");
            }
            SET_DELTAS => {
                let (mut prev, mut d, mut shift, mut first) = (0u64, 0u64, 0u32, true);
                for (i, byte) in rest.iter().enumerate() {
                    anyhow::ensure!(shift < 35, "block set delta too long");
                    d |= u64::from(byte & 0x7f) << shift;
                    shift += 7;
                    if byte & 0x80 == 0 {
                        // Only the first delta, from 0, may be 0.
                        anyhow::ensure!(d > 0 || first, "block set repeats block {prev}");
                        first = false;
                        prev += d;
                        anyhow::ensure!(prev < u64::from(blocks), "block set past block {blocks}");
                        s.insert(prev as u32);
                        (d, shift) = (0, 0);
                    } else {
                        anyhow::ensure!(i + 1 < rest.len(), "block set ends inside a delta");
                    }
                }
            }
            t => anyhow::bail!("block set with unknown encoding {t}"),
        }
        Ok(s)
    }
}

/// Attribute scopes as stored in index files.
pub mod scope {
    pub const SPAN: i64 = 0;
    pub const RESOURCE: i64 = 1;
    pub const INTRINSIC: i64 = 2;
    pub const EVENT: i64 = 3;
    pub const LINK: i64 = 4;
    pub const INSTRUMENTATION: i64 = 5;
}

/// Which attributes get postings and which get block sets.
#[derive(Debug, Clone)]
pub struct IndexConfig {
    /// Attribute keys with postings, in span and resource scope.
    pub indexed: HashSet<String>,
    /// Attributes with block sets, as `(scope, key)`.
    pub summary: Vec<(i64, String)>,
    /// A block stores at most this many values per summary attribute; above it,
    /// the block is marked as possibly holding any value.
    pub summary_max_values: usize,
    pub block_target_bytes: usize,
    pub zstd_level: i32,
    /// The format to write: `FORMAT_VERSION`, or an older one that earlier
    /// versions read.
    pub format: i64,
}

/// Attributes that every writer indexed before segments recorded their list,
/// which is all a reader may assume of those segments. A reader scans for an
/// attribute it believes unindexed, so this list may name fewer attributes
/// than those writers indexed, but never one they did not.
const UNRECORDED_INDEXED: [&str; 3] = ["correlation_id", "user_id", "user.id"];

/// The attributes indexed when `--index-attribute` is not given.
pub const DEFAULT_INDEXED: [&str; 3] = ["correlation_id", "user_id", "user.id"];

impl Default for IndexConfig {
    fn default() -> Self {
        IndexConfig {
            indexed: DEFAULT_INDEXED.into_iter().map(String::from).collect(),
            summary: vec![
                (scope::RESOURCE, "service.name".into()),
                (scope::INTRINSIC, "name".into()),
                (scope::INTRINSIC, "status".into()),
                (scope::INTRINSIC, "kind".into()),
                (scope::SPAN, "http.status_code".into()),
            ],
            summary_max_values: 256,
            // A lookup reads and decompresses a whole block for each trace it
            // returns. On synthetic test data, 256 KiB blocks read 37 kB per trace
            // instead of 132 kB and decompress in 0.08 ms instead of 0.30 ms,
            // for 10 % more storage than 1 MiB blocks.
            block_target_bytes: 256 << 10,
            zstd_level: 3,
            format: FORMAT_VERSION,
        }
    }
}

/// A value as stored in index files.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
pub enum IndexValue {
    Str(String),
    Int(i64),
}

impl IndexValue {
    /// A stored integer or text value; other SQLite types are not index values.
    pub fn from_sql(v: rusqlite::types::ValueRef<'_>) -> Option<IndexValue> {
        match v {
            rusqlite::types::ValueRef::Integer(i) => Some(IndexValue::Int(i)),
            rusqlite::types::ValueRef::Text(t) => Some(IndexValue::Str(String::from_utf8_lossy(t).into_owned())),
            _ => None,
        }
    }
}

impl rusqlite::ToSql for IndexValue {
    fn to_sql(&self, a: rusqlite::types::Assign) -> rusqlite::Result<()> {
        match self {
            IndexValue::Str(s) => s.to_sql(a),
            IndexValue::Int(i) => i.to_sql(a),
        }
    }
}

pub fn index_value(v: &AnyValue) -> Option<IndexValue> {
    match v.value.as_ref()? {
        Value::StringValue(s) => Some(IndexValue::Str(s.clone())),
        Value::IntValue(i) => Some(IndexValue::Int(*i)),
        _ => None,
    }
}

/// The values under which postings and block sets record `v`. TraceQL
/// matches an array attribute when any element matches, so each element of an
/// array is recorded.
pub fn index_values(v: &AnyValue) -> Vec<IndexValue> {
    match v.value.as_ref() {
        Some(Value::ArrayValue(a)) => a.values.iter().filter_map(index_value).collect(),
        _ => index_value(v).into_iter().collect(),
    }
}

pub fn status_name(span: &Span) -> &'static str {
    match span.status.as_ref().map(|s| s.code()).unwrap_or(StatusCode::Unset) {
        StatusCode::Unset => "unset",
        StatusCode::Ok => "ok",
        StatusCode::Error => "error",
    }
}

pub fn kind_name(span: &Span) -> &'static str {
    match span.kind() {
        SpanKind::Unspecified => "unspecified",
        SpanKind::Internal => "internal",
        SpanKind::Server => "server",
        SpanKind::Client => "client",
        SpanKind::Producer => "producer",
        SpanKind::Consumer => "consumer",
    }
}

#[derive(Debug, Clone, Default)]
pub struct SegmentMeta {
    pub id: String,
    pub level: i64,
    pub min_ns: u64,
    pub max_ns: u64,
    pub traces: u64,
    pub spans: u64,
    pub data_bytes: u64,
    pub index_bytes: u64,
    pub created_ns: u64,
    /// Segments whose data this one holds after compaction. Their files stay
    /// on disk for the delete grace period; a listing of the directory skips
    /// them because of this field.
    pub replaces: Vec<String>,
    /// Segments whose data this one holds through earlier compactions, not
    /// counting `replaces`. Older segments do not record them.
    pub ancestors: Vec<String>,
}

impl SegmentMeta {
    /// Every segment whose data this one holds, through any number of
    /// compactions: a copy of one of them is superseded while this one is live.
    pub fn covers(&self) -> impl Iterator<Item = &String> {
        self.replaces.iter().chain(&self.ancestors)
    }
}

/// Opens segments `ids` on up to 16 threads and applies `f` to each, keeping
/// the order of `ids`. On NFS each open costs several round trips, so a
/// sequential open of a few hundred segments takes seconds.
pub fn open_all<T: Send>(dir: &Path, ids: &[String], f: impl Fn(Segment) -> Result<T> + Sync) -> Vec<Result<T>> {
    crate::par_map(ids, 16, |id| Segment::open(dir, id).and_then(&f))
}

pub fn data_path(dir: &Path, id: &str) -> PathBuf {
    dir.join(format!("{id}.data"))
}

pub fn index_path(dir: &Path, id: &str) -> PathBuf {
    dir.join(format!("{id}.idx"))
}

/// Values of one attribute key seen in a segment. A key with more than
/// `TAG_VALUES_PER_KEY` distinct values is marked as overflowing and keeps no
/// values: autocompletion of IDs is not useful, and their values would
/// dominate the index. Values longer than `MAX_TAG_VALUE_LEN` bytes are not kept.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TagValues {
    pub values: BTreeSet<IndexValue>,
    pub overflow: bool,
}

impl TagValues {
    pub fn add(&mut self, v: &IndexValue) {
        if self.overflow {
            return;
        }
        if let IndexValue::Str(s) = v
            && s.len() > MAX_TAG_VALUE_LEN
        {
            return;
        }
        if !self.values.contains(v) {
            if self.values.len() >= TAG_VALUES_PER_KEY {
                self.overflow = true;
                self.values.clear();
                return;
            }
            self.values.insert(v.clone());
        }
    }
}

/// Tag names and values seen in a segment, for tag discovery.
pub type TagSet = BTreeMap<(i64, String), TagValues>;
pub const TAG_VALUES_PER_KEY: usize = 100;
pub const MAX_TAG_VALUE_LEN: usize = 128;

const INDEX_SCHEMA: &str = "PRAGMA page_size = 4096;
     PRAGMA journal_mode = OFF;
     PRAGMA synchronous = OFF;
     PRAGMA cache_size = -65536;
     CREATE TABLE meta (key TEXT PRIMARY KEY, value) WITHOUT ROWID;
     CREATE TABLE blocks (id INTEGER PRIMARY KEY, offset INT, clen INT, ulen INT, traces INT,
                          min_ns INT, max_ns INT, min_dur INT, max_dur INT, errors INT NOT NULL DEFAULT 0);
     CREATE TABLE traces (tid BLOB PRIMARY KEY, block INT, off INT, len INT, start_ns INT, end_ns INT) WITHOUT ROWID;
     CREATE TABLE attrs (id INTEGER PRIMARY KEY, scope INT, key TEXT, UNIQUE (scope, key));
     CREATE TABLE postings (attr INT, value, tid BLOB, PRIMARY KEY (attr, value, tid)) WITHOUT ROWID;
     CREATE TABLE block_values (attr INT, value, block INT, PRIMARY KEY (attr, value, block)) WITHOUT ROWID;
     CREATE TABLE block_sets (attr INT, value, blocks BLOB NOT NULL, PRIMARY KEY (attr, value)) WITHOUT ROWID;
     CREATE TABLE tag_keys (scope INT, key TEXT, overflow INT, PRIMARY KEY (scope, key)) WITHOUT ROWID;
     CREATE TABLE tags (scope INT, key TEXT, value, PRIMARY KEY (scope, key, value)) WITHOUT ROWID;";

/// Writes a segment from traces pushed in ascending trace ID order. Memory
/// use is bounded by one block: blocks go to the data file as they fill, and
/// the index is built in a SQLite file in a scratch directory (local disk),
/// then copied next to the data file with `VACUUM INTO`.
pub struct SegmentWriter {
    dir: PathBuf,
    id: String,
    cfg: IndexConfig,
    fsync: bool,
    db: Connection,
    scratch_db: PathBuf,
    data: File,
    tmp_data: PathBuf,
    attr_ids: HashMap<(i64, String), i64>,
    summary_ids: Vec<i64>,
    tags: TagSet,
    meta: SegmentMeta,
    offset: u64,
    block_no: i64,
    last_tid: Option<TraceId>,
    /// The plain block and the error block being filled.
    bufs: [BlockBuf; 2],
}

/// A block being filled.
struct BlockBuf {
    entries: Vec<(TraceId, u64, u64, usize, usize)>,
    payload: Vec<u8>,
    values: Vec<BTreeSet<IndexValue>>,
    bmin: u64,
    bmax: u64,
    /// Span durations, signed as the query engine compares them.
    dmin: i64,
    dmax: i64,
}

impl BlockBuf {
    fn new(summaries: usize) -> BlockBuf {
        BlockBuf { entries: Vec::new(), payload: Vec::new(), values: vec![BTreeSet::new(); summaries], bmin: u64::MAX, bmax: 0, dmin: i64::MAX, dmax: i64::MIN }
    }
}

/// Whether a span of the fragment has status error. The prefilter for
/// `status = error` holds for exactly these fragments.
fn has_error(frag: &[ResourceSpans]) -> bool {
    frag.iter().flat_map(|rs| &rs.scope_spans).flat_map(|ss| &ss.spans).any(|s| s.status.as_ref().is_some_and(|st| st.code == StatusCode::Error as i32))
}

impl SegmentWriter {
    pub fn create(dir: &Path, scratch: &Path, id: &str, level: i64, created_ns: u64, cfg: &IndexConfig, fsync: bool) -> Result<SegmentWriter> {
        anyhow::ensure!((MIN_FORMAT_VERSION..=FORMAT_VERSION).contains(&cfg.format), "cannot write segment format {}", cfg.format);
        fs::create_dir_all(scratch)?;
        // Unique per writer: several stores of one process (its own and
        // adopted ones) can pick the same segment ID in the same nanosecond.
        let n = crate::rt::unique();
        let scratch_db = scratch.join(format!("rubato-{}-{n}-{id}.idx", crate::rt::pid()));
        let _ = fs::remove_file(&scratch_db);
        let db = Connection::open(&scratch_db).with_context(|| format!("creating {}", scratch_db.display()))?;
        db.execute_batch(INDEX_SCHEMA)?;
        db.execute_batch("BEGIN")?;
        let tmp_data = dir.join(format!("{id}.data.tmp"));
        let data = File::create(&tmp_data).with_context(|| format!("creating {}", tmp_data.display()))?;
        let mut w = SegmentWriter {
            dir: dir.to_path_buf(),
            id: id.to_string(),
            cfg: cfg.clone(),
            fsync,
            db,
            scratch_db,
            data,
            tmp_data,
            attr_ids: HashMap::new(),
            summary_ids: Vec::new(),
            tags: BTreeMap::new(),
            meta: SegmentMeta { id: id.to_string(), level, min_ns: u64::MAX, created_ns, ..Default::default() },
            offset: 0,
            block_no: 0,
            last_tid: None,
            bufs: [BlockBuf::new(cfg.summary.len()), BlockBuf::new(cfg.summary.len())],
        };
        w.summary_ids = cfg.summary.iter().map(|(s, k)| w.attr_id(*s, k)).collect::<Result<_>>()?;
        Ok(w)
    }

    fn attr_id(&mut self, scope: i64, key: &str) -> Result<i64> {
        if let Some(id) = self.attr_ids.get(&(scope, key.to_string())) {
            return Ok(*id);
        }
        self.db.prepare_cached("INSERT INTO attrs (scope, key) VALUES (?,?)")?.execute(params![scope, key])?;
        let id = self.db.last_insert_rowid();
        self.attr_ids.insert((scope, key.to_string()), id);
        Ok(id)
    }

    /// Adds one whole trace. Trace IDs must be strictly ascending.
    pub fn push(&mut self, tid: TraceId, frag: &Fragment) -> Result<()> {
        if self.last_tid.is_some_and(|l| l >= tid) {
            anyhow::bail!("segment writer: trace IDs out of order");
        }
        self.last_tid = Some(tid);
        let kind = usize::from(self.cfg.format >= 3 && has_error(frag));
        let buf = &mut self.bufs[kind];
        let sum = otlp::summarize(frag);
        let start = buf.payload.len();
        otlp::encode_into(frag, &mut buf.payload);
        buf.entries.push((tid, sum.start_ns, sum.end_ns, start, buf.payload.len() - start));
        buf.bmin = buf.bmin.min(sum.start_ns);
        buf.bmax = buf.bmax.max(sum.end_ns);
        self.meta.spans += sum.spans as u64;
        self.meta.traces += 1;

        let mut posted: Vec<(i64, String, IndexValue)> = Vec::new();
        let (cfg, tags) = (&self.cfg, &mut self.tags);
        for rs in frag.iter() {
            collect_attrs(scope::RESOURCE, rs.resource.as_ref().map(|r| &r.attributes[..]).unwrap_or(&[]), cfg, tags, Some(&mut posted));
            for ss in &rs.scope_spans {
                if let Some(sc) = &ss.scope {
                    collect_attrs(scope::INSTRUMENTATION, &sc.attributes, cfg, tags, None);
                    for (key, v) in [("instrumentation:name", &sc.name), ("instrumentation:version", &sc.version)] {
                        if !v.is_empty() {
                            tags.entry((scope::INTRINSIC, key.to_string())).or_default().add(&IndexValue::Str(v.clone()));
                        }
                    }
                }
                for span in &ss.spans {
                    // Wrapping, as the query engine and Tempo compute a span's
                    // duration; saturating would prune spans that end before
                    // they start, which queries match while live.
                    let dur = span.end_time_unix_nano.wrapping_sub(span.start_time_unix_nano);
                    buf.dmin = buf.dmin.min(dur as i64);
                    buf.dmax = buf.dmax.max(dur as i64);
                    collect_attrs(scope::SPAN, &span.attributes, cfg, tags, Some(&mut posted));
                    for ev in &span.events {
                        collect_attrs(scope::EVENT, &ev.attributes, cfg, tags, None);
                        tags.entry((scope::INTRINSIC, "event:name".to_string())).or_default().add(&IndexValue::Str(ev.name.clone()));
                    }
                    for l in &span.links {
                        collect_attrs(scope::LINK, &l.attributes, cfg, tags, None);
                    }
                    tags.entry((scope::INTRINSIC, "name".to_string())).or_default().add(&IndexValue::Str(span.name.clone()));
                    for (si, (sc, key)) in cfg.summary.iter().enumerate() {
                        for v in summary_values(*sc, key, rs, span) {
                            buf.values[si].insert(v);
                        }
                    }
                }
            }
        }
        posted.sort();
        posted.dedup();
        for (sc, k, v) in posted {
            let attr = self.attr_id(sc, &k)?;
            self.db.prepare_cached("INSERT OR IGNORE INTO postings VALUES (?,?,?)")?.execute(params![attr, v, tid])?;
        }
        if self.bufs[kind].payload.len() >= self.cfg.block_target_bytes {
            self.flush_block(kind)?;
        }
        Ok(())
    }

    /// Writes the plain (`kind` 0) or the error (`kind` 1) block being filled.
    fn flush_block(&mut self, kind: usize) -> Result<()> {
        if self.bufs[kind].entries.is_empty() {
            return Ok(());
        }
        let buf = std::mem::replace(&mut self.bufs[kind], BlockBuf::new(self.cfg.summary.len()));
        let n = buf.entries.len();
        let mut ublock = Vec::with_capacity(4 + n * 36 + buf.payload.len());
        ublock.extend_from_slice(&(n as u32).to_le_bytes());
        for (tid, s, e, _, len) in &buf.entries {
            ublock.extend_from_slice(tid);
            ublock.extend_from_slice(&s.to_le_bytes());
            ublock.extend_from_slice(&e.to_le_bytes());
            ublock.extend_from_slice(&(*len as u32).to_le_bytes());
        }
        let dir_len = ublock.len();
        ublock.extend_from_slice(&buf.payload);
        {
            let mut ins = self.db.prepare_cached("INSERT INTO traces VALUES (?,?,?,?,?,?)")?;
            for (tid, s, e, off, len) in &buf.entries {
                ins.execute(params![tid, self.block_no, (dir_len + off) as i64, *len as i64, *s as i64, *e as i64])?;
            }
        }
        let c = zstd::bulk::compress(&ublock, self.cfg.zstd_level)?;
        self.data.write_all(&c)?;
        self.db.prepare_cached("INSERT INTO blocks VALUES (?,?,?,?,?,?,?,?,?,?)")?.execute(params![
            self.block_no,
            self.offset as i64,
            c.len() as i64,
            ublock.len() as i64,
            n as i64,
            buf.bmin as i64,
            buf.bmax as i64,
            if buf.dmin == i64::MAX { 0 } else { buf.dmin },
            if buf.dmax == i64::MIN { 0 } else { buf.dmax },
            kind as i64
        ])?;
        {
            let mut ins = self.db.prepare_cached("INSERT OR IGNORE INTO block_values VALUES (?,?,?)")?;
            for (si, vs) in buf.values.into_iter().enumerate() {
                if vs.len() > self.cfg.summary_max_values {
                    ins.execute(params![self.summary_ids[si], OVERFLOW_MARKER, self.block_no])?;
                } else {
                    for v in vs {
                        ins.execute(params![self.summary_ids[si], v, self.block_no])?;
                    }
                }
            }
        }
        self.offset += c.len() as u64;
        self.meta.min_ns = self.meta.min_ns.min(buf.bmin);
        self.meta.max_ns = self.meta.max_ns.max(buf.bmax);
        self.block_no += 1;
        Ok(())
    }

    /// Records that this segment holds the data of `inputs`, which compaction
    /// replaces, and of everything they cover.
    pub fn set_replaces(&mut self, inputs: &[&SegmentMeta]) {
        self.meta.replaces = inputs.iter().map(|m| m.id.clone()).collect();
        self.meta.ancestors = inputs.iter().flat_map(|m| m.covers().cloned()).collect();
    }

    /// Replaces the per-block rows of `block_values` with one encoded set per
    /// attribute and value in `block_sets`. Reads the rows in key order, so
    /// memory holds one set at a time.
    fn build_block_sets(&self) -> Result<()> {
        {
            let mut sel = self.db.prepare("SELECT attr, value, block FROM block_values ORDER BY attr, value, block")?;
            let mut ins = self.db.prepare("INSERT INTO block_sets VALUES (?,?,?)")?;
            let mut rows = sel.query([])?;
            let mut cur: Option<(i64, rusqlite::types::Value, BlockSet)> = None;
            while let Some(r) = rows.next()? {
                let (attr, value, block): (i64, rusqlite::types::Value, i64) = (r.get(0)?, r.get(1)?, r.get(2)?);
                if let Some((a, v, set)) = &mut cur
                    && *a == attr
                    && *v == value
                {
                    set.insert(block as u32);
                    continue;
                }
                if let Some((a, v, set)) = cur.take() {
                    ins.execute(params![a, v, set.encode()])?;
                }
                cur = Some((attr, value, BlockSet::from_iter([block as u32])));
            }
            if let Some((a, v, set)) = cur {
                ins.execute(params![a, v, set.encode()])?;
            }
        }
        self.db.execute_batch("DELETE FROM block_values")?;
        Ok(())
    }

    /// Writes the last block and the index, and renames both files into place.
    pub fn finish(mut self) -> Result<(SegmentMeta, TagSet)> {
        self.flush_block(0)?;
        self.flush_block(1)?;
        if self.cfg.format >= 4 {
            self.build_block_sets()?;
        }
        let mut meta = std::mem::take(&mut self.meta);
        meta.data_bytes = self.offset;
        if meta.min_ns == u64::MAX {
            meta.min_ns = 0;
        }
        {
            let mut ins_key = self.db.prepare_cached("INSERT OR IGNORE INTO tag_keys VALUES (?,?,?)")?;
            let mut ins_tag = self.db.prepare_cached("INSERT OR IGNORE INTO tags VALUES (?,?,?)")?;
            for ((sc, key), tv) in &self.tags {
                ins_key.execute(params![sc, key, tv.overflow as i64])?;
                for v in &tv.values {
                    ins_tag.execute(params![sc, key, v])?;
                }
            }
            let mut ins_meta = self.db.prepare_cached("INSERT INTO meta VALUES (?,?)")?;
            ins_meta.execute(params!["format", self.cfg.format])?;
            let indexed: BTreeSet<&String> = self.cfg.indexed.iter().collect();
            ins_meta.execute(params!["indexed", serde_json::to_string(&indexed)?])?;
            ins_meta.execute(params!["summary_overflow_marker", 1])?;
            ins_meta.execute(params!["id", meta.id])?;
            ins_meta.execute(params!["level", meta.level])?;
            ins_meta.execute(params!["min_ns", meta.min_ns as i64])?;
            ins_meta.execute(params!["max_ns", meta.max_ns as i64])?;
            ins_meta.execute(params!["traces", meta.traces as i64])?;
            ins_meta.execute(params!["spans", meta.spans as i64])?;
            ins_meta.execute(params!["data_bytes", meta.data_bytes as i64])?;
            ins_meta.execute(params!["created_ns", meta.created_ns as i64])?;
            if !meta.replaces.is_empty() {
                ins_meta.execute(params!["replaces", meta.replaces.join(",")])?;
            }
            if !meta.ancestors.is_empty() {
                ins_meta.execute(params!["ancestors", meta.ancestors.join(",")])?;
            }
        }
        self.db.execute_batch("COMMIT")?;

        if self.fsync {
            self.data.sync_all()?;
        }
        fs::rename(&self.tmp_data, data_path(&self.dir, &self.id))?;

        let tmp_idx = self.dir.join(format!("{}.idx.tmp", self.id));
        let published = (|| -> Result<()> {
            let _ = fs::remove_file(&tmp_idx);
            self.db.execute("VACUUM INTO ?", params![tmp_idx.to_str().context("non-UTF-8 path")?])?;
            if self.fsync {
                File::open(&tmp_idx)?.sync_all()?;
            }
            meta.index_bytes = fs::metadata(&tmp_idx)?.len();
            fs::rename(&tmp_idx, index_path(&self.dir, &self.id))?;
            // The names must survive a machine crash before the caller
            // commits the segment and marks its traces written.
            if self.fsync {
                fs::sync_dir(&self.dir).with_context(|| format!("syncing {}", self.dir.display()))?;
            }
            Ok(())
        })();
        // A segment that failed here is removed, index first: a later start
        // would otherwise serve one whose names may not survive beside the
        // traces that a later cut writes again, or keep a data file without
        // an index, which only startup removes, on a volume that may be full.
        if let Err(e) = published {
            for p in [index_path(&self.dir, &self.id), tmp_idx, data_path(&self.dir, &self.id)] {
                let _ = fs::remove_file(p);
            }
            return Err(e);
        }
        let tags = std::mem::take(&mut self.tags);
        Ok((meta, tags))
    }
}

impl Drop for SegmentWriter {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.scratch_db);
        let _ = fs::remove_file(&self.tmp_data);
    }
}

/// Adds the attributes to the tag set, and their postings to `posted` when given.
fn collect_attrs(sc: i64, attrs: &[KeyValue], cfg: &IndexConfig, tags: &mut TagSet, mut posted: Option<&mut Vec<(i64, String, IndexValue)>>) {
    for kv in attrs {
        let tv = tags.entry((sc, kv.key.clone())).or_default();
        if let Some(v) = kv.value.as_ref().and_then(index_value) {
            tv.add(&v);
        }
        if let Some(posted) = &mut posted
            && cfg.indexed.contains(&kv.key)
            && let Some(av) = &kv.value
        {
            for v in index_values(av) {
                posted.push((sc, kv.key.clone(), v));
            }
        }
    }
}

fn summary_values(sc: i64, key: &str, rs: &ResourceSpans, span: &Span) -> Vec<IndexValue> {
    let find = |attrs: &[KeyValue]| attrs.iter().filter(|kv| kv.key == key).filter_map(|kv| kv.value.as_ref()).flat_map(index_values).collect();
    match sc {
        scope::RESOURCE => rs.resource.as_ref().map(|r| find(&r.attributes)).unwrap_or_default(),
        scope::SPAN => find(&span.attributes),
        scope::INTRINSIC => match key {
            "name" => vec![IndexValue::Str(span.name.clone())],
            "status" => vec![IndexValue::Str(status_name(span).into())],
            "kind" => vec![IndexValue::Str(kind_name(span).into())],
            _ => vec![],
        },
        _ => vec![],
    }
}

/// One entry of a block directory.
#[derive(Debug, Clone, Copy)]
pub struct DirEntry {
    pub trace_id: TraceId,
    pub start_ns: u64,
    pub end_ns: u64,
    pub off: usize,
    pub len: usize,
}

/// A decompressed block.
pub struct Block {
    pub bytes: Vec<u8>,
    pub dir: Vec<DirEntry>,
}

impl Block {
    fn parse(bytes: Vec<u8>) -> Result<Block> {
        let n = u32::from_le_bytes(bytes.get(..4).context("short block")?.try_into()?) as usize;
        let dir_len = 4 + n * 36;
        // Checked before allocating: a damaged count must not size the directory.
        anyhow::ensure!(dir_len <= bytes.len(), "block directory of {n} entries exceeds the block");
        let mut dir = Vec::with_capacity(n);
        let mut off = dir_len;
        for i in 0..n {
            let e = bytes.get(4 + i * 36..4 + (i + 1) * 36).context("short block directory")?;
            let len = u32::from_le_bytes(e[32..36].try_into()?) as usize;
            dir.push(DirEntry {
                trace_id: e[..16].try_into()?,
                start_ns: u64::from_le_bytes(e[16..24].try_into()?),
                end_ns: u64::from_le_bytes(e[24..32].try_into()?),
                off,
                len,
            });
            off += len;
        }
        Ok(Block { bytes, dir })
    }

    pub fn fragment(&self, e: &DirEntry) -> Result<Fragment> {
        let bytes = e.off.checked_add(e.len).and_then(|end| self.bytes.get(e.off..end)).context("block directory entry past the block's end")?;
        Ok(otlp::decode(bytes)?)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct BlockInfo {
    pub offset: u64,
    pub clen: usize,
    pub ulen: usize,
    pub min_ns: u64,
    pub max_ns: u64,
    pub min_dur: i64,
    pub max_dur: i64,
    /// An error block: it holds only traces with an error span (format 3).
    pub errors: bool,
}

/// An open segment. The index connection is read-only and opened with
/// `immutable=1`, so readers take no file locks, which matters over NFS.
pub struct Segment {
    pub meta: SegmentMeta,
    pub format: i64,
    /// Whether the per-block value sets mark overflowing blocks. Segments
    /// written before the marker was stored as a BLOB lost it (SQLite
    /// refuses NULL in a WITHOUT ROWID key), so their value sets cannot rule
    /// a block out.
    pub summaries_complete: bool,
    pub dir: PathBuf,
    data: File,
    index: Mutex<Connection>,
    pub blocks: Vec<BlockInfo>,
    /// The attributes the writer indexed. A search uses postings only for
    /// these: a segment written before an attribute was indexed has none for
    /// it, though its traces may hold the attribute.
    indexed: HashSet<String>,
    /// The error blocks, from format 3 on.
    error_set: Option<BlockSet>,
    attrs: HashMap<(i64, String), i64>,
}

/// Its hasher goes through `rt`, as the shard an entry lands in decides
/// what is evicted, and so which blocks a simulated node reads again.
pub type BlockCache = quick_cache::sync::Cache<(Arc<str>, u32), Arc<Block>, BlockWeighter, crate::rt::Hasher>;

#[derive(Clone)]
pub struct BlockWeighter;

impl quick_cache::Weighter<(Arc<str>, u32), Arc<Block>> for BlockWeighter {
    fn weight(&self, _: &(Arc<str>, u32), v: &Arc<Block>) -> u64 {
        v.bytes.len() as u64 + 64
    }
}

pub fn new_block_cache(bytes: u64) -> BlockCache {
    // quick_cache's default shard count, except in a simulation, where the
    // number of CPUs would make a seed's evictions depend on the machine.
    let shards = crate::rt::threads(std::thread::available_parallelism().map_or(1, |n| n.get())) * 4;
    let opts = quick_cache::OptionsBuilder::new()
        .estimated_items_capacity((bytes / (512 << 10)).max(16) as usize)
        .weight_capacity(bytes)
        .shards(shards)
        .build()
        .expect("block cache options");
    BlockCache::with_options(opts, BlockWeighter, crate::rt::Hasher::default(), Default::default())
}

impl Segment {
    pub fn open(dir: &Path, id: &str) -> Result<Segment> {
        let ip = index_path(dir, id);
        // A URI path escapes the characters that would end or escape it.
        let path = ip.to_str().context("non-UTF-8 path")?.replace('%', "%25").replace('?', "%3f").replace('#', "%23");
        let uri = format!("file:{path}?immutable=1");
        let conn = Connection::open_with_flags(&uri, OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI | OpenFlags::SQLITE_OPEN_NO_MUTEX)
            .with_context(|| format!("opening {}", ip.display()))?;
        conn.execute_batch("PRAGMA cache_size = -2048")?;
        let mut meta = SegmentMeta { id: id.to_string(), index_bytes: fs::metadata(&ip)?.len(), ..Default::default() };
        let mut format = None;
        let mut summaries_complete = false;
        let mut indexed: Option<HashSet<String>> = None;
        {
            let mut st = conn.prepare("SELECT key, value FROM meta")?;
            let mut rows = st.query([])?;
            while let Some(r) = rows.next()? {
                let k: String = r.get(0)?;
                let v = r.get_ref(1)?;
                let n = v.as_i64().unwrap_or(0);
                match k.as_str() {
                    "level" => meta.level = n,
                    "min_ns" => meta.min_ns = n as u64,
                    "max_ns" => meta.max_ns = n as u64,
                    "traces" => meta.traces = n as u64,
                    "spans" => meta.spans = n as u64,
                    "data_bytes" => meta.data_bytes = n as u64,
                    "created_ns" => meta.created_ns = n as u64,
                    "replaces" => meta.replaces = v.as_str()?.split(',').map(str::to_string).collect(),
                    "ancestors" => meta.ancestors = v.as_str()?.split(',').map(str::to_string).collect(),
                    "format" if !(MIN_FORMAT_VERSION..=FORMAT_VERSION).contains(&n) => {
                        anyhow::bail!("segment {id} has format {n}, expected {MIN_FORMAT_VERSION} to {FORMAT_VERSION}")
                    }
                    "format" => format = Some(n),
                    "summary_overflow_marker" => summaries_complete = n == 1,
                    "indexed" => indexed = Some(serde_json::from_str(v.as_str()?).with_context(|| format!("segment {id}: indexed attributes"))?),
                    _ => {}
                }
            }
        }
        // Every writer records the format. Without it, a format 4 index would
        // read as format 2, whose emptied value rows match no block.
        let format = format.with_context(|| format!("segment {id} records no format"))?;
        // Format 2 has no `errors` column.
        let errors = if format >= 3 { "errors" } else { "0" };
        let blocks = conn
            .prepare(&format!("SELECT offset, clen, ulen, min_ns, max_ns, min_dur, max_dur, {errors} FROM blocks ORDER BY id"))?
            .query_map([], |r| {
                Ok(BlockInfo {
                    offset: r.get::<_, i64>(0)?.try_into().unwrap_or(u64::MAX),
                    clen: r.get::<_, i64>(1)?.try_into().unwrap_or(usize::MAX),
                    ulen: r.get::<_, i64>(2)?.try_into().unwrap_or(usize::MAX),
                    min_ns: r.get::<_, i64>(3)? as u64,
                    max_ns: r.get::<_, i64>(4)? as u64,
                    min_dur: r.get::<_, i64>(5)?,
                    max_dur: r.get::<_, i64>(6)?,
                    errors: r.get::<_, i64>(7)? != 0,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let attrs = conn
            .prepare("SELECT id, scope, key FROM attrs")?
            .query_map([], |r| Ok(((r.get(1)?, r.get(2)?), r.get(0)?)))?
            .collect::<rusqlite::Result<HashMap<_, _>>>()?;
        let data = File::open(data_path(dir, id))?;
        // Block offsets and compressed sizes come from the index and size the
        // read buffers: a damaged one fails the opening, not an allocation.
        let data_len = data.len()?;
        for (i, b) in blocks.iter().enumerate() {
            if b.offset.checked_add(b.clen as u64).is_none_or(|end| end > data_len) {
                anyhow::bail!("segment {id}: block {i} lies outside the {data_len}-byte data file");
            }
        }
        let error_set = (format >= 3).then(|| (0..blocks.len() as u32).filter(|b| blocks[*b as usize].errors).collect());
        let indexed = indexed.unwrap_or_else(|| UNRECORDED_INDEXED.into_iter().map(String::from).collect());
        Ok(Segment { meta, format, summaries_complete, dir: dir.to_path_buf(), data, index: Mutex::new(conn), blocks, indexed, error_set, attrs })
    }

    pub fn read_block(&self, cache: &BlockCache, key: &Arc<str>, block: u32) -> Result<Arc<Block>> {
        cache.get_or_insert_with(&(key.clone(), block), || Ok::<_, anyhow::Error>(Arc::new(self.read_block_uncached(block)?)))
    }

    /// Reads a block without the cache, for compaction, so that one pass over
    /// a segment does not evict the blocks that queries use.
    pub fn read_block_uncached(&self, block: u32) -> Result<Block> {
        let info = self.blocks.get(block as usize).context("block out of range")?;
        let mut c = vec![0u8; info.clen];
        self.data.read_exact_at(&mut c, info.offset)?;
        // The frame records its size; the index's may be damaged.
        let size = zstd::zstd_safe::get_frame_content_size(&c).ok().flatten();
        anyhow::ensure!(size == Some(info.ulen as u64), "segment {}: block {block} holds {size:?} bytes, the index says {}", self.meta.id, info.ulen);
        let u = zstd::bulk::decompress(&c, info.ulen)?;
        Block::parse(u)
    }

    /// Returns the trace's fragment in this segment, if any.
    pub fn find_trace(&self, cache: &BlockCache, key: &Arc<str>, tid: &TraceId) -> Result<Option<Fragment>> {
        let block: Option<i64> = {
            let conn = self.index.lock();
            let mut st = conn.prepare_cached("SELECT block FROM traces WHERE tid = ?")?;
            st.query(params![tid])?.next()?.map(|r| r.get(0)).transpose()?
        };
        let Some(block) = block else { return Ok(None) };
        // The block's own directory locates the trace, so a damaged index
        // row fails the lookup instead of serving another trace's spans.
        let b = self.read_block(cache, key, self.block_number(block)?)?;
        let e = b.dir.iter().find(|e| e.trace_id == *tid).with_context(|| format!("segment {}: the index places a trace in block {block}, which does not hold it", self.meta.id))?;
        Ok(Some(b.fragment(e)?))
    }

    /// Whether the writer recorded postings for `key`.
    pub fn indexed(&self, key: &str) -> bool {
        self.indexed.contains(key)
    }

    pub fn attr_id(&self, scope: i64, key: &str) -> Option<i64> {
        self.attrs.get(&(scope, key.to_string())).copied()
    }

    /// Traces with `value` for `attr` that overlap `[start_ns, end_ns]`, by block.
    pub fn postings(&self, attr: i64, value: &IndexValue, start_ns: u64, end_ns: u64) -> Result<BTreeMap<u32, BTreeSet<TraceId>>> {
        let conn = self.index.lock();
        let mut st = conn.prepare_cached("SELECT t.block, t.tid, t.start_ns, t.end_ns FROM postings p JOIN traces t ON t.tid = p.tid WHERE p.attr = ? AND p.value = ?")?;
        let mut out: BTreeMap<u32, BTreeSet<TraceId>> = BTreeMap::new();
        let mut rows = st.query(params![attr, value])?;
        while let Some(r) = rows.next()? {
            let (b, t, s, e): (i64, TraceId, i64, i64) = (r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?);
            // Times are stored as the bits of the unsigned times, so a client
            // time of 2^63 ns or more is negative here; the block scan
            // compares them unsigned, and so does this.
            if (e as u64) < start_ns || (s as u64) > end_ns {
                continue;
            }
            out.entry(self.block_number(b)?).or_default().insert(t);
        }
        Ok(out)
    }

    /// A block number read from the index, checked against the block table:
    /// a damaged one fails the query instead of naming a block that is not there.
    fn block_number(&self, b: i64) -> Result<u32> {
        u32::try_from(b).ok().filter(|b| *b < self.block_count()).with_context(|| format!("segment {}: block {b} of {}", self.meta.id, self.block_count()))
    }

    /// Blocks whose value set for `attr` contains `value` or is unbounded.
    pub fn blocks_with_value(&self, attr: i64, value: &IndexValue) -> Result<BlockSet> {
        let conn = self.index.lock();
        // A row error must fail the query: dropping it would skip blocks that match.
        if self.format >= 4 {
            let mut st = conn.prepare_cached("SELECT blocks FROM block_sets WHERE attr = ?1 AND value IN (?2, ?3)")?;
            let mut rows = st.query(params![attr, value, OVERFLOW_MARKER])?;
            let mut out = BlockSet::default();
            while let Some(r) = rows.next()? {
                let set = BlockSet::decode(r.get_ref(0)?.as_blob()?, self.block_count()).with_context(|| format!("segment {}: block set of attribute {attr}", self.meta.id))?;
                out = out.or(&set);
            }
            return Ok(out);
        }
        let mut st = conn.prepare_cached("SELECT block FROM block_values WHERE attr = ?1 AND (value = ?2 OR value = ?3)")?;
        let rows = st.query_map(params![attr, value, OVERFLOW_MARKER], |r| r.get::<_, i64>(0))?;
        rows.map(|r| self.block_number(r?)).collect()
    }

    pub fn tags(&self) -> Result<TagSet> {
        let conn = self.index.lock();
        let mut out: TagSet = BTreeMap::new();
        let mut st = conn.prepare("SELECT scope, key, overflow FROM tag_keys")?;
        let mut rows = st.query([])?;
        while let Some(r) = rows.next()? {
            out.entry((r.get(0)?, r.get(1)?)).or_default().overflow = r.get::<_, i64>(2)? != 0;
        }
        let mut st = conn.prepare("SELECT scope, key, value FROM tags")?;
        let mut rows = st.query([])?;
        while let Some(r) = rows.next()? {
            let e = &mut out.entry((r.get(0)?, r.get(1)?)).or_default().values;
            e.extend(IndexValue::from_sql(r.get_ref(2)?));
        }
        Ok(out)
    }

    /// Every trace ID in the segment.
    pub fn trace_ids(&self) -> Result<Vec<TraceId>> {
        let conn = self.index.lock();
        let mut st = conn.prepare("SELECT tid FROM traces")?;
        Ok(st.query_map([], |r| r.get(0))?.collect::<rusqlite::Result<_>>()?)
    }

    pub fn block_count(&self) -> u32 {
        self.blocks.len() as u32
    }

    /// The blocks that hold every trace of the segment with an error span,
    /// and no other trace. `None` for a format 2 segment, which mixes them
    /// with other traces.
    pub fn error_blocks(&self) -> Option<&BlockSet> {
        self.error_set.as_ref()
    }

    /// The segment's blocks as streams sorted by trace ID: plain blocks and
    /// error blocks, each in block order. A trace is in one stream only.
    pub fn block_streams(&self) -> Vec<Vec<u32>> {
        let (errors, plain): (Vec<u32>, Vec<u32>) = (0..self.block_count()).partition(|b| self.blocks[*b as usize].errors);
        [plain, errors].into_iter().filter(|s| !s.is_empty()).collect()
    }

    /// The traces of one block, in trace ID order, read without the cache.
    pub fn block_traces(&self, b: u32) -> Result<Vec<(TraceId, Fragment)>> {
        let block = self.read_block_uncached(b)?;
        block.dir.iter().map(|e| Ok((e.trace_id, block.fragment(e)?))).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Block sets survive encoding in both encodings, set algebra agrees with
    /// plain sets, and damaged encodings fail instead of dropping blocks.
    #[test]
    fn block_sets_round_trip_and_reject_damage() {
        let sets: Vec<BTreeSet<u32>> = vec![
            BTreeSet::new(),
            BTreeSet::from([0]),
            BTreeSet::from([5, 70_000, 99_999]),
            (0..1000).collect(),
            (0..55_000).step_by(7).collect(),
            (60..130).chain(200..201).collect(),
        ];
        let mut tags = BTreeSet::new();
        for a in &sets {
            let s: BlockSet = a.iter().copied().collect();
            let enc = s.encode();
            tags.insert(enc[0]);
            let back = BlockSet::decode(&enc, 100_000).unwrap();
            assert_eq!(back.iter().collect::<BTreeSet<u32>>(), *a);
            assert_eq!(back.is_empty(), a.is_empty());
            for b in [0, 1, 5, 64, 999, 70_000, 99_999] {
                assert_eq!(back.contains(b), a.contains(&b), "block {b}");
            }
            for b in &sets {
                let t: BlockSet = b.iter().copied().collect();
                assert_eq!(s.and(&t).iter().collect::<BTreeSet<u32>>(), a.intersection(b).copied().collect());
                assert_eq!(s.or(&t).iter().collect::<BTreeSet<u32>>(), a.union(b).copied().collect());
            }
        }
        assert_eq!(tags, BTreeSet::from([SET_BITMAP, SET_DELTAS]), "both encodings are used");
        let past: BlockSet = [100_000].into_iter().collect();
        for bad in [&[][..], &[7], &[SET_DELTAS, 0x80], &[SET_DELTAS, 3, 0], &[SET_DELTAS, 0xff, 0xff, 0xff, 0xff, 0x7f], &[SET_DELTAS, 0, 0], &past.encode()] {
            assert!(BlockSet::decode(bad, 100_000).is_err(), "{bad:?} decodes");
        }
        assert!(BlockSet::decode(&[SET_BITMAP, 0, 0x80], 16).is_ok() && BlockSet::decode(&[SET_BITMAP, 0, 0, 1], 16).is_err());
    }
}
