//! Traces that are still receiving spans and are not yet in a segment.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use crate::otlp::{self, Fragment, TraceId};
use crate::rt;
use crate::wal::Committed;

const SHARDS: usize = 64;

struct Entry {
    fragment: Arc<Fragment>,
    /// The keys of the fragment's spans, built at the first append, so an
    /// append costs the size of the new spans, not of the whole trace.
    seen: Option<HashSet<otlp::SpanKey>>,
    /// WAL sequence numbers of the records in this entry, with their bytes,
    /// in ascending order. Never empty.
    seqs: Vec<(u64, usize)>,
    /// The sequence number of the last record that a peer handed to this
    /// node as the trace's owner.
    handed: Option<u64>,
    bytes: usize,
    first_update: Instant,
    last_update: Instant,
    start_ns: u64,
    end_ns: u64,
}

impl Entry {
    fn cut(&self, trace_id: TraceId) -> CutTrace {
        CutTrace { trace_id, upto: self.seqs.last().expect("an entry holds a record").0, fragment: self.fragment.clone(), bytes: self.bytes }
    }
}

/// Fragments forwarded to their owners, kept readable by trace ID for a
/// while: a trace-by-ID read asks every node at once, and without them it
/// could reach the owner before the fragment arrived and this node after it
/// left.
#[derive(Default)]
struct Forwarded {
    by_trace: HashMap<TraceId, Vec<Arc<Fragment>>>,
    expiry: std::collections::VecDeque<(Instant, TraceId)>,
}

pub struct Live {
    forwarded: Mutex<Forwarded>,
    shards: Vec<Mutex<rt::HashMap<TraceId, Entry>>>,
    bytes: AtomicUsize,
}

/// A trace taken for writing to a segment. `upto` is the highest WAL sequence
/// number whose spans are in `fragment`.
pub struct CutTrace {
    pub trace_id: TraceId,
    pub upto: u64,
    pub fragment: Arc<Fragment>,
    /// The WAL bytes of the trace's live records.
    pub bytes: usize,
}

fn shard_of(tid: &TraceId) -> usize {
    (u64::from_le_bytes(tid[8..16].try_into().unwrap()) as usize) % SHARDS
}

impl Default for Live {
    fn default() -> Self {
        Live {
            forwarded: Mutex::new(Forwarded::default()),
            shards: (0..SHARDS).map(|_| Mutex::new(rt::HashMap::default())).collect(),
            bytes: AtomicUsize::new(0),
        }
    }
}

impl Live {
    pub fn bytes(&self) -> usize {
        self.bytes.load(Ordering::Relaxed)
    }

    pub fn traces(&self) -> usize {
        self.shards.iter().map(|s| s.lock().len()).sum()
    }

    /// Adds committed WAL records. Records of one trace must arrive in sequence order.
    pub fn insert(&self, records: Vec<Committed>) {
        let now = crate::rt::now();
        for c in records {
            self.insert_record(c.trace_id, c.seq, c.fragment, c.bytes, c.handed, now);
        }
    }

    pub fn insert_one(&self, tid: TraceId, seq: u64, fragment: Fragment, bytes: usize, now: Instant) {
        self.insert_record(tid, seq, fragment, bytes, false, now)
    }

    /// Adds one record; `handed` when a peer handed it to this node as the
    /// trace's owner.
    fn insert_record(&self, tid: TraceId, seq: u64, fragment: Fragment, bytes: usize, handed: bool, now: Instant) {
        let sum = otlp::summarize(&fragment);
        let mut shard = self.shards[shard_of(&tid)].lock();
        match shard.get_mut(&tid) {
            Some(e) => {
                // Appends in place unless a reader still holds the fragment.
                let frag = Arc::make_mut(&mut e.fragment);
                let seen = e.seen.get_or_insert_with(|| frag.iter().flat_map(|rs| &rs.scope_spans).flat_map(|ss| &ss.spans).map(otlp::span_key).collect());
                otlp::append(frag, seen, [fragment]);
                e.seqs.push((seq, bytes));
                if handed {
                    e.handed = Some(seq);
                }
                e.bytes += bytes;
                e.last_update = now;
                e.start_ns = e.start_ns.min(sum.start_ns);
                e.end_ns = e.end_ns.max(sum.end_ns);
            }
            None => {
                shard.insert(
                    tid,
                    Entry {
                        fragment: Arc::new(otlp::merge([fragment])),
                        seen: None,
                        seqs: vec![(seq, bytes)],
                        handed: handed.then_some(seq),
                        bytes,
                        first_update: now,
                        last_update: now,
                        start_ns: sum.start_ns,
                        end_ns: sum.end_ns,
                    },
                );
            }
        }
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Returns the traces to write to the next segment: traces idle for
    /// `idle`, traces older than `max_age`, and every trace when `all` is set.
    /// If live data exceeds `max_bytes`, the oldest traces are added until it
    /// would fit. The traces stay live until `remove_flushed`.
    pub fn select_cut(&self, idle: Duration, max_age: Duration, max_bytes: usize, all: bool) -> Vec<CutTrace> {
        let now = crate::rt::now();
        let mut out = Vec::new();
        let mut rest: Vec<(Instant, CutTrace)> = Vec::new();
        let mut selected_bytes = 0;
        for shard in &self.shards {
            for (tid, e) in shard.lock().iter() {
                let cut = e.cut(*tid);
                if all || now.duration_since(e.last_update) >= idle || now.duration_since(e.first_update) >= max_age {
                    selected_bytes += e.bytes;
                    out.push(cut);
                } else {
                    rest.push((e.first_update, cut));
                }
            }
        }
        let mut remaining = self.bytes().saturating_sub(selected_bytes);
        if remaining > max_bytes {
            rest.sort_by_key(|r| r.0);
            for (_, cut) in rest {
                if remaining <= max_bytes {
                    break;
                }
                // A trace removed since the snapshot was taken is no longer in
                // the total.
                remaining = remaining.saturating_sub(cut.bytes);
                out.push(cut);
            }
        }
        out
    }

    /// Removes the data of each trace up to its `upto` sequence number, once
    /// it is in a segment of this node. Spans that arrived after the cut
    /// stay live.
    pub fn remove_flushed(&self, cut: &[CutTrace]) {
        self.remove_written(cut, false)
    }

    /// `remove_flushed`, for data that an owner stored. With `forwarded`, a
    /// trace that a peer handed to this node after the cut stays live whole:
    /// the peer may have held the spans of the cut, as two nodes do that
    /// disagree about the owner while membership changes, and the owner that
    /// stored them may since have handed them here, keeping no copy.
    fn remove_written(&self, cut: &[CutTrace], forwarded: bool) {
        for c in cut {
            let mut shard = self.shards[shard_of(&c.trace_id)].lock();
            let Some(e) = shard.get_mut(&c.trace_id) else { continue };
            // A trace handed back after the cut stays as it is, whole, with
            // the records of the spans it holds, so that its bytes and the WAL
            // records it pins still describe them.
            if forwarded && e.handed.is_some_and(|h| h > c.upto) {
                continue;
            }
            // The spans that arrived after the cut.
            let rest = (e.seqs.last().expect("an entry holds a record").0 > c.upto)
                .then(|| {
                    let mut written: HashSet<otlp::SpanKey> = c.fragment.iter().flat_map(|rs| &rs.scope_spans).flat_map(|ss| &ss.spans).map(otlp::span_key).collect();
                    let mut rest = Vec::new();
                    otlp::append(&mut rest, &mut written, [(*e.fragment).clone()]);
                    rest
                })
                .filter(|rest| !rest.is_empty());
            // With none, the trace goes: every record was written, or every
            // later span repeated a written one, as a retried push does. An
            // empty trace would be written with a 0..0 time range, putting
            // its segment in every search window.
            let Some(rest) = rest else {
                let e = shard.remove(&c.trace_id).unwrap();
                self.bytes.fetch_sub(e.bytes, Ordering::Relaxed);
                continue;
            };
            let sum = otlp::summarize(&rest);
            e.start_ns = sum.start_ns;
            e.end_ns = sum.end_ns;
            e.fragment = Arc::new(rest);
            e.seen = None;
            let flushed: usize = e.seqs.iter().filter(|s| s.0 <= c.upto).map(|s| s.1).sum();
            e.seqs.retain(|s| s.0 > c.upto);
            e.bytes -= flushed;
            self.bytes.fetch_sub(flushed, Ordering::Relaxed);
        }
    }

    /// The lowest WAL sequence number that a live trace still needs.
    pub fn min_seq(&self) -> Option<u64> {
        self.shards.iter().filter_map(|s| s.lock().values().filter_map(|e| e.seqs.first().map(|s| s.0)).min()).min()
    }

    /// Removes forwarded data like `remove_flushed`, keeping the forwarded
    /// fragments readable through `get_with_forwarded` for `keep`.
    pub fn remove_forwarded(&self, cut: &[CutTrace], keep: Duration) {
        {
            let mut f = self.forwarded.lock();
            let until = crate::rt::now() + keep;
            for c in cut {
                f.by_trace.entry(c.trace_id).or_default().push(c.fragment.clone());
                f.expiry.push_back((until, c.trace_id));
            }
        }
        self.expire_forwarded();
        self.remove_written(cut, true);
    }

    /// Drops forwarded fragments whose time is up.
    pub fn expire_forwarded(&self) {
        let now = crate::rt::now();
        let mut f = self.forwarded.lock();
        while f.expiry.front().is_some_and(|(t, _)| *t <= now) {
            let (_, tid) = f.expiry.pop_front().expect("front checked");
            if let Some(v) = f.by_trace.get_mut(&tid) {
                v.remove(0);
                if v.is_empty() {
                    f.by_trace.remove(&tid);
                }
            }
        }
    }

    /// A trace's live data together with its recently forwarded fragments.
    pub fn get_with_forwarded(&self, tid: &TraceId) -> Option<Fragment> {
        let live = self.get(tid);
        let forwarded = self.forwarded.lock().by_trace.get(tid).cloned().unwrap_or_default();
        if live.is_none() && forwarded.is_empty() {
            return None;
        }
        Some(otlp::merge(live.into_iter().chain(forwarded).map(|f| (*f).clone())))
    }

    /// The live data of one trace as a cut takes it.
    pub fn cut_one(&self, tid: &TraceId) -> Option<CutTrace> {
        self.shards[shard_of(tid)].lock().get(tid).map(|e| e.cut(*tid))
    }

    pub fn trace_ids(&self) -> Vec<TraceId> {
        self.shards.iter().flat_map(|s| s.lock().keys().copied().collect::<Vec<_>>()).collect()
    }

    pub fn get(&self, tid: &TraceId) -> Option<Arc<Fragment>> {
        self.shards[shard_of(tid)].lock().get(tid).map(|e| e.fragment.clone())
    }

    /// Live traces whose time range overlaps `[start_ns, end_ns]`.
    pub fn snapshot(&self, start_ns: u64, end_ns: u64) -> Vec<(TraceId, Arc<Fragment>)> {
        let mut out = Vec::new();
        for shard in &self.shards {
            for (tid, e) in shard.lock().iter() {
                if e.end_ns >= start_ns && e.start_ns <= end_ns {
                    out.push((*tid, e.fragment.clone()));
                }
            }
        }
        out
    }
}

/// Builds the live set from records recovered by a WAL replay.
pub fn from_replay(live: &Live, replayed: crate::wal::Replayed) {
    let now = crate::rt::now();
    for (tid, records) in replayed {
        for (seq, frag) in records {
            let bytes = otlp::encoded_len(&frag);
            live.insert_one(tid, seq, frag, bytes, now);
        }
    }
}
