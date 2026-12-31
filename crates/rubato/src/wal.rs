//! Write-ahead log with group commit.
//!
//! One task owns the open WAL file. Callers send records and wait for the
//! commit that contains them. Each commit is one write and one `fsync`. After
//! the `fsync`, the task hands the committed data records to the sink in
//! sequence order and then acknowledges the callers, so a record is visible to
//! queries only after it is durable, and the sink sees records of one trace in
//! sequence order.
//!
//! With a sync interval, a commit of data records is acknowledged after the
//! write. The writer moves to a new file every half interval and after each
//! flushed record, and a second task fsyncs the file it left, which no
//! longer receives writes, before acknowledging that file's flushed records.
//! With the fsync on the file being written, 0.5 % of writes took 0.5 to 6 ms
//! on NFS while the fsync ran once a second.
//! The second task also keeps the next file created ahead, and fsyncs the
//! current file when it stays idle while unsynced. A crash of the process
//! loses nothing, since the kernel holds the written bytes; a crash of the
//! machine or a lost NFS client loses at most the interval's acknowledged
//! records.
//!
//! In production each of the two tasks runs on a thread of its own (see
//! [`crate::rt::spawn_dedicated`]), where the writes and fsyncs block only
//! that thread.
//!
//! File format: an 8-byte magic, then records of `[u32 len][u32 crc32][body]`.
//! A body is `[u8 type][u64 seq]` followed by, for a data record, the 16-byte
//! trace ID and an encoded `TracesData`, and for a flushed record a `u32`
//! count and that many `(trace ID, upto seq)` pairs. A flushed record says
//! that the data records of that trace up to `upto` are in a segment.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use tokio::sync::{Notify, mpsc, oneshot};

use crate::otlp::{self, Fragment, TraceId};
use crate::rt::fs::{self, File, OpenOptions};
use crate::rt::{self, HashMap};

const MAGIC: &[u8; 8] = b"RBWAL001";
const T_DATA: u8 = 1;
const T_FLUSHED: u8 = 2;

pub struct Committed {
    pub seq: u64,
    pub trace_id: TraceId,
    pub fragment: Fragment,
    pub bytes: usize,
    /// A peer handed the record to this node as the trace's owner.
    pub handed: bool,
}

/// Acknowledges an operation once its commit is done.
type Ack = oneshot::Sender<Result<(), String>>;

pub type Sink = Box<dyn FnMut(Vec<Committed>) + Send>;

/// Checked before every write and after every write (and its inline `fsync`).
/// When it returns false, the commit fails and nothing is acknowledged. A
/// store uses it to stop a process that may have lost its directory from
/// acknowledging spans. The argument says whether to run checks that read
/// files: the check before a write runs only the in-memory ones, since a
/// write that the check after it refuses is never acknowledged. With a sync
/// interval, the check after a write is in-memory too, and the syncer runs
/// the whole gate after each fsync: an acknowledged write is not durable
/// before its fsync anyway, so a newer claim can cost up to one interval of
/// acknowledged records either way.
pub type Gate = std::sync::Arc<dyn Fn(bool) -> bool + Send + Sync>;

enum Op {
    Append { records: Vec<otlp::SplitTrace>, handed: bool, done: Ack },
    /// Without `done`, nobody waits for the record: losing it only replays
    /// data that is stored elsewhere again.
    Flushed { entries: Vec<(TraceId, u64)>, done: Option<Ack> },
    Truncate { below_seq: u64 },
}

#[derive(Clone)]
pub struct Wal {
    tx: mpsc::UnboundedSender<Op>,
    applied: Arc<AtomicU64>,
    failed: Arc<AtomicBool>,
    unowned: Arc<AtomicBool>,
}

pub struct WalOptions {
    pub max_file_bytes: u64,
    pub fsync: bool,
    /// When set, data commits are acknowledged before their `fsync`, which
    /// follows within this interval. `None` fsyncs every commit.
    pub sync_interval: Option<Duration>,
    pub gate: Gate,
}

/// The data that a replay recovered for one trace: its unflushed records in
/// sequence order.
pub type Replayed = HashMap<TraceId, Vec<(u64, Fragment)>>;

struct FileInfo {
    path: PathBuf,
    last_seq: u64,
}

/// The sequence number gap between two openings of one WAL. A holder writes
/// far fewer records than this before the lease check fences it.
const SEQ_STRIDE: u64 = 1 << 40;

impl Wal {
    /// Replays every WAL file in `dir`, then starts the writer task. The
    /// returned map holds the records that no flushed record covers.
    pub fn open(dir: &Path, opts: WalOptions, sink: Sink) -> Result<(Wal, Replayed)> {
        fs::create_dir_all(dir)?;
        // An entry that cannot be listed fails the replay, as a file that
        // cannot be read does: skipping it would skip its records.
        let listed: Vec<PathBuf> = fs::read_dir(dir)
            .with_context(|| format!("listing {}", dir.display()))?
            .map(|e| e.map(|e| e.path()))
            .collect::<std::io::Result<Vec<_>>>()
            .with_context(|| format!("listing {}", dir.display()))?;
        // A rewrite that a crash interrupted left its copy; the original holds
        // the same records.
        for p in listed.iter().filter(|p| p.extension().is_some_and(|x| x == "rewrite")) {
            let _ = fs::remove_file(p);
        }
        let mut names: Vec<PathBuf> = listed.into_iter().filter(|p| p.extension().is_some_and(|x| x == "wal")).collect();
        names.sort();

        // Two passes: the first reads every file's flushed records and the
        // positions of its data records, the second decodes only the data
        // records that no flushed record covers. Memory then follows the
        // unflushed data, not the size of the WAL.
        let scans = par_map(&names, |p| scan_file(p))?;
        let mut flushed: HashMap<TraceId, u64> = HashMap::default();
        let mut files = Vec::new();
        let mut next_seq = 1;
        for (path, scan) in names.iter().zip(&scans) {
            if scan.valid_len < scan.total_len {
                // Not truncated where it lies, since that could cut into a
                // file that a newer holder is writing; nobody appends to a
                // replayed file again, as every holder writes only files it
                // created. The rewrite below of a file that holds records
                // to replay copies only its valid bytes.
                tracing::warn!(path = %path.display(), valid_len = scan.valid_len, total_len = scan.total_len, "ignoring a torn WAL tail");
            }
            if let Some(last) = scan.last {
                next_seq = next_seq.max(last.saturating_add(1));
            }
            // A holder that has not written yet has its range in its file name.
            if let Some(first) = path.file_name().and_then(|n| n.to_str()?.get(..20)?.parse::<u64>().ok()) {
                next_seq = next_seq.max(first.saturating_add(1));
            }
            for (tid, upto) in &scan.flushed {
                let e = flushed.entry(*tid).or_default();
                *e = (*e).max(*upto);
            }
            files.push(FileInfo { path: path.clone(), last_seq: scan.last.unwrap_or(0) });
        }
        let work: Vec<(&PathBuf, &FileScan)> = names.iter().zip(&scans).collect();
        let mut replayed: Replayed = HashMap::default();
        let mut unflushed = Vec::new();
        for ((path, scan), part) in work.iter().zip(par_map(&work, |(path, scan)| decode_file(path, scan, &flushed))?) {
            if !part.is_empty() {
                unflushed.push(((*path).clone(), scan.valid_len));
            }
            for (tid, mut records) in part {
                replayed.entry(tid).or_default().append(&mut records);
            }
        }
        // Records that an earlier process acknowledged may not be durable: it
        // can have ended before its syncer fsynced them, or a failed fsync
        // marked their pages clean, as Linux does, so that no later fsync
        // writes them. The replay reads them from the page cache either way.
        // Each file that holds records to replay is written again, under the
        // same name, and fsynced before the store serves them. Only while the
        // directory is still this process's: a newer holder writes only files
        // it creates after its claim, which this listing does not hold.
        if opts.fsync {
            if !unflushed.is_empty() {
                anyhow::ensure!((opts.gate)(true), "rewriting replayed WAL files: this process may no longer own the WAL");
                for (path, len) in &unflushed {
                    rewrite_durably(path, *len)?;
                }
                fs::sync_dir(dir)?;
            }
            rt::probe(rt::Probe::WalRewritten { dir });
        }
        // Files are replayed in name order, but a former holder's late write
        // can put a high sequence number in an early file.
        for records in replayed.values_mut() {
            records.sort_by_key(|r| r.0);
        }
        // Each opening numbers its records from the next multiple of
        // SEQ_STRIDE. A former holder that keeps writing until it notices a
        // newer claim numbers from below the new holder's range, so its
        // flushed records never cover the new holder's data records.
        let next_seq = (next_seq / SEQ_STRIDE + 1) * SEQ_STRIDE;

        let (tx, rx) = mpsc::unbounded_channel();
        let applied = Arc::new(AtomicU64::new(next_seq));
        let unowned = Arc::new(AtomicBool::new(false));
        let failed = Arc::new(AtomicBool::new(false));
        let (path, file) = create_file(dir, next_seq, opts.fsync).context("creating WAL file")?;
        files.push(FileInfo { path, last_seq: next_seq.saturating_sub(1) });
        let mut w = Writer {
            dir: dir.to_path_buf(),
            opts,
            files,
            file,
            file_bytes: MAGIC.len() as u64,
            next_seq,
            sink,
            failed: None,
            syncer: None,
            dirty_since: None,
            applied: applied.clone(),
            failed_flag: failed.clone(),
            unowned: unowned.clone(),
        };
        if let (true, Some(interval)) = (w.opts.fsync, w.opts.sync_interval) {
            let syncer = Arc::new(Syncer {
                state: std::sync::Mutex::new(SyncState { file: Some(w.file.try_clone()?), want_spare: true, next_seq: w.next_seq, ..Default::default() }),
                cv: Notify::new(),
                synced: Notify::new(),
                failed: failed.clone(),
                unowned: unowned.clone(),
                gate: w.opts.gate.clone(),
                dir: dir.to_path_buf(),
            });
            let s = syncer.clone();
            rt::spawn_dedicated("wal-sync", move || async move { s.run(interval).await })?;
            w.syncer = Some(syncer);
        }
        rt::spawn_dedicated("wal", move || w.run(rx))?;
        Ok((Wal { tx, applied, failed, unowned }, replayed))
    }

    /// Sends the operation that `op` builds around an acknowledgement, and
    /// waits for the acknowledgement.
    async fn call(&self, op: impl FnOnce(Ack) -> Op) -> Result<()> {
        let (done, rx) = oneshot::channel();
        self.tx.send(op(done)).map_err(|_| anyhow::anyhow!("WAL stopped"))?;
        rx.await.map_err(|_| anyhow::anyhow!("WAL stopped"))?.map_err(anyhow::Error::msg)
    }

    /// Appends data records and returns after the sink has received them and
    /// they are fsynced, or, with a sync interval, written and due for the
    /// next fsync.
    pub async fn append(&self, records: Vec<otlp::SplitTrace>) -> Result<()> {
        self.append_from(records, false).await
    }

    /// `append`, with `handed` set for records that a peer handed to this
    /// node as their owner.
    pub async fn append_from(&self, records: Vec<otlp::SplitTrace>, handed: bool) -> Result<()> {
        let started = rt::now();
        let r = self.call(|done| Op::Append { records, handed, done }).await;
        crate::latency::WAL_WAIT.observe(rt::elapsed(started));
        r
    }

    /// Records that each trace's data up to the given sequence number is in a
    /// segment, and returns once the record is durable.
    pub async fn flushed(&self, entries: Vec<(TraceId, u64)>) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        self.call(|done| Op::Flushed { entries, done: Some(done) }).await
    }

    /// Returns once every operation sent before it is applied. It writes an
    /// empty flushed record, which replay ignores.
    pub async fn barrier(&self) -> Result<()> {
        self.call(|done| Op::Flushed { entries: Vec::new(), done: Some(done) }).await
    }

    /// The sequence number after the last record whose data the sink has
    /// received. Every data record below it is either live or flushed, so a
    /// caller that reads this before reading the live minimum never truncates a
    /// record that is on its way to live.
    pub fn applied_seq(&self) -> u64 {
        self.applied.load(Ordering::Acquire)
    }

    /// Whether the WAL refuses appends: a write, rotation or fsync failed,
    /// or the last lease check after an fsync failed.
    pub fn is_failed(&self) -> bool {
        self.is_broken() || self.unowned.load(Ordering::Relaxed)
    }

    /// Whether a write, rotation or fsync failed. Unlike a failed lease check,
    /// this lasts until the process restarts.
    pub fn is_broken(&self) -> bool {
        self.failed.load(Ordering::Relaxed)
    }

    /// Records that each trace's data up to the given sequence number is stored
    /// elsewhere, without waiting for the record to be written.
    pub fn flushed_later(&self, entries: Vec<(TraceId, u64)>) {
        if !entries.is_empty() {
            let _ = self.tx.send(Op::Flushed { entries, done: None });
        }
    }

    /// Deletes WAL files whose records all have a sequence number below `below_seq`.
    pub fn truncate(&self, below_seq: u64) {
        let _ = self.tx.send(Op::Truncate { below_seq });
    }
}

struct Writer {
    dir: PathBuf,
    opts: WalOptions,
    files: Vec<FileInfo>,
    file: File,
    file_bytes: u64,
    next_seq: u64,
    sink: Sink,
    failed: Option<String>,
    /// Fsyncs off the commit path, for a WAL with a sync interval.
    syncer: Option<Arc<Syncer>>,
    /// When the current file received its first unsynced write.
    dirty_since: Option<Instant>,
    applied: Arc<AtomicU64>,
    failed_flag: Arc<AtomicBool>,
    unowned: Arc<AtomicBool>,
}

impl Writer {
    fn next_seq_take(&mut self) -> u64 {
        let seq = self.next_seq;
        self.next_seq += 1;
        seq
    }

    async fn run(mut self, mut rx: mpsc::UnboundedReceiver<Op>) {
        let mut buf = Vec::with_capacity(1 << 20);
        while let Some(first) = rx.recv().await {
            // One commit takes at most this many queued operations; the rest
            // go into the next commit.
            let mut ops = vec![first];
            while ops.len() < 4096 {
                match rx.try_recv() {
                    Ok(op) => ops.push(op),
                    Err(_) => break,
                }
            }
            buf.clear();
            let mut committed = Vec::new();
            let mut acks = Vec::new();
            // Acknowledged once the flushed records are durable.
            let mut flushed_acks = Vec::new();
            let mut truncate_below = None;
            for op in ops {
                match op {
                    Op::Append { records, handed, done } => {
                        for otlp::SplitTrace { trace_id: tid, fragment: frag, encoded } in records {
                            let seq = self.next_seq_take();
                            let start = buf.len();
                            put_record(&mut buf, |b| {
                                b.push(T_DATA);
                                b.extend_from_slice(&seq.to_le_bytes());
                                b.extend_from_slice(&tid);
                                b.extend_from_slice(&encoded);
                            });
                            committed.push(Committed { seq, trace_id: tid, fragment: frag, bytes: buf.len() - start, handed });
                        }
                        acks.push(done);
                    }
                    Op::Flushed { entries, done } => {
                        put_flushed(&mut buf, self.next_seq_take(), &entries);
                        flushed_acks.extend(done);
                    }
                    Op::Truncate { below_seq } => truncate_below = Some(below_seq),
                }
            }
            let write_started = rt::now();
            // A failed write may leave a torn record that replay stops at,
            // hiding every later record in the file.
            let mut torn = false;
            let result = if buf.is_empty() {
                Ok(())
            } else if let Some(why) = self.refusal() {
                Err(anyhow::anyhow!(why))
            } else if !(self.opts.gate)(false) {
                Err(anyhow::anyhow!("commit refused: this process may no longer own the WAL"))
            } else {
                let full = self.syncer.is_none();
                rt::probe(rt::Probe::WalWrite { dir: &self.dir });
                match self.write(&buf) {
                    Err(e) => {
                        torn = true;
                        Err(e)
                    }
                    Ok(()) => {
                        // A simulated disk's write and fsync take their time here.
                        rt::io_wait().await;
                        if (self.opts.gate)(full) {
                            rt::probe(rt::Probe::WalAcked { dir: &self.dir });
                            Ok(())
                        } else {
                            Err(anyhow::anyhow!("commit refused after write: this process may no longer own the WAL"))
                        }
                    }
                }
            };
            match result {
                Ok(()) => {
                    let sink_started = rt::now();
                    if !buf.is_empty() {
                        crate::latency::WAL_WRITE.observe(sink_started - write_started);
                    }
                    if !committed.is_empty() {
                        (self.sink)(committed);
                        crate::latency::WAL_SINK.observe(rt::elapsed(sink_started));
                    }
                    self.applied.store(self.next_seq, Ordering::Release);
                    if let (Some(s), Some(interval)) = (&self.syncer, self.opts.sync_interval) {
                        s.wait_for_lag(interval / 2).await;
                    }
                    for a in acks {
                        let _ = a.send(Ok(()));
                    }
                    match (&self.syncer, self.opts.sync_interval) {
                        (Some(s), Some(interval)) if !buf.is_empty() => {
                            let since = *self.dirty_since.get_or_insert_with(rt::now);
                            if !flushed_acks.is_empty() || rt::elapsed(since) >= interval / 2 {
                                self.seal(flushed_acks);
                            } else {
                                s.written();
                            }
                        }
                        _ => {
                            for a in flushed_acks {
                                let _ = a.send(Ok(()));
                            }
                        }
                    }
                }
                Err(e) => {
                    let msg = format!("WAL write failed: {e:#}");
                    tracing::error!("{msg}");
                    // Only a torn write fails the WAL for good. A refused
                    // commit wrote nothing, or nothing it acknowledged, and a
                    // lease check that fails now may pass later.
                    if torn {
                        self.failed = Some(msg.clone());
                    }
                    for a in acks.into_iter().chain(flushed_acks) {
                        let _ = a.send(Err(msg.clone()));
                    }
                }
            }
            if let Some(below) = truncate_below {
                self.truncate(below);
            }
            if self.failed.is_none() && self.file_bytes >= self.opts.max_file_bytes
                && let Err(e) = self.rotate() {
                    self.failed = Some(format!("WAL rotate failed: {e:#}"));
                }
            if self.failed.is_some() {
                self.failed_flag.store(true, Ordering::Relaxed);
            }
        }
        self.sync_pending();
        if let Some(s) = &self.syncer {
            s.stop();
        }
    }

    /// Why the WAL refuses writes now, if it does.
    fn refusal(&self) -> Option<String> {
        if let Some(f) = &self.failed {
            return Some(f.clone());
        }
        if self.failed_flag.load(Ordering::Relaxed) {
            return Some("an earlier WAL fsync failed".into());
        }
        if self.unowned.load(Ordering::Relaxed) {
            return Some("the lease check after the last fsync failed".into());
        }
        None
    }

    fn write(&mut self, buf: &[u8]) -> Result<()> {
        let file = &mut self.file;
        file.write_all(buf)?;
        self.file_bytes += buf.len() as u64;
        self.files.last_mut().expect("current file").last_seq = self.next_seq - 1;
        if self.opts.fsync && self.syncer.is_none() {
            file.sync_data()?;
        }
        Ok(())
    }

    /// Fsyncs the current file when writes to it may be unsynced. A failure
    /// fails the WAL: acknowledged records may be lost, and later appends are
    /// refused.
    fn sync_pending(&mut self) {
        if self.syncer.is_none() {
            return;
        }
        if let Err(e) = self.file.sync_data() {
            let msg = format!("WAL fsync failed after acknowledging records: {e:#}");
            tracing::error!("{msg}");
            rt::probe(rt::Probe::WalSyncFailed { dir: &self.dir });
            self.failed = Some(msg);
            self.failed_flag.store(true, Ordering::Relaxed);
        }
    }

    /// Starts a new WAL file. It is always created new, under a name no
    /// other process uses: a former holder of the directory that is stalled
    /// may still append to its own current file, and those late bytes must
    /// not land in a file this process writes.
    fn rotate(&mut self) -> Result<()> {
        if self.syncer.is_some() {
            self.seal(Vec::new());
            return Ok(());
        }
        let (path, f) = create_file(&self.dir, self.next_seq, self.opts.fsync)?;
        self.file_bytes = MAGIC.len() as u64;
        self.file = f;
        self.files.push(FileInfo { path, last_seq: self.next_seq.saturating_sub(1) });
        Ok(())
    }

    /// Moves writing to a new file and hands the current one, with the
    /// acknowledgements that wait for it, to the syncer. When no new file can
    /// be created, writing stays in the current file and the syncer fsyncs it.
    fn seal(&mut self, waiters: Vec<Ack>) {
        let s = self.syncer.clone().expect("sealing needs a syncer");
        let spare = s.state.lock().unwrap().spare.take();
        let next = spare.map_or_else(|| create_file(&self.dir, self.next_seq, true), Ok).and_then(|(path, f)| Ok((f.try_clone()?, path, f)));
        let (handle, path, f) = match next {
            Ok(n) => n,
            Err(e) => {
                tracing::warn!("opening the next WAL file: {e:#}");
                s.state.lock().unwrap().waiters.extend(waiters);
                s.written();
                return;
            }
        };
        let old = std::mem::replace(&mut self.file, f);
        self.file_bytes = MAGIC.len() as u64;
        self.files.push(FileInfo { path, last_seq: self.next_seq.saturating_sub(1) });
        self.dirty_since = None;
        let mut st = s.state.lock().unwrap();
        let mut ws = std::mem::take(&mut st.waiters);
        ws.extend(waiters);
        st.sealed.push_back((old, ws, rt::now()));
        st.file = Some(handle);
        st.dirty_since = None;
        st.want_spare = true;
        st.next_seq = self.next_seq;
        drop(st);
        s.cv.notify_one();
    }

    fn truncate(&mut self, below_seq: u64) {
        // A process that may have lost the directory deletes no WAL file: a
        // newer holder may have replayed the records in it and, finding them
        // there, removed the segment that also held them. Files kept here stay
        // listed, so a truncation after the lease check passes again removes
        // them. Files already queued for a syncer that fail its own check are
        // no longer listed: they stay on disk until a later opening replays
        // and removes them.
        let current = self.files.len().saturating_sub(1);
        let removable = |(i, f): &(usize, &FileInfo)| *i < current && f.last_seq < below_seq;
        if !self.files.iter().enumerate().any(|x| removable(&x)) {
            return;
        }
        // The check that reads files runs where the files are removed: here,
        // or on the syncer thread, which checks again before it removes them.
        // The in-memory check alone passes for up to a heartbeat after a
        // newer claim.
        let full = self.syncer.is_none();
        if let Some(why) = self.refusal().or_else(|| (!(self.opts.gate)(full)).then(|| "the lease check failed".to_string())) {
            tracing::warn!("keeping WAL files that a truncation would remove: {why}");
            return;
        }
        let mut keep = Vec::new();
        let mut remove = Vec::new();
        for (i, f) in std::mem::take(&mut self.files).into_iter().enumerate() {
            if removable(&(i, &f)) {
                remove.push(f.path);
            } else {
                keep.push(f);
            }
        }
        self.files = keep;
        // With a syncer the writer seals a file every half interval, so a
        // truncation removes many files; each removal is an NFS round trip.
        match &self.syncer {
            Some(s) => {
                s.state.lock().unwrap().remove.extend(remove);
                s.cv.notify_one();
            }
            None => remove_files(remove),
        }
    }
}

#[derive(Default)]
struct SyncState {
    /// A handle of the current WAL file.
    file: Option<File>,
    /// When the oldest unsynced write to the current file happened.
    dirty_since: Option<Instant>,
    /// Acknowledgements waiting for an fsync of the current file.
    waiters: Vec<Ack>,
    /// Files that no longer receive writes, with the acknowledgements that
    /// wait for their fsync and when they were sealed, oldest first.
    sealed: std::collections::VecDeque<(File, Vec<Ack>, Instant)>,
    /// When the sealed file being fsynced now was sealed.
    syncing: Option<Instant>,
    /// The next WAL file, created ahead of the writer's need.
    spare: Option<(PathBuf, File)>,
    want_spare: bool,
    /// WAL files to delete: every record in them is in a segment.
    remove: Vec<PathBuf>,
    /// The writer's next sequence number when it last sealed, for the spare's name.
    next_seq: u64,
    stop: bool,
}

/// The task that fsyncs a WAL with a sync interval.
struct Syncer {
    state: std::sync::Mutex<SyncState>,
    /// Wakes the syncer when it has work. Its permit keeps a wake-up sent
    /// while the syncer is not waiting.
    cv: Notify,
    /// Notified after each fsync of a sealed file.
    synced: Notify,
    failed: Arc<AtomicBool>,
    /// Set while the lease check after the last fsync fails; cleared when a
    /// later check passes. A newer claim keeps it set for good.
    unowned: Arc<AtomicBool>,
    gate: Gate,
    dir: PathBuf,
}

impl Syncer {
    /// Notes a write to the current file.
    fn written(&self) {
        let mut st = self.state.lock().unwrap();
        st.dirty_since.get_or_insert_with(rt::now);
        let wake = !st.waiters.is_empty();
        drop(st);
        if wake {
            self.cv.notify_one();
        }
    }

    /// Fsyncs a file and checks the gate. A failed fsync fails the WAL for
    /// good; a failed gate refuses appends until a later check passes.
    async fn sync(&self, f: std::io::Result<File>) -> Result<(), String> {
        let synced = f.and_then(|f| f.sync_data());
        // A simulated disk's fsync takes its time here. The gate follows it,
        // as it follows a real fsync, so that it sees a claim made meanwhile.
        rt::io_wait().await;
        if let Err(e) = synced {
            let msg = format!("WAL fsync failed after acknowledging records: {e:#}");
            tracing::error!("{msg}");
            rt::probe(rt::Probe::WalSyncFailed { dir: &self.dir });
            self.failed.store(true, Ordering::Relaxed);
            return Err(msg);
        }
        let owned = (self.gate)(true);
        if self.unowned.swap(!owned, Ordering::Relaxed) != !owned {
            if owned {
                tracing::info!("the lease check passes again; the WAL accepts appends");
            } else {
                tracing::error!("the lease check after an fsync failed; the WAL refuses appends");
            }
        }
        if owned { Ok(()) } else { Err("this process may no longer own the WAL".to_string()) }
    }

    fn stop(&self) {
        self.state.lock().unwrap().stop = true;
        self.cv.notify_one();
        self.synced.notify_waiters();
    }

    /// Waits while the oldest sealed file that is not yet fsynced was sealed
    /// more than `max` ago. Without this, a volume whose fsyncs take longer
    /// than the writer seals files would let acknowledged, unsynced data grow
    /// without bound; with it, pushes slow down to the volume's pace.
    async fn wait_for_lag(&self, max: Duration) {
        loop {
            // Registered before the check, so an fsync that ends between the
            // check and the wait still wakes it.
            let synced = self.synced.notified();
            let mut synced = std::pin::pin!(synced);
            synced.as_mut().enable();
            {
                let st = self.state.lock().unwrap();
                let oldest = st.syncing.into_iter().chain(st.sealed.front().map(|s| s.2)).min();
                if st.stop || self.failed.load(Ordering::Relaxed) || oldest.is_none_or(|t| rt::elapsed(t) < max) {
                    return;
                }
            }
            let _ = tokio::time::timeout(max, synced).await;
        }
    }

    async fn run(&self, interval: Duration) {
        /// What one turn of the loop does once the state lock is released.
        enum Step {
            Spare(u64),
            Sealed(File, Vec<Ack>),
            Remove(Vec<PathBuf>),
            Wait(Duration),
            Sync(Option<std::io::Result<File>>, Vec<Ack>),
            Stop,
        }
        let mut last_sync = rt::now();
        loop {
            let step = {
                let mut st = self.state.lock().unwrap();
                // The spare first: the writer creates a file itself when it
                // seals without one.
                if st.want_spare && st.spare.is_none() && !st.stop {
                    st.want_spare = false;
                    Step::Spare(st.next_seq)
                } else if let Some((f, waiters, sealed_at)) = st.sealed.pop_front() {
                    st.syncing = Some(sealed_at);
                    Step::Sealed(f, waiters)
                } else {
                    // While the WAL refuses appends after a failed lease check,
                    // the check repeats every interval, so the WAL recovers once
                    // it passes.
                    let recheck = self.unowned.load(Ordering::Relaxed) && rt::elapsed(last_sync) >= interval;
                    let due = recheck || st.dirty_since.is_some_and(|d| rt::elapsed(d) >= interval);
                    if !due && st.waiters.is_empty() {
                        if !st.remove.is_empty() {
                            // A few files at a time, so removal never holds
                            // back a due fsync for long.
                            let n = st.remove.len().min(16);
                            Step::Remove(st.remove.drain(..n).collect())
                        } else if st.stop {
                            Step::Stop
                        } else {
                            // A write while idle starts the clock at most one
                            // interval late.
                            Step::Wait(st.dirty_since.map_or(interval, |d| interval.saturating_sub(rt::elapsed(d))))
                        }
                    } else {
                        last_sync = rt::now();
                        // The current file stayed unsynced for a whole
                        // interval: the writer, which seals after half of one,
                        // has been idle.
                        st.dirty_since = None;
                        Step::Sync(st.file.as_ref().map(File::try_clone), std::mem::take(&mut st.waiters))
                    }
                }
            };
            match step {
                Step::Spare(seq) => {
                    let spare = create_file(&self.dir, seq, true).inspect_err(|e| tracing::warn!("creating a spare WAL file: {e:#}")).ok();
                    rt::io_wait().await;
                    self.state.lock().unwrap().spare = spare;
                }
                Step::Sealed(f, waiters) => {
                    let result = self.sync(Ok(f)).await;
                    for w in waiters {
                        let _ = w.send(result.clone());
                    }
                    self.state.lock().unwrap().syncing = None;
                    self.synced.notify_waiters();
                }
                Step::Remove(remove) => {
                    // Checked again here: the lease may have been lost since
                    // the truncation queued them. Files kept now are replayed
                    // and removed by a later opening.
                    if self.failed.load(Ordering::Relaxed) || self.unowned.load(Ordering::Relaxed) || !(self.gate)(true) {
                        tracing::warn!(files = remove.len(), "keeping WAL files queued for removal: this process may no longer own the WAL");
                    } else {
                        remove_files(remove);
                        rt::io_wait().await;
                    }
                }
                Step::Wait(wait) => {
                    let _ = tokio::time::timeout(wait, self.cv.notified()).await;
                }
                Step::Sync(file, waiters) => {
                    let result = match file {
                        Some(f) => self.sync(f).await,
                        None => Ok(()),
                    };
                    for w in waiters {
                        let _ = w.send(result.clone());
                    }
                }
                Step::Stop => return,
            }
        }
    }
}

fn remove_files(paths: Vec<PathBuf>) {
    for p in paths {
        if let Err(e) = fs::remove_file(&p) {
            tracing::warn!(path = %p.display(), "removing WAL file: {e}");
        }
    }
}

/// Creates a WAL file with its header for records from `next_seq`, under a
/// name no other process uses, since a stalled former holder may still append
/// to its own files. With `durable`, fsyncs the file and its directory.
fn create_file(dir: &Path, next_seq: u64, durable: bool) -> Result<(PathBuf, File)> {
    let mut attempt = 0u32;
    let (path, mut f) = loop {
        let nonce = crate::membership::score(&format!("{}-{attempt}", rt::process_tag()), b"wal");
        let path = dir.join(format!("{next_seq:020}-{nonce:016x}.wal"));
        match OpenOptions::new().write(true).create_new(true).open(&path) {
            Ok(f) => break (path, f),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists && attempt < 8 => attempt += 1,
            Err(e) => return Err(e.into()),
        }
    };
    f.write_all(MAGIC)?;
    if durable {
        // The file's name must survive a machine crash as well as the records
        // fsynced into it later.
        f.sync_all()?;
        fs::sync_dir(dir)?;
    }
    Ok((path, f))
}

fn put_flushed(buf: &mut Vec<u8>, seq: u64, entries: &[(TraceId, u64)]) {
    put_record(buf, |b| {
        b.push(T_FLUSHED);
        b.extend_from_slice(&seq.to_le_bytes());
        b.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        for (tid, upto) in entries {
            b.extend_from_slice(tid);
            b.extend_from_slice(&upto.to_le_bytes());
        }
    });
}

fn put_record(buf: &mut Vec<u8>, body: impl FnOnce(&mut Vec<u8>)) {
    let hdr = buf.len();
    buf.extend_from_slice(&[0u8; 8]);
    body(buf);
    let len = (buf.len() - hdr - 8) as u32;
    let crc = crc32fast::hash(&buf[hdr + 8..]);
    buf[hdr..hdr + 4].copy_from_slice(&len.to_le_bytes());
    buf[hdr + 4..hdr + 8].copy_from_slice(&crc.to_le_bytes());
}

/// Writes the first `len` bytes of `path` to a new file, fsyncs it and
/// renames it over `path`, so that they are durable whatever happened to the
/// original's pages.
fn rewrite_durably(path: &Path, len: u64) -> Result<()> {
    let src = File::open(path).with_context(|| format!("reading {}", path.display()))?;
    let tmp = path.with_extension("rewrite");
    let mut f = File::create(&tmp).with_context(|| format!("creating {}", tmp.display()))?;
    let copied = std::io::copy(&mut std::io::BufReader::new(src).take(len), &mut f).with_context(|| format!("copying {}", path.display()))?;
    anyhow::ensure!(copied == len, "{} ended after {copied} of {len} bytes", path.display());
    f.sync_all().with_context(|| format!("syncing {}", tmp.display()))?;
    fs::rename(&tmp, path).with_context(|| format!("renaming {}", tmp.display()))?;
    Ok(())
}

/// What the first replay pass learns about one WAL file.
#[derive(Default)]
struct FileScan {
    /// The highest sequence number in the file.
    last: Option<u64>,
    valid_len: u64,
    total_len: u64,
    flushed: Vec<(TraceId, u64)>,
    /// Data records: offset of the body, its length, sequence number, trace ID.
    data: Vec<(u64, usize, u64, TraceId)>,
}

/// Reads one WAL file up to its first invalid record, keeping flushed
/// records and the positions of data records without decoding them.
fn scan_file(path: &Path) -> Result<FileScan> {
    let f = File::open(path).with_context(|| format!("opening {}", path.display()))?;
    let total = f.len().with_context(|| format!("reading {}", path.display()))?;
    let mut out = FileScan { total_len: total, ..Default::default() };
    let mut r = std::io::BufReader::with_capacity(1 << 20, f);
    // Only the end of the file ends the valid records early. A read that
    // fails otherwise fails the replay: taking it for a torn tail would drop
    // the acknowledged records after it, and truncation would then delete
    // the file.
    let mut read = |buf: &mut [u8]| -> Result<bool> {
        match r.read_exact(buf) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => Ok(false),
            Err(e) => Err(e).with_context(|| format!("reading {}", path.display())),
        }
    };
    // A header shorter than its 8 bytes, or of zeros, was torn by a machine
    // crash while the file was created, before any record was written. A
    // whole header of another format was written by another version, which
    // a rollback can leave behind, and any other header is damaged: ignoring
    // either would drop the records after it.
    let mut magic = [0u8; 8];
    if !read(&mut magic)? || magic == [0u8; 8] {
        tracing::warn!(path = %path.display(), "WAL file with a torn header and no records");
        return Ok(out);
    }
    if &magic != MAGIC {
        if magic.starts_with(&MAGIC[..5]) {
            bail!("{} has WAL format {}, which this version cannot read", path.display(), String::from_utf8_lossy(&magic[5..]));
        }
        bail!("{} has a damaged header {:02x?}; this version cannot tell where its records start", path.display(), magic);
    }
    let mut pos = 8u64;
    let mut body = Vec::new();
    loop {
        let mut hdr = [0u8; 8];
        if !read(&mut hdr)? {
            break;
        }
        let len = u32::from_le_bytes(hdr[..4].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(hdr[4..].try_into().unwrap());
        if pos + 8 + len as u64 > total {
            break;
        }
        body.resize(len, 0);
        if !read(&mut body)? || crc32fast::hash(&body) != crc || len < 9 {
            break;
        }
        let seq = u64::from_le_bytes(body[1..9].try_into().unwrap());
        match body[0] {
            T_DATA if len >= 25 => out.data.push((pos + 8, len, seq, body[9..25].try_into().unwrap())),
            T_FLUSHED if len >= 13 => {
                let n = u32::from_le_bytes(body[9..13].try_into().unwrap()) as usize;
                for i in 0..n {
                    let o = 13 + i * 24;
                    let Some(e) = body.get(o..o + 24) else { break };
                    out.flushed.push((e[..16].try_into().unwrap(), u64::from_le_bytes(e[16..24].try_into().unwrap())));
                }
            }
            // The checksum holds, so the record is not a torn tail: taking it
            // for the end of the file would drop the acknowledged records
            // after it.
            T_DATA | T_FLUSHED => bail!("{}: record of type {} at offset {pos} is too short ({len} bytes) for its type", path.display(), body[0]),
            t => bail!("{}: record of unknown type {t} at offset {pos}, written by a newer version; this version cannot replay it", path.display()),
        }
        // The highest number, not the last: records of a former holder that
        // appended late can be out of order.
        out.last = Some(out.last.map_or(seq, |l: u64| l.max(seq)));
        pos += 8 + len as u64;
    }
    out.valid_len = pos;
    Ok(out)
}

/// Decodes the data records of one scanned file that no flushed record covers.
fn decode_file(path: &Path, scan: &FileScan, flushed: &HashMap<TraceId, u64>) -> Result<Replayed> {
    let mut out: Replayed = HashMap::default();
    let mut r = std::io::BufReader::with_capacity(1 << 20, File::open(path)?);
    let mut at = 0u64;
    let mut body = Vec::new();
    for &(offset, len, seq, tid) in &scan.data {
        if flushed.get(&tid).is_some_and(|upto| seq <= *upto) {
            continue;
        }
        r.seek_relative(offset as i64 - at as i64)?;
        body.resize(len, 0);
        r.read_exact(&mut body)?;
        at = offset + len as u64;
        // A record that passed its checksum but does not decode is skipped,
        // so that one bad record does not keep the store closed.
        match otlp::decode(&body[25..]) {
            Ok(frag) => out.entry(tid).or_default().push((seq, frag)),
            Err(e) => tracing::error!(path = %path.display(), seq, "skipping a WAL record that does not decode: {e:#}"),
        }
    }
    Ok(out)
}

/// Maps `f` over `items` on up to 8 threads, keeping the order.
fn par_map<T: Sync, R: Send>(items: &[T], f: impl Fn(&T) -> Result<R> + Sync) -> Result<Vec<R>> {
    let threads = rt::threads(std::thread::available_parallelism().map_or(4, |n| n.get()).min(8));
    crate::par_map(items, threads, f).into_iter().collect()
}
