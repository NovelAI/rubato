//! One node's storage: WAL, live traces, segments, and the catalog.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use parking_lot::{Mutex, RwLock};
use traceql::{AttrScope, Literal, Prefilter, Query, SpanSet, TraceView};

use crate::catalog::{self, Catalog};
use crate::live::{self, CutTrace, Live};
use crate::otlp::{self, Fragment, TraceId};
use crate::rt;
use crate::segment::{self, BlockCache, BlockSet, IndexConfig, IndexValue, Segment, scope};
use crate::wal::{Wal, WalOptions};

#[derive(Debug, Clone)]
pub struct StoreConfig {
    /// The node's own directory: `<data>/nodes/<name>`.
    pub dir: PathBuf,
    /// A live trace is written to a segment after receiving no span for this long.
    pub idle: Duration,
    /// A live trace is written to a segment at the latest this long after its first span.
    pub max_age: Duration,
    /// Above this many bytes of live data, the oldest traces are written early.
    pub max_live_bytes: usize,
    pub cut_interval: Duration,
    /// A cut larger than this is split by trace ID into segments written in parallel.
    pub cut_part_bytes: usize,
    pub fsync: bool,
    /// Acknowledge pushes before the WAL `fsync`, which follows within this
    /// interval. `None` acknowledges after the `fsync`.
    pub wal_sync_interval: Option<Duration>,
    pub wal_file_bytes: u64,
    pub index: IndexConfig,
    pub block_cache_bytes: u64,
    pub sqlite_vfs: Option<String>,
    pub retention: Duration,
    /// Files of deleted segments stay this long so that running queries can finish.
    pub delete_grace: Duration,
    /// Free bytes on the volume below which pushes are refused and
    /// compaction merges nothing. The reserve keeps room for the WAL, the
    /// cuts that empty it, and the rewrite of the WAL after a crash.
    pub disk_reserve_bytes: u64,
    /// The space merges take, shared by the stores of one process through
    /// clones of their config.
    pub merges: Arc<MergeBudget>,
    pub compaction: CompactionConfig,
    pub search_threads: usize,
    /// The longest range a TraceQL metrics query may span, as Tempo's
    /// `query_frontend.metrics.max_duration` (3h by default); `None` for no
    /// limit. A metrics query reads every span in its range and runs until
    /// it ends, also after its client gave up.
    pub metrics_max_duration: Option<Duration>,
    /// Local disk for building segment indexes before they are copied next to
    /// their data files. On Kubernetes, an emptyDir on node-local NVMe.
    pub scratch_dir: PathBuf,
}

#[derive(Debug, Clone)]
pub struct CompactionConfig {
    /// Time window per level, by segment creation time. Level `n + 1` merges
    /// the level `n` segments of one closed window of `windows[n]`.
    pub windows: Vec<Duration>,
    pub interval: Duration,
    /// Input bytes past which a pass merges no further group; its first
    /// group merges whatever its size. Inputs stay on disk for the delete
    /// grace period after their merge, so this bounds the space a backlog of
    /// closed windows takes twice.
    pub pass_bytes: u64,
}

impl Default for CompactionConfig {
    fn default() -> Self {
        CompactionConfig { windows: vec![Duration::from_secs(300), Duration::from_secs(3600)], interval: Duration::from_secs(30), pass_bytes: 1 << 30 }
    }
}

impl Default for StoreConfig {
    /// The defaults, with an empty `dir` for the caller to set.
    fn default() -> StoreConfig {
        StoreConfig {
            dir: PathBuf::new(),
            idle: Duration::from_secs(60),
            max_age: Duration::from_secs(600),
            max_live_bytes: 2 << 30,
            cut_interval: Duration::from_secs(5),
            cut_part_bytes: 64 << 20,
            fsync: true,
            wal_sync_interval: None,
            wal_file_bytes: 128 << 20,
            index: IndexConfig::default(),
            block_cache_bytes: 512 << 20,
            sqlite_vfs: default_vfs(),
            retention: Duration::from_secs(168 * 3600),
            delete_grace: Duration::from_secs(300),
            disk_reserve_bytes: 16 << 30,
            merges: Arc::default(),
            compaction: CompactionConfig::default(),
            search_threads: std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4),
            metrics_max_duration: Some(Duration::from_secs(3 * 3600)),
            scratch_dir: std::env::temp_dir(),
        }
    }
}

fn default_vfs() -> Option<String> {
    if cfg!(target_os = "linux") { Some("unix-excl".into()) } else { None }
}

/// The wall clock in nanoseconds since the Unix epoch.
pub fn now_ns() -> u64 {
    rt::wall_ns()
}

pub struct OpenSegment {
    pub key: Arc<str>,
    pub seg: Segment,
}

pub struct Store {
    pub cfg: StoreConfig,
    pub live: Arc<Live>,
    /// Free bytes on the volume, as last read; a thread of its own reads it
    /// every second.
    available: AtomicU64,
    /// When a failed read of the free space was last logged.
    available_warned: AtomicU64,
    /// `None` for a read-only view of another node's directory.
    wal: Option<Wal>,
    catalog: Option<Mutex<Catalog>>,
    segments: RwLock<Vec<Arc<OpenSegment>>>,
    /// Segments that failed to open, with whether the catalog has them. Their
    /// records may be flushed in the WAL, so they may exist nowhere else: the
    /// maintenance loop retries them, and commits the ones it lacks.
    unopened: Mutex<Vec<(String, bool)>>,
    pub cache: BlockCache,
    /// Serializes compaction and retention.
    maintenance: Mutex<()>,
    /// Serializes cuts. A cut only adds segments and compaction replaces only
    /// its own inputs, so the two run at the same time. Held while a cut
    /// waits for its WAL record.
    cutting: tokio::sync::Mutex<()>,
    last_id: AtomicU64,
    /// Segments of cuts and merges that failed after writing files, which no
    /// catalog commit names. The next cut removes them. A cut's traces stayed
    /// live and go into a later cut, so an opening would commit the cut's
    /// files once the WAL no longer holds those traces, storing their spans
    /// twice. A merge is listed only when it fails before its catalog
    /// commit, since a commit that reports a failure may have committed; its
    /// inputs go into a later merge, and the list only frees its space sooner.
    abandoned: Mutex<Vec<String>>,
    /// Distinct per opening of the store, so a former and a current holder
    /// of the directory never write files of the same segment ID.
    id_suffix: u32,
    stopping: AtomicBool,
    /// Pushes between admission and their WAL acknowledgement.
    pushing: AtomicUsize,
    /// Set when another process may own this directory. A fenced store
    /// accepts no spans and writes no files.
    pub fenced: Arc<AtomicBool>,
    /// An extra condition for committing, set by the cluster: the node's lease
    /// was renewed recently.
    gate: Option<crate::wal::Gate>,
    pub stats: Stats,
}

#[derive(Default)]
pub struct Stats {
    pub spans_received: AtomicU64,
    pub segments_written: AtomicU64,
    pub compactions: AtomicU64,
    pub inspected_bytes: AtomicU64,
    pub searches: AtomicUsize,
    /// Pushes refused because live data was over its hard limit.
    pub pushes_refused: AtomicU64,
    /// Pushes refused because the volume's free space was within the reserve.
    pub pushes_refused_disk: AtomicU64,
    /// Bytes of segments deleted from the catalog whose files remain on disk,
    /// as of the last compaction pass.
    pub deleted_bytes: AtomicU64,
    /// Input bytes of closed compaction windows that the last pass left
    /// unmerged, for its budget or for want of free space.
    pub compaction_backlog_bytes: AtomicU64,
}

/// How long a merge keeps its space taken after it ends: the volume's free
/// space shows a write late, VAST 4 to 8 s.
const FREE_SPACE_LAG: Duration = Duration::from_secs(20);

/// Input bytes of the merges in progress in one process, over all its
/// stores, and of the merges that ended too recently for the volume's free
/// space to show their output, with when it shows each of the latter. Each
/// merge counts them against the free space it reads.
#[derive(Debug, Default)]
pub struct MergeBudget(Mutex<(u64, Vec<(std::time::Instant, u64)>)>);

impl MergeBudget {
    /// Takes `bytes` if `available`, less the bytes taken, keeps `reserve`
    /// free after them. The bytes stay taken until `FREE_SPACE_LAG` after the
    /// reservation is dropped, and until a reading of `available` that began
    /// after that: `read_at` is when the reading began, None for a reading
    /// kept from before.
    fn take(self: &Arc<Self>, (available, read_at): (u64, Option<std::time::Instant>), reserve: u64, bytes: u64) -> Option<Reservation> {
        let (taken, ended) = &mut *self.0.lock();
        ended.retain(|&(at, n)| {
            let shown = read_at.is_some_and(|r| at <= r);
            if shown {
                *taken -= n;
            }
            !shown
        });
        (available.saturating_sub(*taken) >= reserve.saturating_add(bytes)).then(|| {
            *taken += bytes;
            Reservation { budget: self.clone(), bytes }
        })
    }
}

/// A merge's input bytes, taken from a `MergeBudget`.
struct Reservation {
    budget: Arc<MergeBudget>,
    bytes: u64,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.budget.0.lock().1.push((rt::now() + FREE_SPACE_LAG, self.bytes));
    }
}

fn nanos(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

/// Removes the files of segments, index first, and returns the segments
/// whose files are gone. Without the index the data file is debris that
/// startup removes, while an index without data would be retried. The
/// catalog forgets only the returned segments: one whose files remain stays
/// recorded as deleted, so that it is retried and never taken for an unknown
/// segment at startup.
fn remove_segment_files(sdir: &std::path::Path, ids: &[String]) -> Vec<String> {
    let mut removed = Vec::new();
    for id in ids {
        let mut ok = true;
        for p in [segment::index_path(sdir, id), segment::data_path(sdir, id)] {
            if let Err(e) = rt::fs::remove_file(&p)
                && e.kind() != std::io::ErrorKind::NotFound
            {
                tracing::warn!(path = %p.display(), "removing segment file: {e}");
                ok = false;
            }
        }
        if ok {
            removed.push(id.clone());
        }
    }
    removed
}

/// The retention a node configured for its own directory, which an adopter
/// keeps when it is longer than the adopter's: a node configured with a
/// shorter retention does not delete data the directory's node still keeps.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct DirPolicy {
    pub retention_secs: u64,
}

/// The oldest end time that retention keeps at `now`. A retention too long
/// for nanoseconds, such as the one a damaged policy.json gives, expires
/// nothing.
fn retention_cutoff(retention: Duration, now: u64) -> u64 {
    now.saturating_sub(nanos(retention))
}

impl DirPolicy {
    fn path(dir: &std::path::Path) -> PathBuf {
        dir.join("policy.json")
    }

    /// Records the policy of a node's own directory, durably: an adopter
    /// after a machine crash must not find it empty.
    pub fn write(dir: &std::path::Path, retention: Duration) -> Result<()> {
        use std::io::Write;
        rt::fs::create_dir_all(dir)?;
        let tmp = dir.join("policy.json.tmp");
        let mut f = rt::fs::File::create(&tmp)?;
        f.write_all(&serde_json::to_vec(&DirPolicy { retention_secs: retention.as_secs() })?)?;
        f.sync_all()?;
        rt::fs::rename(&tmp, Self::path(dir))?;
        Ok(rt::fs::sync_dir(dir)?)
    }

    /// The retention for an adopted directory: the longer of `own` and the
    /// one its node recorded, if any. A read error fails, so the adoption is
    /// retried instead of expiring with a shorter retention; a damaged file
    /// keeps everything until it is repaired.
    pub fn retention(dir: &std::path::Path, own: Duration) -> Result<Duration> {
        let path = Self::path(dir);
        let bytes = match rt::fs::read(&path) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(own),
            Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
        };
        match serde_json::from_slice::<DirPolicy>(&bytes) {
            Ok(p) => Ok(own.max(Duration::from_secs(p.retention_secs))),
            Err(e) => {
                tracing::error!(path = %path.display(), "the directory's retention policy is damaged; expiring nothing in it until it is repaired: {e}");
                Ok(Duration::MAX)
            }
        }
    }
}

fn seg_dir(cfg: &StoreConfig) -> PathBuf {
    cfg.dir.join("segments")
}

impl Store {
    /// Opens a store whose writes pass `gate`, set before any background
    /// work starts.
    pub fn open_gated(cfg: StoreConfig, gate: Option<crate::wal::Gate>) -> Result<Arc<Store>> {
        let sdir = seg_dir(&cfg);
        rt::fs::create_dir_all(&sdir).with_context(|| format!("creating {}", sdir.display()))?;
        let cat_path = cfg.dir.join("catalog.db");
        let opened = Catalog::open(&cat_path, cfg.sqlite_vfs.as_deref()).and_then(|c| c.known_ids().map(|known| (c, known)));
        let (mut cat, known) = match opened {
            Ok(c) => c,
            Err(e) => {
                // A former owner that is frozen, or died on another host, still
                // holds the lock, or the file is damaged. The catalog is derived
                // data: move it aside and rebuild it from the segment files.
                tracing::warn!("cannot use the catalog ({e:#}); rebuilding it from segment files");
                let stamp = now_ns();
                // Copies moved aside by earlier recoveries are no longer needed;
                // the one moved aside now is kept, for inspection.
                for e in rt::fs::read_dir(&cfg.dir)?.flatten() {
                    if e.file_name().to_str().is_some_and(|n| n.starts_with("catalog.db") && n.contains(".stale-")) {
                        let _ = rt::fs::remove_file(e.path());
                    }
                }
                for suffix in ["", "-wal", "-shm"] {
                    let from = cfg.dir.join(format!("catalog.db{suffix}"));
                    if rt::fs::exists(&from) {
                        rt::fs::rename(&from, cfg.dir.join(format!("catalog.db{suffix}.stale-{stamp}")))?;
                    }
                }
                (Catalog::open(&cat_path, cfg.sqlite_vfs.as_deref())?, HashSet::new())
            }
        };
        // Files of segments deleted before the grace period go first, so that
        // a full volume has room for the WAL rewrite below; maintenance
        // would remove them only after it. Before the listing below, which
        // would take them for segments the catalog does not know.
        if gate.as_ref().is_none_or(|g| g(true)) {
            let gone = cat.deleted_before(now_ns().saturating_sub(nanos(cfg.delete_grace)))?;
            let removed = remove_segment_files(&sdir, &gone);
            if !removed.is_empty() {
                cat.forget(&removed)?;
                tracing::info!(segments = removed.len(), "removed files of deleted segments");
            }
        }
        let (ids_on_disk, tmp) = catalog::scan_segment_dir(&sdir)?;
        for p in tmp {
            tracing::info!(path = %p.display(), "removing temporary file of an interrupted segment write");
            let _ = rt::fs::remove_file(p);
        }
        // The WAL is replayed first: what it still holds decides whether a
        // segment the catalog does not know is redundant.
        let live = Arc::new(Live::default());
        let sink_live = live.clone();
        let fenced = Arc::new(AtomicBool::new(false));
        let wal_gate: crate::wal::Gate = {
            let (fenced, gate) = (fenced.clone(), gate.clone());
            Arc::new(move |full| !fenced.load(Ordering::Relaxed) && gate.as_ref().is_none_or(|g| g(full)))
        };
        let (wal, replayed) = Wal::open(
            &cfg.dir.join("wal"),
            WalOptions { max_file_bytes: cfg.wal_file_bytes, fsync: cfg.fsync, sync_interval: cfg.wal_sync_interval, gate: wal_gate },
            Box::new(move |records| sink_live.insert(records)),
        )?;
        let mut unopened: Vec<(String, bool)> = Vec::new();
        let mut segments = Vec::new();
        let metas = cat.live_segments()?;
        let ids: Vec<String> = metas.iter().map(|m| m.id.clone()).collect();
        // New IDs must exceed every ID in use, also after the wall clock
        // stepped back: a compacted segment's ID can exceed its creation time.
        let last_id = ids_on_disk.iter().chain(&ids).filter_map(|id| id.split('-').next()?.parse::<u64>().ok()).max().unwrap_or(0);
        for (m, opened) in metas.iter().zip(segment::open_all(&sdir, &ids, Ok)) {
            match opened {
                Ok(seg) => segments.push(Arc::new(OpenSegment { key: m.id.as_str().into(), seg })),
                Err(e) => {
                    tracing::error!(segment = %m.id, "cannot open segment; retrying in the background: {e:#}");
                    unopened.push((m.id.clone(), true));
                }
            }
        }
        // A complete segment the catalog does not know: written by a crash or
        // a lost lease between its rename and the catalog commit, committed
        // to a catalog that was moved aside, an input of a merge whose row
        // was forgotten, or any segment when the catalog is empty. Segment
        // IDs only increase, so a merge comes after its inputs. A copy of an
        // input of a live merged segment is superseded. A merged one
        // completes its compaction if all its inputs are live; otherwise it
        // is superseded when live segments hold or cover every input, and
        // committed when one of its inputs is gone. A cut one is redundant
        // if the WAL still holds all its spans, which live data writes again;
        // otherwise it may hold the only copy of acknowledged spans and is
        // committed. A segment that cannot be read is retried in the
        // background.
        let unknown: Vec<String> = ids_on_disk.iter().filter(|id| !known.contains(*id)).cloned().collect();
        // Inputs of a merge committed below stop counting as live, so a
        // second merge of the same inputs is superseded.
        let mut live_ids: HashSet<&str> = ids.iter().map(String::as_str).collect();
        // The catalog does not record what a segment replaces; the segments do.
        let mut merged: HashSet<String> = segments.iter().flat_map(|s| s.seg.meta.covers().cloned()).collect();
        let mut found = Vec::new();
        let mut opened_found = Vec::new();
        let mut replaced = Vec::new();
        let opened = segment::open_all(&sdir, &unknown, |seg| Ok((seg.tags()?, (seg.meta.replaces.is_empty() && replay_holds(&seg, &replayed)?), seg)));
        for (id, opened) in unknown.iter().zip(opened) {
            let (tags, in_wal, seg) = match opened {
                Ok(x) => x,
                Err(e) => {
                    tracing::error!(segment = %id, "an unreadable segment that the catalog does not know; retrying in the background: {e:#}");
                    unopened.push((id.clone(), false));
                    continue;
                }
            };
            let meta = &seg.meta;
            let redundant = if merged.contains(id) {
                true
            } else if meta.replaces.is_empty() {
                in_wal
            } else {
                superseded_merge(&meta.replaces, |r| live_ids.contains(r), |r| merged.contains(r))
            };
            if redundant {
                tracing::warn!(segment = %id, "removing a segment that the catalog did not know and other data covers");
                remove_segment_files(&sdir, std::slice::from_ref(id));
                continue;
            }
            tracing::warn!(segment = %id, "committing a segment that the catalog did not know");
            for r in &meta.replaces {
                live_ids.remove(r.as_str());
            }
            merged.extend(meta.covers().cloned());
            replaced.extend(meta.replaces.iter().cloned());
            found.push((meta.clone(), tags));
            opened_found.push(Arc::new(OpenSegment { key: id.as_str().into(), seg }));
        }
        if !found.is_empty() {
            cat.commit_segments(&found, &replaced, now_ns())?;
            // A found merge can itself be replaced by a later found
            // merge, so the found ones are filtered too.
            segments.extend(opened_found);
            segments.retain(|s| !replaced.contains(&s.seg.meta.id));
            unopened.retain(|(id, _)| !replaced.contains(id));
        }
        if known.is_empty() && !ids_on_disk.is_empty() {
            tracing::warn!(segments = segments.len(), "the catalog was empty; rebuilt it from segment files");
            // Segment files do not record that retention deleted them; those
            // still waiting out the delete grace are deleted again.
            let cutoff = retention_cutoff(cfg.retention, now_ns());
            let expired: Vec<String> = cat.live_segments()?.into_iter().filter(|m| m.max_ns.min(m.created_ns) < cutoff).map(|m| m.id).collect();
            if !expired.is_empty() {
                cat.commit_segments(&[], &expired, now_ns())?;
                segments.retain(|s| !expired.contains(&s.seg.meta.id));
            }
        }

        let n = replayed.len();
        live::from_replay(&live, replayed);
        if n > 0 {
            tracing::info!(traces = n, "replayed live traces from the WAL");
        }

        let store = Arc::new(Store {
            cache: segment::new_block_cache(cfg.block_cache_bytes),
            available: AtomicU64::new(u64::MAX),
            available_warned: AtomicU64::new(0),
            cfg,
            live,
            wal: Some(wal),
            catalog: Some(Mutex::new(cat)),
            segments: RwLock::new(segments),
            abandoned: Mutex::new(Vec::new()),
            unopened: Mutex::new(unopened),
            maintenance: Mutex::new(()),
            cutting: tokio::sync::Mutex::new(()),
            last_id: AtomicU64::new(last_id),
            id_suffix: crate::membership::score(&rt::process_tag(), b"segment") as u32,
            stopping: AtomicBool::new(false),
            pushing: AtomicUsize::new(0),
            fenced,
            gate,
            stats: Stats::default(),
        });
        store.read_available();
        let bg = store.clone();
        rt::spawn_dedicated("maintenance", move || bg.maintenance_loop())?;
        let bg = store.clone();
        rt::spawn_dedicated("cut", move || bg.cut_loop())?;
        let bg = store.clone();
        rt::spawn_dedicated("statvfs", move || bg.available_loop())?;
        Ok(store)
    }

    /// Opens a read-only view of another node's segments, listed from the
    /// directory rather than the catalog, which its owner may hold locked.
    /// The view has no WAL, so it does not see that node's live traces.
    pub fn open_readonly(cfg: StoreConfig) -> Result<Arc<Store>> {
        let s = Store {
            cache: segment::new_block_cache(cfg.block_cache_bytes.min(64 << 20)),
            available: AtomicU64::new(u64::MAX),
            available_warned: AtomicU64::new(0),
            cfg,
            live: Arc::new(Live::default()),
            wal: None,
            catalog: None,
            segments: RwLock::new(Vec::new()),
            abandoned: Mutex::new(Vec::new()),
            unopened: Mutex::new(Vec::new()),
            maintenance: Mutex::new(()),
            cutting: tokio::sync::Mutex::new(()),
            last_id: AtomicU64::new(0),
            id_suffix: 0,
            stopping: AtomicBool::new(true),
            pushing: AtomicUsize::new(0),
            fenced: Arc::new(AtomicBool::new(true)),
            gate: None,
            stats: Stats::default(),
        };
        s.refresh_readonly()?;
        Ok(Arc::new(s))
    }

    /// Re-lists a read-only view's segments: opens new ones and drops removed ones.
    pub fn refresh_readonly(&self) -> Result<()> {
        let sdir = seg_dir(&self.cfg);
        let (ids, _) = catalog::scan_segment_dir(&sdir)?;
        let mut segs = self.segments.write();
        let have: HashSet<String> = segs.iter().map(|s| s.seg.meta.id.clone()).collect();
        let want: HashSet<&String> = ids.iter().collect();
        segs.retain(|s| want.contains(&s.seg.meta.id));
        let known_replaced = catalog::replaced_ids(segs.iter().map(|s| &s.seg.meta));
        let new: Vec<String> = ids.iter().filter(|i| !have.contains(*i) && !known_replaced.contains(*i)).cloned().collect();
        // Segments that do not open are listed as unopened, so searches
        // through the view are marked partial; each is retried on the next
        // refresh. One still being written has no index file yet and is not
        // listed by the directory scan.
        let mut unopened = self.unopened.lock();
        let before: HashSet<String> = unopened.drain(..).map(|(id, _)| id).collect();
        for (id, opened) in new.iter().zip(segment::open_all(&sdir, &new, Ok)) {
            match opened {
                Ok(seg) => segs.push(Arc::new(OpenSegment { key: format!("view:{}:{id}", self.cfg.dir.display()).into(), seg })),
                Err(e) => {
                    if !before.contains(id) {
                        tracing::warn!(segment = %id, dir = %self.cfg.dir.display(), "cannot open a segment in a read-only view: {e:#}");
                    }
                    unopened.push((id.clone(), false));
                }
            }
        }
        let replaced = catalog::replaced_ids(segs.iter().map(|s| &s.seg.meta));
        segs.retain(|s| !replaced.contains(&s.seg.meta.id));
        unopened.retain(|(id, _)| !replaced.contains(id));
        Ok(())
    }

    /// Runs on a thread of its own in production: a cut blocks on file writes.
    async fn cut_loop(self: Arc<Self>) {
        let mut last_cut = rt::now();
        while !self.stopping.load(Ordering::Relaxed) {
            rt::sleep(self.cfg.cut_interval.min(Duration::from_millis(100))).await;
            // Cut on the interval, or early when live data passes its limit.
            if self.stopping.load(Ordering::Relaxed) || (rt::elapsed(last_cut) < self.cfg.cut_interval && self.live.bytes() <= self.cfg.max_live_bytes) {
                continue;
            }
            last_cut = rt::now();
            if let Err(e) = self.cut_async(false).await {
                tracing::error!("writing segment: {e:#}");
            }
        }
    }

    /// Runs on a thread of its own in production, so that a long cut or merge
    /// does not leave the reading stale: `statvfs` on NFS is a round trip.
    async fn available_loop(self: Arc<Self>) {
        while !self.stopping.load(Ordering::Relaxed) {
            rt::sleep(Duration::from_secs(1)).await;
            self.read_available();
        }
    }

    /// Reads the volume's free space and keeps it, with when the read began.
    /// A failed read keeps the last reading, with no time, and is logged at
    /// most once a minute.
    fn read_available(&self) -> (u64, Option<std::time::Instant>) {
        let began = rt::now();
        match rt::fs::available(&self.cfg.dir) {
            Ok(n) => {
                self.available.store(n, Ordering::Relaxed);
                (n, Some(began))
            }
            Err(e) => {
                let (now, last) = (now_ns(), self.available_warned.load(Ordering::Relaxed));
                if now.saturating_sub(last) >= nanos(Duration::from_secs(60))
                    && self.available_warned.compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed).is_ok()
                {
                    tracing::warn!(dir = %self.cfg.dir.display(), "reading the volume's free space; keeping the last reading: {e}");
                }
                (self.available.load(Ordering::Relaxed), None)
            }
        }
    }

    /// Runs on a thread of its own in production: compaction blocks on file
    /// writes.
    async fn maintenance_loop(self: Arc<Self>) {
        let mut last_compaction = rt::now();
        while !self.stopping.load(Ordering::Relaxed) {
            rt::sleep(self.cfg.cut_interval.min(Duration::from_millis(500))).await;
            if self.stopping.load(Ordering::Relaxed) {
                break;
            }
            self.retry_unopened();
            if rt::elapsed(last_compaction) >= self.cfg.compaction.interval {
                last_compaction = rt::now();
                if let Err(e) = self.compact_and_expire(now_ns()) {
                    tracing::error!("compaction: {e:#}");
                }
            }
        }
    }

    /// Opens segments that failed to open before, committing to the catalog
    /// those it does not have yet: a merged one only while all its inputs are
    /// live, as at startup.
    fn retry_unopened(&self) {
        // Entries stay listed until resolved, so the count never drops early.
        let entries = self.unopened.lock().clone();
        if entries.is_empty() || self.is_fenced() {
            return;
        }
        let Some(catalog) = &self.catalog else { return };
        let sdir = seg_dir(&self.cfg);
        let ids: Vec<String> = entries.iter().map(|(id, _)| id.clone()).collect();
        let mut resolved = HashSet::new();
        for ((id, committed), opened) in entries.into_iter().zip(segment::open_all(&sdir, &ids, |seg| Ok((seg.tags()?, seg)))) {
            // An input of a merge committed earlier in this loop.
            if resolved.contains(&id) {
                continue;
            }
            let Ok((tags, seg)) = opened else {
                // Files that are gone do not come back: the segment is no
                // longer retried, and the catalog forgets a committed one.
                let gone = |p: PathBuf| matches!(rt::fs::metadata(p), Err(e) if e.kind() == std::io::ErrorKind::NotFound);
                if !gone(segment::data_path(&sdir, &id)) {
                    continue;
                }
                if !committed {
                    // A writer publishes the data file before the index, so
                    // an index without data that no catalog commit names
                    // comes from a former holder stalled between the two
                    // renames, whose data file this opening removed as an
                    // interrupted write. Its traces are in the WAL that this
                    // opening replayed.
                    tracing::warn!(segment = %id, "removing what is left of an uncommitted segment without a data file");
                    if !remove_segment_files(&sdir, std::slice::from_ref(&id)).is_empty() {
                        resolved.insert(id);
                    }
                } else if gone(segment::index_path(&sdir, &id)) {
                    tracing::error!(segment = %id, "the files of a catalogued segment are gone; removing it from the catalog");
                    match catalog.lock().commit_segments(&[], std::slice::from_ref(&id), now_ns()) {
                        Ok(()) => {
                            resolved.insert(id);
                        }
                        Err(e) => tracing::warn!(segment = %id, "removing a segment without files: {e:#}"),
                    }
                }
                continue;
            };
            if !committed {
                let commit = (|| -> Result<bool> {
                    let mut cat = catalog.lock();
                    let metas = cat.live_segments()?;
                    let live: HashSet<&str> = metas.iter().map(|m| m.id.as_str()).collect();
                    // The catalog does not record what a segment replaces; the segments do.
                    let covered: HashSet<String> = self.segments.read().iter().flat_map(|s| s.seg.meta.covers().cloned()).collect();
                    if covered.contains(&id) || superseded_merge(&seg.meta.replaces, |r| live.contains(r), |r| covered.contains(r)) {
                        return Ok(false);
                    }
                    cat.commit_segments(&[(seg.meta.clone(), tags)], &seg.meta.replaces, now_ns())?;
                    Ok(true)
                })();
                match commit {
                    Ok(true) => {}
                    Ok(false) => {
                        tracing::warn!(segment = %id, "a superseded segment; leaving it uncommitted");
                        resolved.insert(id);
                        continue;
                    }
                    Err(e) => {
                        tracing::warn!(segment = %id, "committing a segment that opened late: {e:#}");
                        continue;
                    }
                }
                let replaced = &seg.meta.replaces;
                self.segments.write().retain(|s| !replaced.contains(&s.seg.meta.id));
                // Inputs still waiting to open are not opened later.
                resolved.extend(replaced.iter().cloned());
            }
            tracing::info!(segment = %id, "opened a segment that failed to open before");
            self.segments.write().push(Arc::new(OpenSegment { key: id.as_str().into(), seg }));
            resolved.insert(id);
        }
        self.unopened.lock().retain(|(id, _)| !resolved.contains(id));
    }

    /// Segments that this store could not open yet: committed ones, and ones
    /// the catalog does not know.
    pub fn unopened_segments(&self) -> usize {
        self.unopened.lock().len()
    }

    /// `shutdown_async`, waiting on the calling thread, which must not be a
    /// tokio worker.
    pub fn shutdown(&self) -> Result<()> {
        rt::block_on(self.shutdown_async())
    }

    /// Refuses new spans, writes every live trace to a segment, and stops
    /// background work. Fails if live traces remain, for example because the
    /// store is fenced: its segments then do not hold all its spans. Blocks
    /// its thread on file writes: run it on a blocking thread.
    pub async fn shutdown_async(&self) -> Result<()> {
        self.stopping.store(true, Ordering::SeqCst);
        // Pushes already admitted finish first; a push whose caller went away
        // may still have its record queued, which the WAL barrier applies.
        let deadline = rt::now() + Duration::from_secs(60);
        while self.pushing.load(Ordering::SeqCst) > 0 && rt::now() < deadline {
            rt::sleep(Duration::from_millis(1)).await;
        }
        // A broken WAL fails the barrier, but the cut still writes the live
        // traces: after a failed fsync on NFS the client may drop the pages of
        // the failed records, and the segments then hold the only copy.
        let barrier = match &self.wal {
            Some(wal) => wal.barrier().await,
            None => Ok(()),
        };
        if let Err(e) = &barrier {
            tracing::warn!("the WAL failed; writing live traces to segments anyway: {e:#}");
        }
        self.cut_async(true).await?;
        let left = self.live.traces();
        if left > 0 {
            anyhow::bail!("{left} live traces were not written to segments");
        }
        barrier
    }

    /// Stops background work without writing live traces, leaving them in the
    /// WAL as a crash would. Used by tests.
    pub fn halt(&self) {
        self.stopping.store(true, Ordering::Relaxed);
        self.fenced.store(true, Ordering::Relaxed);
    }

    fn is_fenced(&self) -> bool {
        self.fenced.load(Ordering::Relaxed) || self.gate.as_ref().is_some_and(|g| !g(true))
    }

    /// Whether this store's WAL failed for good: a write, rotation or fsync
    /// failed, and only a restart recovers.
    pub fn wal_broken(&self) -> bool {
        self.wal.as_ref().is_some_and(|w| w.is_broken())
    }

    /// Free bytes on the volume, as last read.
    pub fn disk_available(&self) -> u64 {
        self.available.load(Ordering::Relaxed)
    }

    /// Whether a push can succeed: the store has a working WAL, is not
    /// fenced and is not shutting down.
    pub fn accepting_writes(&self) -> bool {
        !self.stopping.load(Ordering::Relaxed) && !self.fenced.load(Ordering::Relaxed) && self.wal.as_ref().is_some_and(|w| !w.is_failed())
    }

    /// Accepts spans: appends them to the WAL and returns once the WAL
    /// acknowledged them, as `Wal::append` describes, and they are live.
    pub async fn push(&self, frags: Vec<otlp::SplitTrace>) -> Result<()> {
        self.push_from(frags, false).await
    }

    /// `push`, for spans that a peer handed to this node as their owner.
    pub async fn push_handed(&self, frags: Vec<otlp::SplitTrace>) -> Result<()> {
        self.push_from(frags, true).await
    }

    async fn push_from(&self, frags: Vec<otlp::SplitTrace>, handed: bool) -> Result<()> {
        // The flag only, without the gate's file lookups: the WAL's own gate
        // check decides whether a write is acknowledged.
        if self.fenced.load(Ordering::Relaxed) {
            anyhow::bail!("store is fenced");
        }
        // Counted before the check, so a shutdown that sets `stopping` and
        // then sees no push in flight has every later push refused.
        struct InFlight<'a>(&'a AtomicUsize);
        impl Drop for InFlight<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        self.pushing.fetch_add(1, Ordering::SeqCst);
        let _in_flight = InFlight(&self.pushing);
        if self.stopping.load(Ordering::SeqCst) {
            anyhow::bail!("store is shutting down");
        }
        // Segment writing is behind: refusing lets clients retry later
        // instead of growing live data past memory.
        if self.live.bytes() > self.cfg.max_live_bytes.saturating_mul(2) {
            self.stats.pushes_refused.fetch_add(1, Ordering::Relaxed);
            anyhow::bail!("live data is over twice its limit of {} bytes; retry later", self.cfg.max_live_bytes);
        }
        let available = self.available.load(Ordering::Relaxed);
        if available < self.cfg.disk_reserve_bytes {
            self.stats.pushes_refused_disk.fetch_add(1, Ordering::Relaxed);
            anyhow::bail!("the volume has {available} bytes free, less than the reserve of {} bytes; retry later", self.cfg.disk_reserve_bytes);
        }
        let spans: usize = frags.iter().map(|t| otlp::span_count(&t.fragment)).sum();
        let wal = self.wal.as_ref().context("read-only store")?;
        // A simulation learns which spans each node acknowledged, and when.
        let probed: Option<Vec<otlp::Fragment>> = rt::is_sim().then(|| frags.iter().map(|t| t.fragment.clone()).collect());
        wal.append_from(frags, handed).await?;
        if let Some(fragments) = &probed {
            rt::probe(rt::Probe::Appended { dir: &self.cfg.dir, fragments });
        }
        self.stats.spans_received.fetch_add(spans as u64, Ordering::Relaxed);
        Ok(())
    }

    /// Drops traces that a peer has stored: their spans up to each `upto`
    /// leave live data, and the WAL records that they are stored elsewhere.
    /// Trace-by-ID lookups still find them for `keep`: a lookup asks every
    /// node at once, and the owner may have answered before they arrived.
    pub fn forwarded(&self, cut: &[CutTrace], keep: Duration) {
        if rt::is_sim() {
            rt::probe(rt::Probe::Forwarded { traces: &cut.iter().map(|c| c.trace_id).collect::<Vec<_>>() });
        }
        {
            // As in a cut: a scan sees each trace in live data or not at all.
            let _segs = self.segments.write();
            self.live.remove_forwarded(cut, keep);
        }
        if let Some(wal) = &self.wal {
            wal.flushed_later(cut.iter().map(|c| (c.trace_id, c.upto)).collect());
        }
    }

    /// A new segment ID: a time in nanoseconds, above every ID in use, then
    /// the level and this opening's suffix.
    fn next_id(&self, level: i64) -> String {
        let now = now_ns();
        let mut prev = self.last_id.load(Ordering::Relaxed);
        loop {
            let id = now.max(prev + 1);
            match self.last_id.compare_exchange(prev, id, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => return format!("{id:020}-l{level}-{:08x}", self.id_suffix),
                Err(p) => prev = p,
            }
        }
    }

    /// `cut_async`, waiting on the calling thread, which must not be a tokio
    /// worker.
    pub fn cut(&self, all: bool) -> Result<()> {
        rt::block_on(self.cut_async(all))
    }

    /// Writes idle live traces (or all, when `all` is set) to a new segment.
    /// Blocks its thread on file writes: run it on a blocking thread or a
    /// thread of its own, not on a tokio worker.
    pub async fn cut_async(&self, all: bool) -> Result<()> {
        let _m = self.cutting.lock().await;
        let (Some(wal), Some(catalog)) = (&self.wal, &self.catalog) else { return Ok(()) };
        if self.is_fenced() {
            return Ok(());
        }
        let sdir = seg_dir(&self.cfg);
        {
            let mut abandoned = self.abandoned.lock();
            if !abandoned.is_empty() {
                // A commit that reported a failure may have committed after
                // all; the catalog's segments are not abandoned.
                match catalog.lock().known_ids() {
                    Ok(known) => {
                        abandoned.retain(|id| !known.contains(id));
                        let removed = remove_segment_files(&sdir, &abandoned);
                        abandoned.retain(|id| !removed.contains(id));
                    }
                    Err(e) => tracing::warn!("reading the catalog's segments: {e:#}"),
                }
            }
        }
        self.live.expire_forwarded();
        let cut: Vec<CutTrace> = self.live.select_cut(self.cfg.idle, self.cfg.max_age, self.cfg.max_live_bytes, all);
        if cut.is_empty() {
            // Forwarded traces leave live data without a cut; their WAL
            // files go here.
            self.truncate_wal(wal);
            return Ok(());
        }
        // A large cut is split by trace ID into segments written in parallel
        // and committed together.
        let bytes: usize = cut.iter().map(|c| c.bytes).sum();
        let parts = bytes.div_ceil(self.cfg.cut_part_bytes).clamp(1, self.cfg.search_threads.clamp(1, 8)).min(cut.len());
        let mut traces: Vec<(TraceId, Arc<Fragment>)> = cut.iter().map(|c| (c.trace_id, c.fragment.clone())).collect();
        traces.sort_by_key(|t| t.0);
        // Chunks of `per` traces can be fewer than `parts`; one ID each.
        let chunks: Vec<&[(TraceId, Arc<Fragment>)]> = traces.chunks(traces.len().div_ceil(parts)).collect();
        // The wall clock's: compaction groups by it, and an ID can run ahead of it.
        let created = now_ns();
        let ids: Vec<String> = chunks.iter().map(|_| self.next_id(0)).collect();
        let work: Vec<_> = chunks.iter().zip(&ids).collect();
        let written = rt::scope_map(&work, |(chunk, id)| {
            let mut w = segment::SegmentWriter::create(&sdir, &self.cfg.scratch_dir, id, 0, created, &self.cfg.index, self.cfg.fsync)?;
            for (tid, frag) in chunk.iter() {
                w.push(*tid, frag)?;
            }
            w.finish()
        });
        let committed = written.into_iter().collect::<Result<Vec<_>>>().and_then(|written| {
            // The lease may have been lost while the segments were written.
            if self.is_fenced() {
                anyhow::bail!("lost this directory while writing segments {ids:?}");
            }
            catalog.lock().commit_segments(&written, &[], now_ns())
        });
        committed.inspect_err(|_| self.abandoned.lock().extend(ids.iter().cloned()))?;
        // Committed: the cut traces are in the segments from here on, whatever
        // fails next, and must not be cut into a second one.
        let segs: Vec<(String, Option<Segment>)> = ids
            .iter()
            .map(|id| {
                let seg = Segment::open(&sdir, id)
                    .inspect_err(|e| tracing::error!(segment = %id, "cannot open the segment just written; retrying in the background: {e:#}"))
                    .ok();
                (id.clone(), seg)
            })
            .collect();
        if let Err(e) = wal.flushed(cut.iter().map(|c| (c.trace_id, c.upto)).collect()).await {
            // A replay after a crash writes these traces again; compaction
            // merges the copies.
            tracing::warn!(segments = ?ids, "recording the cut traces as written in the WAL: {e:#}");
        }
        {
            // A scan takes its live snapshot and its segment list under the
            // read side of this lock, so it sees each cut trace exactly once.
            let mut open = self.segments.write();
            for (id, seg) in segs {
                match seg {
                    Some(seg) => open.push(Arc::new(OpenSegment { key: id.as_str().into(), seg })),
                    None => self.unopened.lock().push((id, true)),
                }
            }
            self.live.remove_flushed(&cut);
        }
        self.truncate_wal(wal);
        self.stats.segments_written.fetch_add(ids.len() as u64, Ordering::Relaxed);
        tracing::debug!(segments = ?ids, traces = cut.len(), "wrote segments");
        Ok(())
    }

    /// Deletes the WAL files whose records are all in segments or stored
    /// elsewhere.
    fn truncate_wal(&self, wal: &Wal) {
        // Read the applied bound before the live minimum: a record applied after
        // this read has a sequence number at or above the bound.
        let applied = wal.applied_seq();
        wal.truncate(self.live.min_seq().map_or(applied, |m| m.min(applied)));
    }

    /// Removes files of deleted segments after the grace period, deletes
    /// segments past retention, and merges closed compaction windows, oldest
    /// first, until the pass has merged `pass_bytes`.
    pub fn compact_and_expire(&self, now: u64) -> Result<()> {
        let _m = self.maintenance.lock();
        let Some(catalog) = &self.catalog else { return Ok(()) };
        if self.is_fenced() {
            return Ok(());
        }
        let sdir = seg_dir(&self.cfg);
        // Physical deletion, first, so that the merges below have its room
        // once the volume reports it; VAST reports a deletion seconds late.
        let gone = catalog.lock().deleted_before(now.saturating_sub(nanos(self.cfg.delete_grace)))?;
        let removed = remove_segment_files(&sdir, &gone);
        if !removed.is_empty() {
            catalog.lock().forget(&removed)?;
        }
        // Retention, also of segments that do not open: a committed one by the
        // times the catalog holds, which every opened segment is, and one the
        // catalog does not know by its ID, which is no earlier than its
        // creation. Until then answers that one may be part of are partial. A
        // span time beyond the segment's creation is a client clock error; it
        // must not keep the segment past retention.
        let cutoff = retention_cutoff(self.cfg.retention, now);
        let expired: Vec<String> = catalog.lock().live_segments()?.into_iter().filter(|m| m.max_ns.min(m.created_ns) < cutoff).map(|m| m.id).collect();
        if !expired.is_empty() {
            catalog.lock().commit_segments(&[], &expired, now)?;
            self.segments.write().retain(|s| !expired.contains(&s.seg.meta.id));
            self.unopened.lock().retain(|(id, _)| !expired.contains(id));
            catalog.lock().expire_tags(cutoff)?;
        }
        let unknown: Vec<String> = self
            .unopened
            .lock()
            .iter()
            .filter(|(id, committed)| !committed && id.split('-').next().and_then(|t| t.parse::<u64>().ok()).is_some_and(|t| t < cutoff))
            .map(|(id, _)| id.clone())
            .collect();
        if !unknown.is_empty() {
            tracing::warn!(segments = ?unknown, "deleting segments past retention that the catalog does not know and that never opened");
            let removed = remove_segment_files(&sdir, &unknown);
            self.unopened.lock().retain(|(id, _)| !removed.contains(id));
        }
        // Compaction, one level at a time, oldest window first.
        let mut merge_error = None;
        let mut merged = 0u64;
        // Input of closed windows that this pass leaves unmerged, and of those
        // the part that waits for free space.
        let (mut backlog, mut waiting) = (0u64, 0u64);
        for (level, window) in self.cfg.compaction.windows.iter().enumerate() {
            // A level merges only once the level below has no closed window
            // left, so an hour never ends up in two level-2 segments.
            let below_waits = backlog > 0;
            let w = nanos(*window);
            let mut groups: BTreeMap<u64, Vec<Arc<OpenSegment>>> = BTreeMap::new();
            for s in self.segments.read().iter() {
                if s.seg.meta.level == level as i64 {
                    groups.entry(s.seg.meta.created_ns / w).or_default().push(s.clone());
                }
            }
            for (bucket, group) in groups {
                if (bucket + 1) * w > now {
                    continue; // window still open
                }
                let bytes: u64 = group.iter().map(|s| s.seg.meta.data_bytes + s.seg.meta.index_bytes).sum();
                // The first group of a pass merges whatever its size; once the
                // next would pass the budget, the pass merges nothing more.
                if below_waits || merged > 0 && merged.saturating_add(bytes) > self.cfg.compaction.pass_bytes {
                    merged = u64::MAX;
                    backlog += bytes;
                    continue;
                }
                // A merge takes about its input's size again until the grace
                // period ends, and must not take the reserve. A smaller group
                // after it may still fit. The free space read here may not
                // show the output of merges that just ended yet; their bytes
                // stay taken until it does.
                let Some(_reserved) = self.cfg.merges.take(self.read_available(), self.cfg.disk_reserve_bytes, bytes) else {
                    backlog += bytes;
                    waiting += bytes;
                    continue;
                };
                match self.merge_segments(&group, level as i64 + 1, now) {
                    Ok(()) => merged += bytes,
                    // Not charged to the pass: a group that keeps failing,
                    // such as one with a damaged segment, does not hold back
                    // the groups after it.
                    Err(e) => {
                        let ids: Vec<&str> = group.iter().map(|s| s.seg.meta.id.as_str()).collect();
                        tracing::error!(segments = ?ids, "merging segments: {e:#}");
                        merge_error.get_or_insert(e.context(format!("merging segments {ids:?}")));
                    }
                }
            }
        }
        if waiting > 0 {
            tracing::warn!(waiting, reserve = self.cfg.disk_reserve_bytes, "too little free space to merge; compaction waits");
        }
        self.stats.compaction_backlog_bytes.store(backlog, Ordering::Relaxed);
        self.stats.deleted_bytes.store(catalog.lock().deleted_bytes()?, Ordering::Relaxed);
        merge_error.map_or(Ok(()), Err)
    }

    /// Merges segments into one at `level`. Each input is one or two streams
    /// sorted by trace ID (its plain and its error blocks), so a k-way merge
    /// over the streams holds one block per stream in memory.
    fn merge_segments(&self, group: &[Arc<OpenSegment>], level: i64, now: u64) -> Result<()> {
        struct Cursor<'a> {
            seg: &'a Segment,
            blocks: std::vec::IntoIter<u32>,
            traces: std::vec::IntoIter<(TraceId, Fragment)>,
        }
        impl Cursor<'_> {
            fn next(&mut self) -> Result<Option<(TraceId, Fragment)>> {
                loop {
                    if let Some(t) = self.traces.next() {
                        return Ok(Some(t));
                    }
                    let Some(b) = self.blocks.next() else { return Ok(None) };
                    self.traces = self.seg.block_traces(b)?.into_iter();
                }
            }
        }
        let mut cursors: Vec<Cursor> = group
            .iter()
            .flat_map(|s| s.seg.block_streams().into_iter().map(|blocks| Cursor { seg: &s.seg, blocks: blocks.into_iter(), traces: Vec::new().into_iter() }))
            .collect();
        let mut heap = std::collections::BinaryHeap::new();
        let mut heads: Vec<Option<Fragment>> = Vec::with_capacity(cursors.len());
        for (i, c) in cursors.iter_mut().enumerate() {
            match c.next()? {
                Some((tid, f)) => {
                    heap.push(std::cmp::Reverse((tid, i)));
                    heads.push(Some(f));
                }
                None => heads.push(None),
            }
        }
        let created = group.iter().map(|s| s.seg.meta.created_ns).max().unwrap_or(now);
        let id = self.next_id(level);
        let sdir = seg_dir(&self.cfg);
        let mut w = segment::SegmentWriter::create(&sdir, &self.cfg.scratch_dir, &id, level, created, &self.cfg.index, self.cfg.fsync)?;
        w.set_replaces(&group.iter().map(|s| &s.seg.meta).collect::<Vec<_>>());
        while let Some(std::cmp::Reverse((tid, i))) = heap.pop() {
            let mut frags = vec![heads[i].take().expect("head present")];
            let mut advance = vec![i];
            while let Some(std::cmp::Reverse((t2, j))) = heap.peek().copied() {
                if t2 != tid {
                    break;
                }
                heap.pop();
                frags.push(heads[j].take().expect("head present"));
                advance.push(j);
            }
            w.push(tid, &otlp::merge(frags))?;
            for k in advance {
                if let Some((t, f)) = cursors[k].next()? {
                    heap.push(std::cmp::Reverse((t, k)));
                    heads[k] = Some(f);
                }
            }
        }
        let (meta, tags) = w.finish()?;
        let removed: Vec<String> = group.iter().map(|s| s.seg.meta.id.clone()).collect();
        // Open before committing: a merged segment that cannot be read must
        // not replace its inputs in the catalog.
        let seg = Segment::open(&sdir, &id)
            .and_then(|seg| {
                // The lease may have been lost during the merge.
                if self.is_fenced() {
                    anyhow::bail!("lost this directory while compacting into {id}");
                }
                Ok(seg)
            })
            .inspect_err(|_| self.abandoned.lock().push(id.clone()))?;
        // A commit that reports a failure may have committed all the same, as
        // when SQLite's fsync of its WAL fails after the commit was written:
        // the next opening then reads the inputs as deleted. The merge's files
        // stay; an opening that finds them uncommitted supersedes them.
        self.catalog.as_ref().context("read-only store")?.lock().commit_segments(&[(meta, tags)], &removed, now)?;
        let mut segs = self.segments.write();
        segs.retain(|s| !removed.contains(&s.seg.meta.id));
        segs.push(Arc::new(OpenSegment { key: id.as_str().into(), seg }));
        self.stats.compactions.fetch_add(1, Ordering::Relaxed);
        tracing::debug!(segment = %id, level, merged = removed.len(), "compacted");
        Ok(())
    }

    pub fn segments(&self) -> Vec<Arc<OpenSegment>> {
        self.segments.read().clone()
    }

    /// All spans of a trace stored on this node, merged and deduplicated.
    pub fn find_trace(&self, tid: &TraceId) -> Result<Option<Fragment>> {
        Ok(self.find_trace_checked(tid)?.0)
    }

    /// `find_trace`, with whether segments that this store could not open
    /// may hold more of the trace. A cut that cannot open its
    /// segment lists it as unopened under the same lock under which it
    /// removes the traces from live data, and a segment that opens later
    /// joins the list before it leaves the unopened ones, so the snapshot
    /// sees each cut trace in live data, in a segment, or as missing.
    pub fn find_trace_checked(&self, tid: &TraceId) -> Result<(Option<Fragment>, bool)> {
        let mut frags = Vec::new();
        let (live, segs, missing) = {
            let segs = self.segments.read();
            (self.live.get_with_forwarded(tid), segs.clone(), !self.unopened.lock().is_empty())
        };
        if let Some(f) = live {
            frags.push(f);
        }
        // Each segment's index is a separate lookup, a few NFS round trips
        // when uncached; past a few segments they run on several threads.
        let lookup = |chunk: &&[Arc<OpenSegment>]| -> Result<Vec<Fragment>> {
            chunk.iter().filter_map(|s| s.seg.find_trace(&self.cache, &s.key, tid).transpose()).collect()
        };
        let threads = self.search_threads().min(segs.len().div_ceil(8)).max(1);
        let chunks: Vec<&[Arc<OpenSegment>]> = segs.chunks(segs.len().div_ceil(threads).max(1)).collect();
        for f in crate::par_map(&chunks, threads, lookup) {
            frags.extend(f?);
        }
        Ok(((!frags.is_empty()).then(|| otlp::merge(frags)), missing))
    }

    pub fn tag_names(&self, window: (u64, u64)) -> Result<Vec<(i64, String)>> {
        match &self.catalog {
            Some(c) => c.lock().tag_names(window),
            None => Ok(self.segment_tags(window)?.into_keys().collect()),
        }
    }

    pub fn tag_values(&self, scope: Option<i64>, key: &str, window: (u64, u64)) -> Result<Vec<IndexValue>> {
        match &self.catalog {
            Some(c) => c.lock().tag_values(scope, key, window),
            None => {
                let tags = self.segment_tags(window)?;
                let matching = tags.iter().filter(|((sc, k), _)| k == key && scope.is_none_or(|s| s == *sc));
                if matching.clone().any(|(_, tv)| tv.overflow) {
                    return Ok(vec![]);
                }
                let values: BTreeSet<IndexValue> = matching.flat_map(|(_, tv)| tv.values.iter().cloned()).collect();
                Ok(values.into_iter().take(segment::TAG_VALUES_PER_KEY).collect())
            }
        }
    }

    /// Tags of the open segments that overlap `window`, read from their
    /// indexes: a read-only view of another node's directory has no catalog.
    fn segment_tags(&self, window: (u64, u64)) -> Result<segment::TagSet> {
        let mut out = segment::TagSet::new();
        for s in self.segments() {
            if s.seg.meta.max_ns < window.0 || s.seg.meta.min_ns > window.1 {
                continue;
            }
            for (k, tv) in s.seg.tags()? {
                let e = out.entry(k).or_default();
                e.overflow |= tv.overflow;
                e.values.extend(tv.values);
            }
        }
        Ok(out)
    }

    /// How many threads a scan uses.
    pub fn search_threads(&self) -> usize {
        self.cfg.search_threads.max(1)
    }

    /// Runs `f` over every stored trace in `[start_ns, end_ns]` that may satisfy
    /// `pre`, live traces first and then segments from newest to oldest, on
    /// `search_threads` threads. `f` returns false to stop the scan.
    pub fn scan<F>(&self, pre: &Prefilter, start_ns: u64, end_ns: u64, f: F) -> Result<ScanStats>
    where
        F: Fn(&TraceId, &TraceView<'_>) -> bool + Sync,
    {
        let mut stats = ScanStats::default();
        let stop = AtomicBool::new(false);
        let (live, all_segs) = {
            let segs = self.segments.read();
            stats.incomplete = !self.unopened.lock().is_empty();
            (self.live.snapshot(start_ns, end_ns), segs.clone())
        };
        for (tid, frag) in live {
            if stop.load(Ordering::Relaxed) {
                break;
            }
            stats.traces.fetch_add(1, Ordering::Relaxed);
            let view = TraceView::new(&frag);
            if pre.holds_for(&view) && !f(&tid, &view) {
                stop.store(true, Ordering::Relaxed);
            }
        }
        let mut segs: Vec<Arc<OpenSegment>> =
            all_segs.into_iter().filter(|s| s.seg.meta.max_ns >= start_ns && s.seg.meta.min_ns <= end_ns).collect();
        segs.sort_by_key(|s| std::cmp::Reverse(s.seg.meta.max_ns));
        // Work is split into blocks rather than segments: after compaction one
        // segment can hold most of the data, and a per-segment split would scan
        // it on a single thread.
        let cands = crate::par_map(&segs, self.search_threads(), |s| {
            if stop.load(Ordering::Relaxed) {
                return Ok(Units::Blocks(Vec::new()));
            }
            Ok(match candidates(&s.seg, pre, &self.cfg.index, (start_ns, end_ns))? {
                Cand::All => Units::All(s.seg.block_count()),
                Cand::Blocks(b) => Units::Blocks(b.iter().collect()),
                Cand::Traces(t) => Units::Traces(t.into_iter().collect()),
            })
        });
        let cands = cands.into_iter().collect::<Result<Vec<_>>>()?;
        // Scan unit `u` is item `u - starts[i]` of segment `i`.
        let mut starts = Vec::with_capacity(cands.len());
        let mut total = 0;
        for c in &cands {
            starts.push(total);
            total += c.len();
        }
        self.par_for(total, &stop, |u| {
            let i = starts.partition_point(|s| *s <= u) - 1;
            let (b, tids) = cands[i].get(u - starts[i]);
            self.scan_block(&segs[i], b, tids, start_ns, end_ns, &f, &stop, &stats)
        })?;
        stats.segments = segs.len();
        Ok(stats)
    }

    /// Runs `work(0..n)` on the caller's thread and pool helpers, up to
    /// `search_threads` threads, starting indices in order. Stops early when
    /// `stop` is set or `work` fails.
    fn par_for<W>(&self, n: usize, stop: &AtomicBool, work: W) -> Result<()>
    where
        W: Fn(usize) -> Result<()> + Sync,
    {
        let err: Mutex<Option<anyhow::Error>> = Mutex::new(None);
        crate::pool::run(n, self.search_threads(), &|i| {
            if stop.load(Ordering::Relaxed) {
                return false;
            }
            if let Err(e) = work(i) {
                err.lock().get_or_insert(e);
                stop.store(true, Ordering::Relaxed);
                return false;
            }
            !stop.load(Ordering::Relaxed)
        });
        match err.into_inner() {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn scan_block<F>(
        &self,
        s: &OpenSegment,
        b: u32,
        tids: Option<&BTreeSet<TraceId>>,
        start_ns: u64,
        end_ns: u64,
        f: &F,
        stop: &AtomicBool,
        stats: &ScanStats,
    ) -> Result<()>
    where
        F: Fn(&TraceId, &TraceView<'_>) -> bool + Sync,
    {
        let Some(info) = s.seg.blocks.get(b as usize) else { return Ok(()) };
        if info.max_ns < start_ns || info.min_ns > end_ns {
            return Ok(());
        }
        let block = s.seg.read_block(&self.cache, &s.key, b)?;
        stats.bytes.fetch_add(info.clen as u64, Ordering::Relaxed);
        for e in &block.dir {
            if stop.load(Ordering::Relaxed) {
                return Ok(());
            }
            if e.end_ns < start_ns || e.start_ns > end_ns {
                continue;
            }
            if let Some(t) = tids
                && !t.contains(&e.trace_id)
            {
                continue;
            }
            let frag = block.fragment(e)?;
            stats.traces.fetch_add(1, Ordering::Relaxed);
            if !f(&e.trace_id, &TraceView::new(&frag)) {
                stop.store(true, Ordering::Relaxed);
                return Ok(());
            }
        }
        Ok(())
    }

    /// Evaluates a search query on this node.
    pub fn search(&self, q: &Query, start_ns: u64, end_ns: u64, limit: usize, spss: usize) -> Result<(Vec<Hit>, ScanStats)> {
        self.stats.searches.fetch_add(1, Ordering::Relaxed);
        let pre = q.prefilter();
        let most_recent = most_recent(q);
        // Hits by trace ID: fragments of one trace in different segments combine.
        let hits: Mutex<BTreeMap<TraceId, Hit>> = Mutex::new(BTreeMap::new());
        let stats = self.scan(pre, start_ns, end_ns, |tid, view| {
            let sets = q.eval_search(view, spss);
            if sets.is_empty() {
                return true;
            }
            let hit = Hit::new(*tid, view.resource_spans, sets);
            let mut h = hits.lock();
            match h.get_mut(tid) {
                Some(prev) => prev.combine(hit),
                None => {
                    h.insert(*tid, hit);
                }
            }
            if !most_recent {
                return h.len() < limit;
            }
            // Scan everything, keeping the newest `limit` traces.
            if h.len() >= limit.saturating_mul(2).max(64) {
                let mut starts: Vec<u64> = h.values().map(|x| x.start_ns).collect();
                starts.sort_unstable_by(|a, b| b.cmp(a));
                let cutoff = starts[limit.saturating_sub(1).min(starts.len() - 1)];
                h.retain(|_, x| x.start_ns >= cutoff);
            }
            true
        })?;
        self.stats.inspected_bytes.fetch_add(stats.bytes.load(Ordering::Relaxed), Ordering::Relaxed);
        Ok((hits.into_inner().into_values().collect(), stats))
    }
}

/// The blocks of one segment that a scan visits, in block order. Blocks
/// outside the scan's window are skipped when visited.
enum Units {
    All(u32),
    Blocks(Vec<u32>),
    Traces(Vec<(u32, BTreeSet<TraceId>)>),
}

impl Units {
    fn len(&self) -> usize {
        match self {
            Units::All(n) => *n as usize,
            Units::Blocks(b) => b.len(),
            Units::Traces(t) => t.len(),
        }
    }

    /// The block of item `k`, and the only traces to visit in it, if limited.
    fn get(&self, k: usize) -> (u32, Option<&BTreeSet<TraceId>>) {
        match self {
            Units::All(_) => (k as u32, None),
            Units::Blocks(b) => (b[k], None),
            Units::Traces(t) => (t[k].0, Some(&t[k].1)),
        }
    }
}

#[derive(Default, Debug)]
pub struct ScanStats {
    pub traces: AtomicU64,
    pub bytes: AtomicU64,
    pub segments: usize,
    /// Whether segments that the store could not open may hold more
    /// matches, read with the scan's snapshot as `find_trace_checked` reads
    /// it.
    pub incomplete: bool,
}

/// One trace that matched a search.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Hit {
    pub trace_id: TraceId,
    pub root_service: String,
    pub root_name: String,
    pub start_ns: u64,
    pub end_ns: u64,
    pub span_sets: Vec<SpanSetOut>,
    /// Span and error counts per service.
    pub service_stats: BTreeMap<String, (u32, u32)>,
}

/// A spanset with its spans resolved to plain values, independent of the trace.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SpanSetOut {
    pub spans: Vec<SpanOut>,
    pub matched: u32,
    pub attributes: Vec<opentelemetry_proto::tonic::common::v1::KeyValue>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SpanOut {
    pub span_id: Vec<u8>,
    pub name: String,
    pub start_ns: u64,
    pub duration_ns: u64,
    pub attributes: Vec<opentelemetry_proto::tonic::common::v1::KeyValue>,
}

impl Hit {
    /// Combines another match of the same trace, from another fragment, as
    /// Tempo's `combineSearchResults` does: root fields fill in when empty, the
    /// earliest start and the longest duration stay, service stats take the
    /// maximum, and of two spansets with the same `by(...)` attributes the one
    /// with more matched spans stays.
    pub fn combine(&mut self, other: Hit) {
        if self.root_service.is_empty() {
            self.root_service = other.root_service;
        }
        if self.root_name.is_empty() {
            self.root_name = other.root_name;
        }
        let duration = self.end_ns.saturating_sub(self.start_ns).max(other.end_ns.saturating_sub(other.start_ns));
        self.start_ns = self.start_ns.min(other.start_ns);
        self.end_ns = self.start_ns.saturating_add(duration);
        for (svc, (spans, errors)) in other.service_stats {
            let e = self.service_stats.entry(svc).or_default();
            e.0 = e.0.max(spans);
            e.1 = e.1.max(errors);
        }
        let identity = |s: &SpanSetOut| -> Vec<opentelemetry_proto::tonic::common::v1::KeyValue> {
            s.attributes.iter().filter(|a| a.key.starts_with("by")).cloned().collect()
        };
        for set in other.span_sets {
            let id = identity(&set);
            match self.span_sets.iter_mut().find(|s| identity(s) == id) {
                Some(s) if set.matched > s.matched => *s = set,
                Some(_) => {}
                None => self.span_sets.push(set),
            }
        }
    }

    pub fn new(trace_id: TraceId, frag: &[opentelemetry_proto::tonic::trace::v1::ResourceSpans], sets: Vec<SpanSet>) -> Hit {
        let sum = otlp::summarize(frag);
        let mut service_stats: BTreeMap<String, (u32, u32)> = BTreeMap::new();
        for rs in frag {
            let svc = otlp::service_name(rs).unwrap_or_default().to_string();
            for ss in &rs.scope_spans {
                for sp in &ss.spans {
                    let e = service_stats.entry(svc.clone()).or_default();
                    e.0 += 1;
                    if segment::status_name(sp) == "error" {
                        e.1 += 1;
                    }
                }
            }
        }
        let span_sets = sets
            .into_iter()
            .map(|set| SpanSetOut {
                matched: set.matched,
                attributes: set.attributes,
                spans: set
                    .spans
                    .into_iter()
                    .filter_map(|m| {
                        let sp = frag.get(m.span.resource)?.scope_spans.get(m.span.scope)?.spans.get(m.span.span)?;
                        Some(SpanOut {
                            span_id: sp.span_id.clone(),
                            name: sp.name.clone(),
                            start_ns: sp.start_time_unix_nano,
                            duration_ns: sp.end_time_unix_nano.saturating_sub(sp.start_time_unix_nano),
                            attributes: m.attributes,
                        })
                    })
                    .collect(),
            })
            .collect();
        Hit {
            trace_id,
            root_service: sum.root_service,
            root_name: sum.root_name,
            start_ns: sum.start_ns,
            end_ns: sum.end_ns,
            span_sets,
            service_stats,
        }
    }
}

/// Whether the WAL replay holds every span of the cut segment `seg`: then
/// its commit did not complete before a crash, and live data writes its
/// traces again. Trace IDs alone do not tell: a trace that received spans
/// after it was cut has records in the WAL, but not those of the cut, which
/// a flushed record covers.
fn replay_holds(seg: &Segment, replayed: &crate::wal::Replayed) -> Result<bool> {
    if !seg.trace_ids()?.iter().all(|t| replayed.contains_key(t)) {
        return Ok(false);
    }
    for blocks in seg.block_streams() {
        for b in blocks {
            for (tid, frag) in seg.block_traces(b)? {
                let Some(records) = replayed.get(&tid) else { return Ok(false) };
                let spans = |f: &Fragment| f.iter().flat_map(|rs| &rs.scope_spans).flat_map(|ss| &ss.spans).map(otlp::span_key).collect::<Vec<_>>();
                let held: HashSet<otlp::SpanKey> = records.iter().flat_map(|(_, f)| spans(f)).collect();
                if !spans(&frag).iter().all(|k| held.contains(k)) {
                    return Ok(false);
                }
            }
        }
    }
    Ok(true)
}

/// Whether a merged segment that the catalog does not list, with inputs
/// `replaces`, holds nothing that live segments do not: some input is not
/// live, so the merge was not left uncommitted with all its inputs in
/// place, and every input is live or covered by a live segment. A merge
/// whose input is neither held the only copy of that input's traces, as
/// one does that an opening with an empty catalog skipped while it was
/// unreadable after its inputs were deleted.
fn superseded_merge(replaces: &[String], live: impl Fn(&str) -> bool, covered: impl Fn(&str) -> bool) -> bool {
    !replaces.iter().all(|r| live(r)) && replaces.iter().all(|r| live(r) || covered(r))
}

/// Whether a search asks for the newest matches, with `with(most_recent=true)`.
/// Tempo otherwise returns any matching traces.
pub fn most_recent(q: &Query) -> bool {
    matches!(q.hint("most_recent"), Some(Literal::Bool(true)))
}

/// Candidate traces in one segment for a prefilter.
#[derive(Debug, Clone)]
pub enum Cand {
    All,
    Blocks(BlockSet),
    Traces(BTreeMap<u32, BTreeSet<TraceId>>),
}

impl Cand {
    fn and(self, o: Cand) -> Cand {
        match (self, o) {
            (Cand::All, x) | (x, Cand::All) => x,
            (Cand::Blocks(a), Cand::Blocks(b)) => Cand::Blocks(a.and(&b)),
            (Cand::Traces(t), Cand::Blocks(b)) | (Cand::Blocks(b), Cand::Traces(t)) => {
                Cand::Traces(t.into_iter().filter(|(k, _)| b.contains(*k)).collect())
            }
            (Cand::Traces(a), Cand::Traces(mut b)) => Cand::Traces(
                a.into_iter()
                    .filter_map(|(k, ta)| {
                        let tb = b.remove(&k)?;
                        let i: BTreeSet<TraceId> = ta.intersection(&tb).copied().collect();
                        (!i.is_empty()).then_some((k, i))
                    })
                    .collect(),
            ),
        }
    }

    fn or(self, o: Cand) -> Cand {
        match (self, o) {
            (Cand::All, _) | (_, Cand::All) => Cand::All,
            (Cand::Blocks(a), Cand::Blocks(b)) => Cand::Blocks(a.or(&b)),
            (Cand::Traces(t), Cand::Blocks(mut b)) | (Cand::Blocks(mut b), Cand::Traces(t)) => {
                for k in t.into_keys() {
                    b.insert(k);
                }
                Cand::Blocks(b)
            }
            (Cand::Traces(mut a), Cand::Traces(b)) => {
                for (k, t) in b {
                    a.entry(k).or_default().extend(t);
                }
                Cand::Traces(a)
            }
        }
    }
}

fn literal_value(l: &Literal) -> Option<IndexValue> {
    match l {
        Literal::Str(s) => Some(IndexValue::Str(s.clone())),
        Literal::Int(i) => Some(IndexValue::Int(*i)),
        _ => None,
    }
}

fn summary_blocks(seg: &Segment, cfg: &IndexConfig, sc: i64, key: &str, value: &IndexValue) -> Result<Option<BlockSet>> {
    if !cfg.summary.iter().any(|(s, k)| *s == sc && k == key) || !seg.summaries_complete {
        return Ok(None);
    }
    match seg.attr_id(sc, key) {
        Some(id) => Ok(Some(seg.blocks_with_value(id, value)?)),
        None => Ok(None),
    }
}

/// Computes the candidate traces of one segment for a prefilter. The result is
/// a superset of the traces in `window` for which the prefilter holds.
pub fn candidates(seg: &Segment, p: &Prefilter, cfg: &IndexConfig, window: (u64, u64)) -> Result<Cand> {
    Ok(match p {
        Prefilter::True => Cand::All,
        Prefilter::And(v) => {
            let mut acc = Cand::All;
            for x in v {
                acc = acc.and(candidates(seg, x, cfg, window)?);
                if matches!(&acc, Cand::Blocks(b) if b.is_empty()) || matches!(&acc, Cand::Traces(t) if t.is_empty()) {
                    break;
                }
            }
            acc
        }
        Prefilter::Or(v) => {
            let mut acc: Option<Cand> = None;
            for x in v {
                let c = candidates(seg, x, cfg, window)?;
                acc = Some(match acc {
                    None => c,
                    Some(a) => a.or(c),
                });
                if matches!(acc, Some(Cand::All)) {
                    break;
                }
            }
            acc.unwrap_or(Cand::Blocks(BlockSet::default()))
        }
        Prefilter::AttrEq { scope: s, key, value } => {
            // An int literal matches only int attributes, as in Tempo's
            // vparquet4 fetch layer, so recording strings and ints suffices.
            let Some(v) = literal_value(value) else { return Ok(Cand::All) };
            let scopes: &[i64] = match s {
                AttrScope::Span => &[scope::SPAN],
                AttrScope::Resource => &[scope::RESOURCE],
                AttrScope::Unscoped => &[scope::SPAN, scope::RESOURCE],
                _ => return Ok(Cand::All),
            };
            if seg.indexed(key) {
                let mut acc = Cand::Traces(BTreeMap::new());
                for sc in scopes {
                    if let Some(id) = seg.attr_id(*sc, key) {
                        acc = acc.or(Cand::Traces(seg.postings(id, &v, window.0, window.1)?));
                    }
                }
                acc
            } else {
                let mut acc = Cand::Blocks(BlockSet::default());
                for sc in scopes {
                    match summary_blocks(seg, cfg, *sc, key, &v)? {
                        Some(b) => acc = acc.or(Cand::Blocks(b)),
                        None => return Ok(Cand::All),
                    }
                }
                acc
            }
        }
        Prefilter::SpanName(n) => summary_blocks(seg, cfg, scope::INTRINSIC, "name", &IndexValue::Str(n.clone()))?.map_or(Cand::All, Cand::Blocks),
        Prefilter::Status(st) => {
            if *st == traceql::StatusCode::Error
                && let Some(b) = seg.error_blocks()
            {
                return Ok(Cand::Blocks(b.clone()));
            }
            let v = match st {
                traceql::StatusCode::Unset => "unset",
                traceql::StatusCode::Ok => "ok",
                traceql::StatusCode::Error => "error",
            };
            summary_blocks(seg, cfg, scope::INTRINSIC, "status", &IndexValue::Str(v.into()))?.map_or(Cand::All, Cand::Blocks)
        }
        Prefilter::Kind(k) => {
            let v = match k {
                traceql::SpanKind::Unspecified => "unspecified",
                traceql::SpanKind::Internal => "internal",
                traceql::SpanKind::Server => "server",
                traceql::SpanKind::Client => "client",
                traceql::SpanKind::Producer => "producer",
                traceql::SpanKind::Consumer => "consumer",
            };
            summary_blocks(seg, cfg, scope::INTRINSIC, "kind", &IndexValue::Str(v.into()))?.map_or(Cand::All, Cand::Blocks)
        }
        Prefilter::SpanDuration { min_ns, max_ns } => Cand::Blocks(
            seg.blocks
                .iter()
                .enumerate()
                .filter(|(_, b)| min_ns.is_none_or(|m| b.max_dur >= m as i64) && max_ns.is_none_or(|m| b.min_dur <= m as i64))
                .map(|(i, _)| i as u32)
                .collect(),
        ),
    })
}
