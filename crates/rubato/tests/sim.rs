//! Deterministic simulation of a rubato cluster. Three to five real nodes
//! (`rubato::open`: Node, Store, Cluster and Membership over one shared data
//! directory) run in one single-threaded tokio runtime on a paused clock,
//! with every source of nondeterminism behind `rubato::rt`: time, tasks,
//! blocking and parallel work, nonces and hash seeds, files, and the network,
//! through an in-memory `Transport` that hands each request to the target
//! node's router. Files live on the real disk or on a simulated one
//! (`sim/disk.rs`, with SQLite on it through `sim/vfs.rs`); disk work runs
//! inline, so simulated time does not advance under it, and the simulated
//! disk's latency passes at the caller's next await.
//!
//! One seed drives clients that push spans to random nodes and read them
//! back, and faults: request latency, slow links, dropped and duplicated
//! requests, one-way and two-way partitions between nodes and between clients
//! and nodes, crashes that keep the disk, clean restarts, clock skew, and
//! pauses past the lease TTL, of a process (SIGSTOP) or of a VM, whose
//! monotonic clock stands still meanwhile. On the simulated disk, machines
//! also crash, losing or tearing the writes they had not fsynced, disks
//! fail for a while with EIO, ENOSPC and latency, and machines lose the
//! volume for a while, as NFS clients whose server stops answering: on a
//! hard mount every access hangs until the volume returns, and on a soft
//! mount every access fails with EIO. A supervisor restarts a
//! node that fenced itself, crashed, failed to start or lost its WAL, as
//! Kubernetes does.
//!
//! Invariants, checked throughout and after the faults heal:
//! - a write a node acknowledged landed in its WAL before a newer epoch of
//!   the directory was claimed (checked at each WAL commit);
//! - each epoch of each directory is held by one process only;
//! - a trace-by-ID answer not marked partial holds every span acknowledged
//!   3 heartbeats before it was asked for, and a search answer not marked
//!   partial holds every such trace, except one that was being handed to its
//!   owner during the search, which docs/architecture.md documents;
//! - no answer holds a span twice;
//! - once faults stop, every node is a member again, and every node returns
//!   every acknowledged span exactly once, by trace ID and in a complete search.
//!
//! A seed's profile may set a WAL sync interval, as production does with
//! `--wal-sync-ms`. A node then acknowledges a write once it is written,
//! before its fsync, checks its lease in memory only after the write, and
//! looks for the next epoch's lease file after each fsync. docs/architecture.md
//! documents what that allows, and the invariants relax exactly that:
//! - a node may acknowledge a write after a newer claim of its directory,
//!   if it ran no longer than the bound below since the harness first saw
//!   the claim; the spans of such a write may be missing from answers;
//! - an acknowledged span may be missing when a node's WAL acknowledged it,
//!   as written by a client or handed over by another node, no longer than
//!   the bound below of the node's run time before its machine crashed,
//!   or within the bound before an fsync of its WAL failed, when the machine
//!   crashes before an opening of the WAL rewrites it.
//!
//! The bound is one interval, plus a slack of 500 ms for wake-ups, plus the
//! time the node's disk was slow from an interval before the write on, as a
//! slow fsync holds up the next. Every other missing span is a violation.
//!
//! The same seed produces the same event log and the same files.
//! `RUBATO_SIM_SEEDS` (default 4) and `RUBATO_SIM_FIRST_SEED` choose seeds,
//! `RUBATO_SIM_JOBS` (default: the number of CPUs) runs that many seeds at
//! once in child processes,
//! `RUBATO_SIM_SECS` sets how long faults last (by default each seed chooses),
//! `RUBATO_SIM_LOG=<path>` writes each seed's event log to
//! `<path>.real.<seed>` or `<path>.simulated.<seed>`, by storage (the replay
//! test writes `<path>.replay.<seed>.a` and `.b`),
//! `RUBATO_SIM_RUST_LOG=<filter>` adds rubato's log events to it, and
//! `RUBATO_SIM_TRACE=1` prints it as it runs.

mod common;
#[path = "sim/disk.rs"]
mod disk;
#[path = "sim/vfs.rs"]
mod vfs;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::task::Waker;
use std::time::Duration;

use anyhow::{Result, anyhow};
use axum::body::{Body, Bytes};
use axum::http::{HeaderMap, Method, Request, StatusCode};
use futures_util::future::BoxFuture;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use parking_lot::{Mutex, MutexGuard};
use prost::Message;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use tokio::time::{Instant, sleep};
use tower::ServiceExt;

use common::{span, tid, trace};
use rubato::cluster::{ClusterConfig, PeerRequest, PeerResponse, PeerUnreachable, Transport};
use rubato::rt::{self, Probe};
use rubato::store::StoreConfig;

const H: Duration = Duration::from_secs(1);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
const CLIENT_TIMEOUT: Duration = Duration::from_secs(10);
/// An answer not marked partial holds every span acknowledged this long
/// before it was asked for: a node's first lease must be observed by the
/// others before they know its directory.
const LAG: Duration = Duration::from_secs(3);
const WALL_BASE_NS: u64 = 1_800_000_000_000_000_000;
/// With a WAL sync interval, a node that runs for this long past its
/// interval, plus the time its disk was slow meanwhile, has fsynced its
/// writes and looked for a newer claim: the harness's slack for the writer's
/// and syncer's wake-ups.
const SYNC_SLACK: Duration = Duration::from_millis(500);

type W = Arc<Mutex<World>>;

/// What the nodes' files live on.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Storage {
    /// A temporary directory on the real disk.
    Real,
    /// The simulated disk, with machine crashes and disk faults.
    Simulated,
}

/// The world lock. The simulation runs on one thread, so a lock that is
/// taken means the harness called into rubato while holding it.
fn lock(w: &W) -> MutexGuard<'_, World> {
    w.try_lock().expect("the world lock is held across a call into rubato")
}

#[derive(Default)]
struct Proc {
    name: String,
    addr: String,
    up: Option<rubato::Running>,
    booting: bool,
    /// Faults that hold it down; the supervisor does not restart it while
    /// any does. A count, so that one fault's end does not end another's.
    holds: u32,
    /// Crashes and shutdowns of its process in progress; the supervisor
    /// does not start the next process before they end, as Kubernetes runs
    /// one pod per StatefulSet ordinal.
    stopping: u32,
    tasks: Vec<tokio::task::AbortHandle>,
    /// Paused, as a process or as a VM, since this instant.
    paused_at: Option<Instant>,
    /// How long it was paused before, over all its incarnations.
    paused_for: Duration,
    /// A paused VM: its monotonic clock stood still since this instant.
    vm_paused: Option<Instant>,
    /// How far its monotonic clock is behind, from earlier VM pauses.
    lag: Duration,
    waiters: Vec<Waker>,
    skew_ns: i64,
    incarnation: u64,
    /// The lease instance of the current incarnation, once known.
    instance: Option<u64>,
    /// With a WAL sync interval, the spans its WAL acknowledged lately: when,
    /// by the time it ran, when, by the simulation's clock, and in which node
    /// directory, whose `wal` subdirectory the WAL probes name.
    appended: VecDeque<(Duration, Instant, PathBuf, Vec<u64>)>,
    /// Spans whose WAL records a failed fsync covered, by WAL directory: not
    /// durable until an opening of that WAL rewrites them.
    unsynced: BTreeMap<PathBuf, BTreeSet<u64>>,
}

impl Proc {
    /// Ends a pause, as a process or as a VM.
    fn resume(&mut self) {
        if let Some(at) = self.paused_at.take() {
            self.paused_for += Instant::now() - at;
        }
        if let Some(at) = self.vm_paused.take() {
            self.lag += Instant::now() - at;
        }
    }
}

/// What the harness saw at a WAL write: the epoch the writer held, the
/// newer epoch that existed, if any, and how long the writer had run since
/// that epoch was first seen.
struct WalWrite {
    mine: Option<u64>,
    newer: Option<u64>,
    late: Duration,
}

struct World {
    seed: u64,
    profile: Profile,
    disk: Option<disk::SimDisk>,
    rng: StdRng,
    start: Instant,
    data: PathBuf,
    log: Vec<String>,
    trace: bool,
    /// Index 0 stands for the clients and the harness.
    procs: Vec<Proc>,
    /// Advertised address to process and incarnation, with its router once
    /// it serves. A connection to an address without an entry is refused.
    routers: BTreeMap<String, (usize, u64, Option<axum::Router>)>,
    /// Directed links that drop every message, (from, to), with how many
    /// partitions cut each.
    blocked: BTreeMap<(usize, usize), u32>,
    /// Counts network and per-machine disk fault settings, so that the end
    /// of one does not undo a later one.
    net_gen: u64,
    disk_gen: BTreeMap<usize, u64>,
    drop_p: f64,
    dup_p: f64,
    slow_p: f64,
    /// WAL writes awaiting their check.
    pending: BTreeMap<(usize, PathBuf), WalWrite>,
    /// When each epoch of each directory was first seen, and how long each
    /// process had run by then.
    claims: BTreeMap<(String, u64), (Instant, Vec<Duration>)>,
    /// Periods in which a process's disk was slow; those of one process do
    /// not overlap.
    // TODO: COUNT A SLOW PERIOD BY HOW MUCH IT DELAYS AN FSYNC CYCLE RATHER THAN
    // BY ITS LENGTH: A DISK SLOWED BY 5 MS EXCUSES AS MUCH AS ONE SLOWED BY 500 MS.
    slow: Vec<(usize, Instant, Instant)>,
    /// Acknowledged spans that a WAL sync interval allows to be lost, with why.
    lost_ok: BTreeSet<u64>,
    /// Writes acknowledged after a newer claim, within the sync interval.
    late_acks: u64,
    /// Which process instance each epoch of each directory belongs to.
    lease_owner: BTreeMap<(String, u64), u64>,
    violations: Vec<String>,
    /// Acknowledged span IDs by trace, with when they were acknowledged.
    acked: BTreeMap<u64, BTreeMap<u64, Instant>>,
    next_trace: u64,
    next_span: u64,
    /// When each trace last left a node's live data for its owner.
    forwarded: BTreeMap<[u8; 16], Instant>,
    commits: u64,
}

/// The settings of one seed, drawn from a generator of their own so that the
/// seed's events follow from them (swarm testing): which fault kinds occur,
/// how densely, how often nodes cut segments, for how long faults last, and
/// the WAL sync interval, if any (`--wal-sync-ms`, which production sets).
#[derive(Clone, Debug)]
struct Profile {
    kinds: Vec<u32>,
    pace: f64,
    cut: Duration,
    fault_time: Duration,
    wal_sync: Option<Duration>,
}

impl Profile {
    fn new(seed: u64, storage: Storage) -> Profile {
        let mut r = StdRng::seed_from_u64(seed ^ 0x5741_524d_5741_524d);
        let all = if storage == Storage::Simulated { 14 } else { 9 };
        let mut kinds: Vec<u32> = (0..all).filter(|_| r.random_bool(0.6)).collect();
        if kinds.is_empty() {
            kinds.push(r.random_range(0..all));
        }
        Profile {
            kinds,
            pace: [0.3, 1.0, 1.0, 2.5][r.random_range(0..4)],
            cut: Duration::from_millis([100, 200, 200, 1000][r.random_range(0..4)]),
            fault_time: Duration::from_secs([30, 60, 120, 120, 240][r.random_range(0..5)]),
            wal_sync: [None, None, Some(Duration::from_secs(1)), Some(Duration::from_millis(100))][r.random_range(0..4)],
        }
    }
}

impl World {
    fn t(&self) -> f64 {
        Instant::now().duration_since(self.start).as_secs_f64()
    }

    fn note(&mut self, s: String) {
        let line = format!("{:9.3} {s}", self.t());
        if self.trace {
            eprintln!("[{}] {line}", self.seed);
        }
        self.log.push(line);
    }

    fn violation(&mut self, s: String) {
        self.note(format!("VIOLATION {s}"));
        self.violations.push(format!("t={:.3} {s}", self.t()));
    }

    fn latency(&mut self) -> Duration {
        if self.rng.random_bool(self.slow_p) {
            Duration::from_millis(self.rng.random_range(50..800))
        } else {
            Duration::from_micros(self.rng.random_range(100..3000))
        }
    }

    fn lost(&mut self, from: usize, to: usize) -> bool {
        self.blocked.contains_key(&(from, to)) || self.rng.random_bool(self.drop_p)
    }

    fn nodes(&self) -> std::ops::Range<usize> {
        1..self.procs.len()
    }

    /// Whether process `slot` died at a disk access: it answers nothing and
    /// sends nothing more, although the supervisor has not reaped it yet.
    fn dead(&self, slot: usize) -> bool {
        slot != 0 && self.disk.as_ref().is_some_and(|d| d.0.lock().dead.contains(&(slot as u32)))
    }

    /// How long process `slot` has run, not counting its pauses.
    fn run_clock(&self, slot: usize) -> Duration {
        let p = &self.procs[slot];
        let now = Instant::now();
        let paused = p.paused_for + p.paused_at.map_or(Duration::ZERO, |at| now - at);
        (now - self.start).saturating_sub(paused)
    }

    /// How long a WAL with a sync interval may keep a write of process
    /// `slot` made at `from` unsynced, or acknowledge writes after a newer
    /// claim, as of now, in the time the process runs: one interval plus the
    /// harness's slack and the time its disk was slow meanwhile, since a slow
    /// fsync holds up the next. `None` without a sync interval.
    fn sync_bound(&self, slot: usize, from: Instant) -> Option<Duration> {
        let interval = self.profile.wal_sync?;
        let now = Instant::now();
        let slow: Duration = self
            .slow
            .iter()
            .filter(|(s, ..)| *s == slot)
            .map(|(_, a, b)| (*b).min(now).saturating_duration_since((*a).max(from.checked_sub(interval).unwrap_or(from))))
            .sum();
        Some(interval + SYNC_SLACK + slow)
    }

    /// Records the first sight of epoch `epoch` of directory `dir`.
    fn saw_claim(&mut self, dir: &str, epoch: u64) {
        if !self.claims.contains_key(&(dir.to_string(), epoch)) {
            let runs = self.nodes().map(|s| self.run_clock(s)).collect();
            self.claims.insert((dir.to_string(), epoch), (Instant::now(), runs));
        }
    }

    /// The epoch of node directory `ndir` that process `node` holds, and a
    /// newer epoch of it, if one exists.
    fn epochs(&mut self, node: usize, ndir: &Path) -> (Option<u64>, Option<u64>) {
        let all = leases(ndir);
        let instance = match self.procs[node].instance {
            Some(i) => Some(i),
            // The current incarnation claimed the newest epoch of its
            // own directory that names it as holder.
            None => {
                let own = self.data.join("nodes").join(&self.procs[node].name);
                let i = leases(&own).into_iter().rev().find(|(_, h, _)| *h == self.procs[node].name).map(|l| l.2);
                self.procs[node].instance = i;
                i
            }
        };
        let mine = all.iter().filter(|l| Some(l.2) == instance).map(|l| l.0).max();
        let newer = mine.and_then(|m| all.iter().map(|l| l.0).find(|e| *e > m));
        (mine, newer)
    }
}

/// The span IDs in a fragment.
fn span_ids(f: &rubato::otlp::Fragment) -> Vec<u64> {
    f.iter().flat_map(|rs| &rs.scope_spans).flat_map(|ss| &ss.spans).map(|sp| u64::from_be_bytes(sp.span_id[..].try_into().unwrap_or_default())).collect()
}

/// The name of the node directory a WAL or store directory belongs to.
fn dir_name(dir: &Path) -> String {
    let d = if dir.ends_with("wal") { dir.parent().unwrap_or(dir) } else { dir };
    d.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default()
}

/// The lease files of a node directory: epoch, holder and instance. Read as
/// the harness, whose disk access has no faults.
fn leases(dir: &Path) -> Vec<(u64, String, u64)> {
    let Ok(rd) = rt::as_node(0, || rt::fs::read_dir(dir)) else { return vec![] };
    let mut out = Vec::new();
    for e in rd.flatten() {
        let name = e.file_name();
        let Some(epoch) = name.to_str().and_then(|n| n.strip_prefix("lease.")).and_then(|n| n.parse().ok()) else { continue };
        if let Ok(Some(l)) = rt::as_node(0, || rubato::membership::read_lease_file(&e.path())) {
            out.push((epoch, l.holder, l.instance));
        }
    }
    out.sort();
    out
}

struct Hooks {
    w: W,
    disk: Option<Rc<dyn rt::fs::Disk>>,
}

impl rt::Sim for Hooks {
    fn disk(&self) -> Option<Rc<dyn rt::fs::Disk>> {
        self.disk.clone()
    }

    fn io_debt(&self, node: u32) -> Duration {
        let disk = lock(&self.w).disk.clone();
        disk.map_or(Duration::ZERO, |d| {
            let mut fs = d.0.lock();
            let owed = fs.debt.remove(&node).unwrap_or_default();
            // Each task of a machine that lost the volume on a hard mount waits
            // until it returns, not only the first to take the debt.
            if fs.hangs(node) { owed.max(Duration::from_secs(3600)) } else { owed }
        })
    }

    fn disk_slow(&self, node: u32) -> bool {
        let disk = lock(&self.w).disk.clone();
        disk.is_some_and(|d| {
            let fs = d.0.lock();
            fs.hangs(node) || fs.faults.get(&node).is_some_and(|f| f.slow.is_some())
        })
    }

    fn wall_ns(&self, node: u32) -> u64 {
        let w = lock(&self.w);
        let base = WALL_BASE_NS + Instant::now().duration_since(w.start).as_nanos() as u64;
        base.saturating_add_signed(w.procs.get(node as usize).map_or(0, |p| p.skew_ns))
    }

    fn clock_lag(&self, node: u32) -> Duration {
        lock(&self.w).procs.get(node as usize).map_or(Duration::ZERO, |p| p.lag)
    }

    fn random(&self) -> u64 {
        lock(&self.w).rng.random()
    }

    fn spawned(&self, node: u32, task: tokio::task::AbortHandle) {
        let mut w = lock(&self.w);
        let tasks = &mut w.procs[node as usize].tasks;
        if tasks.len() % 512 == 511 {
            tasks.retain(|t| !t.is_finished());
        }
        tasks.push(task);
    }

    fn paused(&self, node: u32, waker: &Waker) -> bool {
        let mut w = lock(&self.w);
        let p = &mut w.procs[node as usize];
        if p.paused_at.is_some() {
            p.waiters.push(waker.clone());
        }
        p.paused_at.is_some()
    }

    fn probe(&self, node: u32, p: Probe<'_>) {
        let mut w = lock(&self.w);
        let node = node as usize;
        match p {
            Probe::WalWrite { dir } => {
                let ndir = dir.parent().expect("a WAL directory is in a node directory");
                let (mine, newer) = w.epochs(node, ndir);
                let d = dir_name(dir);
                let mut late = Duration::ZERO;
                if let Some(n) = newer {
                    w.saw_claim(&d, n);
                    late = w.run_clock(node).saturating_sub(w.claims[&(d, n)].1[node - 1]);
                }
                w.pending.insert((node, dir.to_path_buf()), WalWrite { mine, newer, late });
            }
            Probe::WalAcked { dir } => {
                let Some(WalWrite { mine, newer, late }) = w.pending.remove(&(node, dir.to_path_buf())) else { return };
                let d = dir_name(dir);
                let who = w.procs[node].name.clone();
                match (mine, newer) {
                    (None, _) => w.violation(format!("{who} acknowledged a write to {d} without holding an epoch of it")),
                    (Some(e), Some(n)) => {
                        // With a sync interval, the check after a write runs in
                        // memory, and the syncer looks for a newer claim after
                        // each fsync.
                        let claimed = w.claims[&(d.clone(), n)].0;
                        match w.sync_bound(node, claimed) {
                            Some(bound) if late <= bound => {
                                w.late_acks += 1;
                                w.note(format!("{who} acknowledged a write to {d} under epoch {e}, {late:?} of its run time after epoch {n} was claimed, within {bound:?}"));
                            }
                            bound => w.violation(format!("{who} acknowledged a write to {d} under epoch {e}, {late:?} of its run time after epoch {n} was claimed (allowed: {bound:?})")),
                        }
                    }
                    _ => w.commits += 1,
                }
            }
            Probe::Appended { dir, fragments } => {
                if w.profile.wal_sync.is_none() {
                    return;
                }
                let spans: Vec<u64> = fragments.iter().flat_map(span_ids).collect();
                let (run, now) = (w.run_clock(node), Instant::now());
                let p = &mut w.procs[node];
                while p.appended.front().is_some_and(|a| now - a.1 > Duration::from_secs(300)) {
                    p.appended.pop_front();
                }
                p.appended.push_back((run, now, dir.to_path_buf(), spans.clone()));
                // Acknowledged after a newer claim: the new holder may not
                // replay them. The WAL commit's check bounds how late.
                if let (Some(_), Some(n)) = w.epochs(node, dir) {
                    let why = format!("{} acknowledged it after epoch {n} of {} was claimed", w.procs[node].name, dir_name(dir));
                    w.note(format!("spans {spans:?}: {why}; they may be lost"));
                    w.lost_ok.extend(spans);
                }
            }
            Probe::WalSyncFailed { dir } => {
                // The records this WAL acknowledged since the last fsync that
                // succeeded, within the sync bound as for a machine crash.
                let run = w.run_clock(node);
                let marked: Vec<u64> = w.procs[node]
                    .appended
                    .iter()
                    .filter(|(r, at, d, _)| Some(d.as_path()) == dir.parent() && w.sync_bound(node, *at).is_some_and(|b| run.saturating_sub(*r) <= b))
                    .flat_map(|(.., spans)| spans.iter().copied())
                    .collect();
                let name = w.procs[node].name.clone();
                w.note(format!("spans {marked:?}: an fsync of {name}'s WAL of {} failed after acknowledging them; a machine crash before a rewrite may lose them", dir_name(dir)));
                w.procs[node].unsynced.entry(dir.to_path_buf()).or_default().extend(marked);
            }
            Probe::WalRewritten { dir } => {
                w.procs[node].unsynced.remove(dir);
            }
            Probe::Forwarded { traces } => {
                let now = Instant::now();
                for t in traces {
                    w.forwarded.insert(*t, now);
                }
                let ids: Vec<u64> = traces.iter().map(|t| u64::from_be_bytes(t[8..].try_into().expect("16-byte trace ID"))).collect();
                let name = w.procs[node].name.clone();
                w.note(format!("{name} handed traces {ids:?} to their owners"));
            }
        }
    }
}

/// One HTTP request as the simulated network carries it.
#[derive(Clone)]
struct Req {
    method: Method,
    uri: String,
    body: Bytes,
}

type Answer = (StatusCode, HeaderMap, Bytes);

/// Runs a request on process `dst`, as a task of it.
fn deliver(dst: usize, router: axum::Router, req: Req) -> tokio::task::JoinHandle<Answer> {
    rt::as_node(dst as u32, || {
        rt::spawn(async move {
            let b = Request::builder().method(req.method).uri(req.uri);
            let resp = router.oneshot(b.body(Body::from(req.body)).expect("request")).await.expect("routers are infallible");
            let (parts, body) = resp.into_parts();
            (parts.status, parts.headers, axum::body::to_bytes(body, usize::MAX).await.unwrap_or_default())
        })
    })
}

/// Sends a request from process `src` to `addr` over the simulated network.
/// A lost message never arrives; the caller's timeout ends the wait. A
/// process that died at a disk access neither sends nor answers: a request
/// from it or to it fails at once, as for a peer that cannot be reached.
async fn call(w: &W, src: usize, addr: &str, req: Req) -> Result<Answer> {
    let (target, lat, lost) = {
        let mut w = lock(w);
        if w.dead(src) {
            return Err(PeerUnreachable.into());
        }
        let target = w.routers.get(addr).map(|r| (r.0, r.1));
        let lat = w.latency();
        let lost = target.is_some_and(|(dst, _)| w.lost(src, dst));
        (target, lat, lost)
    };
    sleep(lat).await;
    let Some((dst, inc)) = target else { return Err(PeerUnreachable.into()) };
    let dead = |w: &W| {
        let wl = lock(w);
        wl.dead(src) || wl.dead(dst)
    };
    if dead(w) {
        return Err(PeerUnreachable.into());
    }
    if lost {
        std::future::pending::<()>().await;
    }
    // A node that is still opening has its port bound but serves nothing.
    let router = loop {
        if dead(w) {
            return Err(PeerUnreachable.into());
        }
        match lock(w).routers.get(addr) {
            Some((_, i, Some(r))) if *i == inc => break r.clone(),
            Some((_, i, None)) if *i == inc => {}
            _ => return Err(anyhow!("connection reset by peer")),
        }
        sleep(Duration::from_millis(10)).await;
    };
    let dup = {
        let mut w = lock(w);
        let p = w.dup_p;
        w.rng.random_bool(p).then(|| w.latency())
    };
    if let Some(d) = dup {
        let (r2, req2) = (router.clone(), req.clone());
        rt::as_node(dst as u32, || {
            let wd = w.clone();
            rt::spawn(async move {
                sleep(d).await;
                if !lock(&wd).dead(dst) {
                    let _ = deliver(dst, r2, req2).await;
                }
            })
        });
    }
    let answer = deliver(dst, router, req).await.map_err(|_| anyhow!("connection reset by peer"))?;
    // A process that died while it handled the request sends no answer.
    if dead(w) {
        return Err(PeerUnreachable.into());
    }
    let (lat, lost) = {
        let mut w = lock(w);
        (w.latency(), w.lost(dst, src))
    };
    if lost {
        std::future::pending::<()>().await;
    }
    sleep(lat).await;
    if dead(w) {
        return Err(PeerUnreachable.into());
    }
    Ok(answer)
}

struct SimTransport {
    w: W,
}

impl Transport for SimTransport {
    fn send(&self, addr: &str, req: PeerRequest) -> BoxFuture<'static, Result<PeerResponse>> {
        let src = rt::current_node() as usize;
        let (w, addr) = (self.w.clone(), addr.to_string());
        let timeout = req.timeout.unwrap_or(REQUEST_TIMEOUT);
        let req = Req { method: req.method, uri: req.path, body: req.body };
        Box::pin(async move {
            match tokio::time::timeout(timeout, call(&w, src, &addr, req)).await {
                Ok(r) => r.map(|(status, headers, body)| PeerResponse { status, headers, body }),
                Err(_) => Err(anyhow!("no answer within {timeout:?}")),
            }
        })
    }
}

/// Pushes spans `spans` of trace `t` of service `svc` through process `slot`.
async fn post_spans(w: &W, slot: usize, svc: &'static str, t: u64, spans: &[u64]) -> Result<Answer> {
    let specs: Vec<_> = spans.iter().map(|s| span(svc, *s, None, "op")).collect();
    let body = ExportTraceServiceRequest { resource_spans: trace(tid(t), rt::wall_ns(), &specs) }.encode_to_vec();
    client(w, slot, Req { method: Method::POST, uri: "/v1/traces".into(), body: body.into() }).await
}

/// A client request to process `slot`.
async fn client(w: &W, slot: usize, req: Req) -> Result<Answer> {
    let addr = lock(w).procs[slot].addr.clone();
    tokio::time::timeout(CLIENT_TIMEOUT, call(w, 0, &addr, req)).await.map_err(|_| anyhow!("client timeout"))?
}

fn store_config(data: &Path, name: &str, cut: Duration, wal_sync: Option<Duration>) -> StoreConfig {
    let mut c = StoreConfig {
        dir: data.join("nodes").join(name),
        idle: Duration::from_secs(2),
        max_age: Duration::from_secs(30),
        cut_interval: cut,
        cut_part_bytes: 4096,
        // As in production. On the real disk, a simulation skips the
        // fsyncs themselves (see `rubato::rt::fs`).
        fsync: true,
        wal_sync_interval: wal_sync,
        search_threads: 2,
        delete_grace: Duration::from_secs(20),
        disk_reserve_bytes: 1 << 20,
        scratch_dir: data.join("scratch").join(name),
        // SQLite's default VFS, which a simulated disk replaces.
        sqlite_vfs: None,
        ..Default::default()
    };
    c.compaction.windows = vec![Duration::from_secs(20), Duration::from_secs(120)];
    c.compaction.interval = Duration::from_secs(5);
    c.compaction.pass_bytes = 256 << 10;
    c
}

/// The configuration of node `name` on data directory `data`, listening on `addr`.
fn server_config(data: &Path, name: &str, addr: &str, store: StoreConfig) -> rubato::ServerConfig {
    let cluster = Some(ClusterConfig { heartbeat: H, advertise: String::new(), request_timeout: REQUEST_TIMEOUT });
    rubato::ServerConfig { data: data.into(), node: name.into(), http: addr.parse().unwrap(), grpc: addr.parse().unwrap(), store, cluster, tee: None }
}

/// Opens process 1's store directly, without a server.
fn open_store(cfg: StoreConfig) -> tokio::task::JoinHandle<Result<Arc<rubato::store::Store>>> {
    rt::as_node(1, || rt::spawn(async move { rubato::store::Store::open_gated(cfg, None) }))
}

/// Pushes trace `t` of three spans with 4 KiB of values each, mostly span
/// data in a segment as in production, then waits 200 ms.
async fn push_payload(w: &W, store: &rubato::store::Store, t: u64) -> Result<()> {
    let mut r = StdRng::seed_from_u64(lock(w).rng.random());
    let specs: Vec<_> = (0..3)
        .map(|k| {
            let mut s = span("svc", t * 3 + k, None, "op");
            let v: String = (0..4096).map(|_| char::from(b'a' + r.random_range(0..26u8))).collect();
            s.attrs.push(common::kv("payload", common::s(&v)));
            s
        })
        .collect();
    let r = store.push(vec![rubato::otlp::SplitTrace::from_fragment(tid(t), trace(tid(t), rt::wall_ns(), &specs))]).await;
    sleep(Duration::from_millis(200)).await;
    r
}

/// Starts process `slot`, as its supervisor would.
async fn boot(w: W, slot: usize) {
    let (cfg, http, inc) = {
        let mut wl = lock(&w);
        let data = wl.data.clone();
        // A new process: one that died at a disk access is gone.
        if let Some(d) = &wl.disk {
            d.0.lock().dead.remove(&(slot as u32));
        }
        let p = &mut wl.procs[slot];
        p.incarnation += 1;
        p.instance = None;
        p.booting = true;
        let (name, addr, inc) = (p.name.clone(), p.addr.clone(), p.incarnation);
        wl.routers.insert(addr.clone(), (slot, inc, None));
        wl.note(format!("{name} starts (incarnation {inc})"));
        let cfg = server_config(&data, &name, &addr, store_config(&data, &name, wl.profile.cut, wl.profile.wal_sync));
        (cfg, addr.parse::<SocketAddr>().unwrap(), inc)
    };
    let transport = Arc::new(SimTransport { w: w.clone() });
    let opening = rt::as_node(slot as u32, || rt::spawn(rubato::open(cfg, http, http, Some(transport))));
    let r = opening.await;
    let failed = {
        let mut wl = lock(&w);
        let p = &mut wl.procs[slot];
        if p.incarnation != inc {
            return;
        }
        p.booting = false;
        let name = p.name.clone();
        match r {
            Ok(Ok(running)) => {
                let router = rubato::api::router(running.node.clone());
                p.up = Some(running);
                let addr = p.addr.clone();
                wl.routers.insert(addr, (slot, inc, Some(router)));
                wl.note(format!("{name} serves"));
                false
            }
            Ok(Err(e)) => {
                wl.note(format!("{name} failed to start: {e:#}"));
                true
            }
            Err(_) => false,
        }
    };
    if failed {
        // The process exits, with the tasks it started.
        crash(&w, slot, "exits").await;
    }
}

/// Ends process `slot` at once: its tasks stop and its memory is dropped;
/// its files stay as they are.
async fn crash(w: &W, slot: usize, why: &str) {
    let (tasks, running) = {
        let mut wl = lock(w);
        let addr = wl.procs[slot].addr.clone();
        wl.routers.remove(&addr);
        wl.pending.retain(|(n, _), _| *n != slot);
        let p = &mut wl.procs[slot];
        p.stopping += 1;
        p.resume();
        p.booting = false;
        p.incarnation += 1;
        let out = (std::mem::take(&mut p.tasks), p.up.take());
        let name = p.name.clone();
        wl.note(format!("{name} {why}"));
        out
    };
    for t in &tasks {
        t.abort();
    }
    // Its memory goes as that process, which is dead: a killed process
    // writes nothing more, such as the checkpoint SQLite runs when it closes
    // a connection, so the next start recovers what it left.
    let disk = lock(w).disk.clone();
    let was_dead = disk.as_ref().is_some_and(|d| !d.0.lock().dead.insert(slot as u32));
    rt::as_node(slot as u32, || drop(running));
    while tasks.iter().any(|t| !t.is_finished()) {
        tokio::task::yield_now().await;
    }
    // The kernel closes the ended process's files, and an NFS client writes
    // back and commits a file's dirty pages when it is closed. A machine
    // crash resolves them first instead.
    if let Some(d) = disk {
        let mut d = d.0.lock();
        d.process_ended(slot as u32);
        if !was_dead {
            d.dead.remove(&(slot as u32));
        }
    }
    lock(w).procs[slot].stopping -= 1;
}

/// Stops process `slot` as SIGTERM does: it writes its live traces to
/// segments and releases its leases, then exits.
async fn shut_down(w: &W, slot: usize) {
    let running = {
        let mut wl = lock(w);
        let name = wl.procs[slot].name.clone();
        wl.note(format!("{name} shuts down"));
        wl.procs[slot].up.take()
    };
    let Some(running) = running else { return };
    lock(w).procs[slot].stopping += 1;
    let r = rt::as_node(slot as u32, || rt::spawn(running.shutdown())).await;
    let msg = match r {
        Ok(Ok(())) => "shut down cleanly".to_string(),
        Ok(Err(e)) => format!("shut down with an error: {e:#}"),
        Err(_) => "was stopped during its shutdown".to_string(),
    };
    crash(w, slot, &msg).await;
    lock(w).procs[slot].stopping -= 1;
}

/// Pauses or resumes process `slot`, as SIGSTOP and SIGCONT do, or with
/// `vm`, as a paused VM, whose monotonic clock stands still meanwhile.
fn set_paused(w: &W, slot: usize, paused: bool, vm: bool) {
    let waiters = {
        let mut wl = lock(w);
        let p = &mut wl.procs[slot];
        if paused {
            p.paused_at.get_or_insert_with(Instant::now);
            if vm {
                p.vm_paused = Some(Instant::now());
            }
        } else {
            p.resume();
        }
        let name = p.name.clone();
        let waiters = std::mem::take(&mut p.waiters);
        let what = match (paused, vm) {
            (true, true) => "pauses as a VM",
            (true, false) => "pauses",
            (false, _) => "resumes",
        };
        wl.note(format!("{name} {what}"));
        waiters
    };
    for wk in waiters {
        wk.wake();
    }
}

/// Restarts processes that exited, and checks the lease files four times a
/// second, which also dates new claims that closely.
async fn supervise(w: W) {
    loop {
        sleep(Duration::from_millis(250)).await;
        let slots: Vec<usize> = lock(&w).nodes().collect();
        for slot in slots {
            let (exit, boot_it) = {
                let wl = lock(&w);
                let p = &wl.procs[slot];
                // Also while it starts: a process that died is gone.
                let died = (p.up.is_some() || p.booting) && wl.disk.as_ref().is_some_and(|d| d.0.lock().dead.contains(&(slot as u32)));
                let exit = if died { Some("dies at a disk access") } else { None }.or_else(|| p.up.as_ref().and_then(|r| {
                    if r.node.cluster.as_ref().is_some_and(|c| c.is_fenced()) {
                        Some("exits: fenced")
                    } else if r.node.local_stores().1.iter().any(|s| s.wal_broken()) {
                        Some("is restarted: its WAL failed")
                    } else {
                        None
                    }
                }));
                (exit, p.up.is_none() && !p.booting && p.holds == 0 && p.stopping == 0 && p.paused_at.is_none())
            };
            if let Some(why) = exit {
                crash(&w, slot, why).await;
            } else if boot_it {
                rt::spawn(boot(w.clone(), slot));
            }
        }
        check_leases(&w);
    }
}

/// Each epoch of each directory has one holder process for good. Also
/// notes when each epoch is first seen.
fn check_leases(w: &W) {
    let mut wl = lock(w);
    let names: Vec<String> = wl.procs[1..].iter().map(|p| p.name.clone()).collect();
    for name in names {
        for (epoch, _, instance) in leases(&wl.data.join("nodes").join(&name)) {
            wl.saw_claim(&name, epoch);
            match wl.lease_owner.get(&(name.clone(), epoch)) {
                Some(i) if *i != instance => {
                    let i = *i;
                    wl.violation(format!("epoch {epoch} of {name} changed holder from instance {i:x} to {instance:x}"));
                }
                Some(_) => {}
                None => {
                    wl.lease_owner.insert((name.clone(), epoch), instance);
                }
            }
        }
    }
}

/// Pushes spans to random nodes and records the acknowledged ones.
async fn writer(w: W, id: usize) {
    loop {
        let (slot, t, spans) = {
            let mut g = lock(&w);
            let wl = &mut *g;
            let slot = wl.rng.random_range(1..wl.procs.len());
            // Mostly new traces; some get more spans through other nodes.
            let t = if wl.next_trace == 0 || wl.rng.random_bool(0.7) {
                wl.next_trace += 1;
                wl.next_trace
            } else {
                let lo = wl.next_trace.saturating_sub(40).max(1);
                wl.rng.random_range(lo..=wl.next_trace)
            };
            let n = wl.rng.random_range(1..4);
            let spans: Vec<u64> = (0..n)
                .map(|_| {
                    wl.next_span += 1;
                    wl.next_span
                })
                .collect();
            (slot, t, spans)
        };
        let r = post_spans(&w, slot, ["api", "db", "web"][id % 3], t, &spans).await;
        {
            let mut wl = lock(&w);
            let name = wl.procs[slot].name.clone();
            match r {
                Ok((StatusCode::OK, _, _)) => {
                    let now = Instant::now();
                    let a = wl.acked.entry(t).or_default();
                    for s in &spans {
                        a.insert(*s, now);
                    }
                    wl.note(format!("w{id} {name} acked trace {t} spans {spans:?}"));
                }
                Ok((status, _, _)) => wl.note(format!("w{id} {name} refused trace {t}: {status}")),
                Err(e) => wl.note(format!("w{id} {name} push of trace {t} failed: {e:#}")),
            }
        }
        let pause = lock(&w).rng.random_range(20..300);
        sleep(Duration::from_millis(pause)).await;
    }
}

/// Span IDs of a trace-by-ID answer, and whether it is marked partial.
fn trace_answer(body: &[u8]) -> (Vec<u64>, bool) {
    let v: serde_json::Value = serde_json::from_slice(body).unwrap_or_default();
    let partial = v["status"] == "PARTIAL";
    let ids = common::span_ids_v2(&v)
        .iter()
        .map(|b| {
            use base64::Engine;
            let raw = base64::engine::general_purpose::STANDARD.decode(b).expect("span ID in base64");
            u64::from_be_bytes(raw.try_into().expect("8-byte span ID"))
        })
        .collect();
    (ids, partial)
}

/// The nodes that serve now, by name, so that the harness can call into them
/// after it releases the world lock.
fn up_nodes(w: &World) -> Vec<(String, Arc<rubato::node::Node>)> {
    w.procs[1..].iter().filter_map(|p| p.up.as_ref().map(|r| (p.name.clone(), r.node.clone()))).collect()
}

/// What node `name` sees of the cluster, for diagnosing a violation.
fn cluster_view(nodes: &[(String, Arc<rubato::node::Node>)], name: &str) -> String {
    let Some(c) = nodes.iter().find(|(n, _)| n == name).and_then(|(_, node)| node.cluster.clone()) else { return String::new() };
    let members: Vec<String> = c.members().into_iter().map(|m| m.name).collect();
    // Ages rather than instants, which differ between processes.
    let now = Instant::now();
    let dirs: Vec<String> = c
        .membership
        .directories()
        .into_iter()
        .map(|d| format!("{} held by {:?}, complete {}, changed {:?} ago", d.name, d.holder, d.complete, now.saturating_duration_since(d.changed)))
        .collect();
    format!("members {members:?}, directories {dirs:?}")
}

/// Looks a trace up through process `slot`. Returns the problems found.
async fn check_trace(w: &W, slot: usize, t: u64, strict: bool) -> Vec<String> {
    let asked = Instant::now();
    let r = client(w, slot, Req { method: Method::GET, uri: format!("/api/v2/traces/{}", hex::encode(tid(t))), body: Bytes::new() }).await;
    // Calls into rubato happen without the world lock: one that reads the
    // clock takes it.
    let (name, nodes) = {
        let wl = lock(w);
        (wl.procs[slot].name.clone(), up_nodes(&wl))
    };
    let mut problems = Vec::new();
    let (ids, partial) = match &r {
        Ok((StatusCode::OK, _, body)) => trace_answer(body),
        Ok((StatusCode::NOT_FOUND, _, _)) => (vec![], false),
        other => {
            let msg = match other {
                Ok((s, _, _)) => s.to_string(),
                Err(e) => format!("{e:#}"),
            };
            if strict {
                problems.push(format!("trace {t} through {name}: {msg}"));
            }
            lock(w).note(format!("{name} trace {t}: {msg}"));
            return problems;
        }
    };
    let unique: BTreeSet<u64> = ids.iter().copied().collect();
    if unique.len() != ids.len() {
        problems.push(format!("trace {t} through {name} holds a span twice: {ids:?}"));
    }
    if strict && partial {
        problems.push(format!("trace {t} through {name} is partial after healing"));
    }
    if !partial {
        let due = asked.checked_sub(LAG);
        let missing: Vec<u64> = {
            let wl = lock(w);
            wl.acked.get(&t).map_or(vec![], |a| {
                a.iter().filter(|(s, at)| (strict || due.is_some_and(|d| **at <= d)) && !unique.contains(s) && !wl.lost_ok.contains(s)).map(|(s, _)| *s).collect()
            })
        };
        if !missing.is_empty() {
            let view = cluster_view(&nodes, &name);
            problems.push(format!("trace {t} through {name} lacks acknowledged spans {missing:?} in a complete answer of {} spans; it sees {view}", ids.len()));
            let holders = where_is(&nodes, t);
            lock(w).note(format!("trace {t} is held as {holders}"));
        }
    }
    lock(w).note(format!("{name} trace {t}: {} spans{}", ids.len(), if partial { ", partial" } else { "" }));
    problems
}

/// Where each node holds trace `t`: per store, its live spans and the spans
/// in each segment, for diagnosing a violation.
fn where_is(nodes: &[(String, Arc<rubato::node::Node>)], t: u64) -> String {
    let mut out = Vec::new();
    for (name, node) in nodes {
        let (dirs, stores) = node.local_stores();
        for (dir, store) in dirs.iter().zip(stores) {
            if let Some(f) = store.live.get(&tid(t)) {
                out.push(format!("{name} {dir} live {:?}", span_ids(&f)));
            }
            for s in store.segments() {
                if let Ok(Some(f)) = s.seg.find_trace(&store.cache, &s.key, &tid(t)) {
                    out.push(format!("{name} {dir} {} {:?}", s.seg.meta.id, span_ids(&f)));
                }
            }
            if store.unopened_segments() > 0 {
                out.push(format!("{name} {dir} has {} unopened segments", store.unopened_segments()));
            }
        }
    }
    out.join("; ")
}

/// Searches through process `slot`. Returns the problems found.
async fn check_search(w: &W, slot: usize, strict: bool) -> Vec<String> {
    let asked = Instant::now();
    let now_s = rt::wall_ns() / 1_000_000_000;
    let uri = format!("/api/search?q=%7B%20%7D&limit=100000&start={}&end={}", now_s - 7200, now_s + 3600);
    let r = client(w, slot, Req { method: Method::GET, uri, body: Bytes::new() }).await;
    let done = Instant::now();
    let (name, nodes) = {
        let wl = lock(w);
        (wl.procs[slot].name.clone(), up_nodes(&wl))
    };
    let mut problems = Vec::new();
    let v: serde_json::Value = match &r {
        Ok((StatusCode::OK, _, body)) => serde_json::from_slice(body).unwrap_or_default(),
        other => {
            let msg = match other {
                Ok((s, _, _)) => s.to_string(),
                Err(e) => format!("{e:#}"),
            };
            if strict {
                problems.push(format!("search through {name}: {msg}"));
            }
            lock(w).note(format!("{name} search: {msg}"));
            return problems;
        }
    };
    let partial = v["metrics"]["totalJobs"].as_u64() > v["metrics"]["completedJobs"].as_u64();
    let found: Vec<String> = v["traces"].as_array().map_or(vec![], |a| a.iter().filter_map(|t| t["traceID"].as_str().map(String::from)).collect());
    let unique: BTreeSet<&String> = found.iter().collect();
    if unique.len() != found.len() {
        problems.push(format!("search through {name} returned a trace twice"));
    }
    if strict && partial {
        problems.push(format!("search through {name} is partial after healing"));
    }
    if !partial {
        let due = asked.checked_sub(LAG);
        let mut missing = Vec::new();
        let wl = lock(w);
        for (t, a) in &wl.acked {
            // Spans that a WAL sync interval allows to be lost are not expected.
            let first = a.iter().filter(|(s, _)| !wl.lost_ok.contains(s)).map(|(_, at)| *at).min();
            if first.is_none() {
                continue;
            }
            let expected = strict || first.zip(due).is_some_and(|(f, d)| f <= d);
            let id = hex::encode(tid(*t));
            // A trace handed to its owner during the search can be missed:
            // search does not see the receiving node's forwarded copy.
            let handed_over = wl.forwarded.get(&tid(*t)).is_some_and(|f| *f >= asked && *f <= done);
            if expected && !handed_over && !unique.contains(&id) {
                missing.push(*t);
            }
        }
        drop(wl);
        if !missing.is_empty() {
            let view = cluster_view(&nodes, &name);
            problems.push(format!("search through {name} lacks acknowledged traces {missing:?} in a complete answer of {} traces; it sees {view}", found.len()));
        }
    }
    lock(w).note(format!("{name} search: {} traces{}", found.len(), if partial { ", partial" } else { "" }));
    problems
}

/// Reads acknowledged traces back through random nodes while faults run.
async fn reader(w: W) {
    loop {
        let (pause, slot, pick) = {
            let mut g = lock(&w);
            let wl = &mut *g;
            let slot = wl.rng.random_range(1..wl.procs.len());
            let pick = if wl.acked.is_empty() || wl.rng.random_bool(0.2) {
                None
            } else {
                let keys: Vec<u64> = wl.acked.keys().copied().collect();
                // Recent traces more often.
                let i = keys.len() - 1 - wl.rng.random_range(0..keys.len()).min(wl.rng.random_range(0..keys.len()));
                Some(keys[i])
            };
            (wl.rng.random_range(100..1000), slot, pick)
        };
        sleep(Duration::from_millis(pause)).await;
        let problems = match pick {
            Some(t) => check_trace(&w, slot, t, false).await,
            None => check_search(&w, slot, false).await,
        };
        let mut wl = lock(&w);
        for p in problems {
            wl.violation(p);
        }
    }
}

/// Injects one fault after another until `until`.
async fn chaos(w: W, until: Instant) {
    while Instant::now() < until {
        let (pause, kind, slot, other, secs) = {
            let mut wl = lock(&w);
            let n = wl.procs.len();
            let pause = (wl.rng.random_range(1000..6000) as f64 * wl.profile.pace) as u64;
            let len = wl.profile.kinds.len();
            let i = wl.rng.random_range(0..len);
            let kind = wl.profile.kinds[i];
            (pause, kind, wl.rng.random_range(1..n), wl.rng.random_range(1..n), wl.rng.random_range(2..40u64))
        };
        sleep(Duration::from_millis(pause)).await;
        let held = Duration::from_secs(secs);
        let wc = w.clone();
        match kind {
            0 => {
                if lock(&w).procs[slot].up.is_none() {
                    continue;
                }
                lock(&w).procs[slot].holds += 1;
                crash(&w, slot, "crashes").await;
                rt::spawn(async move {
                    sleep(held / 2).await;
                    release(&wc, slot);
                });
            }
            1 => {
                if lock(&w).procs[slot].up.is_none() {
                    continue;
                }
                lock(&w).procs[slot].holds += 1;
                shut_down(&w, slot).await;
                release(&w, slot);
            }
            2 => {
                if lock(&w).procs[slot].paused_at.is_some() {
                    continue;
                }
                let vm = lock(&w).rng.random_bool(0.5);
                set_paused(&w, slot, true, vm);
                let pause = lock(&w).procs[slot].paused_at;
                rt::spawn(async move {
                    sleep(held / 2).await;
                    // Only this pause: a crash ends it, and a later pause,
                    // which starts later, ends on its own.
                    if lock(&wc).procs[slot].paused_at == pause {
                        set_paused(&wc, slot, false, vm);
                    }
                });
            }
            3 | 4 => {
                // A node cut off from its peers, or one direction between two.
                let links: Vec<(usize, usize)> = if kind == 3 {
                    let n = lock(&w).procs.len();
                    (1..n).filter(|p| *p != slot).flat_map(|p| [(slot, p), (p, slot)]).collect()
                } else if slot != other {
                    vec![(slot, other)]
                } else {
                    continue;
                };
                partition(&w, &links, held);
            }
            5 => {
                // Two groups that do not reach each other.
                let groups: Vec<bool> = {
                    let mut wl = lock(&w);
                    let n = wl.procs.len();
                    (0..n).map(|_| wl.rng.random_bool(0.5)).collect()
                };
                let n = groups.len();
                let links: Vec<(usize, usize)> = (1..n).flat_map(|a| (1..n).map(move |b| (a, b))).filter(|(a, b)| groups[*a] != groups[*b]).collect();
                partition(&w, &links, held);
            }
            6 => partition(&w, &[(0, slot), (slot, 0)], held / 4),
            7 => {
                let setting = {
                    let mut wl = lock(&w);
                    wl.net_gen += 1;
                    wl.drop_p = [0.0, 0.01, 0.05][wl.rng.random_range(0..3)];
                    wl.dup_p = [0.0, 0.02, 0.1][wl.rng.random_range(0..3)];
                    wl.slow_p = [0.0, 0.02, 0.1][wl.rng.random_range(0..3)];
                    let (d, u, s) = (wl.drop_p, wl.dup_p, wl.slow_p);
                    wl.note(format!("network: drop {d}, duplicate {u}, slow {s}"));
                    wl.net_gen
                };
                rt::spawn(async move {
                    sleep(held).await;
                    // Unless a later setting replaced this one.
                    let mut wl = lock(&wc);
                    if wl.net_gen == setting {
                        (wl.drop_p, wl.dup_p, wl.slow_p) = (0.0, 0.0, 0.0);
                        wl.note("network: calm".into());
                    }
                });
            }
            9 | 10 => {
                // The machine crashes: the process ends, and the writes it
                // made since their last fsync are lost or torn.
                lock(&w).procs[slot].holds += 1;
                // The disk loses the unsynced writes before the process ends,
                // so that the end does not write them back.
                let disk = lock(&w).disk.clone().expect("a simulated disk");
                let files = disk.0.lock().crash_machine(slot as u32);
                crash(&w, slot, "crashes with its machine").await;
                let mut wl = lock(&w);
                let name = wl.procs[slot].name.clone();
                wl.note(format!("{name}'s machine lost or tore unsynced writes to {files:?}"));
                // With a sync interval, the spans its WAL acknowledged in about
                // the last interval may be lost, among them spans that other
                // nodes handed to it and dropped.
                let run = wl.run_clock(slot);
                let recent = std::mem::take(&mut wl.procs[slot].appended);
                let mut exempt: Vec<u64> = std::mem::take(&mut wl.procs[slot].unsynced).into_values().flatten().collect();
                for (r, at, _, spans) in recent {
                    if wl.sync_bound(slot, at).is_some_and(|b| run.saturating_sub(r) <= b) {
                        exempt.extend(spans);
                    }
                }
                wl.lost_ok.extend(exempt.iter().copied());
                if !exempt.is_empty() {
                    wl.note(format!("spans {exempt:?}: {name}'s WAL acknowledged them within its sync interval before its machine crashed; they may be lost"));
                }
                drop(wl);
                rt::spawn(async move {
                    sleep(held / 2).await;
                    release(&wc, slot);
                });
            }
            11 | 13 => {
                // The machine's disk fails for a while, or the machine loses
                // the volume for a while, as an NFS client whose server stops
                // answering.
                let f = {
                    let mut wl = lock(&w);
                    let f = if kind == 11 {
                        let eio = [0.0, 0.002, 0.02][wl.rng.random_range(0..3)];
                        let full = wl.rng.random_bool(0.2).then_some("");
                        let slow = wl.rng.random_bool(0.5).then(|| Duration::from_millis([5, 50, 500][wl.rng.random_range(0..3)]));
                        disk::Faults { eio, full, slow, ..Default::default() }
                    } else {
                        let lost = if wl.rng.random_bool(0.5) { disk::Lost::Hangs } else { disk::Lost::Fails };
                        disk::Faults { lost: Some(lost), ..Default::default() }
                    };
                    // This fault replaces the disk's current one, and with it
                    // the rest of a slow period. A volume that hangs counts as
                    // slow: it holds up the WAL's fsyncs as a slow disk does.
                    let now = Instant::now();
                    for p in wl.slow.iter_mut().filter(|p| p.0 == slot && p.2 > now) {
                        p.2 = now;
                    }
                    if f.slow.is_some() || f.lost == Some(disk::Lost::Hangs) {
                        wl.slow.push((slot, now, now + held));
                    }
                    let name = wl.procs[slot].name.clone();
                    wl.note(format!("{name}'s disk fails for {held:?}: {f:?}"));
                    *wl.disk_gen.entry(slot).or_default() += 1;
                    f
                };
                let (disk, setting) = {
                    let wl = lock(&w);
                    (wl.disk.clone().expect("a simulated disk"), wl.disk_gen[&slot])
                };
                disk.0.lock().faults.insert(slot as u32, f);
                rt::spawn(async move {
                    sleep(held).await;
                    // Unless a later fault of this disk replaced this one.
                    let mut wl = lock(&wc);
                    if wl.disk_gen.get(&slot) == Some(&setting) {
                        disk.0.lock().faults.remove(&(slot as u32));
                        let name = wl.procs[slot].name.clone();
                        wl.note(format!("{name}'s disk recovers"));
                    }
                });
            }
            12 => {
                // The process dies at one of its next disk accesses, between
                // steps that no await separates, such as a segment's rename
                // and its catalog commit.
                let mut wl = lock(&w);
                let after = wl.rng.random_range(1..300u32);
                let name = wl.procs[slot].name.clone();
                wl.note(format!("{name} will die at its disk access {after} from now"));
                wl.disk.clone().expect("a simulated disk").0.lock().kill_after.insert(slot as u32, after);
            }
            _ => {
                let mut wl = lock(&w);
                let skew = wl.rng.random_range(-30_000_000_000i64..30_000_000_000);
                wl.procs[slot].skew_ns = skew;
                let name = wl.procs[slot].name.clone();
                wl.note(format!("{name} clock skew {skew} ns"));
            }
        }
    }
}

/// Ends one fault's hold on process `slot`.
fn release(w: &W, slot: usize) {
    let mut wl = lock(w);
    wl.procs[slot].holds = wl.procs[slot].holds.saturating_sub(1);
}

fn partition(w: &W, links: &[(usize, usize)], held: Duration) {
    {
        let mut wl = lock(w);
        for l in links {
            *wl.blocked.entry(*l).or_default() += 1;
        }
        wl.note(format!("partition {links:?} for {held:?}"));
    }
    let (wc, links) = (w.clone(), links.to_vec());
    rt::spawn(async move {
        sleep(held).await;
        let mut wl = lock(&wc);
        // A link that a later partition also cuts stays cut.
        for l in &links {
            if let Some(n) = wl.blocked.get_mut(l) {
                *n -= 1;
                if *n == 0 {
                    wl.blocked.remove(l);
                }
            }
        }
        wl.note(format!("heal {links:?}"));
    });
}

/// Heals every fault, then waits until every node is a member in every
/// node's view and holds only its own directory.
async fn settle(w: &W) -> Result<(), String> {
    {
        let mut wl = lock(w);
        wl.blocked.clear();
        (wl.drop_p, wl.dup_p, wl.slow_p) = (0.0, 0.0, 0.0);
        // Faults that end later find nothing left to end.
        wl.net_gen += 1;
        for g in wl.disk_gen.values_mut() {
            *g += 1;
        }
        for p in &mut wl.procs {
            p.holds = 0;
            p.skew_ns = 0;
        }
        let now = Instant::now();
        for p in wl.slow.iter_mut().filter(|p| p.2 > now) {
            p.2 = now;
        }
        if let Some(d) = &wl.disk {
            let mut disk = d.0.lock();
            disk.faults.clear();
            // A death armed for a later disk access would fall after healing.
            disk.kill_after.clear();
        }
        wl.note("faults stop".into());
    }
    let slots: Vec<usize> = lock(w).nodes().collect();
    for slot in &slots {
        if lock(w).procs[*slot].paused_at.is_some() {
            set_paused(w, *slot, false, false);
        }
    }
    let deadline = Instant::now() + Duration::from_secs(300);
    let mut streak = 0;
    let mut last = String::new();
    while Instant::now() < deadline {
        sleep(Duration::from_millis(500)).await;
        let wl = lock(w);
        let names: BTreeSet<&str> = wl.procs[1..].iter().map(|p| p.name.as_str()).collect();
        let mut ok = true;
        for p in &wl.procs[1..] {
            let Some(r) = &p.up else {
                ok = false;
                last = format!("{} is not up", p.name);
                break;
            };
            let c = r.node.cluster.as_ref().expect("cluster mode");
            let members: BTreeSet<String> = c.members().into_iter().map(|m| m.name).collect();
            let held = c.membership.held();
            if members.iter().map(String::as_str).collect::<BTreeSet<_>>() != names || held != [p.name.clone()] {
                ok = false;
                last = format!("{} sees members {members:?} and holds {held:?}", p.name);
                break;
            }
        }
        drop(wl);
        streak = if ok { streak + 1 } else { 0 };
        if streak >= 6 {
            return Ok(());
        }
    }
    Err(format!("the cluster did not heal: {last}"))
}

/// A checksum of every file under `dir`, by path and content, and the
/// number of files: two runs of a seed leave the same files. Each file's
/// own checksum goes to `each`.
fn digest(dir: &Path, salted: bool, each: &mut Vec<String>) -> (u32, usize) {
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        let Ok(rd) = rt::fs::read_dir(dir) else { return };
        for e in rd.flatten() {
            if e.is_dir() { walk(&e.path(), out) } else { out.push(e.path()) }
        }
    }
    let mut files = Vec::new();
    walk(dir, &mut files);
    files.sort();
    let mut h = crc32fast::Hasher::new();
    for f in &files {
        let name = f.strip_prefix(dir).unwrap_or(f).to_string_lossy().into_owned();
        let mut body = rt::fs::read(f).unwrap_or_default();
        // On the real disk, SQLite salts its WAL with randomness from the
        // operating system.
        if salted && (name.ends_with("-wal") || name.ends_with("-shm")) {
            body = vec![0; body.len()];
        }
        h.update(name.as_bytes());
        h.update(&body);
        each.push(format!("file {name} {} {:08x}", body.len(), crc32fast::hash(&body)));
    }
    (h.finalize(), files.len())
}

/// Writes rubato's log events into the event log, with the simulated
/// process that logged them.
struct LogLayer(W);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for LogLayer {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        struct Fields(String);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0.insert_str(0, &format!("{value:?} "));
                } else {
                    self.0.push_str(&format!("{}={value:?} ", field.name()));
                }
            }
        }
        let mut f = Fields(String::new());
        event.record(&mut f);
        // Events from inside the harness's own critical sections are dropped.
        if let Some(mut w) = self.0.try_lock() {
            let node = rt::current_node() as usize;
            let name = w.procs.get(node).map_or("?".into(), |p| p.name.clone());
            w.note(format!("{name} | {} {}", event.metadata().level(), f.0.trim_end()));
        }
    }
}

/// One simulation at a time per process: SQLite's random generator is
/// shared by every thread.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

/// A world of `nodes` processes and its runtime, with the hooks installed
/// on this thread until it is dropped.
struct Sim {
    w: W,
    disk: Option<disk::SimDisk>,
    runtime: Option<tokio::runtime::Runtime>,
    _log: Option<tracing::subscriber::DefaultGuard>,
    _dir: tempfile::TempDir,
    _one: MutexGuard<'static, ()>,
}

impl Sim {
    fn new(seed: u64, nodes: usize, storage: Storage) -> Sim {
        let one = ONE_AT_A_TIME.lock();
        vfs::register();
        vfs::reset(seed);
        let dir = tempfile::tempdir().unwrap();
        let disk = match storage {
            Storage::Real => None,
            Storage::Simulated => Some(disk::SimDisk(Arc::new(Mutex::new(disk::Fs::new(seed))))),
        };
        let data = match storage {
            Storage::Real => dir.path().join("data"),
            Storage::Simulated => PathBuf::from("/data"),
        };
        let runtime = tokio::runtime::Builder::new_current_thread().enable_time().start_paused(true).build().unwrap();
        let w: W = Arc::new(Mutex::new(World {
            seed,
            profile: Profile::new(seed, storage),
            disk: disk.clone(),
            rng: StdRng::seed_from_u64(seed),
            start: runtime.block_on(async { Instant::now() }),
            data,
            log: Vec::new(),
            trace: std::env::var("RUBATO_SIM_TRACE").is_ok(),
            procs: (0..=nodes).map(|i| Proc { name: format!("n{i}"), addr: format!("10.0.0.{i}:3200"), ..Default::default() }).collect(),
            routers: BTreeMap::new(),
            blocked: BTreeMap::new(),
            net_gen: 0,
            disk_gen: BTreeMap::new(),
            drop_p: 0.0,
            dup_p: 0.0,
            slow_p: 0.0,
            pending: BTreeMap::new(),
            claims: BTreeMap::new(),
            slow: Vec::new(),
            lost_ok: BTreeSet::new(),
            late_acks: 0,
            lease_owner: BTreeMap::new(),
            violations: Vec::new(),
            acked: BTreeMap::new(),
            next_trace: 0,
            next_span: 0,
            forwarded: BTreeMap::new(),
            commits: 0,
        }));
        rt::install(Some(Rc::new(Hooks { w: w.clone(), disk: disk.clone().map(|d| Rc::new(d) as Rc<dyn rt::fs::Disk>) })));
        let log = std::env::var("RUBATO_SIM_RUST_LOG").ok().map(|filter| {
            use tracing_subscriber::layer::SubscriberExt;
            let s = tracing_subscriber::registry().with(tracing_subscriber::EnvFilter::new(filter)).with(LogLayer(w.clone()));
            tracing::subscriber::set_default(s)
        });
        Sim { w, disk, runtime: Some(runtime), _log: log, _dir: dir, _one: one }
    }

    fn block_on<T>(&self, f: impl std::future::Future<Output = T>) -> T {
        self.runtime.as_ref().expect("the runtime runs until the end").block_on(f)
    }
}

impl Drop for Sim {
    fn drop(&mut self) {
        // Every process ends, so that nothing of it outlives the simulation:
        // a node holds the transport, which holds the world.
        if !std::thread::panicking() {
            let w = self.w.clone();
            self.block_on(async {
                let slots: Vec<usize> = { let wl = lock(&w); wl.nodes().filter(|s| wl.procs[*s].up.is_some()).collect() };
                for slot in slots {
                    crash(&w, slot, "stops").await;
                }
            });
        }
        // Ends every task while the hooks are still installed.
        drop(self.runtime.take());
        rt::install(None);
    }
}

/// Runs one seed and returns the event log and the violations.
fn simulate(seed: u64, fault_time: Option<Duration>, storage: Storage) -> (Vec<String>, Vec<String>, String) {
    let nodes = 3 + (seed % 3) as usize;
    let sim = Sim::new(seed, nodes, storage);
    let w = sim.w.clone();
    let summary = sim.block_on(async {
        // Inside the runtime, so that the note reads the paused clock.
        let fault_time = {
            let mut wl = lock(&w);
            let ft = fault_time.unwrap_or(wl.profile.fault_time);
            wl.profile.fault_time = ft;
            let p = wl.profile.clone();
            wl.note(format!("profile: fault kinds {:?}, pace {}, cut every {:?}, faults for {ft:?}, WAL sync interval {:?}", p.kinds, p.pace, p.cut, p.wal_sync));
            ft
        };
        let wc = w.clone();
        rt::spawn(supervise(wc));
        // Let the first nodes join before the clients start.
        sleep(Duration::from_secs(5)).await;
        let mut actors = Vec::new();
        for i in 0..3 {
            actors.push(rt::spawn(writer(w.clone(), i)));
        }
        for _ in 0..2 {
            actors.push(rt::spawn(reader(w.clone())));
        }
        chaos(w.clone(), Instant::now() + fault_time).await;
        for a in &actors {
            a.abort();
        }
        let healed = settle(&w).await;
        if let Err(e) = healed {
            lock(&w).violation(e);
        } else {
            // Forwards retry every 500 ms and idle traces are cut after 2 s.
            sleep(Duration::from_secs(10)).await;
            let (slots, traces): (Vec<usize>, Vec<u64>) = {
                let wl = lock(&w);
                (wl.nodes().collect(), wl.acked.keys().copied().collect())
            };
            for slot in slots {
                let mut problems = check_search(&w, slot, true).await;
                for t in &traces {
                    problems.extend(check_trace(&w, slot, *t, true).await);
                }
                let mut wl = lock(&w);
                for p in problems {
                    wl.violation(p);
                }
            }
        }
        // Every process ends before the files are read.
        let slots: Vec<usize> = lock(&w).nodes().collect();
        for slot in slots {
            crash(&w, slot, "stops at the end").await;
        }
        let data = lock(&w).data.clone();
        let mut each = Vec::new();
        let (crc, files) = digest(&data, storage == Storage::Real, &mut each);
        let mut wl = lock(&w);
        for e in each {
            wl.note(e);
        }
        wl.note(format!("files: {files}, checksum {crc:08x}"));
        let (injected, kills) = wl.disk.as_ref().map_or((0, 0), |d| {
            let f = d.0.lock();
            (f.injected, f.kills)
        });
        // A run in which no push was acknowledged checks nothing.
        if wl.acked.is_empty() {
            wl.violation("no span was acknowledged".into());
        }
        let p = wl.profile.clone();
        format!(
            "{nodes} nodes, {storage:?}, faults {:?} pace {} cut {:?} for {:?}, WAL sync {:?}, {injected} disk errors injected, {kills} deaths at a disk access, {} traces with {} acknowledged spans, {} WAL commits checked, {} acknowledged after a newer claim within the sync interval, {} spans allowed to be lost",
            p.kinds,
            p.pace,
            p.cut,
            p.fault_time,
            p.wal_sync,
            wl.acked.len(),
            wl.acked.values().map(|a| a.len()).sum::<usize>(),
            wl.commits,
            wl.late_acks,
            wl.lost_ok.len()
        )
    });
    drop(sim);
    let mut wl = w.lock();
    (std::mem::take(&mut wl.log), std::mem::take(&mut wl.violations), summary)
}

fn env<T: std::str::FromStr>(name: &str) -> Option<T> {
    std::env::var(name).ok()?.parse().ok()
}

/// `RUBATO_SIM_SECS`, if set; otherwise each seed's profile chooses.
fn fault_time() -> Option<Duration> {
    env("RUBATO_SIM_SECS").map(Duration::from_secs)
}

#[test]
fn cluster_keeps_acknowledged_spans_through_network_and_process_faults() {
    run_seeds("cluster_keeps_acknowledged_spans_through_network_and_process_faults", Storage::Real);
}

#[test]
fn cluster_keeps_acknowledged_spans_through_machine_crashes_and_disk_faults() {
    run_seeds("cluster_keeps_acknowledged_spans_through_machine_crashes_and_disk_faults", Storage::Simulated);
}

fn run_seeds(test: &str, storage: Storage) {
    let seeds: u64 = env("RUBATO_SIM_SEEDS").unwrap_or(4);
    let first: u64 = env("RUBATO_SIM_FIRST_SEED").unwrap_or(0);
    let jobs: usize = env("RUBATO_SIM_JOBS").unwrap_or_else(|| std::thread::available_parallelism().map_or(1, |n| n.get()));
    if jobs > 1 && seeds > 1 && std::env::var_os("RUBATO_SIM_CHILD").is_none() {
        return run_seeds_in_children(test, first, seeds, jobs);
    }
    let mut failed = Vec::new();
    for seed in first..first + seeds {
        let started = std::time::Instant::now();
        let (log, violations, summary) = simulate(seed, fault_time(), storage);
        eprintln!("seed {seed}: {summary}, {:.1} s", started.elapsed().as_secs_f64());
        write_log(&format!("{}.{seed}", format!("{storage:?}").to_lowercase()), &log);
        if !violations.is_empty() {
            eprintln!("seed {seed}: {} violations, first: {}", violations.len(), violations[0]);
            failed.push((seed, violations));
        }
    }
    assert!(failed.is_empty(), "seeds with violations: {:?}", failed.iter().map(|(s, v)| (s, &v[..v.len().min(5)])).collect::<Vec<_>>());
}

/// Writes an event log to `<RUBATO_SIM_LOG>.<name>`, if that is set. The name
/// says which test or storage the log came from, so that the fault tests do
/// not overwrite each other's logs of a seed.
fn write_log(name: &str, log: &[String]) {
    if let Ok(path) = std::env::var("RUBATO_SIM_LOG") {
        let _ = std::fs::write(format!("{path}.{name}"), log.join("\n"));
    }
}

/// Runs the seeds in up to `jobs` child processes of this test binary at
/// once, each a batch of seeds: SQLite's random generator is shared by the
/// threads of a process, so a process runs one simulation at a time.
fn run_seeds_in_children(test: &str, first: u64, seeds: u64, jobs: usize) {
    use std::sync::atomic::{AtomicU64, Ordering};
    let batch = (seeds / (jobs as u64 * 4)).clamp(1, 25);
    let (next, end) = (AtomicU64::new(first), first + seeds);
    let exe = std::env::current_exe().expect("test binary");
    let failed = Mutex::new(Vec::new());
    std::thread::scope(|s| {
        for _ in 0..jobs.min(seeds as usize) {
            s.spawn(|| {
                loop {
                    let from = next.fetch_add(batch, Ordering::Relaxed);
                    if from >= end {
                        return;
                    }
                    let n = batch.min(end - from);
                    let out = std::process::Command::new(&exe)
                        .args(["--exact", test, "--nocapture", "--test-threads=1"])
                        .env("RUBATO_SIM_CHILD", "1")
                        .env("RUBATO_SIM_FIRST_SEED", from.to_string())
                        .env("RUBATO_SIM_SEEDS", n.to_string())
                        .output()
                        .expect("starting a child test process");
                    let err = String::from_utf8_lossy(&out.stderr);
                    for l in err.lines().filter(|l| l.starts_with("seed ")) {
                        eprintln!("{l}");
                    }
                    if !out.status.success() {
                        let tail: Vec<&str> = err.lines().rev().take(20).collect();
                        failed.lock().push(format!("seeds {from}..{}:\n{}", from + n, tail.into_iter().rev().collect::<Vec<_>>().join("\n")));
                    }
                }
            });
        }
    });
    let failed = failed.into_inner();
    assert!(failed.is_empty(), "{}", failed.join("\n\n"));
}

#[test]
fn a_seed_replays_identically() {
    let seed = env("RUBATO_SIM_FIRST_SEED").unwrap_or(7);
    let storage = Storage::Simulated;
    // Each run follows a short run of a different seed in its process, and
    // the replay runs in another process, so that neither process state nor
    // earlier seeds can change it.
    let short = Some(Duration::from_secs(5));
    if let Ok(out) = std::env::var("RUBATO_SIM_REPLAY_OUT") {
        let _ = simulate(seed + 2, short, storage);
        let (log, _, _) = simulate(seed, fault_time(), storage);
        std::fs::write(out, log.join("\n")).unwrap();
        return;
    }
    let _ = simulate(seed + 1, short, storage);
    let (a, _, _) = simulate(seed, fault_time(), storage);
    let out = tempfile::NamedTempFile::new().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "a_seed_replays_identically", "--test-threads=1"])
        .env("RUBATO_SIM_FIRST_SEED", seed.to_string())
        .env("RUBATO_SIM_REPLAY_OUT", out.path())
        .output()
        .expect("starting the replay process");
    assert!(status.status.success(), "replay process: {}", String::from_utf8_lossy(&status.stderr));
    let b: Vec<String> = std::fs::read_to_string(out.path()).unwrap().split('\n').map(String::from).collect();
    write_log(&format!("replay.{seed}.a"), &a);
    write_log(&format!("replay.{seed}.b"), &b);
    let first_diff = a.iter().zip(&b).position(|(x, y)| x != y);
    assert!(a == b, "seed {seed} diverged at line {first_diff:?}: {:?} vs {:?}", first_diff.map(|i| &a[i]), first_diff.map(|i| &b[i]));
}

/// A WAL file that cannot be read while it is replayed fails the store's
/// opening, which its supervisor retries, instead of being taken for a torn
/// tail: the records in it were acknowledged, and the next truncation would
/// delete the file.
#[test]
fn a_read_error_during_wal_replay_fails_the_opening_and_loses_no_record() {
    let sim = Sim::new(1, 1, Storage::Simulated);
    let (w, disk) = (sim.w.clone(), sim.disk.clone().expect("a simulated disk"));
    let cfg = StoreConfig { idle: Duration::from_secs(3600), ..store_config(Path::new("/data"), "n1", Duration::from_millis(200), None) };
    sim.block_on(async {
        let store = open_store(cfg.clone()).await.unwrap().unwrap();
        for t in 1..=3 {
            let frag = trace(tid(t), rt::wall_ns(), &[span("svc", t, None, "op")]);
            store.push(vec![rubato::otlp::SplitTrace::from_fragment(tid(t), frag)]).await.unwrap();
        }
        drop(store);
        crash(&w, 1, "crashes").await;

        let unreadable = disk::Faults { unreadable: Some("/data/nodes/n1/wal".into()), ..Default::default() };
        disk.0.lock().faults.insert(1, unreadable);
        let r = open_store(cfg.clone()).await.unwrap();
        assert!(r.is_err(), "the store opened without reading its WAL");
        drop(r);
        crash(&w, 1, "exits").await;

        disk.0.lock().faults.clear();
        let store = open_store(cfg).await.unwrap().unwrap();
        for t in 1..=3 {
            assert!(store.live.get(&tid(t)).is_some(), "trace {t} was not replayed");
        }
    });
}

/// A simulation driven by a script rather than the seed's fault schedule:
/// the profile is fixed, so a change in what a seed draws does not change
/// the test.
fn scripted(nodes: usize) -> Sim {
    let sim = Sim::new(1, nodes, Storage::Simulated);
    {
        let mut wl = lock(&sim.w);
        wl.profile.cut = Duration::from_millis(200);
        wl.profile.wal_sync = None;
    }
    sim
}

/// The newest lease epoch of node directory `node`.
fn epoch(node: &str) -> u64 {
    leases(&Path::new("/data/nodes").join(node)).last().expect("a lease").0
}

/// Claims node directory `node` under the next epoch, as another process
/// would, and returns that epoch.
fn claim_next(node: &str) -> u64 {
    let next = epoch(node) + 1;
    rt::as_node(0, || rt::fs::write(format!("/data/nodes/{node}/lease.{next:020}"), b"a claim").unwrap());
    next
}

/// Pushes span `s` of trace `t` through process `slot` and records it as
/// acknowledged.
async fn push_span(w: &W, slot: usize, t: u64, s: u64) {
    let r = post_spans(w, slot, "svc", t, &[s]).await.unwrap();
    assert_eq!(r.0, StatusCode::OK, "push of trace {t}");
    lock(w).acked.entry(t).or_default().insert(s, Instant::now());
}

/// Boots n1 and n2, pushes traces 1 to 4 through n2, and waits until the
/// harness expects them in answers.
async fn two_nodes_with_four_traces(w: &W) {
    boot(w.clone(), 1).await;
    boot(w.clone(), 2).await;
    for t in 1..=4 {
        push_span(w, 2, t, t).await;
    }
    sleep(LAG + Duration::from_secs(2)).await;
}

/// A directory claimed again while a query runs makes the answer partial,
/// whether the former holder still answers for it or the coordinator reads
/// it through a view as released: the new holder may have taken spans that
/// the answer lacks. Seeds 601523, 603247 and 204192 found answers not
/// marked partial that missed such spans.
#[test]
fn an_answer_for_a_directory_claimed_again_meanwhile_is_partial() {
    for released in [false, true] {
        let sim = scripted(2);
        let w = sim.w.clone();
        sim.block_on(async {
            two_nodes_with_four_traces(&w).await;
            if released {
                shut_down(&w, 2).await;
                sleep(H * 3).await;
            }
            assert!(check_search(&w, 1, true).await.is_empty(), "the answer is whole before the claim, released: {released}");
            // A claim of n2's directory under the next epoch, before n2 or n1
            // read the lease again.
            claim_next("n2");
            let mut problems = check_search(&w, 1, true).await;
            problems.extend(check_trace(&w, 1, 1, true).await);
            assert!(problems.iter().filter(|p| p.contains("partial")).count() == 2, "an answer is whole after the claim, released: {released}: {problems:?}");
        });
    }
}

/// A node that restarts and claims its directory again leaves answers whole
/// while the coordinator has not read its new lease: the node's answer names
/// the epoch it holds the directory under, and no newer lease exists. Seeds
/// 3008580 and 3012463 found every answer partial after such a reclaim.
#[test]
fn a_reclaim_the_coordinator_has_not_read_leaves_answers_whole() {
    let sim = scripted(2);
    let (w, disk) = (sim.w.clone(), sim.disk.clone().expect("a simulated disk"));
    sim.block_on(async {
        two_nodes_with_four_traces(&w).await;
        crash(&w, 2, "crashes").await;
        // n1 cannot read the lease of n2's next claim, so it keeps the epoch
        // it read before.
        let next = epoch("n2") + 1;
        disk.0.lock().faults.insert(1, disk::Faults { unreadable: Some(format!("/data/nodes/n2/lease.{next:020}").into()), ..Default::default() });
        boot(w.clone(), 2).await;
        sleep(H * 3).await;
        let n1 = lock(&w).procs[1].up.as_ref().expect("n1 runs").node.clone();
        let seen = n1.cluster.as_ref().unwrap().membership.directories().into_iter().find(|d| d.name == "n2").expect("n2's directory").epoch;
        assert_eq!((seen + 1, epoch("n2")), (next, next), "n2 claimed epoch {next}, and n1 has not read it");
        let mut problems = check_search(&w, 1, true).await;
        for t in 1..=4 {
            problems.extend(check_trace(&w, 1, t, true).await);
        }
        assert!(problems.is_empty(), "{problems:?}");
    });
}

/// A trace cut into a segment that cannot be opened is reported missing
/// until the segment opens: a lookup that finds nothing fails instead of
/// answering that the trace does not exist, and a search is partial. Seed
/// 211000 found a lookup that answered that such a trace did not exist.
#[test]
fn a_trace_cut_into_a_segment_that_does_not_open_is_reported_missing() {
    let sim = scripted(1);
    let (w, disk) = (sim.w.clone(), sim.disk.clone().expect("a simulated disk"));
    sim.block_on(async {
        boot(w.clone(), 1).await;
        disk.0.lock().faults.insert(1, disk::Faults { unreadable: Some("/data/nodes/n1/segments".into()), unreadable_ending: Some(".idx"), ..Default::default() });
        push_span(&w, 1, 1, 1).await;
        sleep(Duration::from_secs(5)).await;
        let store = lock(&w).procs[1].up.as_ref().expect("n1 runs").node.store.clone();
        assert!(store.unopened_segments() > 0, "the cut segment does not open");
        let id = hex::encode(tid(1));
        for uri in [format!("/api/v2/traces/{id}"), format!("/api/traces/{id}")] {
            let r = client(&w, 1, Req { method: Method::GET, uri: uri.clone(), body: Bytes::new() }).await.unwrap();
            assert_eq!(r.0, StatusCode::INTERNAL_SERVER_ERROR, "{uri}");
        }
        assert!(check_search(&w, 1, true).await.iter().any(|p| p.contains("partial")), "the search is whole without the segment");
        disk.0.lock().faults.clear();
        sleep(Duration::from_secs(2)).await;
        assert_eq!(store.unopened_segments(), 0, "the segment opens once it reads");
        let mut problems = check_search(&w, 1, true).await;
        problems.extend(check_trace(&w, 1, 1, true).await);
        assert!(problems.is_empty(), "{problems:?}");
    });
}

/// Records that a failed fsync of a node's WAL covered survive a later crash
/// of its machine once the node has opened its WAL again: the opening writes
/// them again and fsyncs them before it serves them. Seed 3020 lost an
/// acknowledged trace that a replay served from pages the failed fsync had
/// left unsynced.
#[test]
fn a_wal_opening_makes_records_a_failed_fsync_covered_durable() {
    let sim = scripted(1);
    lock(&sim.w).profile.wal_sync = Some(Duration::from_millis(100));
    let (w, disk) = (sim.w.clone(), sim.disk.clone().expect("a simulated disk"));
    sim.block_on(async {
        boot(w.clone(), 1).await;
        // Acknowledged before the syncer's fsync, which then fails.
        push_span(&w, 1, 1, 1).await;
        disk.0.lock().faults.insert(1, disk::Faults { eio: 1.0, ..Default::default() });
        sleep(Duration::from_millis(300)).await;
        disk.0.lock().faults.clear();
        crash(&w, 1, "stops after its WAL failed").await;
        boot(w.clone(), 1).await;
        sleep(Duration::from_millis(300)).await;
        let lost = disk.0.lock().crash_machine(1);
        crash(&w, 1, "crashes with its machine").await;
        assert!(lost.keys().all(|f| !f.contains("/wal/")), "the machine crash lost WAL writes: {lost:?}");
        boot(w.clone(), 1).await;
        let problems = check_trace(&w, 1, 1, true).await;
        assert!(problems.is_empty(), "{problems:?}");
    });
}

/// A crash leaves the catalog's SQLite WAL as a kill does, without the
/// checkpoint that closing the connection runs, and the next start recovers
/// the segments committed to it.
#[test]
fn a_crash_leaves_the_catalog_for_the_next_start_to_recover() {
    let sim = scripted(1);
    let w = sim.w.clone();
    sim.block_on(async {
        boot(w.clone(), 1).await;
        push_span(&w, 1, 1, 1).await;
        sleep(Duration::from_secs(5)).await;
        crash(&w, 1, "is killed").await;
        assert!(rt::as_node(0, || rt::fs::exists("/data/nodes/n1/catalog.db-wal")), "the crash checkpointed the catalog");
        boot(w.clone(), 1).await;
        let problems = check_trace(&w, 1, 1, true).await;
        assert!(problems.is_empty(), "{problems:?}");
    });
}

/// A node whose WAL failed at an fsync still writes its live traces to
/// segments when it shuts down: over NFS a failed write-back can drop the
/// pages of the failed records, so its WAL may not replay them.
#[test]
fn a_shutdown_after_a_failed_wal_fsync_writes_live_traces_to_segments() {
    let sim = scripted(1);
    {
        let mut wl = lock(&sim.w);
        wl.profile.wal_sync = Some(Duration::from_millis(100));
        wl.profile.cut = Duration::from_secs(3600);
    }
    let (w, disk) = (sim.w.clone(), sim.disk.clone().expect("a simulated disk"));
    sim.block_on(async {
        boot(w.clone(), 1).await;
        push_span(&w, 1, 1, 1).await;
        disk.0.lock().faults.insert(1, disk::Faults { eio: 1.0, ..Default::default() });
        sleep(Duration::from_millis(300)).await;
        disk.0.lock().faults.clear();
        shut_down(&w, 1).await;
        // The WAL records whose fsync failed are gone.
        rt::as_node(0, || {
            for e in rt::fs::read_dir("/data/nodes/n1/wal").unwrap().flatten() {
                rt::fs::remove_file(e.path()).unwrap();
            }
        });
        boot(w.clone(), 1).await;
        let problems = check_trace(&w, 1, 1, true).await;
        assert!(problems.is_empty(), "{problems:?}");
    });
}

/// A node refuses a write once a newer claim of its directory exists, also
/// before it has read that claim: the check after the WAL write looks up the
/// next epoch's lease file. Seeds 2 and 17 acknowledged writes after a newer
/// claim with only the in-memory check.
#[test]
fn a_write_after_a_newer_claim_is_not_acknowledged() {
    let sim = scripted(2);
    let w = sim.w.clone();
    sim.block_on(async {
        boot(w.clone(), 1).await;
        boot(w.clone(), 2).await;
        push_span(&w, 2, 1, 1).await;
        claim_next("n2");
        let r = post_spans(&w, 2, "svc", 2, &[2]).await;
        assert!(!matches!(r, Ok((StatusCode::OK, ..))), "a push after the claim was acknowledged");
    });
}

/// A node whose lease renewals fail stops answering for its directory once
/// its last renewal is older than the fence interval, so the coordinator
/// reads the directory through a view and counts it as incomplete instead
/// of taking an answer from a store that a newer holder may have taken
/// over. Seed 111444 found a node that answered complete for a directory
/// that another node had claimed while its renewals stalled.
#[test]
fn a_node_whose_renewals_fail_does_not_answer_for_its_directory() {
    let sim = scripted(2);
    let (w, disk) = (sim.w.clone(), sim.disk.clone().expect("a simulated disk"));
    sim.block_on(async {
        two_nodes_with_four_traces(&w).await;
        assert!(check_search(&w, 1, true).await.is_empty(), "the answer is whole before the renewals fail");
        let lease: &'static str = format!("lease.{:020}", epoch("n2")).leak();
        disk.0.lock().faults.insert(2, disk::Faults { full: Some(lease), ..Default::default() });
        sleep(H * 4).await;
        for slot in [1, 2] {
            let problems = check_search(&w, slot, true).await;
            assert!(problems.iter().any(|p| p.contains("partial")), "a search through n{slot} is whole: {problems:?}");
        }
        disk.0.lock().faults.clear();
    });
}

/// A node that loses the volume for longer than the lease TTL, on a hard
/// mount that holds its accesses or a soft mount that fails them, loses no
/// acknowledged span: its peer adopts its directory meanwhile, and the node
/// starts again once the volume returns.
#[test]
fn a_node_that_loses_the_volume_loses_no_acknowledged_span() {
    for lost in [disk::Lost::Hangs, disk::Lost::Fails] {
        let sim = scripted(2);
        let (w, disk) = (sim.w.clone(), sim.disk.clone().expect("a simulated disk"));
        sim.block_on(async {
            two_nodes_with_four_traces(&w).await;
            rt::spawn(supervise(w.clone()));
            let (before, inc) = (epoch("n2"), lock(&w).procs[2].incarnation);
            disk.0.lock().faults.insert(2, disk::Faults { lost: Some(lost), ..Default::default() });
            let wc = w.clone();
            let push = rt::spawn(async move { post_spans(&wc, 2, "svc", 5, &[5]).await });
            sleep(Duration::from_secs(30)).await;
            assert!(epoch("n2") > before, "n1 did not adopt n2's directory, {lost:?}");
            let mut problems = check_search(&w, 1, false).await;
            for t in 1..=4 {
                problems.extend(check_trace(&w, 1, t, false).await);
            }
            assert!(problems.is_empty(), "{lost:?}: {problems:?}");
            if matches!(push.await.unwrap(), Ok((StatusCode::OK, ..))) {
                lock(&w).acked.entry(5).or_default().insert(5, Instant::now());
            }
            settle(&w).await.unwrap();
            assert!(lock(&w).procs[2].incarnation > inc, "n2 did not start again, {lost:?}");
            sleep(LAG + Duration::from_secs(2)).await;
            let traces: Vec<u64> = lock(&w).acked.keys().copied().collect();
            for slot in [1, 2] {
                let mut problems = check_search(&w, slot, true).await;
                for t in &traces {
                    problems.extend(check_trace(&w, slot, *t, true).await);
                }
                assert!(problems.is_empty(), "{lost:?}, through n{slot}: {problems:?}");
            }
        });
    }
}

/// A node that cannot list the node directories answers partial, since a
/// directory it does not know of may hold spans that no answer covers. Seed
/// 110456 found a node whose listing failed answer complete from its own
/// directory alone.
#[test]
fn a_node_that_cannot_list_the_node_directories_answers_partial() {
    let sim = scripted(2);
    let (w, disk) = (sim.w.clone(), sim.disk.clone().expect("a simulated disk"));
    sim.block_on(async {
        boot(w.clone(), 2).await;
        for t in 1..=4 {
            push_span(&w, 2, t, t).await;
        }
        disk.0.lock().faults.insert(1, disk::Faults { unlistable: Some("/data/nodes".into()), ..Default::default() });
        boot(w.clone(), 1).await;
        sleep(LAG + Duration::from_secs(2)).await;
        let mut problems = check_search(&w, 1, false).await;
        for t in 1..=4 {
            problems.extend(check_trace(&w, 1, t, false).await);
        }
        assert!(problems.is_empty(), "{problems:?}");
        assert!(check_search(&w, 1, true).await.iter().any(|p| p.contains("partial")), "the search is whole without a listing");
        disk.0.lock().faults.clear();
    });
}

/// A node that dies while it waits to reclaim its directory leaves no
/// request behind that makes later adopters release the directory again at
/// once: an adopter clears reclaim requests when it claims, and honours only
/// a request whose counter changed within two heartbeats; either is enough.
/// Seed 42 found adopters releasing such a directory over and over.
#[test]
fn a_reclaim_request_of_a_node_that_died_does_not_make_adopters_flap() {
    let sim = scripted(3);
    let w = sim.w.clone();
    sim.block_on(async {
        for slot in 1..=3 {
            boot(w.clone(), slot).await;
        }
        crash(&w, 2, "crashes").await;
        let n2 = lock(&w).data.join("nodes/n2");
        // Another node adopts n2's directory once its lease is dead.
        let adopted = || leases(&n2).last().is_some_and(|(_, holder, _)| holder != "n2");
        for _ in 0..60 {
            if adopted() {
                break;
            }
            sleep(H).await;
        }
        assert!(adopted(), "n2's directory is adopted: {:?}", leases(&n2));
        // n2 starts, asks for its directory back, and dies while it waits.
        let booting = rt::spawn(boot(w.clone(), 2));
        let requested = || rt::as_node(0, || rt::fs::exists(n2.join("reclaim")));
        while !requested() {
            sleep(Duration::from_millis(10)).await;
        }
        crash(&w, 2, "dies while it waits to reclaim its directory").await;
        let _ = booting.await;
        // The adopter releases it for the request; it is adopted again after
        // the TTL, and then held.
        sleep(H * 40).await;
        let held = leases(&n2);
        sleep(H * 36).await;
        assert_eq!(leases(&n2), held, "n2's directory changed hands again");
    });
}

/// A node that cannot read the lease of another node's directory, on first
/// sight or after it saw the directory released, counts the directory as
/// incomplete until a read succeeds, also one that finds no lease, and does not leave the
/// directory out of the queries it coordinates: it reads it through a view
/// and counts it as incomplete, as for a node it cannot reach, instead of
/// answering without it as if complete.
#[test]
fn a_directory_whose_lease_cannot_be_read_is_not_left_out_of_answers() {
    let sim = scripted(2);
    let (w, disk) = (sim.w.clone(), sim.disk.clone().expect("a simulated disk"));
    // A trace that n2 owns, so that it stays there.
    let members: Vec<rubato::cluster::Member> = ["n1", "n2"].iter().map(|n| rubato::cluster::Member { name: n.to_string(), addr: String::new() }).collect();
    let t = (1..).find(|t| rubato::cluster::rendezvous(&members, &tid(*t)).is_some_and(|m| m.name == "n2")).unwrap();
    sim.block_on(async {
        boot(w.clone(), 2).await;
        push_span(&w, 2, t, 1).await;

        disk.0.lock().faults.insert(1, disk::Faults { unreadable: Some("/data/nodes/n2".into()), ..Default::default() });
        boot(w.clone(), 1).await;
        sleep(LAG + Duration::from_secs(2)).await;
        let mut problems = check_trace(&w, 1, t, false).await;
        problems.extend(check_search(&w, 1, false).await);
        assert!(problems.is_empty(), "{problems:?}");

        // n1 sees n2's directory released complete; n2 starts again under a
        // newer epoch whose lease n1 cannot read, and takes a span that only
        // its WAL holds.
        disk.0.lock().faults.clear();
        shut_down(&w, 2).await;
        sleep(H * 3).await;
        let next = epoch("n2") + 1;
        let newer = format!("/data/nodes/n2/lease.{next:020}");
        disk.0.lock().faults.insert(1, disk::Faults { unreadable: Some(newer.into()), ..Default::default() });
        boot(w.clone(), 2).await;
        // A span a second keeps the trace live, so that no cut writes it to
        // a segment that a view could read.
        for s in 2..=(2 + LAG.as_secs() + 1) {
            push_span(&w, 2, t, s).await;
            sleep(Duration::from_secs(1)).await;
        }
        let mut problems = check_trace(&w, 1, t, false).await;
        problems.extend(check_search(&w, 1, false).await);
        assert!(problems.is_empty(), "after a release: {problems:?}");

        // A directory whose only lease file does not read, and then is gone:
        // once a read succeeds without finding a lease, answers are whole.
        disk.0.lock().faults.clear();
        let n9 = PathBuf::from("/data/nodes/n9");
        rt::as_node(0, || {
            rt::fs::create_dir_all(&n9).unwrap();
            rt::fs::write(n9.join(format!("lease.{:020}", 1)), b"not a lease").unwrap();
        });
        sleep(H * 3).await;
        assert!(!check_search(&w, 1, true).await.is_empty(), "an answer is whole while a lease of a listed directory does not read");
        rt::as_node(0, || rt::fs::remove_file(n9.join(format!("lease.{:020}", 1))).unwrap());
        sleep(H * 3).await;
        let problems = check_search(&w, 1, true).await;
        assert!(problems.is_empty(), "once the lease is gone: {problems:?}");
    });
}

/// The simulated disk treats a failed fsync as Linux does: the writes it
/// covered stay readable, also through a crash of another machine, but a
/// later fsync that succeeds does not make them durable, and a crash of
/// their machine loses them, while the writes before and after them survive.
#[test]
fn writes_that_a_failed_fsync_covered_are_lost_in_a_machine_crash() {
    let sim = Sim::new(5, 2, Storage::Simulated);
    let disk = sim.disk.clone().expect("a simulated disk");
    let path = Path::new("/data/f");
    let open = || rt::fs::OpenOptions::new().read(true).write(true).create(true).open(path).unwrap();
    // Writes and fsyncs as process `node`, with an fsync that fails if `eio`.
    let write = |node: u32, at: u64, bytes: &[u8], eio: bool| {
        rt::as_node(node, || {
            let f = open();
            f.write_all_at(bytes, at).unwrap();
            if eio {
                disk.0.lock().faults.insert(node, disk::Faults { eio: 1.0, ..Default::default() });
            }
            let r = f.sync_data();
            disk.0.lock().faults.clear();
            r
        })
    };
    let content = || rt::as_node(0, || rt::fs::read(path).unwrap());
    rt::as_node(0, || rt::fs::create_dir_all("/data").unwrap());
    write(1, 0, b"aaaa", false).unwrap();
    assert!(write(1, 4, b"bbbb", true).is_err(), "the fsync did not fail");
    write(1, 8, b"cccc", false).unwrap();
    write(2, 12, b"dddd", false).unwrap();
    assert_eq!(content(), b"aaaabbbbccccdddd");
    // Machine 2's unsynced write is resolved; machine 1's pages stay.
    rt::as_node(2, || open().write_all_at(b"eeee", 16).unwrap());
    disk.0.lock().crash_machine(2);
    assert_eq!(content()[..16], *b"aaaabbbbccccdddd");
    let damaged = disk.0.lock().crash_machine(1);
    assert_eq!(damaged.get("/data/f"), Some(&1), "{damaged:?}");
    assert_eq!(content()[..16], *b"aaaa\0\0\0\0ccccdddd");
}

/// A merge whose catalog commit fails at SQLite's fsync may have committed
/// all the same: the commit is in the catalog's WAL, and the next opening
/// reads the merge as committed and its inputs as deleted. The merge's files
/// therefore stay, and with them its traces.
#[test]
fn a_merge_whose_catalog_fsync_failed_keeps_its_files() {
    let sim = Sim::new(11, 1, Storage::Simulated);
    let (w, disk) = (sim.w.clone(), sim.disk.clone().expect("a simulated disk"));
    let mut cfg = store_config(Path::new("/data"), "n1", Duration::from_secs(1), None);
    cfg.compaction.interval = Duration::from_secs(86400);
    sim.block_on(async {
        let store = open_store(cfg.clone()).await.unwrap().unwrap();
        for t in 1..=6 {
            push_payload(&w, &store, t).await.unwrap();
        }
        // The traces are cut and their 20 s window closes.
        sleep(Duration::from_secs(30)).await;
        assert!(store.segments().len() > 1 && store.segments().iter().all(|s| s.seg.meta.level == 0));
        disk.0.lock().faults.insert(1, disk::Faults { sync_fails_ending: Some("catalog.db-wal"), ..Default::default() });
        let _ = rt::as_node(1, || store.compact_and_expire(rt::wall_ns()));
        disk.0.lock().faults.clear();
        // Cuts run, with nothing to cut.
        sleep(Duration::from_secs(3)).await;
        drop(store);
        crash(&w, 1, "is killed").await;
        let store = open_store(cfg).await.unwrap().unwrap();
        // Past the delete grace, the merge's inputs are removed.
        sleep(Duration::from_secs(25)).await;
        rt::as_node(1, || store.compact_and_expire(rt::wall_ns())).unwrap();
        for t in 1..=6 {
            assert!(store.find_trace(&tid(t)).unwrap().is_some(), "trace {t} is missing");
        }
    });
}

/// A node whose compaction fell ten minutes behind catches up while it takes
/// pushes, on a volume with room for half its segments again: no write
/// fails, every trace stays readable, and the backlog is merged.
#[test]
fn a_compaction_backlog_is_merged_without_filling_the_volume() {
    let sim = Sim::new(11, 1, Storage::Simulated);
    let (w, disk) = (sim.w.clone(), sim.disk.clone().expect("a simulated disk"));
    // One segment per cut, mostly span data, as in production.
    let mut cfg = StoreConfig { cut_part_bytes: 4 << 20, delete_grace: Duration::from_secs(10), ..store_config(Path::new("/data"), "n1", Duration::from_secs(5), None) };
    cfg.compaction.pass_bytes = 4 << 20;
    sim.block_on(async {
        let stalled = StoreConfig { compaction: rubato::store::CompactionConfig { interval: Duration::from_secs(86400), ..cfg.compaction.clone() }, ..cfg.clone() };
        let store = open_store(stalled).await.unwrap().unwrap();
        for t in 1..=3000 {
            push_payload(&w, &store, t).await.unwrap();
        }
        sleep(Duration::from_secs(5)).await;
        let segment_bytes: u64 = store.segments().iter().map(|s| s.seg.meta.data_bytes + s.seg.meta.index_bytes).sum();
        assert!(store.segments().iter().all(|s| s.seg.meta.level == 0));
        store.shutdown_async().await.unwrap();
        drop(store);
        crash(&w, 1, "restarts").await;

        let backlog = disk.0.lock().used;
        disk.0.lock().quota = Some(backlog + segment_bytes / 2);
        let store = open_store(cfg).await.unwrap().unwrap();
        for t in 3001..=3450 {
            let r = push_payload(&w, &store, t).await;
            assert!(r.is_ok() && !store.wal_broken(), "push of trace {t} failed with {} bytes in use: {r:?}", disk.0.lock().used);
        }
        sleep(Duration::from_secs(60)).await;
        assert_eq!(disk.0.lock().over_quota, 0, "a write failed for want of space");
        for t in (1..=3450).step_by(37) {
            assert!(store.find_trace(&tid(t)).unwrap().is_some(), "trace {t} is missing");
        }
        assert!(store.segments().iter().all(|s| s.seg.meta.level > 0), "level-0 segments are left");
    });
}

/// On a volume that reports usage 8 s late, as VAST does, a merge counts the
/// output of earlier ones until a free-space reading that began 20 s after
/// they ended, also over passes 3 s apart and while readings fail, so no
/// write fails for want of space. The merges this leaves waiting run later.
#[test]
fn merges_count_their_output_until_the_volume_reports_it() {
    for readings_fail in [false, true] {
        let sim = Sim::new(17, 1, Storage::Simulated);
        let (w, disk) = (sim.w.clone(), sim.disk.clone().expect("a simulated disk"));
        disk.0.lock().accounting_lag = Duration::from_secs(8);
        let mut cfg = StoreConfig {
            cut_part_bytes: 4 << 20,
            delete_grace: Duration::from_secs(120),
            ..store_config(Path::new("/data"), "n1", Duration::from_secs(5), None)
        };
        // Compaction runs only when the test calls it, and merges one group a pass.
        cfg.compaction.interval = Duration::from_secs(86400);
        cfg.compaction.pass_bytes = 1;
        let reserve = cfg.disk_reserve_bytes;
        let level0 = |store: &rubato::store::Store| -> (usize, u64) {
            let segs: Vec<_> = store.segments().into_iter().filter(|s| s.seg.meta.level == 0).collect();
            (segs.len(), segs.iter().map(|s| s.seg.meta.data_bytes + s.seg.meta.index_bytes).sum())
        };
        sim.block_on(async {
            let store = open_store(cfg).await.unwrap().unwrap();
            for t in 1..=600 {
                push_payload(&w, &store, t).await.unwrap();
            }
            sleep(Duration::from_secs(20)).await;
            let (segments, bytes) = level0(&store);
            // Room past the reserve for half the merges' output.
            {
                let mut fs = disk.0.lock();
                fs.quota = Some(fs.used + reserve + bytes / 2);
            }
            let pass = || {
                let s = store.clone();
                rt::as_node(1, || s.compact_and_expire(rubato::store::now_ns())).unwrap();
            };
            pass();
            let left = level0(&store).0;
            assert!(0 < left && left < segments, "{left} of {segments} level-0 segments left");
            disk.0.lock().available_fails = readings_fail;
            for i in 0..110 {
                sleep(Duration::from_secs(3)).await;
                if i == 10 {
                    disk.0.lock().available_fails = false;
                }
                pass();
                assert_eq!(disk.0.lock().over_quota, 0, "a merge failed for want of space after pass {i}, readings fail: {readings_fail}");
            }
            assert_eq!(level0(&store).0, 0, "level-0 segments are left");
            for t in (1..=600).step_by(23) {
                assert!(store.find_trace(&tid(t)).unwrap().is_some(), "trace {t} is missing");
            }
        });
    }
}

/// A volume that fills refuses pushes once its free space is within the
/// reserve, and compaction merges nothing into the reserve, so no write
/// fails. A cluster node that crashed with acknowledged spans in its WAL on
/// a volume with room for its lease but not for its WAL rewrite removes the
/// files of segments that compaction replaced first, starts, and loses no
/// acknowledged span. A segment whose index cannot be written leaves no data
/// file behind.
#[test]
fn a_full_volume_refuses_pushes_and_a_node_that_crashed_on_it_starts_again() {
    let sim = Sim::new(13, 1, Storage::Simulated);
    let (w, disk) = (sim.w.clone(), sim.disk.clone().expect("a simulated disk"));
    let mut cfg = StoreConfig {
        cut_part_bytes: 4 << 20,
        wal_file_bytes: 1 << 20,
        delete_grace: Duration::from_secs(600),
        disk_reserve_bytes: 4 << 20,
        ..store_config(Path::new("/data"), "n1", Duration::from_secs(5), None)
    };
    // Compaction runs only when the test calls it, and merges every closed window.
    cfg.compaction.interval = Duration::from_secs(86400);
    cfg.compaction.pass_bytes = u64::MAX;
    let compact = |store: &Arc<rubato::store::Store>| {
        let s = store.clone();
        rt::as_node(1, || s.compact_and_expire(rubato::store::now_ns()))
    };
    sim.block_on(async {
        let store = open_store(cfg.clone()).await.unwrap().unwrap();
        let mut acked = Vec::new();
        for t in 1..=1500 {
            push_payload(&w, &store, t).await.unwrap();
            acked.push(t);
        }
        sleep(Duration::from_secs(10)).await;
        // The merged inputs wait out the grace period.
        compact(&store).unwrap();

        let used = disk.0.lock().used;
        disk.0.lock().quota = Some(used + (8 << 20));
        let mut refused = None;
        for t in 1501..=3000 {
            match push_payload(&w, &store, t).await {
                Ok(()) => acked.push(t),
                Err(e) => {
                    refused = Some(e);
                    break;
                }
            }
        }
        let e = refused.expect("no push was refused");
        assert!(format!("{e:#}").contains("reserve"), "{e:#}");
        compact(&store).unwrap();
        assert_eq!(disk.0.lock().over_quota, 0, "a write failed for want of space");
        assert!(!store.wal_broken());

        // Acknowledged spans only in the WAL, and 64 KiB free: room for a
        // lease, not for the WAL rewrite.
        drop(store);
        crash(&w, 1, "crashes").await;
        {
            let mut fs = disk.0.lock();
            fs.quota = Some(fs.used + (64 << 10));
        }
        sleep(Duration::from_secs(600)).await;
        let server = server_config(Path::new("/data"), "n1", "10.0.0.1:3200", cfg);
        let transport = Arc::new(SimTransport { w: w.clone() });
        let (http, grpc) = (server.http, server.grpc);
        let running = rt::as_node(1, || rt::spawn(rubato::open(server, http, grpc, Some(transport)))).await.unwrap().unwrap();
        let store = running.node.store.clone();
        assert!(store.live.traces() > 0, "the WAL held no spans to replay");
        assert_eq!(disk.0.lock().over_quota, 0, "a write failed for want of space");
        push_payload(&w, &store, 3001).await.unwrap();
        acked.push(3001);
        for t in &acked {
            assert!(store.find_trace(&tid(*t)).unwrap().is_some(), "trace {t} is missing");
        }

        // The index of a cut segment cannot be written, and then can.
        disk.0.lock().faults.insert(1, disk::Faults { full: Some(".idx.tmp"), ..Default::default() });
        push_payload(&w, &store, 3002).await.unwrap();
        sleep(Duration::from_secs(10)).await;
        assert!(store.live.get(&tid(3002)).is_some(), "the cut did not fail");
        let segs = Path::new("/data/nodes/n1/segments");
        let names: BTreeSet<String> = rt::as_node(0, || rt::fs::read_dir(segs).unwrap().map(|e| e.unwrap().file_name().to_string_lossy().into_owned()).collect());
        let orphans: Vec<&String> = names.iter().filter(|n| n.strip_suffix(".data").is_some_and(|id| !names.contains(&format!("{id}.idx")))).collect();
        assert!(orphans.is_empty(), "data files without an index: {orphans:?}");
        disk.0.lock().faults.clear();
        sleep(Duration::from_secs(10)).await;
        assert_eq!(store.live.traces(), 0, "the cut succeeds once the index can be written");
        assert!(store.find_trace(&tid(3002)).unwrap().is_some());
        drop((store, running));
    });
}
