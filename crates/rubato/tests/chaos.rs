//! Seeded chaos over three real cluster processes on one data directory.
//! Writers push multi-span traces to random nodes while one seed drives
//! SIGKILLs with restarts before and after the lease TTL, SIGSTOPs shorter
//! and longer than the TTL (a node whose directory was claimed meanwhile must
//! exit as fenced and is restarted), SIGTERMs, restarts with the other
//! segment format, and network partitions between nodes (one node cut off
//! from its peers, or one direction between two, with refused or dropped
//! requests) while every node still reaches the data directory. At least
//! one node keeps running. Once the cluster heals, every node returns every
//! acknowledged span exactly once by trace ID, finds every acknowledged trace
//! in a complete search, counts at least the acknowledged spans with
//! `count_over_time`, and no node panicked.
//!
//! The schedule comes from a fixed seed, so a run in CI is reproducible;
//! `RUBATO_CHAOS_SEED` sets another seed, or `random` for a new one each run
//! (process timing still varies between runs of one seed).
//! `RUBATO_CHAOS_SECS` sets the chaos duration, 40 s by default. A
//! failure prints the seed and the event log and keeps the temporary
//! directory with the data and each node's log.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::*;
use futures_util::StreamExt;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

const NAMES: [&str; 3] = ["n1", "n2", "n3"];
const HEARTBEAT_MS: u64 = 200;
const TTL_MS: u64 = 12 * HEARTBEAT_MS;

type Acked = Arc<Mutex<BTreeMap<u64, BTreeSet<u64>>>>;
type Events = Arc<Mutex<Vec<String>>>;

enum State {
    /// Running; `ready` once `/ready` answered 200 since the start.
    Up { since: Instant, ready: bool },
    /// SIGSTOPped until `until`; `epoch` is the newest lease epoch of its directory then.
    Stopped { until: Instant, epoch: u64, long: bool },
    /// Resumed after its directory was claimed: it must exit with code 2.
    Fencing { deadline: Instant },
    Terminating { deadline: Instant },
    Down { restart_at: Instant },
}

struct Node {
    name: &'static str,
    http: u16,
    grpc: u16,
    format: i64,
    proc: Option<Server>,
    state: State,
}

struct Cluster {
    nodes: Vec<Node>,
    root: PathBuf,
    rng: StdRng,
    events: Events,
    t0: Instant,
    http: reqwest::Client,
    /// Exits other than a clean shutdown or fencing, restarted as Kubernetes would.
    unexpected: Vec<String>,
    /// Faulty links, as (from, to), and when they heal.
    partitions: Vec<(Instant, Vec<(usize, usize)>)>,
}

/// On a failing test: prints the seed and the event log, and keeps the directory.
struct Guard {
    seed: u64,
    events: Events,
    dir: Option<tempfile::TempDir>,
}

impl Drop for Guard {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            return;
        }
        let root = self.dir.take().unwrap().keep();
        eprintln!("\n==== CHAOS FAILURE, seed {0}; replay with RUBATO_CHAOS_SEED={0}\nevents:", self.seed);
        for e in self.events.lock().unwrap().iter() {
            eprintln!("  {e}");
        }
        for n in NAMES {
            eprintln!("log of {n}: {}", root.join(format!("{n}.log")).display());
        }
        eprintln!("data: {}", root.join("data").display());
    }
}

/// The newest lease epoch of `name`'s directory.
fn lease_epoch(data: &Path, name: &str) -> u64 {
    let Ok(rd) = std::fs::read_dir(data.join("nodes").join(name)) else { return 0 };
    rd.filter_map(|e| e.ok()?.file_name().to_str()?.strip_prefix("lease.")?.parse().ok()).max().unwrap_or(0)
}

/// Distinct free ports below the ephemeral ranges of Linux and macOS, so an
/// outgoing connection does not take a node's port while it is down.
fn ports(n: usize) -> Vec<u16> {
    let mut out = Vec::new();
    while out.len() < n {
        let p = rand::rng().random_range(20_000..30_000);
        if !out.contains(&p) && std::net::TcpListener::bind(("127.0.0.1", p)).is_ok() {
            out.push(p);
        }
    }
    out
}

impl Cluster {
    fn log(&self, i: usize, msg: String) {
        let line = format!("{:8.3}s {} {msg}", self.t0.elapsed().as_secs_f64(), self.nodes[i].name);
        self.events.lock().unwrap().push(line);
    }

    fn spawn(&mut self, i: usize) {
        let n = &self.nodes[i];
        let log = self.root.join(format!("{}.log", n.name));
        let mut f = std::fs::OpenOptions::new().create(true).append(true).open(&log).unwrap();
        use std::io::Write;
        writeln!(f, "==== chaos: start at {:.3}s with --segment-format {}", self.t0.elapsed().as_secs_f64(), n.format).unwrap();
        let (data, hb, fmt) = (self.root.join("data"), HEARTBEAT_MS.to_string(), n.format.to_string());
        let (http, grpc) = (format!("127.0.0.1:{}", n.http), format!("127.0.0.1:{}", n.grpc));
        let args = ["--data", data.to_str().unwrap(), "--node", n.name, "--cluster", "--heartbeat-ms", &hb, "--idle-secs", "2", "--segment-format", &fmt];
        let child = Command::new(env!("CARGO_BIN_EXE_rubato"))
            .args(args)
            .args(["--http", &http, "--grpc", &grpc, "--search-threads", "2", "--block-cache-mib", "32"])
            .env("RUST_LOG", "info")
            .env("NO_COLOR", "1")
            .env("RUBATO_FAULT_INJECTION", "1")
            .env("RUBATO_DISK_RESERVE_GIB", "0")
            .stdout(f.try_clone().unwrap())
            .stderr(f)
            .spawn()
            .unwrap();
        self.log(i, format!("started, --segment-format {fmt}"));
        self.nodes[i].proc = Some(Server(child));
        self.nodes[i].state = State::Up { since: Instant::now(), ready: false };
    }

    fn signal(&self, i: usize, sig: i32) {
        unsafe { libc::kill(self.nodes[i].proc.as_ref().unwrap().0.id() as i32, sig) };
    }

    fn ready(&self, i: usize) -> bool {
        matches!(self.nodes[i].state, State::Up { ready: true, .. })
    }

    /// Plays supervisor: restarts nodes that exited as fenced or are due,
    /// resumes stopped ones, and fails on a hang. Any other exit is recorded,
    /// restarted, and fails the test after the data checks.
    async fn supervise(&mut self) {
        for i in 0..self.nodes.len() {
            let now = Instant::now();
            let n = &mut self.nodes[i];
            let exited = n.proc.as_mut().and_then(|p| p.0.try_wait().unwrap());
            let name = n.name;
            let restart = |c: &mut Self, msg: String, after_ms: u64| {
                c.log(i, msg);
                c.nodes[i].proc = None;
                c.nodes[i].state = State::Down { restart_at: now + Duration::from_millis(after_ms) };
            };
            match (&n.state, exited) {
                // Only a node paused past the TTL may fence itself; a running
                // node that fences was judged dead while alive.
                (State::Fencing { .. }, Some(s)) if s.code() == Some(2) => restart(self, "exited as fenced (2)".into(), 200),
                (State::Terminating { .. }, Some(s)) if s.success() => {
                    let after = self.rng.random_range(0..800);
                    restart(self, format!("shut down cleanly, restart in {after} ms"), after)
                }
                (_, Some(s)) => {
                    let tail: Vec<String> = std::fs::read_to_string(self.root.join(format!("{name}.log"))).unwrap().lines().rev().take(3).map(String::from).collect();
                    self.unexpected.push(format!("{name} exited with {s}: {tail:?}"));
                    restart(self, format!("exited unexpectedly with {s}"), 1000)
                }
                (State::Fencing { deadline }, None) if now > *deadline => panic!("{name} resumed after its directory was claimed and did not fence itself"),
                (State::Terminating { deadline }, None) if now > *deadline => panic!("{name} did not shut down within 30 s of SIGTERM"),
                (&State::Stopped { until, epoch, long }, None) if now >= until => {
                    let claimed = lease_epoch(&self.root.join("data"), name) > epoch;
                    // A long pause lasts until another node claimed the directory.
                    if !long || claimed || now > until + Duration::from_secs(20) {
                        self.signal(i, libc::SIGCONT);
                        let held = now - until;
                        if claimed {
                            self.log(i, format!("SIGCONT, directory claimed (late by {held:?}), must fence"));
                            self.nodes[i].state = State::Fencing { deadline: now + Duration::from_secs(10) };
                        } else {
                            self.log(i, format!("SIGCONT, directory not claimed{}", if long { " after 20 s more" } else { "" }));
                            self.nodes[i].state = State::Up { since: now, ready: false };
                        }
                    }
                }
                (&State::Down { restart_at }, None) if now >= restart_at => self.spawn(i),
                (&State::Up { since, ready: false }, None) => {
                    let url = format!("http://127.0.0.1:{}/ready", n.http);
                    if self.http.get(url).send().await.is_ok_and(|r| r.status() == 200) {
                        self.log(i, format!("ready after {:.1} s", since.elapsed().as_secs_f64()));
                        self.nodes[i].state = State::Up { since, ready: true };
                    } else {
                        assert!(since.elapsed() < Duration::from_secs(60), "{name} not ready 60 s after its start");
                    }
                }
                _ => {}
            }
        }
    }

    /// Sets or heals (`None`) the fault of `from`'s requests to `to`. A node
    /// that is down or restarts has no faults, as a new process; a ready
    /// node that still runs must take the fault.
    async fn fault(&mut self, from: usize, to: usize, fault: Option<&str>) {
        let body = serde_json::json!({ "peer": self.nodes[to].name, "fault": fault });
        let r = self.http.post(format!("http://127.0.0.1:{}/internal/faults", self.nodes[from].http)).json(&body).send().await;
        let status = r.as_ref().map(|r| r.status().as_u16());
        if self.ready(from) && !status.as_ref().is_ok_and(|s| *s == 204) {
            let exited = self.nodes[from].proc.as_mut().is_none_or(|p| p.0.try_wait().unwrap().is_some());
            assert!(exited, "{} did not take the fault {fault:?} to {}: {status:?}", self.nodes[from].name, self.nodes[to].name);
        }
    }

    /// Heals the partitions due by `until`.
    async fn heal(&mut self, until: Instant) {
        let (due, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut self.partitions).into_iter().partition(|(at, _)| *at <= until);
        self.partitions = rest;
        for (_, links) in due {
            for (a, b) in links {
                self.fault(a, b, None).await;
                self.log(a, format!("link to {} healed", self.nodes[b].name));
            }
        }
    }

    /// Disturbs one ready node, if another ready node keeps running.
    async fn disturb(&mut self) {
        let ready: Vec<usize> = (0..self.nodes.len()).filter(|&i| self.ready(i)).collect();
        if ready.len() < 2 {
            return;
        }
        let i = ready[self.rng.random_range(0..ready.len())];
        let now = Instant::now();
        match self.rng.random_range(0..5) {
            4 => {
                let kind = if self.rng.random_bool(0.5) { "refuse" } else { "blackhole" };
                let ms = self.rng.random_range(300..TTL_MS * 3);
                let others: Vec<usize> = ready.iter().copied().filter(|&j| j != i).collect();
                let links: Vec<(usize, usize)> = if self.rng.random_bool(0.6) {
                    others.iter().flat_map(|&j| [(i, j), (j, i)]).collect()
                } else {
                    vec![(i, others[self.rng.random_range(0..others.len())])]
                };
                for &(a, b) in &links {
                    self.fault(a, b, Some(kind)).await;
                }
                let what = links.iter().map(|(a, b)| format!("{}->{}", self.nodes[*a].name, self.nodes[*b].name)).collect::<Vec<_>>().join(" ");
                self.log(i, format!("partition {what} ({kind}) for {ms} ms"));
                self.partitions.push((now + Duration::from_millis(ms), links));
            }
            0 => {
                let ms = if self.rng.random_bool(0.5) { self.rng.random_range(TTL_MS * 5 / 4..TTL_MS * 3) } else { self.rng.random_range(50..TTL_MS * 3 / 4) };
                if self.rng.random_bool(0.25) {
                    self.nodes[i].format = 7 - self.nodes[i].format;
                }
                self.log(i, format!("SIGKILL, restart in {ms} ms with --segment-format {}", self.nodes[i].format));
                self.nodes[i].proc = None;
                self.nodes[i].state = State::Down { restart_at: now + Duration::from_millis(ms) };
            }
            1 => {
                let long = self.rng.random_bool(0.7);
                let ms = if long { self.rng.random_range(TTL_MS * 3 / 2..TTL_MS * 5 / 2) } else { self.rng.random_range(100..TTL_MS / 3) };
                let epoch = lease_epoch(&self.root.join("data"), self.nodes[i].name);
                self.signal(i, libc::SIGSTOP);
                self.log(i, format!("SIGSTOP for {ms} ms{}", if long { " or until its directory is claimed" } else { "" }));
                self.nodes[i].state = State::Stopped { until: now + Duration::from_millis(ms), epoch, long };
            }
            k => {
                if k == 3 {
                    self.nodes[i].format = 7 - self.nodes[i].format;
                }
                self.signal(i, libc::SIGTERM);
                self.log(i, format!("SIGTERM, restart with --segment-format {}", self.nodes[i].format));
                self.nodes[i].state = State::Terminating { deadline: now + Duration::from_secs(30) };
            }
        }
    }
}

/// Pushes traces of 2 to 5 spans in two parts, each to a random ready node,
/// recording acknowledged spans. Returns the traces and the spans it sent.
fn writer(w: u64, seed: u64, ports: Vec<u16>, up: Arc<Mutex<Vec<bool>>>, acked: Acked, stop: Arc<AtomicBool>) -> tokio::task::JoinHandle<(u64, u64)> {
    tokio::spawn(async move {
        let http = reqwest::Client::builder().timeout(Duration::from_secs(10)).build().unwrap();
        let mut rng = StdRng::seed_from_u64(seed ^ (w + 1));
        let (mut traces, mut spans) = (0, 0);
        for t in (w << 32).. {
            if stop.load(Ordering::Relaxed) {
                break;
            }
            let (n, base) = (rng.random_range(2..=5u64), now_ns());
            let split = rng.random_range(1..n);
            traces += 1;
            for ids in [1..=split, split + 1..=n] {
                let live: Vec<u16> = up.lock().unwrap().iter().zip(&ports).filter(|(u, _)| **u).map(|(_, p)| *p).collect();
                let port = if live.is_empty() { ports[rng.random_range(0..ports.len())] } else { live[rng.random_range(0..live.len())] };
                let specs: Vec<SpanSpec> = ids.map(|s| span("svc", t * 10 + s, (s > 1).then_some(t * 10 + 1), "op")).collect();
                spans += specs.len() as u64;
                let r = try_push_http(&http, &format!("http://127.0.0.1:{port}"), trace(tid(t), base, &specs)).await;
                if r.is_ok_and(|r| r.status() == 200) {
                    acked.lock().unwrap().entry(t).or_default().extend(specs.iter().map(|s| s.id));
                } else {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
            tokio::time::sleep(Duration::from_millis(rng.random_range(5..30))).await;
        }
        (traces, spans)
    })
}

async fn json(http: &reqwest::Client, url: String) -> Result<serde_json::Value, String> {
    let r = http.get(&url).send().await.map_err(|e| format!("{url}: {e}"))?;
    if r.status() != 200 {
        return Err(format!("{url}: status {}", r.status()));
    }
    r.json().await.map_err(|e| format!("{url}: {e}"))
}

/// Checks the invariants through one node; returns a summary or the problems.
async fn check(http: &reqwest::Client, port: u16, acked: &BTreeMap<u64, BTreeSet<u64>>, window: (u64, u64), limit: u64, sent: usize) -> Result<String, String> {
    use base64::Engine;
    let base = format!("http://127.0.0.1:{port}");
    let mut problems = Vec::new();
    // Trace by ID: every acknowledged span, and no span twice.
    let lookups = futures_util::stream::iter(acked.iter().map(|(t, want)| {
        let url = format!("{base}/api/traces/{}", hex::encode(tid(*t)));
        async move {
            let v = json(http, url).await?;
            let ids: Vec<u64> = v["batches"].as_array().into_iter().flatten().flat_map(|rs| rs["scopeSpans"].as_array().into_iter().flatten()).flat_map(|ss| ss["spans"].as_array().into_iter().flatten())
                .map(|sp| u64::from_be_bytes(base64::engine::general_purpose::STANDARD.decode(sp["spanId"].as_str().unwrap()).unwrap().try_into().unwrap()))
                .collect();
            let got: BTreeSet<u64> = ids.iter().copied().collect();
            let lost: Vec<_> = want.difference(&got).collect();
            if !lost.is_empty() || got.len() != ids.len() {
                return Err(format!("trace {t}: lost spans {lost:?}, {} spans returned for {} distinct", ids.len(), got.len()));
            }
            Ok(())
        }
    }));
    problems.extend(lookups.buffer_unordered(32).filter_map(async |r| r.err()).collect::<Vec<_>>().await);
    // Search: every acknowledged trace, from every part.
    let (s, e) = (window.0 / 1_000_000_000, window.1 / 1_000_000_000);
    let v = json(http, format!("{base}/api/search?q=%7B%7D&start={s}&end={e}&limit={limit}&spss=1")).await?;
    let hits: BTreeSet<&str> = v["traces"].as_array().unwrap().iter().map(|h| h["traceID"].as_str().unwrap()).collect();
    let missing = acked.keys().filter(|t| !hits.contains(hex::encode(tid(**t)).as_str())).count();
    let (done, total) = (&v["metrics"]["completedJobs"], &v["metrics"]["totalJobs"]);
    if missing > 0 || done != total {
        problems.push(format!("search: {missing} acknowledged traces missing of {} hits, completedJobs {done} of {total}", hits.len()));
    }
    // Metrics: count_over_time does not undercount.
    let q = format!("{base}/api/metrics/query_range?q=%7B%20%7D%20%7C%20count_over_time()&start={s}&end={e}&step=60s");
    let m = json(http, q).await?;
    let counted: f64 = m["series"].as_array().unwrap().iter().flat_map(|s| s["samples"].as_array().unwrap()).map(|x| x["value"].as_f64().unwrap_or(0.0)).sum();
    let want: usize = acked.values().map(|s| s.len()).sum();
    if m.get("status").is_some() || (counted as usize) < want {
        problems.push(format!("metrics: counted {counted} spans of {want} acknowledged, status {}", m["status"]));
    }
    if problems.is_empty() {
        // Spans beyond those sent and not acknowledged were counted twice (docs/operations.md, Known limitations).
        let over = counted as usize - want;
        Ok(format!("{} traces by ID, {} search hits, metrics {counted} spans: {over} over acknowledged, at least {} counted twice", acked.len(), hits.len(), over.saturating_sub(sent - want)))
    } else {
        Err(format!("{} problems, first ones:\n  {}", problems.len(), problems.iter().take(10).cloned().collect::<Vec<_>>().join("\n  ")))
    }
}

async fn members(http: &reqwest::Client, port: u16) -> Vec<String> {
    let v = json(http, format!("http://127.0.0.1:{port}/internal/members")).await.unwrap_or_default();
    let mut names: Vec<String> = v.as_array().into_iter().flatten().filter_map(|m| m["name"].as_str().map(String::from)).collect();
    names.sort();
    names
}

async fn live_traces(http: &reqwest::Client, port: u16) -> Option<f64> {
    let text = http.get(format!("http://127.0.0.1:{port}/metrics")).send().await.ok()?.text().await.ok()?;
    text.lines().find_map(|l| l.strip_prefix("rubato_live_traces{")?.split_once("} ")?.1.trim().parse().ok())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn chaos_keeps_every_acknowledged_span() {
    let env = |k: &str| std::env::var(k).ok().map(|v| v.parse::<u64>().unwrap_or_else(|_| panic!("{k}={v} is not a number")));
    let seed = match std::env::var("RUBATO_CHAOS_SEED").as_deref() {
        Ok("random") => rand::rng().random(),
        Ok(_) => env("RUBATO_CHAOS_SEED").unwrap(),
        Err(_) => 1,
    };
    let secs = env("RUBATO_CHAOS_SECS").unwrap_or(40);
    eprintln!("chaos seed {seed}, {secs} s; replay with RUBATO_CHAOS_SEED={seed}");
    let events: Events = Arc::default();
    let guard = Guard { seed, events: events.clone(), dir: Some(tempfile::tempdir().unwrap()) };
    let p = ports(6);
    let nodes = NAMES.iter().enumerate().map(|(i, &name)| Node { name, http: p[2 * i], grpc: p[2 * i + 1], format: 4, proc: None, state: State::Down { restart_at: Instant::now() } }).collect();
    let http = reqwest::Client::builder().timeout(Duration::from_secs(1)).build().unwrap();
    let root = guard.dir.as_ref().unwrap().path().to_path_buf();
    let mut c = Cluster { nodes, root, rng: StdRng::seed_from_u64(seed), events, t0: Instant::now(), http: http.clone(), unexpected: vec![], partitions: vec![] };
    let window_start = now_ns() - 60_000_000_000;
    let all_ready = |c: &Cluster| (0..NAMES.len()).all(|i| c.ready(i));
    while !all_ready(&c) {
        c.supervise().await;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let (acked, stop, up): (Acked, _, _) = (Arc::default(), Arc::new(AtomicBool::new(false)), Arc::new(Mutex::new(vec![true; NAMES.len()])));
    let http_ports: Vec<u16> = c.nodes.iter().map(|n| n.http).collect();
    let writers: Vec<_> = (0..4).map(|w| writer(w, seed, http_ports.clone(), up.clone(), acked.clone(), stop.clone())).collect();
    let chaos_end = Instant::now() + Duration::from_secs(secs);
    let mut next = Instant::now() + Duration::from_secs(1);
    loop {
        c.supervise().await;
        c.heal(Instant::now()).await;
        *up.lock().unwrap() = (0..NAMES.len()).map(|i| c.ready(i)).collect();
        let now = Instant::now();
        if now < chaos_end {
            if now >= next {
                c.disturb().await;
                next = now + Duration::from_millis(c.rng.random_range(200..2000));
            }
        } else {
            stop.store(true, Ordering::Relaxed);
            c.heal(Instant::now() + Duration::from_secs(3600)).await;
            if all_ready(&c) {
                break;
            }
            assert!(now < chaos_end + Duration::from_secs(120), "the cluster did not heal within 120 s after the chaos");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let (mut traces, mut spans) = (0, 0);
    for w in writers {
        let (t, s) = w.await.unwrap();
        (traces, spans) = (traces + t, spans + s);
    }
    let acked = acked.lock().unwrap().clone();
    let acked_spans: usize = acked.values().map(|s| s.len()).sum();
    c.log(0, format!("chaos over: {traces} traces, {spans} spans sent; {} traces, {acked_spans} spans acknowledged", acked.len()));
    assert!(acked_spans > 0, "no span was acknowledged during the chaos");

    let want: Vec<String> = NAMES.iter().map(|n| n.to_string()).collect();
    wait_for("three members on every node", Duration::from_secs(60), async || {
        for n in &c.nodes {
            if members(&http, n.http).await != want || !http.get(format!("http://127.0.0.1:{}/ready", n.http)).send().await.is_ok_and(|r| r.status() == 200) {
                return false;
            }
        }
        true
    })
    .await;
    // Forwards have settled once no node holds a live trace.
    let settle = Instant::now();
    loop {
        let live = futures_util::future::join_all(c.nodes.iter().map(|n| live_traces(&http, n.http))).await;
        if live.iter().all(|l| *l == Some(0.0)) {
            break;
        }
        if settle.elapsed() > Duration::from_secs(60) {
            for n in &c.nodes {
                let m = http.get(format!("http://127.0.0.1:{}/metrics", n.http)).send().await.unwrap().text().await.unwrap();
                eprintln!("{} /metrics:\n{m}", n.name);
            }
            panic!("live traces (n1, n2, n3) still {live:?} 60 s after the cluster healed");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    c.log(0, "settled".into());

    for n in NAMES {
        let log = std::fs::read_to_string(c.root.join(format!("{n}.log"))).unwrap();
        let panics: Vec<&str> = log.lines().filter(|l| l.contains("panicked")).collect();
        assert!(panics.is_empty(), "{n} panicked:\n{}", panics.join("\n"));
    }
    let qhttp = reqwest::Client::builder().timeout(Duration::from_secs(60)).build().unwrap();
    let window = (window_start, now_ns() + 60_000_000_000);
    for i in 0..NAMES.len() {
        // A failure is retried once after the next cut, to tell a slow settle from a loss.
        let mut r = check(&qhttp, c.nodes[i].http, &acked, window, traces + 100, spans as usize).await;
        if let Err(e) = &r {
            c.log(i, format!("check failed, retrying in 5 s: {e}"));
            tokio::time::sleep(Duration::from_secs(5)).await;
            r = check(&qhttp, c.nodes[i].http, &acked, window, traces + 100, spans as usize).await;
        }
        match r {
            Ok(s) => c.log(i, s),
            Err(e) => panic!("{} after the chaos: {e}", NAMES[i]),
        }
    }
    assert!(c.unexpected.is_empty(), "unexpected exits:\n{}", c.unexpected.join("\n"));
    let events = c.events.lock().unwrap();
    let count = |k: &str| events.iter().filter(|e| e.contains(k)).count();
    eprintln!(
        "chaos seed {seed}: {} SIGKILL, {} SIGSTOP, {} SIGTERM, {} partitions, {} fenced exits, {} pauses not claimed\n{}",
        count("SIGKILL"),
        count("SIGSTOP"),
        count("SIGTERM"),
        count("partition "),
        count("exited as fenced"),
        count("not claimed after"),
        events.iter().rev().take(5).rev().cloned().collect::<Vec<_>>().join("\n")
    );
}
