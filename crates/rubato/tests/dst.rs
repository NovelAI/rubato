//! Deterministic simulation of the lease protocol. Nodes join, leave, crash,
//! freeze and restart over a simulated shared file system with latency,
//! stalls and read errors, on tokio's paused clock, driven by one seed;
//! half of the nodes renew a sixteenth as often as the others.
//! Every write a holder acknowledges lands before the next epoch of its
//! directory is claimed, so the next holder's WAL replay sees it. Once faults
//! stop, every node is a member and every absent node's directory is served
//! by exactly one adopter.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, bail};
use futures_util::future::BoxFuture;
use parking_lot::Mutex;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use rubato::membership::{ClusterConfig, Env, Epoch, Lease, Membership, Plane};
use tokio::time::Instant;

const H: Duration = Duration::from_secs(5);

fn cfg() -> ClusterConfig {
    ClusterConfig { heartbeat: H, advertise: "sim".into(), request_timeout: Duration::from_secs(60) }
}

/// Odd slots renew a sixteenth as often, so every simulation mixes
/// heartbeats as a rolling change of `--heartbeat-ms` does, and the slower
/// nodes renew less often than the other nodes' TTL.
fn node_cfg(idx: usize) -> ClusterConfig {
    ClusterConfig { heartbeat: if idx % 2 == 1 { H * 16 } else { H }, ..cfg() }
}

/// A process's clocks. Kept apart from the world, because the protocol reads
/// them while the harness holds the world lock.
#[derive(Default)]
struct Clock {
    /// A paused VM: the monotonic clock stands still from the first instant
    /// to the second.
    vm_pause: Option<(Instant, Instant)>,
    /// Time lost to earlier VM pauses, behind the shared clock.
    lag: Duration,
    skew_ns: i64,
}

impl Clock {
    fn now(&mut self) -> Instant {
        let real = Instant::now();
        if let Some((start, end)) = self.vm_pause {
            if real < end {
                return start - self.lag;
            }
            self.lag += end - start;
            self.vm_pause = None;
        }
        real - self.lag
    }
}

#[derive(Default)]
struct Proc {
    dead: bool,
    frozen_until: Option<Instant>,
    clock: Arc<Mutex<Clock>>,
    /// Probability that a read of this process fails.
    read_errors: f64,
}

struct World {
    rng: StdRng,
    files: BTreeMap<(String, Epoch), Lease>,
    reclaim: BTreeMap<String, u64>,
    nodes: BTreeSet<String>,
    procs: BTreeMap<u64, Proc>,
    /// Every file operation waits until this instant: an NFS server stall.
    stall_until: Option<Instant>,
    /// Adopted directories open for writing, with the process that opened them.
    serving: BTreeMap<String, BTreeSet<u64>>,
    /// Acknowledged writes: directory, epoch, process, and when the write landed.
    commits: Vec<(String, Epoch, u64, Instant)>,
    /// When each epoch of each directory was claimed.
    claims: BTreeMap<(String, Epoch), Instant>,
    /// Epoch numbers claimed a second time; must stay empty.
    reused: Vec<String>,
    /// Earlier states of each directory's epoch list, for stale listings.
    history: BTreeMap<String, Vec<(Instant, Vec<Epoch>)>>,
    log: Vec<String>,
    start: Instant,
    /// Faults have stopped; chaos timers no longer change the cluster.
    settled: bool,
    /// Logs every lease read and write (RUBATO_DST_TRACE).
    trace: bool,
    /// Directories whose lease writes never return.
    hung: BTreeSet<String>,
    /// Directories whose listings take this long: one stuck path on the volume.
    slow_reads: BTreeMap<String, Duration>,
}

impl World {
    fn t(&self) -> f64 {
        Instant::now().duration_since(self.start).as_secs_f64()
    }
    fn note(&mut self, s: String) {
        let line = format!("{:9.3} {s}", self.t());
        self.log.push(line);
    }
}

type W = Arc<Mutex<World>>;

#[derive(Clone)]
struct SimEnv {
    w: W,
    pid: u64,
    clock: Arc<Mutex<Clock>>,
    start: Instant,
}

impl SimEnv {
    /// Starts process `pid` with clock `clock`.
    fn start(w: &W, pid: u64, clock: Clock) -> SimEnv {
        let clock = Arc::new(Mutex::new(clock));
        let mut wl = w.lock();
        wl.procs.insert(pid, Proc { clock: clock.clone(), ..Default::default() });
        SimEnv { w: w.clone(), pid, clock, start: wl.start }
    }

    /// Waits while the process is frozen; never returns for a crashed process.
    async fn gate(&self) {
        loop {
            let (dead, until) = {
                let w = self.w.lock();
                let p = &w.procs[&self.pid];
                (p.dead, p.frozen_until)
            };
            if dead {
                std::future::pending::<()>().await;
            }
            match until {
                Some(u) if Instant::now() < u => tokio::time::sleep_until(u).await,
                _ => return,
            }
        }
    }

    /// One file operation: it takes effect at a random point of its latency,
    /// and the process may freeze before, during or after it.
    async fn io<T>(&self, f: impl FnOnce(&mut World, u64) -> T) -> T {
        self.gate().await;
        let (before, after) = {
            let mut w = self.w.lock();
            let slow = w.rng.random_bool(0.01);
            let total = if slow { w.rng.random_range(H.as_millis() as u64 / 2..3 * H.as_millis() as u64) } else { w.rng.random_range(1..25) };
            let split = w.rng.random_range(0..=total);
            let stall = w.stall_until.map(|s| s.saturating_duration_since(Instant::now())).unwrap_or_default();
            (stall + Duration::from_millis(split), Duration::from_millis(total - split))
        };
        tokio::time::sleep(before).await;
        self.gate().await;
        let r = {
            let mut w = self.w.lock();
            f(&mut w, self.pid)
        };
        tokio::time::sleep(after).await;
        self.gate().await;
        r
    }

    fn read_error(w: &mut World, pid: u64) -> bool {
        let p = w.procs[&pid].read_errors;
        p > 0.0 && w.rng.random_bool(p)
    }
}

impl Env for SimEnv {
    fn now(&self) -> Instant {
        self.clock.lock().now()
    }

    fn wall_ns(&self) -> u64 {
        let base = 1_800_000_000_000_000_000i64 + Instant::now().duration_since(self.start).as_nanos() as i64;
        (base + self.clock.lock().skew_ns) as u64
    }

    fn sleep(&self, d: Duration) -> impl Future<Output = ()> + Send {
        let me = self.clone();
        async move {
            tokio::time::sleep(d).await;
            me.gate().await;
        }
    }

    fn list_nodes(&self) -> impl Future<Output = Result<Vec<String>>> + Send {
        let me = self.clone();
        async move { me.io(|w, _| Ok(w.nodes.iter().cloned().collect())).await }
    }

    fn list_epochs(&self, node: &str) -> impl Future<Output = Result<Vec<Epoch>>> + Send {
        let (me, node) = (self.clone(), node.to_string());
        async move {
            let slow = me.w.lock().slow_reads.get(&node).copied();
            if let Some(d) = slow {
                tokio::time::sleep(d).await;
            }
            me.io(move |w, pid| {
                if SimEnv::read_error(w, pid) {
                    bail!("EIO listing {node}");
                }
                // A listing can come from a cache: any earlier state of the
                // directory from the last ten minutes.
                let mut v: Vec<Epoch> = w.files.keys().filter(|(n, _)| *n == node).map(|(_, e)| *e).collect();
                if w.rng.random_bool(0.3) {
                    let now = Instant::now();
                    let old: Vec<Vec<Epoch>> = w
                        .history
                        .get(&node)
                        .map(|h| h.iter().filter(|(t, _)| now.duration_since(*t) < Duration::from_secs(600)).map(|(_, v)| v.clone()).collect())
                        .unwrap_or_default();
                    if !old.is_empty() {
                        v = old[w.rng.random_range(0..old.len())].clone();
                    }
                }
                Ok(v)
            })
            .await
        }
    }

    fn read_lease(&self, node: &str, epoch: Epoch) -> impl Future<Output = Result<Option<Lease>>> + Send {
        let (me, node) = (self.clone(), node.to_string());
        async move {
            me.io(move |w, pid| {
                if SimEnv::read_error(w, pid) {
                    bail!("EIO reading {node}/{epoch}");
                }
                let l = w.files.get(&(node.clone(), epoch)).cloned();
                if w.trace {
                    w.note(format!("p{pid} reads {node}@{epoch}: {:?}", l.as_ref().map(|l| (l.counter, l.state))));
                }
                Ok(l)
            })
            .await
        }
    }

    fn create_lease(&self, lease: &Lease) -> impl Future<Output = Result<bool>> + Send {
        let (me, lease) = (self.clone(), lease.clone());
        async move {
            me.io(move |w, pid| {
                w.nodes.insert(lease.node.clone());
                let key = (lease.node.clone(), lease.epoch);
                if w.files.contains_key(&key) {
                    return Ok(false);
                }
                w.note(format!("p{pid} claims {}@{} as {:?}", lease.node, lease.epoch, lease.state));
                if w.claims.contains_key(&key) {
                    let msg = format!("{}@{} claimed again by p{pid}", lease.node, lease.epoch);
                    w.reused.push(msg);
                }
                w.claims.insert(key.clone(), Instant::now());
                let node = lease.node.clone();
                w.files.insert(key, lease);
                let epochs: Vec<Epoch> = w.files.keys().filter(|(n, _)| *n == node).map(|(_, e)| *e).collect();
                w.history.entry(node).or_default().push((Instant::now(), epochs));
                Ok(true)
            })
            .await
        }
    }

    fn write_lease(&self, lease: &Lease) -> impl Future<Output = Result<()>> + Send {
        let (me, lease) = (self.clone(), lease.clone());
        async move {
            if me.w.lock().hung.contains(&lease.node) {
                std::future::pending::<()>().await;
            }
            me.io(move |w, _| {
                let key = (lease.node.clone(), lease.epoch);
                if !w.files.contains_key(&key) {
                    return Err(anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::NotFound)).context(format!("{}/{}", lease.node, lease.epoch)));
                }
                if w.trace {
                    w.note(format!("p{} writes {}@{} #{} {:?}", lease.instance, lease.node, lease.epoch, lease.counter, lease.state));
                }
                w.files.insert(key, lease);
                Ok(())
            })
            .await
        }
    }

    fn reclaim_requested(&self, node: &str) -> impl Future<Output = Option<u64>> + Send {
        let (me, node) = (self.clone(), node.to_string());
        async move { me.io(move |w, _| w.reclaim.get(&node).copied()).await }
    }

    fn request_reclaim(&self, node: &str, counter: u64) -> impl Future<Output = Result<()>> + Send {
        let (me, node) = (self.clone(), node.to_string());
        async move {
            me.io(move |w, _| {
                w.reclaim.insert(node, counter);
                Ok(())
            })
            .await
        }
    }

    fn clear_reclaim(&self, node: &str) -> impl Future<Output = ()> + Send {
        let (me, node) = (self.clone(), node.to_string());
        async move {
            me.io(move |w, _| {
                w.reclaim.remove(&node);
            })
            .await
        }
    }
}

/// Adopted stores: opening and releasing take time, and opening can fail.
struct SimPlane {
    env: SimEnv,
}

impl Plane for SimPlane {
    fn open_adopted(&self, node: &str, _epoch: Epoch) -> BoxFuture<'static, Result<()>> {
        let (env, node) = (self.env.clone(), node.to_string());
        Box::pin(async move {
            let (took, fail) = {
                let mut w = env.w.lock();
                (Duration::from_millis(w.rng.random_range(10..4 * H.as_millis() as u64)), w.rng.random_bool(0.05))
            };
            env.sleep(took).await;
            let mut w = env.w.lock();
            if fail {
                w.note(format!("p{} fails to open {node}", env.pid));
                bail!("simulated open failure");
            }
            w.note(format!("p{} serves {node}", env.pid));
            w.serving.entry(node).or_default().insert(env.pid);
            Ok(())
        })
    }

    fn release_adopted(&self, node: &str) -> BoxFuture<'static, bool> {
        let (env, node) = (self.env.clone(), node.to_string());
        Box::pin(async move {
            let took = Duration::from_millis(env.w.lock().rng.random_range(10..3 * H.as_millis() as u64));
            env.sleep(took).await;
            let mut w = env.w.lock();
            w.note(format!("p{} releases {node}", env.pid));
            if let Some(s) = w.serving.get_mut(&node) {
                s.remove(&env.pid);
            }
            true
        })
    }

    fn halt_adopted(&self, node: &str) {
        let mut w = self.env.w.lock();
        if let Some(s) = w.serving.get_mut(node) {
            s.remove(&self.env.pid);
        }
    }

    fn fenced(&self, why: &str) {
        let mut w = self.env.w.lock();
        w.note(format!("p{} fenced: {why}", self.env.pid));
    }
}

type M = Arc<Membership<SimEnv>>;

/// One node slot, run by a supervisor that restarts its process as Kubernetes would.
struct Slot {
    name: String,
    /// Whether the node should run; false while it is scaled down.
    want_up: bool,
    /// A clean shutdown was requested for the current process.
    leave: bool,
    current: Option<(u64, M)>,
    /// The process that is joining, before it becomes `current`.
    starting: Option<u64>,
}

type Slots = Arc<Mutex<Vec<Slot>>>;

fn running(w: &World, pid: u64) -> bool {
    let p = &w.procs[&pid];
    !p.dead && p.frozen_until.is_none_or(|u| Instant::now() >= u)
}

/// The commit gate of `cluster::Cluster::gate_for`: the process may write
/// under an epoch, and the next epoch's lease file does not exist.
async fn gate(env: &SimEnv, m: &M, dir: &str) -> Option<Epoch> {
    let epoch = m.commit_epoch(dir)?;
    matches!(env.read_lease(dir, epoch + 1).await, Ok(None)).then_some(epoch)
}

/// Writes to every directory the process holds, checking the epoch in memory
/// before each write and the whole gate after it, as the WAL does, and
/// records acknowledged writes.
async fn writer(env: SimEnv, m: M) {
    loop {
        let pause = Duration::from_millis(env.w.lock().rng.random_range(5..100));
        env.sleep(pause).await;
        if m.is_stopping() || m.is_fenced() {
            return;
        }
        for dir in m.held() {
            let Some(epoch) = m.commit_epoch(&dir) else { continue };
            let landed = env.io(|_, _| Instant::now()).await;
            if gate(&env, &m, &dir).await == Some(epoch) {
                let mut w = env.w.lock();
                if w.trace {
                    let t = landed.duration_since(w.start).as_secs_f64();
                    w.note(format!("p{} acks a write to {dir}@{epoch} that landed at {t:.3}", env.pid));
                }
                w.commits.push((dir, epoch, env.pid, landed));
            }
        }
    }
}

/// Returns once process `pid` has crashed or exited.
async fn died(w: W, pid: u64) {
    loop {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if w.lock().procs[&pid].dead {
            return;
        }
    }
}

async fn supervise(w: W, slots: Slots, idx: usize, next_pid: Arc<Mutex<u64>>) {
    loop {
        let (name, want) = {
            let s = &slots.lock()[idx];
            (s.name.clone(), s.want_up)
        };
        if !want {
            tokio::time::sleep(H).await;
            continue;
        }
        let pid = {
            let mut n = next_pid.lock();
            *n += 1;
            *n
        };
        let skew = w.lock().rng.random_range(-120_000_000_000i64..120_000_000_000);
        let env = SimEnv::start(&w, pid, Clock { skew_ns: skew, ..Default::default() });
        w.lock().note(format!("p{pid} starts as {name}"));
        slots.lock()[idx].starting = Some(pid);
        let joined = tokio::select! {
            biased;
            r = Membership::join(env.clone(), &name, node_cfg(idx), pid) => Some(r),
            _ = died(w.clone(), pid) => None,
        };
        let m = match joined {
            Some(Ok(m)) => m,
            Some(Err(e)) => {
                slots.lock()[idx].starting = None;
                w.lock().note(format!("p{pid} join failed: {e:#}"));
                w.lock().procs.get_mut(&pid).unwrap().dead = true;
                tokio::time::sleep(H).await;
                continue;
            }
            None => {
                slots.lock()[idx].starting = None;
                continue;
            }
        };
        // Opening the store, while the lease is renewed in the joining state.
        let open = Duration::from_millis(w.lock().rng.random_range(10..3 * H.as_millis() as u64));
        let activated = tokio::select! {
            biased;
            _ = async {
                env.sleep(open).await;
                m.activate(Arc::new(SimPlane { env: env.clone() })).await;
            } => true,
            _ = died(w.clone(), pid) => false,
        };
        if !activated {
            slots.lock()[idx].starting = None;
            continue;
        }
        w.lock().note(format!("p{pid} active"));
        {
            let mut sl = slots.lock();
            sl[idx].starting = None;
            sl[idx].current = Some((pid, m.clone()));
        }
        tokio::spawn(writer(env.clone(), m.clone()));
        loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if w.lock().procs[&pid].dead {
                break;
            }
            if m.is_fenced() {
                // The binary exits with status 2 when fenced.
                w.lock().note(format!("p{pid} exits fenced"));
                w.lock().procs.get_mut(&pid).unwrap().dead = true;
                break;
            }
            let (leave, want) = {
                let s = &slots.lock()[idx];
                (s.leave, s.want_up)
            };
            if leave || !want {
                slots.lock()[idx].leave = false;
                // A crash can interrupt the clean shutdown.
                tokio::select! {
                    biased;
                    _ = m.release_all(true) => w.lock().note(format!("p{pid} left cleanly")),
                    _ = died(w.clone(), pid) => {}
                }
                w.lock().procs.get_mut(&pid).unwrap().dead = true;
                break;
            }
        }
        slots.lock()[idx].current = None;
        let backoff = Duration::from_millis(w.lock().rng.random_range(100..2 * H.as_millis() as u64));
        tokio::time::sleep(backoff).await;
    }
}

async fn chaos(w: W, slots: Slots, until: Instant) {
    while Instant::now() < until {
        let pause = Duration::from_millis(w.lock().rng.random_range(500..25_000));
        tokio::time::sleep(pause).await;
        let n = slots.lock().len();
        let mut wl = w.lock();
        let i = wl.rng.random_range(0..n);
        let pid = {
            let sl = slots.lock();
            sl[i].current.as_ref().map(|(p, _)| *p).or(sl[i].starting)
        };
        match wl.rng.random_range(0..100) {
            0..20 => {
                if let Some(pid) = pid {
                    wl.procs.get_mut(&pid).unwrap().dead = true;
                    wl.note(format!("chaos: crash p{pid}"));
                }
            }
            20..45 => {
                if let Some(pid) = pid {
                    let long = wl.rng.random_bool(0.4);
                    let ms = if long { wl.rng.random_range(2 * H.as_millis() as u64..36 * H.as_millis() as u64) } else { wl.rng.random_range(100..2 * H.as_millis() as u64) };
                    let until = Instant::now() + Duration::from_millis(ms);
                    // Some freezes are VM pauses, which stop the process's clock too.
                    let vm = wl.rng.random_bool(0.3);
                    let p = wl.procs.get_mut(&pid).unwrap();
                    if p.frozen_until.is_none_or(|u| u <= Instant::now()) {
                        p.frozen_until = Some(until);
                        let mut c = p.clock.lock();
                        if vm && c.vm_pause.is_none() {
                            c.vm_pause = Some((Instant::now(), until));
                        }
                        drop(c);
                        wl.note(format!("chaos: {} p{pid} for {ms} ms", if vm { "pause the VM of" } else { "freeze" }));
                    }
                }
            }
            45..60 => {
                slots.lock()[i].leave = true;
                wl.note(format!("chaos: n{i} leaves and comes back"));
            }
            60..70 => {
                let down = wl.rng.random_range(H.as_millis() as u64..60 * H.as_millis() as u64);
                slots.lock()[i].want_up = false;
                slots.lock()[i].leave = true;
                wl.note(format!("chaos: n{i} scaled down for {down} ms"));
                let slots = slots.clone();
                let w = w.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(down)).await;
                    if !w.lock().settled {
                        slots.lock()[i].want_up = true;
                    }
                });
            }
            70..80 => {
                let ms = wl.rng.random_range(H.as_millis() as u64..30 * H.as_millis() as u64);
                wl.stall_until = Some(Instant::now() + Duration::from_millis(ms));
                wl.note(format!("chaos: file server stalls for {ms} ms"));
            }
            80..90 => {
                if let Some(pid) = pid {
                    wl.procs.get_mut(&pid).unwrap().read_errors = 0.5;
                    wl.note(format!("chaos: p{pid} gets read errors"));
                }
            }
            _ => {
                if let Some(pid) = pid {
                    let skew = wl.rng.random_range(-600_000_000_000i64..600_000_000_000);
                    wl.procs.get_mut(&pid).unwrap().clock.lock().skew_ns = skew;
                    wl.note(format!("chaos: p{pid} clock skew {skew} ns"));
                }
            }
        }
    }
    // Faults stop: errors end, frozen processes resume.
    let mut wl = w.lock();
    let now = Instant::now();
    for p in wl.procs.values_mut() {
        p.read_errors = 0.0;
        p.frozen_until = None;
        let mut c = p.clock.lock();
        if let Some((start, end)) = c.vm_pause.take() {
            c.lag += end.min(now) - start;
        }
    }
    wl.stall_until = None;
    wl.settled = true;
}

/// The cluster state once faults stop: every wanted node is an accepting
/// member of every running process, and every other node's directory is held
/// and served by exactly one running process.
fn healthy(w: &World, slots: &[Slot]) -> Result<(), String> {
    let up: Vec<&Slot> = slots.iter().filter(|s| s.want_up).collect();
    let want: Vec<String> = up.iter().map(|s| s.name.clone()).collect();
    for s in &up {
        let Some((pid, m)) = &s.current else { return Err(format!("{} has no process", s.name)) };
        if !running(w, *pid) || !m.accepting() {
            return Err(format!("{} (p{pid}) is not accepting", s.name));
        }
        let members: Vec<String> = m.members().into_iter().map(|x| x.name).collect();
        if members != want {
            return Err(format!("{} sees members {members:?}, want {want:?}", s.name));
        }
    }
    for s in slots.iter().filter(|s| !s.want_up) {
        let holders: Vec<u64> = up.iter().filter_map(|u| u.current.as_ref()).filter(|(_, m)| m.held().contains(&s.name)).map(|(p, _)| *p).collect();
        let serving: Vec<u64> = w.serving.get(&s.name).map(|v| v.iter().copied().filter(|p| running(w, *p)).collect()).unwrap_or_default();
        if holders.len() != 1 || serving != holders {
            return Err(format!("{} is held by {holders:?} and served by {serving:?}", s.name));
        }
    }
    for u in &up {
        if let Some((pid, m)) = &u.current {
            for dir in m.held() {
                if dir != u.name && want.contains(&dir) {
                    return Err(format!("p{pid} still holds {dir}, whose node runs"));
                }
            }
        }
    }
    // A running process serves only directories it holds.
    for (dir, pids) in &w.serving {
        for pid in pids.iter().filter(|p| running(w, **p)) {
            let holds = slots.iter().filter_map(|s| s.current.as_ref()).any(|(p, m)| p == pid && m.held().contains(dir));
            if !holds {
                return Err(format!("p{pid} serves {dir} without holding it"));
            }
        }
    }
    Ok(())
}

/// A world for seed `seed`, with no node started.
fn world(seed: u64) -> W {
    Arc::new(Mutex::new(World {
        rng: StdRng::seed_from_u64(seed),
        files: BTreeMap::new(),
        reclaim: BTreeMap::new(),
        nodes: BTreeSet::new(),
        procs: BTreeMap::new(),
        stall_until: None,
        serving: BTreeMap::new(),
        commits: Vec::new(),
        claims: BTreeMap::new(),
        reused: Vec::new(),
        history: BTreeMap::new(),
        log: Vec::new(),
        start: Instant::now(),
        settled: false,
        trace: std::env::var_os("RUBATO_DST_TRACE").is_some(),
        hung: BTreeSet::new(),
        slow_reads: BTreeMap::new(),
    }))
}

fn paused_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread().enable_time().start_paused(true).build().unwrap()
}

/// Runs one seed and returns the event log; panics on a violated invariant.
fn simulate(seed: u64, nodes: usize, fault_time: Duration) -> Vec<String> {
    paused_runtime().block_on(async move {
        let w = world(seed);
        let slots: Slots = Arc::new(Mutex::new(
            (0..nodes).map(|i| Slot { name: format!("n{i}"), want_up: true, leave: false, current: None, starting: None }).collect(),
        ));
        let next_pid = Arc::new(Mutex::new(0u64));
        for i in 0..nodes {
            tokio::spawn(supervise(w.clone(), slots.clone(), i, next_pid.clone()));
        }
        chaos(w.clone(), slots.clone(), Instant::now() + fault_time).await;

        // After the faults, some nodes stay away for good; at least one runs.
        {
            let mut wl = w.lock();
            let mut sl = slots.lock();
            for s in sl.iter_mut() {
                s.want_up = true;
            }
            let gone = wl.rng.random_range(0..nodes);
            for s in sl.iter_mut().take(gone) {
                s.want_up = false;
                // A process of a node that stays away stops, also mid-join.
                if let Some(pid) = s.starting.take() {
                    wl.procs.get_mut(&pid).unwrap().dead = true;
                }
                s.leave = s.current.is_some() && wl.rng.random_bool(0.5);
                if !s.leave
                    && let Some((pid, _)) = &s.current
                {
                    wl.procs.get_mut(pid).unwrap().dead = true;
                }
            }
            wl.note(format!("faults stop; {gone} nodes stay away"));
        }
        // As many retries as for the default heartbeat, at the slow nodes' TTL:
        // a slow node retries a failed adoption a slow TTL later.
        let deadline = Instant::now() + node_cfg(1).ttl() * 20;
        let mut ok_streak = 0;
        let mut last_err = String::new();
        while Instant::now() < deadline && ok_streak < 3 {
            tokio::time::sleep(H).await;
            let r = {
                let wl = w.lock();
                let sl = slots.lock();
                healthy(&wl, &sl)
            };
            match r {
                Ok(()) => ok_streak += 1,
                Err(e) => {
                    ok_streak = 0;
                    last_err = e;
                }
            }
        }
        // Once healthy, the cluster stays put: nobody claims anything more.
        let claims_when_healthy = w.lock().claims.len();
        if ok_streak >= 3 {
            tokio::time::sleep(cfg().ttl() * 3).await;
        }
        let mut wl = w.lock();
        let later_claims = wl.claims.len() - claims_when_healthy;
        // An acknowledged write lands before the next epoch is claimed.
        let mut late = Vec::new();
        for (d, e, p, landed) in &wl.commits {
            if let Some(next) = wl.claims.get(&(d.clone(), e + 1))
                && landed >= next
            {
                late.push(format!("p{p} wrote {d}@{e} at {:?}, after epoch {} was claimed at {:?}", *landed - wl.start, e + 1, *next - wl.start));
            }
        }
        if let Ok(path) = std::env::var("RUBATO_DST_LOG") {
            let _ = std::fs::write(format!("{path}.{seed}"), wl.log.join("\n"));
        }
        let tail = wl.log.iter().rev().take(60).rev().cloned().collect::<Vec<_>>().join("\n");
        assert!(late.is_empty(), "seed {seed}: acknowledged writes landed after a newer claim: {:?}\n{tail}", &late[..late.len().min(5)]);
        assert!(wl.reused.is_empty(), "seed {seed}: epoch numbers claimed twice: {:?}\n{tail}", wl.reused);
        assert_eq!(later_claims, 0, "seed {seed}: {later_claims} claims after the cluster became healthy\n{tail}");
        assert!(ok_streak >= 3, "seed {seed}: cluster did not become healthy: {last_err}\n{tail}");
        assert!(!wl.commits.is_empty(), "seed {seed}: no writes happened");
        let note = format!("healthy at {:.1} s with {} acknowledged writes", wl.t(), wl.commits.len());
        wl.note(note);
        std::mem::take(&mut wl.log)
    })
}

#[test]
fn cluster_stays_safe_and_heals_under_faults() {
    let seeds: u64 = std::env::var("RUBATO_DST_SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(24);
    let first: u64 = std::env::var("RUBATO_DST_FIRST_SEED").ok().and_then(|s| s.parse().ok()).unwrap_or(0);
    for seed in first..first + seeds {
        let nodes = 3 + (seed % 3) as usize;
        simulate(seed, nodes, Duration::from_secs(900));
    }
}

#[test]
fn a_seed_replays_identically() {
    let a = simulate(7, 4, Duration::from_secs(300));
    let b = simulate(7, 4, Duration::from_secs(300));
    assert_eq!(a, b);
}

/// A world holding the lease of `n9`, a node that died long ago.
fn world_with_dead_n9() -> W {
    let w = world(1);
    let gone = Lease { node: "n9".into(), holder: "n9".into(), instance: 99, addr: String::new(), epoch: 1, counter: 1, wall_ns: 0, state: rubato::membership::LeaseState::Active, complete: true, heartbeat_ms: 0 };
    w.lock().files.insert(("n9".into(), 1), gone);
    w.lock().nodes.insert("n9".into());
    w
}

/// Starts process `pid` as node `name`.
async fn start_member(w: &W, pid: u64, name: &str) -> Arc<Membership<SimEnv>> {
    let env = SimEnv::start(w, pid, Clock::default());
    let m = Membership::join(env.clone(), name, cfg(), pid).await.unwrap();
    m.activate(Arc::new(SimPlane { env })).await;
    m
}

/// A lease write that never returns, for an adopted directory, holds back
/// neither the node's own renewals nor its commit gate.
#[test]
fn a_hung_adopted_lease_does_not_stop_own_renewals() {
    paused_runtime().block_on(async {
        let w = world_with_dead_n9();
        let m = start_member(&w, 1, "n0").await;
        let adopted = async {
            while m.commit_epoch("n9").is_none() {
                tokio::time::sleep(H).await;
            }
        };
        tokio::time::timeout(cfg().ttl() * 10, adopted).await.expect("n9 adopted");
        w.lock().hung.insert("n9".into());
        tokio::time::sleep(cfg().ttl()).await;
        assert!(!m.is_fenced());
        let open = async {
            while m.commit_epoch("n0").is_none() {
                tokio::time::sleep(H / 4).await;
            }
        };
        tokio::time::timeout(cfg().fence() * 2, open).await.expect("own commit gate open while n9's renewal hangs");
        assert!(m.commit_epoch("n9").is_none(), "the hung directory's gate closes");
    });
}

/// A read of one directory that stalls for longer than a TTL, while every
/// other operation stays fast, costs no renewing node its directory.
#[test]
fn a_slow_read_of_one_directory_fences_nobody() {
    paused_runtime().block_on(async {
        let w = world_with_dead_n9();
        let mut ms = Vec::new();
        for (pid, name) in [(1, "n0"), (2, "n1"), (3, "n2")] {
            ms.push(start_member(&w, pid, name).await);
        }
        tokio::time::sleep(cfg().ttl() * 4).await;
        assert!(ms.iter().all(|m| m.members().len() == 3 && !m.is_fenced()), "settled with n9 adopted");
        let claims = w.lock().claims.len();
        w.lock().slow_reads.insert("n9".into(), cfg().ttl() + cfg().ttl() / 5);
        tokio::time::sleep(cfg().ttl() * 4).await;
        let wl = w.lock();
        let fenced: Vec<&str> = ms.iter().filter(|m| m.is_fenced()).map(|m| m.name.as_str()).collect();
        assert!(fenced.is_empty(), "fenced {fenced:?} after {} new claims\n{}", wl.claims.len() - claims, wl.log.join("\n"));
        assert_eq!(wl.claims.len(), claims, "no directory is claimed again");
    });
}
