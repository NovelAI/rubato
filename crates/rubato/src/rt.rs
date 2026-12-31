//! The runtime seam. The node reads time, sleeps, starts tasks and threads,
//! runs blocking and parallel work, and draws nonces through this module.
//!
//! In production each function is the call it replaces. A deterministic
//! simulation installs a [`Sim`] on the thread that runs its single-threaded
//! tokio runtime, with tokio's clock paused. On that thread tasks run one at a
//! time, blocking work runs inline, so simulated time does not advance under
//! it, parallel work runs sequentially, the long-running loops that production
//! runs on threads of their own run as tasks, and every task belongs to the
//! simulated process that started it, so that the simulation can stop, pause
//! and crash one process. Files go through [`fs`], which a simulation can
//! serve from a simulated disk.

pub mod fs;

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// What a simulation provides. Installed per thread with [`install`].
pub trait Sim: 'static {
    /// The wall clock of simulated process `node`, in nanoseconds since the epoch.
    fn wall_ns(&self, node: u32) -> u64;
    /// How far the monotonic clock of process `node` is behind the
    /// simulation's: the time it stood still in pauses of its VM.
    fn clock_lag(&self, node: u32) -> Duration;
    /// A number from the simulation's seeded generator.
    fn random(&self) -> u64;
    /// A task of process `node` started.
    fn spawned(&self, node: u32, task: tokio::task::AbortHandle);
    /// Whether the tasks of process `node` are paused; if so, the simulation
    /// wakes `waker` when they resume.
    fn paused(&self, node: u32, waker: &Waker) -> bool;
    /// An event at a point that the simulation checks.
    fn probe(&self, node: u32, p: Probe<'_>);
    /// The simulated disk, if files are simulated.
    fn disk(&self) -> Option<Rc<dyn fs::Disk>>;
    /// Takes the disk time process `node` owes: its accesses completed at
    /// once, and the process waits this long at its next [`io_wait`].
    fn io_debt(&self, node: u32) -> Duration;
    /// Whether the disk of process `node` is slow now. A wait for disk time
    /// ends early once it is not, as a recovered disk completes the accesses
    /// it held up.
    fn disk_slow(&self, node: u32) -> bool;
}

/// Events the simulation observes. Production ignores them.
#[derive(Debug)]
pub enum Probe<'a> {
    /// A WAL in `dir` is about to write a commit.
    WalWrite { dir: &'a std::path::Path },
    /// The commit written last by the WAL in `dir` passed the check after
    /// its write, and is acknowledged.
    WalAcked { dir: &'a std::path::Path },
    /// Owners stored these traces, which leave this node's live data.
    Forwarded { traces: &'a [crate::otlp::TraceId] },
    /// The store in `dir` appended these fragments to its WAL, which
    /// acknowledged them.
    Appended { dir: &'a std::path::Path, fragments: &'a [crate::otlp::Fragment] },
    /// An fsync of the WAL in `dir` failed after records were acknowledged:
    /// they may never become durable until a later opening rewrites them.
    WalSyncFailed { dir: &'a std::path::Path },
    /// An opening of the WAL in `dir` rewrote and fsynced every file that
    /// holds records to replay.
    WalRewritten { dir: &'a std::path::Path },
}

thread_local! {
    static ACTIVE: Cell<bool> = const { Cell::new(false) };
    static SIM: RefCell<Option<Rc<dyn Sim>>> = const { RefCell::new(None) };
    /// The simulated process whose task runs now; 0 outside any.
    static NODE: Cell<u32> = const { Cell::new(0) };
}

/// Installs a simulation on this thread, or removes it with `None`.
pub fn install(sim: Option<Rc<dyn Sim>>) {
    ACTIVE.with(|a| a.set(sim.is_some()));
    SIM.with(|s| *s.borrow_mut() = sim);
}

/// Whether this thread runs a simulation.
#[inline]
pub fn is_sim() -> bool {
    ACTIVE.with(|a| a.get())
}

fn with_sim<R>(f: impl FnOnce(&dyn Sim) -> R) -> R {
    let sim = SIM.with(|s| s.borrow().clone()).expect("a simulation is installed");
    f(&*sim)
}

/// The simulated process whose task runs now; 0 outside any.
pub fn current_node() -> u32 {
    NODE.with(|n| n.get())
}

/// Runs `f` as simulated process `node`: tasks it spawns belong to `node`.
pub fn as_node<R>(node: u32, f: impl FnOnce() -> R) -> R {
    let prev = NODE.with(|n| n.replace(node));
    let r = f();
    NODE.with(|n| n.set(prev));
    r
}

/// The monotonic clock.
#[inline]
pub fn now() -> Instant {
    if !is_sim() {
        return Instant::now();
    }
    let now = tokio::time::Instant::now().into_std();
    let lag = with_sim(|s| s.clock_lag(current_node()));
    now.checked_sub(lag).unwrap_or(now)
}

/// Time passed since `t` on the monotonic clock.
#[inline]
pub fn elapsed(t: Instant) -> Duration {
    now().saturating_duration_since(t)
}

/// The wall clock in nanoseconds since the Unix epoch.
pub fn wall_ns() -> u64 {
    if is_sim() {
        return with_sim(|s| s.wall_ns(current_node()));
    }
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_nanos() as u64).unwrap_or(0)
}

/// Waits out the disk time this process's file accesses took in a
/// simulation. Files are accessed synchronously and at once there; the time
/// they would take passes here instead, at the next point where the caller
/// may wait anyway. Returns at once outside a simulation.
#[inline]
pub async fn io_wait() {
    if is_sim() {
        let node = current_node();
        let mut d = with_sim(|s| s.io_debt(node));
        while !d.is_zero() {
            let step = d.min(Duration::from_millis(100));
            tokio::time::sleep(step).await;
            d -= step;
            if !with_sim(|s| s.disk_slow(node)) {
                break;
            }
        }
    }
}

/// A number distinct from every earlier one of this process: a counter, or
/// in a simulation a number from its seeded generator, so that a seed does
/// not depend on the simulations that ran before it in the process.
pub fn unique() -> u64 {
    if is_sim() {
        return with_sim(|s| s.random());
    }
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// The operating system's process ID, or 0 in a simulation, whose processes
/// share one, so that a seed's files do not depend on the process running it.
pub fn pid() -> u32 {
    if is_sim() { 0 } else { std::process::id() }
}

/// A string distinct per process start, for nonces that only need to differ
/// between processes.
pub fn process_tag() -> String {
    if is_sim() {
        return format!("sim-{}", with_sim(|s| s.random()));
    }
    format!("{}-{}", std::process::id(), wall_ns())
}

pub async fn sleep(d: Duration) {
    tokio::time::sleep(d).await
}

/// Blocks the calling thread for `d`. In a simulation it returns at once:
/// time only advances while every task waits.
pub fn thread_sleep(d: Duration) {
    if !is_sim() {
        std::thread::sleep(d);
    }
}

/// How many threads parallel work may use: `n`, or 1 in a simulation.
#[inline]
pub fn threads(n: usize) -> usize {
    if is_sim() { 1 } else { n }
}

/// Starts a task, as `tokio::spawn`. In a simulation the task belongs to the
/// process that starts it.
#[track_caller]
pub fn spawn<F>(f: F) -> tokio::task::JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    if !is_sim() {
        return tokio::spawn(f);
    }
    let node = current_node();
    let h = tokio::spawn(Scoped { node, fut: Some(Box::pin(f)) });
    with_sim(|s| s.spawned(node, h.abort_handle()));
    h
}

/// A future that runs, and is dropped, as simulated process `node`: the
/// last owner of a file or a database connection may be a task, which an
/// aborted process drops.
struct Scoped<F> {
    node: u32,
    fut: Option<Pin<Box<F>>>,
}

impl<F: Future> Future for Scoped<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let this = self.get_mut();
        if with_sim(|s| s.paused(this.node, cx.waker())) {
            return Poll::Pending;
        }
        as_node(this.node, || this.fut.as_mut().expect("polled after drop").as_mut().poll(cx))
    }
}

impl<F> Drop for Scoped<F> {
    fn drop(&mut self) {
        let fut = self.fut.take();
        as_node(self.node, || drop(fut));
    }
}

/// Runs a long-running loop. Production gives it a thread of its own with a
/// single-threaded runtime for its timers, so blocking calls in it hold up
/// nothing else; a simulation runs it as a task.
pub fn spawn_dedicated<F, Fut>(name: &str, make: F) -> std::io::Result<()>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    if is_sim() {
        spawn(make());
        return Ok(());
    }
    let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build()?;
    let thread = name.to_string();
    std::thread::Builder::new().name(name.into()).spawn(move || {
        // A dedicated loop that panics, such as the WAL writer, would leave a
        // process that looks alive and keeps its leases but no longer writes,
        // compacts or expires data. The process ends instead, so that it is
        // restarted.
        if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| runtime.block_on(make()))).is_err() {
            tracing::error!(thread, "a dedicated thread panicked; aborting the process");
            std::process::abort();
        }
    })?;
    Ok(())
}

/// Runs blocking work, as `spawn_blocking`. A simulation runs it inline.
pub async fn blocking<T, F>(f: F) -> anyhow::Result<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    if is_sim() {
        let r = f();
        io_wait().await;
        return Ok(r);
    }
    Ok(tokio::task::spawn_blocking(f).await?)
}

/// `blocking`, for work that returns a `Result`.
pub(crate) async fn try_blocking<T: Send + 'static>(f: impl FnOnce() -> anyhow::Result<T> + Send + 'static) -> anyhow::Result<T> {
    blocking(f).await?
}

/// Runs a future that blocks its thread between awaits, such as a segment
/// cut, on a blocking thread. A simulation awaits it inline.
pub async fn blocking_async<T, F, Fut>(make: F) -> anyhow::Result<T>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = T>,
    T: Send + 'static,
{
    if is_sim() {
        let r = make().await;
        io_wait().await;
        return Ok(r);
    }
    let h = tokio::runtime::Handle::current();
    Ok(tokio::task::spawn_blocking(move || h.block_on(make())).await?)
}

/// Waits for `f` on the calling thread, a blocking thread of a tokio
/// runtime, such as one that `spawn_blocking` starts. Not available in a
/// simulation, whose only thread runs every task.
pub fn block_on<F: Future>(f: F) -> F::Output {
    assert!(!is_sim(), "block_on in a simulation would stop every task");
    tokio::runtime::Handle::current().block_on(f)
}

/// Maps `f` over `items` on one scoped thread per item, keeping the order. A
/// simulation maps them in order on its thread. A panic of `f` is an error.
pub fn scope_map<T: Sync, R: Send>(items: &[T], f: impl Fn(&T) -> anyhow::Result<R> + Sync) -> Vec<anyhow::Result<R>> {
    if is_sim() {
        return items
            .iter()
            .map(|item| std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(item))).unwrap_or_else(|_| Err(anyhow::anyhow!("a worker thread panicked"))))
            .collect();
    }
    std::thread::scope(|sc| {
        let f = &f;
        let handles: Vec<_> = items.iter().map(|item| sc.spawn(move || f(item))).collect();
        handles.into_iter().map(|h| h.join().unwrap_or_else(|_| Err(anyhow::anyhow!("a worker thread panicked")))).collect()
    })
}

/// Reports an event to the simulation, if one runs.
#[inline]
pub fn probe(p: Probe<'_>) {
    if is_sim() {
        with_sim(|s| s.probe(current_node(), p));
    }
}

/// The hasher of the node's hash maps: as `RandomState` in production, and
/// seeded by the simulation, so that iteration orders repeat with the seed.
#[derive(Clone)]
pub enum Hasher {
    Random(std::hash::RandomState),
    Seeded(u64),
}

impl Default for Hasher {
    #[inline]
    fn default() -> Self {
        if is_sim() { Hasher::Seeded(with_sim(|s| s.random())) } else { Hasher::Random(std::hash::RandomState::new()) }
    }
}

impl std::hash::BuildHasher for Hasher {
    type Hasher = std::hash::DefaultHasher;

    #[inline]
    fn build_hasher(&self) -> std::hash::DefaultHasher {
        match self {
            Hasher::Random(r) => r.build_hasher(),
            Hasher::Seeded(seed) => {
                use std::hash::Hasher as _;
                let mut h = std::hash::DefaultHasher::new();
                h.write_u64(*seed);
                h
            }
        }
    }
}

pub type HashMap<K, V> = std::collections::HashMap<K, V, Hasher>;
pub type HashSet<T> = std::collections::HashSet<T, Hasher>;
