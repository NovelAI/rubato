//! The lease protocol: claiming, renewing, observing, adopting and releasing
//! node directories.
//!
//! Each node directory holds one lease file per epoch, `lease.<epoch>`. A
//! process claims a directory by creating the next epoch's file exclusively,
//! so of two concurrent claimers exactly one succeeds, without a waiting
//! period. A holder rewrites only its own epoch's file. A late write from a
//! process that lost the directory therefore lands in a stale file and cannot
//! overwrite a newer claim. After every renewal the holder checks that no newer
//! epoch exists; if one does, it stops writing.
//!
//! A lease is alive while its counter keeps changing, judged on the observer's
//! own monotonic clock, so wall-clock skew between hosts plays no part.
//!
//! Before every write, a holder checks in memory that its renewals are
//! current ([`Membership::commit_epoch`]); after the write and before it
//! acknowledges it, the holder checks that the next epoch's lease file does
//! not exist. Lease files are never deleted: an epoch number is then never
//! claimed twice, and probing upwards from any listing, however stale,
//! reaches the current epoch. A holder's acknowledged writes therefore all
//! end before a newer claim lands, so a claimer may write as soon as its
//! claim exists, without waiting, and a holder whose clock stopped (a paused
//! VM) cannot acknowledge a write after losing its directory. With a WAL sync
//! interval the file check runs with each fsync instead, and a holder can
//! acknowledge up to one interval of writes after a newer claim lands; the
//! new holder does not replay them. This needs file lookups that are not
//! served from a negative cache: on NFS, a mount with `lookupcache=pos` or
//! `none`.
//!
//! The members are the nodes whose current lease is `Active`, held by the
//! node itself, and alive. A directory whose lease is dead, or released for longer
//! than the TTL, is adopted by the rendezvous winner of its name over the
//! members.
//!
//! The protocol runs against [`Env`], which provides the clock and the file
//! operations. The binary uses [`FsEnv`]; the deterministic simulation test
//! uses a simulated file system on tokio's paused clock.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use futures_util::future::BoxFuture;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use crate::rt::fs;

pub type Epoch = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LeaseState {
    /// The node holds its own directory and is opening it.
    Joining,
    /// The node holds its own directory and accepts spans.
    Active,
    /// Another node holds the directory and serves its data.
    Adopted,
    /// Nobody holds the directory.
    Released,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Lease {
    /// The node whose directory this is.
    pub node: String,
    /// The node that holds the lease: the node itself, or its adopter.
    pub holder: String,
    /// An ID of the holding process, distinct per process start.
    pub instance: u64,
    /// The holder's internal HTTP address.
    pub addr: String,
    pub epoch: Epoch,
    pub counter: u64,
    /// The holder's wall clock, for operators only; the protocol does not use it.
    pub wall_ns: u64,
    pub state: LeaseState,
    /// For a released lease: whether the directory's segments hold all its
    /// spans. A holder that could not replay the WAL releases with false, and
    /// views of the directory then count as incomplete.
    #[serde(default = "complete_default")]
    pub complete: bool,
    /// The holder's heartbeat in milliseconds; 0 in leases of versions that
    /// did not record it. Observers wait for the longer of their own TTL and
    /// the holder's, so a node configured with a shorter heartbeat does not
    /// take a live holder's renewal interval for its death.
    #[serde(default)]
    pub heartbeat_ms: u64,
}

/// Heartbeats a lease's counter may stand still before it is dead.
const TTL_HEARTBEATS: u32 = 12;
/// Heartbeats a joining process watches a lease before it claims the
/// directory.
const TAKEOVER_HEARTBEATS: u32 = 2;

impl Lease {
    fn heartbeat(&self) -> Duration {
        Duration::from_millis(self.heartbeat_ms)
    }

    /// How long this lease's counter may stand still before an observer
    /// with heartbeat `own` treats it as dead.
    fn ttl(&self, own: &ClusterConfig) -> Duration {
        own.ttl().max(self.heartbeat().saturating_mul(TTL_HEARTBEATS))
    }

    /// How long a process with heartbeat `own` watches this lease before it
    /// takes the directory over.
    fn takeover_wait(&self, own: &ClusterConfig) -> Duration {
        own.takeover_wait().max(self.heartbeat().saturating_mul(TAKEOVER_HEARTBEATS))
    }
}

fn complete_default() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Member {
    pub name: String,
    pub addr: String,
}

#[derive(Debug, Clone)]
pub struct ClusterConfig {
    pub heartbeat: Duration,
    /// The address peers use to reach this node's HTTP port.
    pub advertise: String,
    pub request_timeout: Duration,
}

impl ClusterConfig {
    /// A lease whose counter stands still this long is dead.
    pub fn ttl(&self) -> Duration {
        self.heartbeat * TTL_HEARTBEATS
    }
    /// A holder stops writing when its last successful renewal started longer
    /// ago than this.
    pub fn fence(&self) -> Duration {
        self.heartbeat * 3
    }
    /// How long a joining node watches a lease that a process may still hold
    /// before it claims the directory. A live holder renews every heartbeat
    /// on a task of its own. The wait protects a live holder from a
    /// misconfigured second process with the same name; safety does not
    /// depend on it, because a holder checks for newer claims before it
    /// acknowledges a write.
    pub fn takeover_wait(&self) -> Duration {
        self.heartbeat * TAKEOVER_HEARTBEATS
    }
    /// How long a forwarded push waits for its owner before the forwarder
    /// retries it; the spans stay live on the receiving node meanwhile.
    pub fn forward_timeout(&self) -> Duration {
        self.heartbeat.max(Duration::from_secs(2)).min(self.request_timeout)
    }
}

/// The rendezvous hash score of `key` for node `name`.
pub fn score(name: &str, key: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in name.as_bytes().iter().chain([0xffu8].iter()).chain(key) {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h ^= h >> 30;
    h = h.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

pub fn rendezvous<'a>(members: &'a [Member], key: &[u8]) -> Option<&'a Member> {
    members.iter().max_by_key(|m| (score(&m.name, key), m.name.as_str()))
}

/// The clock and file operations of one process.
pub trait Env: Send + Sync + 'static {
    fn now(&self) -> Instant;
    fn wall_ns(&self) -> u64;
    fn sleep(&self, d: Duration) -> impl Future<Output = ()> + Send;
    /// Names of the node directories.
    fn list_nodes(&self) -> impl Future<Output = Result<Vec<String>>> + Send;
    /// Epochs with a lease file in a node directory. The listing may be stale.
    fn list_epochs(&self, node: &str) -> impl Future<Output = Result<Vec<Epoch>>> + Send;
    /// Reads the lease of `epoch`. `Ok(None)` when the file does not exist.
    /// The answer must come from the file server, not from a cache.
    fn read_lease(&self, node: &str, epoch: Epoch) -> impl Future<Output = Result<Option<Lease>>> + Send;
    /// Creates the lease file of `lease.epoch` with its full content, or
    /// returns `Ok(false)` when that file exists.
    fn create_lease(&self, lease: &Lease) -> impl Future<Output = Result<bool>> + Send;
    /// Rewrites an existing lease file in place; fails if it does not exist.
    fn write_lease(&self, lease: &Lease) -> impl Future<Output = Result<()>> + Send;
    /// The counter of a node's request to reclaim its directory, if any.
    fn reclaim_requested(&self, node: &str) -> impl Future<Output = Option<u64>> + Send;
    /// Writes a node's request to reclaim its directory. The waiting node
    /// rewrites it with a rising counter, so an adopter can tell a live
    /// request from one left by a node that is gone.
    fn request_reclaim(&self, node: &str, counter: u64) -> impl Future<Output = Result<()>> + Send;
    fn clear_reclaim(&self, node: &str) -> impl Future<Output = ()> + Send;
    /// Whether a node directory holds a WAL, segments or a catalog.
    fn holds_data(&self, _node: &str) -> impl Future<Output = bool> + Send {
        async { false }
    }
}

/// What the protocol asks of the data plane.
pub trait Plane: Send + Sync + 'static {
    /// Opens an adopted directory, held under `epoch`, and starts serving it.
    /// Its writes must stop once this process no longer holds that epoch.
    fn open_adopted(&self, node: &str, epoch: Epoch) -> BoxFuture<'static, Result<()>>;
    /// Writes an adopted directory's live traces and stops serving it.
    /// Returns whether the traces were written.
    fn release_adopted(&self, node: &str) -> BoxFuture<'static, bool>;
    /// Stops serving an adopted directory without writing anything.
    fn halt_adopted(&self, node: &str);
    /// This process lost its own directory and must write nothing more.
    fn fenced(&self, why: &str);
}

/// A lease this process holds.
#[derive(Debug, Clone)]
struct Held {
    epoch: Epoch,
    state: LeaseState,
    counter: u64,
    /// Start of the last successful renewal.
    renewed: Instant,
}

/// A node directory as `Membership::directories` describes it.
#[derive(Debug, Clone, PartialEq)]
pub struct Directory {
    pub name: String,
    /// The node holding the lease; None once it is released.
    pub holder: Option<String>,
    /// Whether the directory's segments hold all its spans: only those of a
    /// directory released after writing its live traces do; any other may
    /// have spans only in its WAL.
    pub complete: bool,
    /// When this process first read the directory's current lease. A view
    /// holds what a released lease describes only if it listed the segments
    /// after this read, since the holder writes its segments before it
    /// releases the lease.
    pub changed: Instant,
    /// The epoch of the lease read, 0 for a directory whose lease was never read.
    pub epoch: Epoch,
}

/// What this process last saw of a directory's current lease.
#[derive(Debug, Clone)]
struct Observed {
    lease: Lease,
    /// When the epoch, counter or state last changed, on this process's clock.
    changed: Instant,
    /// When a read last succeeded. A lease is stale once a read a whole TTL
    /// after its last change still shows no change; comparing with the end
    /// of an observe round instead would count a slow read of another
    /// directory as time the lease stood still.
    read: Instant,
}

impl Observed {
    /// Whether the lease stood still longer than its TTL for an observer
    /// with configuration `own`.
    fn stale(&self, own: &ClusterConfig) -> bool {
        self.read.duration_since(self.changed) >= self.lease.ttl(own)
    }
}

#[derive(Default)]
struct State {
    held: BTreeMap<String, Held>,
    observed: BTreeMap<String, Observed>,
    members: Vec<Member>,
    /// Directories being adopted or released by a background task.
    busy: BTreeSet<String>,
    /// Reclaim requests of adopted directories: the last counter, when it
    /// last changed, and whether a change was seen at all.
    reclaims: BTreeMap<String, (u64, Instant, bool)>,
    /// Directories whose renewal is in flight.
    renewing: BTreeSet<String>,
    /// Directories in the listing whose last lease read failed, or that
    /// hold data but no lease file.
    unread: BTreeSet<String>,
    /// Whether the last listing of the node directories succeeded; false
    /// until one does. Without it, directories may exist that this process
    /// does not know of.
    listed: bool,
}

pub struct Membership<E: Env> {
    pub name: String,
    pub cfg: ClusterConfig,
    pub instance: u64,
    pub env: E,
    state: Mutex<State>,
    plane: OnceLock<Arc<dyn Plane>>,
    /// Serializes renewals and releases of one directory, so that a renewal
    /// in flight cannot overwrite a release.
    dir_locks: Mutex<BTreeMap<String, Arc<tokio::sync::Mutex<()>>>>,
    fenced: AtomicBool,
    stopping: AtomicBool,
}

/// Finds a directory's current lease: the highest epoch with a lease file.
/// Starts from `hint` and the directory listing, then probes upwards, because
/// a listing can be stale while a lookup of a missing name is not cached.
async fn current_lease<E: Env>(env: &E, node: &str, mut hint: Epoch) -> Result<Option<Lease>> {
    loop {
        let listed = env.list_epochs(node).await?.into_iter().max().unwrap_or(0);
        let mut epoch = hint.max(listed);
        while env.read_lease(node, epoch + 1).await?.is_some() {
            epoch += 1;
        }
        if epoch == 0 {
            return Ok(None);
        }
        match env.read_lease(node, epoch).await? {
            Some(l) => return Ok(Some(l)),
            // rubato never deletes lease files; a hinted epoch that is missing
            // was removed from outside, so the listing decides.
            None if epoch > listed => hint = listed,
            None => return Ok(None),
        }
    }
}

/// Whether an error from [`Env::write_lease`] means the file does not exist.
pub fn is_not_found(e: &anyhow::Error) -> bool {
    e.chain().any(|c| c.downcast_ref::<std::io::Error>().is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound))
}

impl<E: Env> Membership<E> {
    /// Claims this node's directory and returns once this process may write
    /// to it. Waits while another process may hold it: an adopter is asked to
    /// release it, and a holder that keeps renewing makes this call fail.
    pub async fn join(env: E, name: &str, cfg: ClusterConfig, instance: u64) -> Result<Arc<Self>> {
        let h = cfg.heartbeat;
        let lease = 'claim: loop {
            let cur = current_lease(&env, name, 0).await?;
            let mut next_epoch = cur.as_ref().map_or(1, |l| l.epoch + 1);
            if let Some(l) = &cur {
                match l.state {
                    LeaseState::Released => {}
                    LeaseState::Adopted => {
                        tracing::info!(adopter = %l.holder, "asking the adopter to release this node's directory");
                        match Self::wait_for_release(&env, name, &cfg, l.clone()).await? {
                            // Released, or claimed by someone else: look again.
                            None => continue,
                            // The adopter stopped renewing: take its epoch over.
                            Some(dead) => next_epoch = dead.epoch + 1,
                        }
                    }
                    LeaseState::Active | LeaseState::Joining => {
                        tracing::info!(holder = %l.holder, "checking whether the lease holder is alive");
                        // Only reads that succeed count as evidence that the
                        // lease stands still; an error restarts the watch.
                        let mut start = env.now();
                        while env.now().duration_since(start) < l.takeover_wait(&cfg) {
                            env.sleep(h / 2).await;
                            let read = current_lease(&env, name, l.epoch).await;
                            tracing::debug!(?read, "watching the lease");
                            match read {
                                // A peer adopted the directory meanwhile, or
                                // its holder released it: look again, and ask
                                // an adopter to release it.
                                Ok(Some(c)) if (c.epoch, c.counter) != (l.epoch, l.counter) => {
                                    if c.holder != name || c.state == LeaseState::Released {
                                        continue 'claim;
                                    }
                                    bail!("node name {name} is held by a live process ({})", c.addr)
                                }
                                Ok(_) => {}
                                Err(e) => {
                                    tracing::warn!("lease unreadable while watching it: {e:#}");
                                    start = env.now();
                                }
                            }
                        }
                    }
                }
            }
            let claim = Lease {
                node: name.into(),
                holder: name.into(),
                instance,
                addr: cfg.advertise.clone(),
                epoch: next_epoch,
                counter: 1,
                wall_ns: env.wall_ns(),
                state: LeaseState::Joining,
                complete: true,
                heartbeat_ms: cfg.heartbeat.as_millis() as u64,
            };
            if env.create_lease(&claim).await? {
                break claim;
            }
            tracing::info!(epoch = next_epoch, "another process claimed the directory first; looking again");
        };
        tracing::info!(epoch = lease.epoch, "claimed this node's directory");
        env.clear_reclaim(name).await;
        let mut state = State::default();
        state.held.insert(name.into(), Held { epoch: lease.epoch, state: LeaseState::Joining, counter: lease.counter, renewed: env.now() });
        let me = Arc::new(Membership {
            name: name.into(),
            cfg,
            instance,
            env,
            state: Mutex::new(state),
            plane: OnceLock::new(),
            dir_locks: Mutex::new(BTreeMap::new()),
            fenced: AtomicBool::new(false),
            stopping: AtomicBool::new(false),
        });
        // Renew from the claim on: opening the store can take longer than the
        // TTL, and an unrenewed lease would be adopted meanwhile. Renewals run
        // apart from observation, so that a slow read of another node's lease
        // does not delay them.
        let renew = me.clone();
        crate::rt::spawn(async move {
            while !renew.is_stopping() && !renew.is_fenced() {
                renew.env.sleep(renew.cfg.heartbeat).await;
                if renew.is_stopping() {
                    break;
                }
                // Not awaited: the next round starts on time even while a
                // renewal of this one hangs.
                let round = renew.clone();
                crate::rt::spawn(async move { round.renew_all().await });
            }
        });
        let observe = me.clone();
        crate::rt::spawn(async move {
            while !observe.is_stopping() && !observe.is_fenced() {
                observe.env.sleep(observe.cfg.heartbeat).await;
                if observe.is_stopping() {
                    break;
                }
                observe.observe_once().await;
            }
        });
        Ok(me)
    }

    /// Waits until the adopter of this node's directory releases it
    /// (`None`), or stops renewing for the takeover wait (`Some` with its
    /// last lease).
    async fn wait_for_release(env: &E, name: &str, cfg: &ClusterConfig, seen: Lease) -> Result<Option<Lease>> {
        let deadline = env.now() + seen.ttl(cfg) * 10;
        let mut last = seen.clone();
        // When `last` was first read.
        let mut since = env.now();
        let mut request = env.reclaim_requested(name).await.unwrap_or(0);
        loop {
            // Renewed every poll, so the adopter can tell this request is live.
            request += 1;
            env.request_reclaim(name, request).await?;
            env.sleep(cfg.heartbeat / 2).await;
            let cur = match current_lease(env, name, seen.epoch).await {
                Ok(Some(c)) => c,
                Ok(None) => return Ok(None),
                Err(e) => {
                    tracing::warn!("lease unreadable while waiting for the adopter: {e:#}");
                    since = env.now();
                    if env.now() > deadline {
                        bail!("lease of node {name} stayed unreadable while waiting for its adopter: {e:#}");
                    }
                    continue;
                }
            };
            if cur.state != LeaseState::Adopted {
                return Ok(None);
            }
            if (cur.epoch, cur.counter) != (last.epoch, last.counter) {
                since = env.now();
                last = cur.clone();
            } else if env.now().duration_since(since) >= last.takeover_wait(cfg) {
                tracing::warn!("the adopter stopped renewing; taking the directory over");
                return Ok(Some(last));
            }
            if env.now() > deadline {
                bail!("adopter {} did not release the directory", cur.holder);
            }
        }
    }

    /// Marks the node active, so that it takes trace ownership and adopts
    /// orphans. Call after the node's store is open.
    pub async fn activate(self: &Arc<Self>, plane: Arc<dyn Plane>) {
        let _ = self.plane.set(plane);
        if let Some(h) = self.state.lock().held.get_mut(&self.name) {
            h.state = LeaseState::Active;
        }
        self.renew_all().await;
        self.observe_once().await;
    }

    fn fence(&self, why: &str) {
        if !self.fenced.swap(true, Ordering::Relaxed) {
            tracing::error!("fencing this node: {why}");
            if let Some(p) = self.plane.get() {
                p.fenced(why);
            }
        }
    }

    pub fn is_fenced(&self) -> bool {
        self.fenced.load(Ordering::Relaxed)
    }

    pub fn is_stopping(&self) -> bool {
        self.stopping.load(Ordering::Relaxed)
    }

    /// Observes every directory, refreshes membership, releases directories
    /// that their nodes reclaim, and starts adoptions.
    async fn observe_once(self: &Arc<Self>) {
        self.observe().await;
        self.release_reclaimed().await;
        self.adopt_orphans();
    }

    /// Renews every held directory in a task of its own, so that a write
    /// that hangs on one lease does not hold back the others. A directory
    /// whose previous renewal is still in flight is skipped. Returns when this
    /// round's renewals finish.
    async fn renew_all(self: &Arc<Self>) {
        let held: Vec<(String, Held)> = {
            let mut st = self.state.lock();
            let due: Vec<(String, Held)> = st.held.iter().filter(|(k, _)| !st.renewing.contains(*k)).map(|(k, h)| (k.clone(), h.clone())).collect();
            st.renewing.extend(due.iter().map(|(k, _)| k.clone()));
            due
        };
        let tasks: Vec<_> = held
            .into_iter()
            .map(|(name, h)| {
                let me = self.clone();
                crate::rt::spawn(async move {
                    me.renew(name.clone(), h).await;
                    me.state.lock().renewing.remove(&name);
                })
            })
            .collect();
        futures_util::future::join_all(tasks).await;
    }

    fn dir_lock(&self, name: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.dir_locks.lock().entry(name.to_string()).or_default().clone()
    }

    async fn renew(&self, name: String, h: Held) {
        let lock = self.dir_lock(&name);
        let _guard = lock.lock().await;
        // A release may have run while this renewal waited.
        let Some(h) = self.state.lock().held.get(&name).filter(|x| x.epoch == h.epoch).cloned() else { return };
        if self.is_fenced() || self.is_stopping() {
            return;
        }
        let started = self.env.now();
        let lease = self.lease(&name, h.epoch, h.counter + 1, h.state);
        if let Err(e) = self.env.write_lease(&lease).await {
            tracing::warn!(dir = %name, "renewing lease: {e:#}");
            // rubato never deletes lease files: one that is gone was removed
            // from outside, and this process can no longer prove it holds it.
            if is_not_found(&e) {
                self.lost(&name, &format!("the lease file of epoch {} was removed", h.epoch));
            }
            return;
        }
        // After the write, look for a newer claim: a claim made before the
        // write landed is visible now, and one made later has its own file.
        match self.env.read_lease(&name, h.epoch + 1).await {
            Ok(None) => {}
            Ok(Some(newer)) => {
                self.lost(&name, &format!("epoch {} claimed by {}", newer.epoch, newer.holder));
                return;
            }
            Err(e) => {
                // The probe failed: this renewal proves nothing.
                tracing::warn!(dir = %name, "checking for a newer claim: {e:#}");
                return;
            }
        }
        let took = self.env.now().duration_since(started);
        let mut st = self.state.lock();
        if let Some(held) = st.held.get_mut(&name)
            && held.epoch == h.epoch
        {
            held.counter = lease.counter;
            // A renewal slower than a heartbeat does not count: the gate
            // closes when renewals stay slow for the fence period.
            if took <= self.cfg.heartbeat {
                held.renewed = started;
            } else {
                tracing::warn!(dir = %name, ?took, "lease renewal took longer than one heartbeat");
            }
        }
    }

    /// This process lost a directory to a newer claim.
    fn lost(&self, name: &str, why: &str) {
        self.state.lock().held.remove(name);
        if name == self.name {
            self.fence(why);
        } else {
            tracing::warn!(dir = %name, "lost the lease of an adopted directory: {why}");
            if let Some(p) = self.plane.get() {
                p.halt_adopted(name);
            }
        }
    }

    fn lease(&self, node: &str, epoch: Epoch, counter: u64, state: LeaseState) -> Lease {
        Lease {
            node: node.into(),
            holder: self.name.clone(),
            instance: self.instance,
            addr: self.cfg.advertise.clone(),
            epoch,
            counter,
            wall_ns: self.env.wall_ns(),
            state,
            complete: true,
            heartbeat_ms: self.cfg.heartbeat.as_millis() as u64,
        }
    }

    /// Reads every directory's current lease and refreshes the member list.
    async fn observe(&self) {
        let nodes = match self.env.list_nodes().await {
            Ok(n) => n,
            Err(e) => {
                tracing::warn!("listing node directories: {e:#}");
                self.state.lock().listed = false;
                return;
            }
        };
        {
            let mut st = self.state.lock();
            st.listed = true;
            st.unread.retain(|n| nodes.contains(n));
        }
        for name in nodes {
            let hint = self.state.lock().observed.get(&name).map_or(0, |o| o.lease.epoch);
            let l = match current_lease(&self.env, &name, hint).await {
                Ok(Some(l)) => l,
                // No lease file: a directory a node is about to claim, or
                // one that a process outside the cluster wrote, such as a
                // single-node run with `--node local`. Nothing adopts or
                // replays the latter, so its segments are read through views
                // and answers stay partial.
                Ok(None) => {
                    let orphan = self.env.holds_data(&name).await;
                    let mut st = self.state.lock();
                    if !orphan {
                        st.unread.remove(&name);
                    } else if st.unread.insert(name.clone()) {
                        tracing::warn!(dir = %name, "a node directory holds data but no lease file; answers stay partial until a node claims it");
                    }
                    continue;
                }
                Err(e) => {
                    // An unreadable lease may be changing: only reads that
                    // succeed count as evidence that it stands still. Nor
                    // does an earlier release still describe the directory:
                    // a newer epoch may hold spans only in its WAL.
                    tracing::warn!(dir = %name, "reading lease: {e:#}");
                    let now = self.env.now();
                    let mut st = self.state.lock();
                    if let Some(o) = st.observed.get_mut(&name) {
                        o.changed = now;
                        o.read = now;
                    }
                    st.unread.insert(name);
                    continue;
                }
            };
            let now = self.env.now();
            let mut st = self.state.lock();
            st.unread.remove(&name);
            match st.observed.get_mut(&name) {
                Some(o) if (o.lease.epoch, o.lease.counter, o.lease.state) == (l.epoch, l.counter, l.state) => o.read = now,
                Some(o) => {
                    o.lease = l;
                    o.changed = now;
                    o.read = now;
                }
                // First sight counts as a change: a lease is judged stale only
                // after this process saw it stand still for a whole TTL.
                None => {
                    st.observed.insert(name, Observed { lease: l, changed: now, read: now });
                }
            }
        }
        let accepting = self.accepting();
        let mut st = self.state.lock();
        let mut members: Vec<Member> = st
            .observed
            .iter()
            .filter(|(name, o)| {
                let alive = (o.lease.instance == self.instance && st.held.contains_key(*name)) || !o.stale(&self.cfg);
                alive && o.lease.state == LeaseState::Active && o.lease.holder == **name && (**name != self.name || accepting)
            })
            .map(|(name, o)| Member { name: name.clone(), addr: o.lease.addr.clone() })
            .collect();
        members.sort_by(|a, b| a.name.cmp(&b.name));
        st.members = members;
    }

    pub fn members(&self) -> Vec<Member> {
        self.state.lock().members.clone()
    }

    /// Starts releasing adopted directories whose nodes ask for them back.
    async fn release_reclaimed(self: &Arc<Self>) {
        let adopted: Vec<String> =
            self.state.lock().held.iter().filter(|(_, h)| h.state == LeaseState::Adopted).map(|(k, _)| k.clone()).collect();
        let now = self.env.now();
        for name in adopted {
            let request = self.env.reclaim_requested(&name).await;
            let live = {
                let mut st = self.state.lock();
                match request {
                    None => {
                        st.reclaims.remove(&name);
                        false
                    }
                    Some(c) => {
                        let e = st.reclaims.entry(name.clone()).or_insert((c, now, false));
                        if e.0 != c {
                            *e = (c, now, true);
                        }
                        // A request left by a node that is gone never changes.
                        e.2 && now.duration_since(e.1) < self.cfg.heartbeat * 2
                    }
                }
            };
            if !live || !self.state.lock().busy.insert(name.clone()) {
                continue;
            }
            tracing::info!(dir = %name, "node reclaims its directory; releasing it");
            let me = self.clone();
            crate::rt::spawn(async move {
                me.release_adopted(&name).await;
                me.state.lock().busy.remove(&name);
            });
        }
    }

    /// Writes an adopted directory's live traces, then marks its lease
    /// released. A released directory's segments hold all its spans; when the
    /// write fails, the lease goes stale instead, and the next holder replays
    /// the WAL.
    async fn release_adopted(&self, name: &str) {
        let written = match self.plane.get() {
            Some(p) => p.release_adopted(name).await,
            None => true,
        };
        self.release(name, written, true).await;
    }

    /// Stops holding directory `name` and, with `write`, marks its lease
    /// released; `complete` says whether its segments hold all its spans.
    async fn release(&self, name: &str, write: bool, complete: bool) {
        let lock = self.dir_lock(name);
        let _guard = lock.lock().await;
        let held = self.state.lock().held.remove(name);
        if let Some(h) = held
            && write
        {
            let lease = Lease { complete, ..self.lease(name, h.epoch, h.counter + 1, LeaseState::Released) };
            if let Err(e) = self.env.write_lease(&lease).await {
                tracing::warn!(dir = %name, "releasing lease: {e:#}");
            }
        }
    }

    /// Starts adopting the stale directories whose rendezvous winner is this
    /// node. A dead lease, or one released for a TTL, is adopted: a node that
    /// restarts within the TTL takes its own directory back unadopted. A
    /// lease of this process's own instance that it no longer holds counts
    /// too: it was left behind by a failed or interrupted adoption.
    fn adopt_orphans(self: &Arc<Self>) {
        if !self.accepting() {
            return;
        }
        let mut st = self.state.lock();
        let start: Vec<(String, Lease)> = st
            .observed
            .iter()
            .filter(|(name, o)| {
                **name != self.name
                    && !st.held.contains_key(*name)
                    && !st.busy.contains(*name)
                    && o.stale(&self.cfg)
                    && rendezvous(&st.members, name.as_bytes()).is_some_and(|m| m.name == self.name)
            })
            .map(|(name, o)| (name.clone(), o.lease.clone()))
            .collect();
        for (name, _) in &start {
            st.busy.insert(name.clone());
        }
        drop(st);
        for (name, seen) in start {
            let me = self.clone();
            crate::rt::spawn(async move {
                if let Err(e) = me.adopt(&name, &seen).await {
                    tracing::warn!(dir = %name, "adoption failed: {e:#}");
                }
                me.state.lock().busy.remove(&name);
            });
        }
    }

    /// Claims an orphaned directory and opens it. The previous holder renewed
    /// nothing for a TTL, so it can no longer write.
    async fn adopt(&self, name: &str, seen: &Lease) -> Result<()> {
        let claim = self.lease(name, seen.epoch + 1, 1, LeaseState::Adopted);
        if !self.env.create_lease(&claim).await? {
            bail!("another process claimed epoch {} first", claim.epoch);
        }
        // A reclaim request older than this claim came from a node that is
        // gone; honouring it would release the directory again at once. A
        // node that still waits asks again when it sees this epoch.
        self.env.clear_reclaim(name).await;
        self.state
            .lock()
            .held
            .insert(name.into(), Held { epoch: claim.epoch, state: LeaseState::Adopted, counter: claim.counter, renewed: self.env.now() });
        let opened = match self.plane.get() {
            Some(p) => p.open_adopted(name, claim.epoch).await,
            None => Ok(()),
        };
        // The lease may have been lost while the store opened; the plane's
        // halt found nothing to stop then, so stop the store now. A renewal
        // that stalled meanwhile has not noticed a newer claim, so the next
        // epoch's lease file is looked up too; a lookup that fails counts as
        // a newer claim, since one may exist.
        if opened.is_ok() && (!matches!(self.env.read_lease(name, claim.epoch + 1).await, Ok(None)) || self.held_epoch(name) != Some(claim.epoch)) {
            self.lost(name, &format!("lost epoch {} while opening the directory", claim.epoch));
            bail!("lost epoch {} while opening the directory", claim.epoch);
        }
        if let Err(e) = opened {
            // Release it, so that a node retries once the release grace passes.
            self.release(name, true, false).await;
            return Err(e).context("opening the adopted directory");
        }
        tracing::info!(dir = %name, epoch = claim.epoch, "adopted node directory");
        Ok(())
    }

    /// Every node directory this process has seen a lease of, with the node
    /// that holds it and whether its segments hold all its spans, and every
    /// listed directory whose lease it could not read yet, as held by nobody
    /// and incomplete. A query this node coordinates reads each directory
    /// that no answer covered through a read-only view.
    pub fn directories(&self) -> Vec<Directory> {
        let st = self.state.lock();
        // A directory whose last lease read failed is incomplete whatever
        // was read before.
        let observed = st.observed.iter().map(|(name, o)| {
            let released = o.lease.state == LeaseState::Released;
            let complete = released && o.lease.complete && !st.unread.contains(name);
            Directory { name: name.clone(), holder: (!released).then(|| o.lease.holder.clone()), complete, changed: o.changed, epoch: o.lease.epoch }
        });
        let now = self.env.now();
        let unread = st.unread.iter().filter(|name| !st.observed.contains_key(*name)).map(|name| Directory { name: name.clone(), holder: None, complete: false, changed: now, epoch: 0 });
        let mut out: Vec<Directory> = observed.chain(unread).collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    /// Whether the last listing of the node directories succeeded, so that
    /// `directories` names every directory.
    pub fn listed(&self) -> bool {
        self.state.lock().listed
    }

    /// The epoch under which this process holds directory `name`.
    pub fn held_epoch(&self, name: &str) -> Option<Epoch> {
        self.state.lock().held.get(name).map(|h| h.epoch)
    }

    /// The epoch under which this process may write to directory `name`, if
    /// it holds the directory and renewed its lease recently. Before and after
    /// a write that it acknowledges, the caller confirms that it still writes
    /// under this epoch and that the lease file of the next epoch does not
    /// exist.
    pub fn commit_epoch(&self, name: &str) -> Option<Epoch> {
        if self.is_fenced() {
            return None;
        }
        let st = self.state.lock();
        let h = st.held.get(name)?;
        (self.env.now().duration_since(h.renewed) < self.cfg.fence()).then_some(h.epoch)
    }

    /// Whether this node may accept spans: its own lease is active and fresh.
    pub fn accepting(&self) -> bool {
        self.commit_epoch(&self.name).is_some() && self.state.lock().held.get(&self.name).is_some_and(|h| h.state == LeaseState::Active)
    }

    /// Directories this process holds.
    pub fn held(&self) -> Vec<String> {
        self.state.lock().held.keys().cloned().collect()
    }

    /// Stops heartbeats and releases every held lease after a clean shutdown.
    /// `own_written` says whether this node's own live traces were written to
    /// segments; if not, its lease is left to go stale, as for an adopted
    /// directory whose write failed.
    pub async fn release_all(&self, own_written: bool) {
        self.stopping.store(true, Ordering::Relaxed);
        let names = self.held();
        for name in names {
            if name == self.name {
                // A fenced node holds nothing: the renewal that fenced it
                // removed its own directory under the same lock.
                self.release(&name, own_written, true).await;
            } else {
                self.release_adopted(&name).await;
            }
        }
    }

    /// Stops heartbeats without releasing anything, as a crash would.
    pub fn halt(&self) {
        self.stopping.store(true, Ordering::Relaxed);
    }
}

/// Refuses a data directory on an NFS mount that caches negative lookups:
/// the probes for newer claims would then miss a claim for up to the
/// attribute cache time. Linux only; elsewhere this checks nothing.
pub fn check_mount(data: &Path) -> Result<()> {
    if fs::simulated() {
        return Ok(());
    }
    #[cfg(target_os = "linux")]
    {
        // Fail closed: an unresolvable path or unreadable mount table would
        // otherwise skip the check.
        std::fs::create_dir_all(data)?;
        let data = std::fs::canonicalize(data).with_context(|| format!("resolving {}", data.display()))?;
        let mounts = std::fs::read_to_string("/proc/mounts").context("reading /proc/mounts")?;
        // The kernel writes space, tab, newline and backslash in mount
        // points as three-digit octal escapes.
        let unescape = |s: &str| -> String {
            let b = s.as_bytes();
            let mut out = Vec::with_capacity(b.len());
            let mut i = 0;
            while i < b.len() {
                let code = if b[i] == b'\\' { s.get(i + 1..i + 4).and_then(|o| u8::from_str_radix(o, 8).ok()) } else { None };
                match code {
                    Some(c) => {
                        out.push(c);
                        i += 4;
                    }
                    None => {
                        out.push(b[i]);
                        i += 1;
                    }
                }
            }
            String::from_utf8_lossy(&out).into_owned()
        };
        let best = mounts
            .lines()
            .filter_map(|l| {
                let f: Vec<&str> = l.split_whitespace().collect();
                let point = unescape(f.get(1)?);
                (f.len() >= 4 && data.starts_with(&point)).then(|| (point.len(), f[2].to_string(), f[3].to_string()))
            })
            .max_by_key(|m| m.0);
        if let Some((_, fstype, opts)) = best
            && fstype.starts_with("nfs")
            && !opts.split(',').any(|o| o == "lookupcache=pos" || o == "lookupcache=positive" || o == "lookupcache=none")
        {
            bail!("{} is on an NFS mount without lookupcache=pos or lookupcache=none ({opts}); lease checks need uncached negative lookups", data.display());
        }
    }
    let _ = data;
    Ok(())
}

/// [`Env`] over the shared data directory.
pub struct FsEnv {
    pub data: PathBuf,
}

impl FsEnv {
    fn node_dir(&self, node: &str) -> PathBuf {
        crate::node_dir(&self.data, node)
    }
}

pub fn lease_path(dir: &Path, epoch: Epoch) -> PathBuf {
    dir.join(format!("lease.{epoch:020}"))
}

/// Whether directory `dir` was claimed under `epoch`: whether its lease file
/// of that epoch exists. Lease files are never deleted, and a claim writes
/// its lease before its holder takes any span.
pub(crate) fn claimed(dir: &Path, epoch: Epoch) -> std::io::Result<bool> {
    match fs::metadata(lease_path(dir, epoch)) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

const LEASE_BYTES: usize = 512;

fn encode_lease(l: &Lease) -> Result<Vec<u8>> {
    let mut body = serde_json::to_vec(l)?;
    if body.len() >= LEASE_BYTES {
        bail!("lease record too long");
    }
    body.resize(LEASE_BYTES - 1, b' ');
    body.push(b'\n');
    Ok(body)
}

/// Reads a lease file, opening it again so that the NFS client revalidates
/// it, and on Linux dropping cached pages first.
pub fn read_lease_file(path: &Path) -> Result<Option<Lease>> {
    use std::io::Read;
    let mut f = match fs::File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    #[cfg(target_os = "linux")]
    if let Some(f) = f.os() {
        use std::os::fd::AsRawFd;
        unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
    }
    let mut buf = Vec::with_capacity(LEASE_BYTES);
    f.read_to_end(&mut buf)?;
    Ok(Some(serde_json::from_slice(buf.trim_ascii()).with_context(|| format!("decoding {}", path.display()))?))
}

/// Whether a node directory has any lease file, readable or not; an error
/// when the directory cannot be listed.
pub fn has_lease_files(dir: &Path) -> Result<bool> {
    Ok(!list_epochs_in(dir).with_context(|| format!("listing {}", dir.display()))?.is_empty())
}

/// The current lease of a node directory, read synchronously. For tools and tests.
pub fn read_current_lease(dir: &Path) -> Option<Lease> {
    let epochs = list_epochs_in(dir).ok()?;
    let mut e = epochs.into_iter().max()?;
    while fs::exists(lease_path(dir, e + 1)) {
        e += 1;
    }
    read_lease_file(&lease_path(dir, e)).ok().flatten()
}

fn list_epochs_in(dir: &Path) -> Result<Vec<Epoch>> {
    let rd = match fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(vec![]),
        Err(e) => return Err(e.into()),
    };
    let mut out = Vec::new();
    for e in rd {
        let name = e?.file_name();
        if let Some(n) = name.to_str().and_then(|n| n.strip_prefix("lease.")).and_then(|n| n.parse().ok()) {
            out.push(n);
        }
    }
    Ok(out)
}


impl Env for FsEnv {
    fn now(&self) -> Instant {
        Instant::from_std(crate::rt::now())
    }

    fn wall_ns(&self) -> u64 {
        crate::store::now_ns()
    }

    async fn sleep(&self, d: Duration) {
        tokio::time::sleep(d).await
    }

    async fn list_nodes(&self) -> Result<Vec<String>> {
        let dir = self.data.join("nodes");
        crate::rt::try_blocking(move || {
            let rd = match fs::read_dir(&dir) {
                Ok(rd) => rd,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(vec![]),
                Err(e) => return Err(e.into()),
            };
            let mut out = Vec::new();
            for e in rd {
                let e = e?;
                if e.is_dir() {
                    out.push(e.file_name().to_string_lossy().into_owned());
                }
            }
            out.sort();
            Ok(out)
        })
        .await
    }

    async fn list_epochs(&self, node: &str) -> Result<Vec<Epoch>> {
        let dir = self.node_dir(node);
        crate::rt::try_blocking(move || list_epochs_in(&dir)).await
    }

    async fn holds_data(&self, node: &str) -> bool {
        let dir = self.node_dir(node);
        let found = crate::rt::try_blocking(move || {
            let any = |sub: &str| fs::read_dir(dir.join(sub)).is_ok_and(|mut rd| rd.next().is_some());
            Ok(any("wal") || any("segments") || fs::exists(dir.join("catalog.db")))
        });
        // An error reads as data: the directory then counts as partial.
        found.await.unwrap_or(true)
    }

    async fn read_lease(&self, node: &str, epoch: Epoch) -> Result<Option<Lease>> {
        let path = lease_path(&self.node_dir(node), epoch);
        crate::rt::try_blocking(move || read_lease_file(&path)).await
    }

    async fn create_lease(&self, lease: &Lease) -> Result<bool> {
        let dir = self.node_dir(&lease.node);
        let lease = lease.clone();
        crate::rt::try_blocking(move || {
            use std::io::Write;
            fs::create_dir_all(&dir)?;
            // The content is written to a private file first and linked into
            // place: link is atomic and fails when the name exists, so a
            // reader never sees a partial claim.
            let tmp = dir.join(format!(".claim.{}.{}", lease.epoch, lease.instance));
            {
                let mut f = fs::File::create(&tmp)?;
                f.write_all(&encode_lease(&lease)?)?;
                f.sync_all()?;
            }
            let target = lease_path(&dir, lease.epoch);
            let linked = fs::hard_link(&tmp, &target);
            let _ = fs::remove_file(&tmp);
            match linked {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    // An NFS retransmission of a link that succeeded also
                    // answers "exists"; the content tells.
                    if !read_lease_file(&target)?.is_some_and(|l| l.instance == lease.instance) {
                        return Ok(false);
                    }
                }
                Err(e) => return Err(e.into()),
            }
            // A claim counts once its name survives a machine crash: a lost
            // name would let another process claim the same epoch.
            fs::sync_dir(&dir).with_context(|| format!("syncing {}", dir.display()))?;
            Ok(true)
        })
        .await
    }

    async fn write_lease(&self, lease: &Lease) -> Result<()> {
        let path = lease_path(&self.node_dir(&lease.node), lease.epoch);
        let body = encode_lease(lease)?;
        crate::rt::try_blocking(move || {
            // Never create: a lease file that vanished belongs to an older epoch.
            let f = fs::OpenOptions::new().write(true).open(&path).with_context(|| format!("opening {}", path.display()))?;
            f.write_all_at(&body, 0)?;
            f.sync_data()?;
            Ok(())
        })
        .await
    }

    async fn reclaim_requested(&self, node: &str) -> Option<u64> {
        let path = self.node_dir(node).join("reclaim");
        // A request written before counters existed reads as 0.
        crate::rt::try_blocking(move || Ok(fs::read_to_string(path).ok().map(|s| s.trim().parse().unwrap_or(0)))).await.ok().flatten()
    }

    async fn request_reclaim(&self, node: &str, counter: u64) -> Result<()> {
        let path = self.node_dir(node).join("reclaim");
        crate::rt::try_blocking(move || Ok(fs::write(path, format!("{counter}\n"))?)).await
    }

    async fn clear_reclaim(&self, node: &str) {
        let path = self.node_dir(node).join("reclaim");
        let _ = crate::rt::try_blocking(move || Ok(fs::remove_file(path)?)).await;
    }
}
