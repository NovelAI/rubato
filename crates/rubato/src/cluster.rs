//! Trace ownership, forwarding, scatter-gather queries, and the data plane of
//! adopted directories. Leases and membership are in `crate::membership`.
//!
//! The owner of a trace ID is the rendezvous hash winner over the live
//! members. A node forwards each trace of a push to its owner, and fans every
//! query out to all members, reading the segments of a member that does not
//! answer, and of orphaned directories it will adopt, through read-only views.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use crate::rt;

use anyhow::{Context, Result, anyhow, bail};
use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path as UrlPath, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use futures_util::future::BoxFuture;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

pub use crate::membership::{ClusterConfig, Lease, LeaseState, Member, read_current_lease, rendezvous, score};
use crate::membership::{Directory, FsEnv, Membership, Plane};
use crate::node::{Node, SearchRequest, SearchResult};
use crate::otlp::{self, Fragment, TraceId};
use crate::segment::IndexValue;
use crate::store::{Store, StoreConfig};

pub struct Cluster {
    pub cfg: ClusterConfig,
    pub name: String,
    data: PathBuf,
    pub membership: Arc<Membership<FsEnv>>,
    node: OnceLock<Weak<Node>>,
    store_cfg: StoreConfig,
    /// Read-only views of other nodes' directories, each with its own lock, so opening one
    /// does not hold up queries through others.
    views: Mutex<HashMap<String, Arc<ViewSlot>>>,
    transport: Arc<dyn Transport>,
    /// Faults injected into this node's requests to its peers, for tests.
    pub faults: Faults,
    pub stats: ClusterStats,
    /// Traces stored here that other nodes own, waiting for the forwarder.
    transit: Mutex<rt::HashSet<TraceId>>,
    transit_ready: Arc<tokio::sync::Notify>,
    /// Owners with a forwarding task running, and the traces for them that
    /// arrived meanwhile; those are queued again when the task ends.
    forwarding: Mutex<HashMap<String, Vec<TraceId>>>,
}

#[derive(Default)]
pub struct ClusterStats {
    pub forwarded_spans: AtomicU64,
    pub forward_fallbacks: AtomicU64,
    pub adoptions: AtomicU64,
}

impl Cluster {
    /// Claims this node's directory; see [`Membership::join`]. Peers are
    /// reached through `transport`.
    pub async fn join(data: &Path, name: &str, cfg: ClusterConfig, store_cfg: StoreConfig, transport: Arc<dyn Transport>) -> Result<Arc<Cluster>> {
        // Distinct per process start; only compared for equality.
        let instance = score(&rt::process_tag(), name.as_bytes());
        crate::membership::check_mount(data)?;
        let env = FsEnv { data: data.to_path_buf() };
        let membership = Membership::join(env, name, cfg.clone(), instance).await?;
        Ok(Arc::new(Cluster {
            cfg,
            name: name.into(),
            data: data.to_path_buf(),
            membership,
            node: OnceLock::new(),
            store_cfg,
            views: Mutex::new(HashMap::new()),
            transport,
            faults: Faults::default(),
            stats: ClusterStats::default(),
            transit: Mutex::new(Default::default()),
            transit_ready: Arc::new(tokio::sync::Notify::new()),
            forwarding: Mutex::new(HashMap::new()),
        }))
    }

    /// Activates the node once its store is open: it takes trace ownership
    /// and adopts orphaned directories.
    pub async fn start(self: &Arc<Self>, node: &Arc<Node>) {
        let _ = self.node.set(Arc::downgrade(node));
        rt::spawn(Self::forward_loop(Arc::downgrade(self)));
        self.membership.activate(Arc::new(StorePlane(Arc::downgrade(self)))).await;
    }

    fn node(&self) -> Option<Arc<Node>> {
        self.node.get().and_then(|w| w.upgrade())
    }

    pub fn members(&self) -> Vec<Member> {
        self.membership.members()
    }

    pub fn is_fenced(&self) -> bool {
        self.membership.is_fenced()
    }

    /// Whether this node may accept spans: its own lease is active and fresh.
    pub fn accepting(&self) -> bool {
        self.membership.accepting()
    }

    pub fn check_accepting(&self) -> Result<()> {
        if self.accepting() { Ok(()) } else { bail!("node {} is not accepting spans", self.name) }
    }

    /// The commit gate for a store of directory `name` opened under `epoch`:
    /// this process still holds the directory under that epoch, renewed its
    /// lease recently, and no newer claim exists. A store left over from an
    /// earlier epoch of this process can therefore never write.
    pub fn gate_for(&self, name: &str, epoch: crate::membership::Epoch) -> crate::wal::Gate {
        let m = Arc::downgrade(&self.membership);
        let dir = crate::node_dir(&self.data, name);
        let name = name.to_string();
        Arc::new(move |full| {
            if m.upgrade().and_then(|m| m.commit_epoch(&name)) != Some(epoch) {
                return false;
            }
            if !full {
                return true;
            }
            // Only "not found" proves that nobody claimed the next epoch. Any
            // other error is retried once, since a failed check refuses the
            // commit, or with a sync interval every append until a later
            // check passes.
            match crate::membership::claimed(&dir, epoch + 1) {
                Ok(claimed) => !claimed,
                Err(e) => {
                    tracing::warn!(dir = %dir.display(), "looking up the lease of epoch {}: {e}; retrying", epoch + 1);
                    rt::thread_sleep(Duration::from_millis(50));
                    matches!(crate::membership::claimed(&dir, epoch + 1), Ok(false))
                }
            }
        })
    }

    /// The store configuration of node directory `name`.
    fn dir_config(&self, name: &str) -> StoreConfig {
        StoreConfig { dir: crate::node_dir(&self.data, name), ..self.store_cfg.clone() }
    }

    /// A read-only view of another node's directory, refreshed at most once
    /// per heartbeat, and also when its last listing started before
    /// `listed_after`. Opening and refreshing read the volume on a blocking
    /// thread, so a slow volume does not stall the tokio workers that serve
    /// pushes.
    pub async fn view(&self, name: &str, listed_after: Option<Instant>) -> Result<Arc<Store>> {
        let slot = self.views.lock().entry(name.to_string()).or_default().clone();
        let mut v = slot.lock().await;
        if let Some((s, at)) = v.as_mut() {
            if rt::elapsed(*at) >= self.cfg.heartbeat || listed_after.is_some_and(|t| *at < t) {
                let (s2, started) = (s.clone(), rt::now());
                rt::blocking(move || s2.refresh_readonly()).await??;
                *at = started;
            }
            return Ok(s.clone());
        }
        let cfg = self.dir_config(name);
        let started = rt::now();
        let s = rt::blocking(move || Store::open_readonly(cfg)).await??;
        *v = Some((s.clone(), started));
        Ok(s)
    }

    /// The directories this node holds read-only views of.
    pub fn viewed(&self) -> Vec<String> {
        let mut v: Vec<String> = self.views.lock().keys().cloned().collect();
        v.sort();
        v
    }

    /// The traces among `tids` that another live member owns.
    pub fn not_owned(&self, tids: impl IntoIterator<Item = TraceId>) -> Vec<TraceId> {
        let members = self.members();
        tids.into_iter().filter(|t| rendezvous(&members, t).is_some_and(|m| m.name != self.name)).collect()
    }

    /// Queues traces this node stored but does not own for the forwarder.
    pub fn enqueue_transit(&self, tids: impl IntoIterator<Item = TraceId>) {
        let mut q = self.transit.lock();
        let before = q.len();
        q.extend(tids);
        if q.len() > before {
            self.transit_ready.notify_one();
        }
    }

    /// Moves queued traces to their owners. A push is acknowledged once it is
    /// in this node's WAL; the forwarder then sends the traces of other owners
    /// in batches, and when an owner has stored them, removes them from live
    /// data and records them as stored elsewhere in the WAL. A trace whose
    /// owner does not answer stays queued, and if it stays idle long enough
    /// it is written to a segment here, split across two nodes.
    async fn forward_loop(this: Weak<Cluster>) {
        let mut seen_members: Vec<String> = Vec::new();
        loop {
            let Some(c) = this.upgrade() else { return };
            if c.is_fenced() {
                return;
            }
            // A node that is not accepting leaves itself out of its members,
            // so every live trace would look owned elsewhere. Its WAL holds
            // them; shipping them would split them, and the flushed records
            // its WAL refuses now would let an adopter replay them again.
            if !c.accepting() {
                drop(c);
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            }
            // After a membership change, and at start with the traces a WAL
            // replay restored, live traces may belong to other nodes: a trace
            // queued while its owner was not yet a member was dropped as owned
            // here.
            let names: Vec<String> = c.members().into_iter().map(|m| m.name).collect();
            if names != seen_members {
                seen_members = names;
                if let Some(n) = c.node() {
                    c.enqueue_transit(n.store.live.trace_ids());
                }
            }
            let ready = c.transit_ready.clone();
            let tids: Vec<TraceId> = std::mem::take(&mut *c.transit.lock()).into_iter().collect();
            if tids.is_empty() {
                drop(c);
                let _ = tokio::time::timeout(Duration::from_millis(500), ready.notified()).await;
                continue;
            }
            c.forward_round(tids);
        }
    }

    fn forward_round(self: &Arc<Self>, tids: Vec<TraceId>) {
        let Some(node) = self.node() else { return };
        let members = self.members();
        let mut by_owner: std::collections::BTreeMap<String, (Member, Vec<crate::live::CutTrace>)> = Default::default();
        for tid in tids {
            let Some(owner) = rendezvous(&members, &tid) else { continue };
            if owner.name == self.name {
                continue;
            }
            // A trace too large for one request body stays here and is cut
            // into this node's segments; queries merge it with the owner's part.
            if let Some(ct) = node.store.live.cut_one(&tid).filter(|ct| ct.bytes <= crate::api::MAX_BODY_BYTES / 2) {
                by_owner.entry(owner.name.clone()).or_insert_with(|| (owner.clone(), Vec::new())).1.push(ct);
            }
        }
        // One task per owner, so an owner that stalls holds back only its own
        // traces.
        for (name, (m, cuts)) in by_owner {
            {
                let mut f = self.forwarding.lock();
                if let Some(deferred) = f.get_mut(&name) {
                    deferred.extend(cuts.iter().map(|c| c.trace_id));
                    continue;
                }
                f.insert(name.clone(), Vec::new());
            }
            // Ends the owner's round even if the task panics: a stale entry
            // would defer every later trace of that owner forever.
            struct Round(Arc<Cluster>, String);
            impl Drop for Round {
                fn drop(&mut self) {
                    let deferred = self.0.forwarding.lock().remove(&self.1).unwrap_or_default();
                    self.0.enqueue_transit(deferred);
                }
            }
            let (round, node) = (Round(self.clone(), name), node.clone());
            rt::spawn(async move {
                round.0.forward_to(&node, m, cuts).await;
            });
        }
    }

    /// Sends traces to their owner `m`, then drops the ones it acknowledged
    /// from live data; failed ones are queued again after a pause.
    async fn forward_to(self: &Arc<Self>, node: &Arc<Node>, m: Member, cuts: Vec<crate::live::CutTrace>) {
        // Requests of at most FORWARD_BATCH_BYTES, a few at a time: after a
        // backlog one round can hold more than a request body may.
        const FORWARD_BATCH_BYTES: usize = 8 << 20;
        let mut batches = Vec::new();
        let mut batch = Vec::new();
        let mut bytes = 0;
        for c in cuts {
            if !batch.is_empty() && bytes + c.bytes > FORWARD_BATCH_BYTES {
                batches.push(std::mem::take(&mut batch));
                bytes = 0;
            }
            bytes += c.bytes;
            batch.push(c);
        }
        if !batch.is_empty() {
            batches.push(batch);
        }
        // TODO: WITH A WAL SYNC INTERVAL, HAVE THE OWNER ACKNOWLEDGE A FORWARDED
        // BATCH AFTER ITS FSYNC. The receiving node drops its copy on the
        // acknowledgement, so a machine crash of the owner loses spans that
        // clients sent before the owner's last interval.
        let sends = batches.into_iter().map(|cuts| {
            let (transport, timeout, m) = (self.transport.clone(), self.cfg.forward_timeout(), &m);
            let fault = self.faults.get(&m.name);
            async move {
                let started = rt::now();
                let mut body = Vec::new();
                for c in &cuts {
                    otlp::encode_into(&c.fragment, &mut body);
                }
                let r = match fault {
                    None => transport.send(&m.addr, PeerRequest::post("/internal/push", body).timeout(timeout)).await,
                    Some(f) => Err(f.fail(timeout).await),
                };
                crate::latency::FORWARD.observe(rt::elapsed(started));
                let failure = match r {
                    Ok(r) if r.status.is_success() => None,
                    Ok(r) => Some(format!("{} answered {}", m.name, r.status)),
                    Err(e) => Some(format!("{}: {e}", m.name)),
                };
                (cuts, failure)
            }
        });
        use futures_util::StreamExt;
        let results: Vec<_> = futures_util::stream::iter(sends).buffer_unordered(8).collect().await;
        for (cuts, failure) in results {
            match failure {
                None => {
                    let spans: usize = cuts.iter().map(|c| otlp::span_count(&c.fragment)).sum();
                    self.stats.forwarded_spans.fetch_add(spans as u64, Ordering::Relaxed);
                    // A peer's answer to a lookup can take up to the
                    // request timeout.
                    node.store.forwarded(&cuts, self.cfg.request_timeout);
                }
                Some(why) => {
                    self.stats.forward_fallbacks.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!("forwarding failed, retrying: {why}");
                    let this = Arc::downgrade(self);
                    let tids: Vec<TraceId> = cuts.iter().map(|c| c.trace_id).collect();
                    rt::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        if let Some(c) = this.upgrade() {
                            c.enqueue_transit(tids);
                        }
                    });
                }
            }
        }
    }

    fn peers(&self) -> Vec<Member> {
        self.members().into_iter().filter(|m| m.name != self.name).collect()
    }

    /// Runs `local` here and `remote` on every other live member in
    /// parallel, then reads each known directory that no answer covered
    /// through `view`, a read-only view without live or WAL-only traces. It
    /// skips the directories of a member that answered with an error, since
    /// that member is alive and reading them here would double the work. The
    /// directories each answer names, not the leases, decide what is read, so
    /// a directory is neither missed nor counted twice while it moves.
    /// Returns the answers and the number of parts that failed or may be
    /// incomplete.
    async fn fanout<T, L, R, RF, V, VF>(&self, local: L, remote: R, view: V) -> (Vec<T>, u32)
    where
        L: Future<Output = Result<(T, Vec<String>)>>,
        R: Fn(Arc<dyn Transport>, Member) -> RF,
        RF: Future<Output = Result<(T, Option<Vec<String>>)>>,
        V: Fn(String, Arc<Store>) -> VF,
        VF: Future<Output = Result<T>>,
    {
        let peers = self.peers();
        let remote_futs = peers.iter().map(|m| {
            let (answer, fault, timeout) = (remote(self.transport.clone(), m.clone()), self.faults.get(&m.name), self.cfg.request_timeout);
            async move {
                match fault {
                    None => answer.await,
                    Some(f) => Err(f.fail(timeout).await),
                }
            }
        });
        let (l, rs) = tokio::join!(local, futures_util::future::join_all(remote_futs));
        let mut out = Vec::new();
        let mut failed = 0;
        let mut covered: HashSet<String> = HashSet::new();
        // The directories the answers covered, with the epochs they were held
        // under; None from a peer that does not say.
        let mut held: Vec<(String, Option<crate::membership::Epoch>)> = Vec::new();
        // Holders whose directories are not read through views.
        let mut skip: HashSet<String> = HashSet::new();
        let answers = std::iter::once((self.name.clone(), l.map(|(v, d)| (v, Some(d))))).chain(peers.iter().map(|m| m.name.clone()).zip(rs));
        for (name, r) in answers {
            match r {
                Ok((v, Some(dirs))) => {
                    out.push(v);
                    for d in dirs {
                        let (d, epoch) = match d.split_once('@') {
                            Some((n, e)) => (n.to_string(), e.parse().ok()),
                            None => (d, None),
                        };
                        held.push((d.clone(), epoch));
                        // Two answers counted the directory's spans twice;
                        // the combined answer is wrong, so it is partial.
                        // TODO: FIND WHICH HANDOVER LETS TWO NODES ANSWER FOR
                        // ONE DIRECTORY; SEEN ONCE IN THE CLUSTER TEST'S
                        // RECLAIM UNDER LOAD.
                        if !covered.insert(d.clone()) {
                            tracing::warn!(dir = %d, node = %name, "two answers cover one directory");
                            failed += 1;
                        }
                    }
                }
                // A peer of an older version names nothing; it serves the
                // directories it holds.
                Ok((v, None)) => {
                    out.push(v);
                    skip.insert(name);
                }
                Err(e) if unreachable(&e) => tracing::warn!(peer = %name, "peer unreachable, reading its directories directly: {e:#}"),
                Err(e) => {
                    tracing::warn!(node = %name, "part of a query failed: {e:#}");
                    failed += 1;
                    skip.insert(name);
                }
            }
        }
        // Without a listing, a directory this process does not know of may
        // hold spans that no answer covered.
        if !self.membership.listed() {
            tracing::warn!("the node directories could not be listed; the answer may miss some");
            failed += 1;
        }
        let dirs: Vec<Directory> = self
            .membership
            .directories()
            .into_iter()
            .filter(|d| !covered.contains(&d.name) && !d.holder.as_ref().is_some_and(|h| skip.contains(h)))
            .collect();
        let views = dirs.iter().map(|d| {
            let view = &view;
            // A view answers for a released directory only with the
            // segments its holder wrote before the release.
            async move { view(d.name.clone(), self.view(&d.name, d.complete.then_some(d.changed.into_std())).await?).await }
        });
        // A view that no query listed for a lease TTL goes, such as one of a
        // directory that an adopter now answers for: it keeps the files it
        // last listed open, and on NFS their space stays taken while they are.
        let ttl = self.cfg.ttl();
        self.views.lock().retain(|name, slot| {
            dirs.iter().any(|d| &d.name == name) || slot.try_lock().map_or(true, |v| v.as_ref().is_none_or(|(_, at)| rt::elapsed(*at) < ttl))
        });
        for (d, r) in dirs.iter().zip(futures_util::future::join_all(views).await) {
            match r {
                Ok(v) => {
                    out.push(v);
                    // A view of a directory that was not released lacks
                    // spans that exist only in its WAL.
                    if !d.complete {
                        failed += 1;
                    }
                }
                Err(e) => {
                    tracing::warn!(dir = %d.name, "reading a directory through a view failed: {e:#}");
                    failed += 1;
                }
            }
        }
        // A directory may have been claimed again after the epoch its answer
        // was given under, and the new holder may have taken spans, such as
        // ones another node handed to it, that the answer lacks: an answer of
        // the former holder, which writes nothing after the claim but may
        // still answer for up to a heartbeat, or a view of a released
        // directory. A claim writes the next epoch's lease before it takes any
        // span, so once every part has answered, a next lease that exists, or
        // cannot be ruled out, makes the answer partial, as does a covered
        // directory whose answer names no epoch.
        // TODO: A DIRECTORY CREATED AFTER THIS PROCESS LAST LISTED THE NODE
        // DIRECTORIES, AND THAT NO ANSWER COVERS, IS NEITHER READ NOR
        // CHECKED; ON NFS A NEW LISTING MAY BE CACHED.
        let mut next: Vec<(PathBuf, crate::membership::Epoch)> = Vec::new();
        for (d, epoch) in &held {
            match epoch {
                Some(e) => next.push((crate::node_dir(&self.data, d), e + 1)),
                None => failed += 1,
            }
        }
        next.extend(dirs.iter().filter(|d| d.complete).map(|d| (crate::node_dir(&self.data, &d.name), d.epoch + 1)));
        if !next.is_empty() {
            let claimed = rt::blocking(move || {
                crate::par_map(&next, 8, |(dir, epoch)| Ok(crate::membership::claimed(dir, *epoch)?)).into_iter().filter(|c| !matches!(c, Ok(false))).count()
            })
            .await;
            match claimed {
                Ok(n) => failed += n as u32,
                Err(e) => {
                    tracing::warn!("checking the directories read for a newer claim: {e:#}");
                    failed += 1;
                }
            }
        }
        (out, failed)
    }

    /// Finds a trace on every node. Returns it with the number of parts of
    /// the data whose part of it may be missing.
    pub async fn find_trace(&self, node: &Arc<Node>, tid: TraceId) -> (Option<Fragment>, u32) {
        let (parts, failed) = self
            .fanout(node.find_trace_local(tid), |transport, m| async move {
                let r = transport.send(&m.addr, PeerRequest::get(format!("/internal/trace/{}", hex::encode(tid)))).await?;
                let dirs = answered_dirs(&r);
                let incomplete = incomplete_parts(&r);
                if r.status == StatusCode::NOT_FOUND {
                    return Ok(((None, incomplete), dirs));
                }
                let r = r.error_for_status()?;
                Ok(((Some(otlp::decode(&r.body)?), incomplete), dirs))
            }, |_, store| Node::find_trace_in(vec![store], tid))
            .await;
        let failed = failed + parts.iter().map(|(_, incomplete)| incomplete).sum::<u32>();
        let frags: Vec<Fragment> = parts.into_iter().filter_map(|(f, _)| f).collect();
        ((!frags.is_empty()).then(|| otlp::merge(frags)), failed)
    }

    /// Searches every directory. A part is the coordinator, a peer, or a
    /// directory read through a view; it is asked for its share of the
    /// limit, the limit divided by the number of directories, times the
    /// directories it holds, as matches spread evenly over directories. A
    /// part that returns fewer hits than it was asked for holds no more
    /// matches, and later rounds reuse its answer. When the parts fall short
    /// together, the search runs again on the parts that filled theirs, with
    /// the missing hits added to their shares. A trace can be on several
    /// parts, so a round can fall short again; the third round asks for the
    /// whole limit. A part that fails in a later round keeps its earlier
    /// answer, marked partial. All rounds share the query timeout, so a slow
    /// peer delays a search once. A search for the most recent traces needs
    /// each part's newest, so it asks for the whole limit at once.
    pub async fn search(&self, node: &Arc<Node>, req: SearchRequest, most_recent: bool) -> Result<SearchResult> {
        const ROUNDS: usize = 3;
        let deadline = rt::now() + self.cfg.request_timeout;
        let limit = req.limit;
        let dirs = self.membership.directories();
        let mut held: HashMap<String, usize> = HashMap::new();
        for h in dirs.iter().filter_map(|d| d.holder.clone()) {
            *held.entry(h).or_default() += 1;
        }
        let mut share = if most_recent { limit } else { limit.div_ceil(dirs.len().max(1)) };
        let mut rounds = Rounds::default();
        for round in 1..=ROUNDS {
            let budget = deadline.saturating_duration_since(rt::now());
            let (mut out, filled) = self.search_round(node, &req, share, &held, &mut rounds, budget).await?;
            if out.hits.len() >= limit || filled == 0 || share >= limit || round == ROUNDS || rt::now() >= deadline {
                out.finish(limit);
                return Ok(out);
            }
            share = if round + 1 == ROUNDS { limit } else { share.saturating_add((limit - out.hits.len()).div_ceil(filled)).min(limit) };
        }
        unreachable!("the last round returns")
    }

    /// Runs one round of a search: asks each part not yet exhausted for
    /// `share` hits per directory it holds, and waits for each at most
    /// `budget`. A local or view scan that runs longer is not cancelled: it
    /// finishes on its blocking thread, and its part counts as failed. Returns the
    /// combined hits of every part, unlimited, with the inspected counts of
    /// all rounds so far, and how many parts filled what they were asked for.
    async fn search_round(&self, node: &Arc<Node>, req: &SearchRequest, share: usize, held: &HashMap<String, usize>, rounds: &mut Rounds, budget: Duration) -> Result<(SearchResult, usize)> {
        let ask = |dirs: usize| share.saturating_mul(dirs).min(req.limit);
        let Rounds { last, exhausted, inspected_bytes, inspected_traces } = rounds;
        let (last, exhausted) = (&*last, &*exhausted);
        // A part's answer from this round, or its last answer: as it is when
        // the part is exhausted, marked partial when asking it again failed.
        let answer = |key: String, asked: usize, r: Option<Result<(SearchResult, Option<Vec<String>>)>>| -> Result<Part> {
            match (r, last.get(&key)) {
                (Some(Ok((result, dirs))), _) => Ok(Part { key, result, asked, dirs, fresh: true }),
                (None, Some(p)) => Ok(p.again()),
                (Some(Err(e)), Some(p)) => {
                    tracing::warn!(part = %key, "asking a part again failed; keeping its earlier answer: {e:#}");
                    let mut p = p.again();
                    p.result.failed_nodes += 1;
                    Ok(p)
                }
                (Some(Err(e)), None) => Err(e),
                (None, None) => unreachable!("an exhausted part has an answer"),
            }
        };
        let local = async {
            let key = format!("node:{}", self.name);
            let asked = ask(held.get(&self.name).copied().unwrap_or(1));
            let r = match exhausted.contains(&key) {
                true => None,
                false => Some(within(budget, node.search_local(SearchRequest { limit: asked, ..req.clone() })).await.map(|(r, d)| (r, Some(d)))),
            };
            answer(key, asked, r).map(|p| {
                let dirs = p.dirs.clone().unwrap_or_default();
                (p, dirs)
            })
        };
        let (parts, failed) = self
            .fanout(local, |transport, m| {
                let key = format!("node:{}", m.name);
                let asked = ask(held.get(&m.name).copied().unwrap_or(1));
                let body = serde_json::to_vec(&SearchRequest { limit: asked, ..req.clone() });
                let answer = &answer;
                async move {
                    let r = match exhausted.contains(&key) {
                        true => None,
                        false => Some(
                            async {
                                let r = transport.send(&m.addr, PeerRequest::post("/internal/search", body?).timeout(budget)).await?.error_for_status()?;
                                let dirs = answered_dirs(&r);
                                Ok((serde_json::from_slice::<SearchResult>(&r.body)?, dirs))
                            }
                            .await,
                        ),
                    };
                    answer(key, asked, r).map(|p| {
                        let dirs = p.dirs.clone();
                        (p, dirs)
                    })
                }
            }, |name, store| {
                let key = format!("dir:{name}");
                let asked = ask(1);
                let answer = &answer;
                let req = SearchRequest { limit: asked, ..req.clone() };
                async move {
                    let r = match exhausted.contains(&key) {
                        true => None,
                        false => Some(within(budget, Node::search_in(vec![store], req)).await.map(|r| (r, None))),
                    };
                    answer(key, asked, r)
                }
            })
            .await;
        if parts.is_empty() {
            bail!("no node answered the search");
        }
        let mut out = SearchResult::default();
        let mut filled = 0;
        for p in parts {
            if p.fresh {
                *inspected_bytes += p.result.inspected_bytes;
                *inspected_traces += p.result.inspected_traces;
                if p.result.hits.len() >= p.asked {
                    filled += 1;
                } else {
                    rounds.exhausted.insert(p.key.clone());
                }
                rounds.last.insert(p.key.clone(), p.clone());
            }
            out.absorb(p.result);
        }
        out.inspected_bytes = rounds.inspected_bytes;
        out.inspected_traces = rounds.inspected_traces;
        out.failed_nodes += failed;
        Ok((out, filled))
    }

    pub async fn metrics(&self, node: &Arc<Node>, query: String, start: u64, end: u64, step: u64) -> Result<(traceql::MetricsPartial, u32)> {
        let req = MetricsReq { query: query.clone(), start, end, step };
        let body = serde_json::to_vec(&req)?;
        let local = node.metrics_local(query, start, end, step);
        let (parts, failed) = self
            .fanout(local, |transport, m| {
                let body = body.clone();
                async move {
                    let r = transport.send(&m.addr, PeerRequest::post("/internal/metrics", body)).await?.error_for_status()?;
                    let dirs = answered_dirs(&r);
                    let incomplete = incomplete_parts(&r);
                    Ok(((traceql::MetricsPartial::from_bytes(&r.body).map_err(|e| anyhow!("{e}"))?, incomplete), dirs))
                }
            }, |_, store| {
                let q = req.query.clone();
                Node::metrics_in(vec![store], q, start, end, step)
            })
            .await;
        let mut failed = failed + parts.iter().map(|(_, incomplete)| incomplete).sum::<u32>();
        let mut it = parts.into_iter().map(|(p, _)| p);
        let mut acc = it.next().ok_or_else(|| anyhow!("no node answered the metrics query"))?;
        for p in it {
            // A peer that answered another range or kind, such as one running
            // another version, counts as missing.
            if let Err(e) = acc.merge(p) {
                tracing::warn!("merging a metrics part: {e}");
                failed += 1;
            }
        }
        if failed > 0 {
            tracing::warn!(failed, "metrics query is missing data from some parts");
        }
        Ok((acc, failed))
    }

    pub async fn tag_names(&self, node: &Arc<Node>, window: (u64, u64)) -> Vec<(i64, String)> {
        let local = node.tag_names_local(window);
        let (since, until) = window;
        let (parts, failed) = self
            .fanout(local, |transport, m| async move {
                let r = transport.send(&m.addr, PeerRequest::get(format!("/internal/tags?since={since}&until={until}"))).await?.error_for_status()?;
                let dirs = answered_dirs(&r);
                Ok((serde_json::from_slice::<Vec<(i64, String)>>(&r.body)?, dirs))
            }, |_, store| async move { rt::blocking(move || store.tag_names(window)).await? })
            .await;
        // Tempo's tag responses have no field for a partial answer.
        if failed > 0 {
            tracing::warn!(failed, "tag names are missing data from some parts");
        }
        parts.into_iter().flatten().collect::<BTreeSet<_>>().into_iter().collect()
    }

    pub async fn tag_values(&self, node: &Arc<Node>, scope: Option<i64>, key: String, window: (u64, u64)) -> Vec<IndexValue> {
        let local = node.tag_values_local(scope, key.clone(), window);
        let q = TagValuesReq { scope, key: key.clone(), since: window.0, until: Some(window.1) };
        let (parts, failed) = self
            .fanout(local, |transport, m| {
                let q = q.clone();
                async move {
                    let r = transport.send(&m.addr, PeerRequest::post("/internal/tag_values", serde_json::to_vec(&q)?)).await?.error_for_status()?;
                    let dirs = answered_dirs(&r);
                    Ok((serde_json::from_slice::<Vec<IndexValue>>(&r.body)?, dirs))
                }
            }, |_, store| {
                let key = key.clone();
                async move { rt::blocking(move || store.tag_values(scope, &key, window)).await? }
            })
            .await;
        if failed > 0 {
            tracing::warn!(failed, "tag values are missing data from some parts");
        }
        parts.into_iter().flatten().collect::<BTreeSet<_>>().into_iter().collect()
    }
}

/// The data plane of adopted directories: their stores on this node.
struct StorePlane(Weak<Cluster>);

impl StorePlane {
    fn node(&self) -> Option<Arc<Node>> {
        self.0.upgrade()?.node()
    }

    fn take(&self, name: &str) -> Option<Arc<Store>> {
        let node = self.node()?;
        let mut a = node.adopted.write();
        let i = a.iter().position(|(k, _)| k == name)?;
        Some(a.remove(i).1)
    }
}

impl Plane for StorePlane {
    fn open_adopted(&self, name: &str, epoch: crate::membership::Epoch) -> BoxFuture<'static, Result<()>> {
        let cluster = self.0.clone();
        let name = name.to_string();
        Box::pin(async move {
            let cluster = cluster.upgrade().context("node stopped")?;
            let mut cfg = cluster.dir_config(&name);
            cfg.retention = crate::store::DirPolicy::retention(&cfg.dir, cfg.retention)?;
            let gate = cluster.gate_for(&name, epoch);
            let dir = name.clone();
            let store = rt::blocking_async(move || async move {
                let store = Store::open_gated(cfg, Some(gate)).with_context(|| format!("opening adopted directory {dir}"))?;
                // The node is gone, so its live traces will receive no more spans.
                if let Err(e) = store.cut_async(true).await {
                    store.halt();
                    return Err(e);
                }
                anyhow::Ok(store)
            })
            .await??;
            let node = cluster.node().context("node stopped")?;
            node.adopted.write().push((name, store));
            cluster.stats.adoptions.fetch_add(1, Ordering::Relaxed);
            Ok(())
        })
    }

    fn release_adopted(&self, name: &str) -> BoxFuture<'static, bool> {
        let store = self.take(name);
        let name = name.to_string();
        Box::pin(async move {
            // No store yet: the adoption is still opening it, and its live
            // traces are only in the WAL.
            let Some(s) = store else { return false };
            match rt::blocking_async(move || async move { s.shutdown_async().await }).await {
                Ok(Ok(())) => true,
                Ok(Err(e)) => {
                    tracing::error!(dir = %name, "writing adopted live traces: {e:#}");
                    false
                }
                Err(e) => {
                    tracing::error!(dir = %name, "writing adopted live traces: {e}");
                    false
                }
            }
        })
    }

    fn halt_adopted(&self, name: &str) {
        if let Some(s) = self.take(name) {
            s.halt();
        }
    }

    fn fenced(&self, _why: &str) {
        if let Some(n) = self.node() {
            n.store.fenced.store(true, Ordering::Relaxed);
            for (_, s) in n.adopted.write().drain(..) {
                s.halt();
            }
        }
    }
}

/// `f`, or an error once `budget` has passed.
async fn within<T>(budget: Duration, f: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::time::timeout(budget, f).await.map_err(|_| anyhow!("no answer within the query timeout"))?
}

/// Whether a request failed because the peer could not be reached at all.
pub fn unreachable(e: &anyhow::Error) -> bool {
    e.chain().any(|c| c.is::<PeerUnreachable>() || c.downcast_ref::<reqwest::Error>().is_some_and(|r| r.is_connect()))
}

/// How a faulty link to a peer fails a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Fault {
    /// At once, as a refused connection does: queries read the peer's
    /// directories from the volume instead.
    Refuse,
    /// After the request's timeout, as a dropped packet does: queries count
    /// the peer's part as failed.
    Blackhole,
}

impl Fault {
    async fn fail(self, timeout: Duration) -> anyhow::Error {
        match self {
            Fault::Refuse => PeerUnreachable.into(),
            Fault::Blackhole => {
                tokio::time::sleep(timeout).await;
                anyhow!("no answer within {timeout:?} (injected)")
            }
        }
    }
}

/// The error of a request to a peer that cannot be reached at all, as for a
/// refused connection.
#[derive(Debug)]
pub struct PeerUnreachable;

impl std::fmt::Display for PeerUnreachable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("peer unreachable (injected)")
    }
}

impl std::error::Error for PeerUnreachable {}

/// Faults injected into requests from this node to its peers, by peer name.
/// Empty outside tests; a partition between two nodes is a fault on each
/// side, and a one-way partition a fault on one.
#[derive(Default)]
pub struct Faults(Mutex<HashMap<String, Fault>>);

impl Faults {
    pub fn set(&self, peer: &str, fault: Fault) {
        self.0.lock().insert(peer.to_string(), fault);
    }

    pub fn heal(&self, peer: &str) {
        self.0.lock().remove(peer);
    }

    pub fn heal_all(&self) {
        self.0.lock().clear();
    }

    fn get(&self, peer: &str) -> Option<Fault> {
        self.0.lock().get(peer).copied()
    }
}

/// A read-only view of a directory and when it was last refreshed, once opened.
type ViewSlot = tokio::sync::Mutex<Option<(Arc<Store>, Instant)>>;

/// The answer of one part of a search.
#[derive(Clone)]
struct Part {
    /// `node:<name>` for a node, `dir:<name>` for a directory read through a view.
    key: String,
    result: SearchResult,
    /// The hits the part was asked for.
    asked: usize,
    /// The directories a node answered for; `None` for a view or a peer of an older version.
    dirs: Option<Vec<String>>,
    /// Whether this round produced the answer, rather than an earlier one.
    fresh: bool,
}

impl Part {
    /// This answer, reused in a later round.
    fn again(&self) -> Part {
        Part { fresh: false, ..self.clone() }
    }
}

/// What the rounds of one search carry over.
#[derive(Default)]
struct Rounds {
    /// The last answer of each part that answered, by key.
    last: HashMap<String, Part>,
    /// Parts that returned fewer hits than they were asked for.
    exhausted: HashSet<String>,
    inspected_bytes: u64,
    inspected_traces: u64,
}

/// A `/internal/metrics` request: one metrics query and its range.
#[derive(Serialize, Deserialize)]
struct MetricsReq {
    query: String,
    start: u64,
    end: u64,
    step: u64,
}

#[derive(Clone, Serialize, Deserialize)]
struct TagValuesReq {
    scope: Option<i64>,
    key: String,
    since: u64,
    /// Absent from older peers: no upper bound.
    until: Option<u64>,
}

#[derive(Deserialize)]
struct SinceParam {
    since: Option<u64>,
    until: Option<u64>,
}

/// The response header in which a node names the directories its answer
/// to an internal query covered, comma-separated.
const DIRS_HEADER: &str = "x-rubato-dirs";

/// The response header in which a node counts the stores whose part of a
/// trace lookup or metrics answer misses segments that they could not open.
const INCOMPLETE_HEADER: &str = "x-rubato-incomplete";

fn with_incomplete(mut r: Response, incomplete: u32) -> Response {
    r.headers_mut().insert(INCOMPLETE_HEADER, axum::http::HeaderValue::from(incomplete));
    r
}

/// The stores whose part of a peer's answer is missing; 1 from a peer that
/// does not say, which may miss some.
fn incomplete_parts(r: &PeerResponse) -> u32 {
    r.headers.get(INCOMPLETE_HEADER).and_then(|v| v.to_str().ok()?.parse().ok()).unwrap_or(1)
}

fn with_dirs(r: impl IntoResponse, dirs: &[String]) -> Response {
    let mut r = r.into_response();
    match axum::http::HeaderValue::from_str(&dirs.join(",")) {
        Ok(v) => {
            r.headers_mut().insert(DIRS_HEADER, v);
            r
        }
        // A directory name that cannot be sent: the coordinator must not
        // assume what the answer covered.
        Err(e) => internal_error(format!("naming the directories of an answer: {e}")),
    }
}

/// The directories an answer covered, or None from a peer that does not name them.
fn answered_dirs(r: &PeerResponse) -> Option<Vec<String>> {
    let v = r.headers.get(DIRS_HEADER)?.to_str().ok()?;
    Some(v.split(',').filter(|d| !d.is_empty()).map(String::from).collect())
}

fn internal_error(e: impl std::fmt::Display) -> Response {
    (StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")).into_response()
}

fn bad_request(e: impl std::fmt::Display) -> Response {
    (StatusCode::BAD_REQUEST, format!("{e:#}")).into_response()
}

/// A `/internal/faults` request: the fault of this node's requests to
/// `peer`, or none to heal the link.
#[derive(Deserialize)]
struct FaultReq {
    peer: String,
    fault: Option<Fault>,
}

/// With `RUBATO_FAULT_INJECTION=1`, `POST /internal/faults` sets or heals a
/// fault on this node's requests to one peer, for tests that partition real
/// processes. Without it, the route does not exist.
fn fault_router() -> Router<Arc<Node>> {
    if std::env::var("RUBATO_FAULT_INJECTION").as_deref() != Ok("1") {
        return Router::new();
    }
    tracing::warn!("fault injection is enabled");
    Router::new().route(
        "/internal/faults",
        post(|State(node): State<Arc<Node>>, body: Bytes| async move {
            let Some(c) = &node.cluster else { return (StatusCode::BAD_REQUEST, "not a cluster member").into_response() };
            match serde_json::from_slice::<FaultReq>(&body) {
                Ok(FaultReq { peer, fault: Some(f) }) => c.faults.set(&peer, f),
                Ok(FaultReq { peer, fault: None }) => c.faults.heal(&peer),
                Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
            }
            StatusCode::NO_CONTENT.into_response()
        }),
    )
}

pub fn internal_router() -> Router<Arc<Node>> {
    fault_router()
        .route(
            "/internal/push",
            post(|State(node): State<Arc<Node>>, body: Bytes| async move {
                let started = rt::now();
                let (traces, _) = otlp::decode_split(&body).map_err(bad_request)?;
                let r = node.ingest_owned(traces).await;
                crate::latency::FORWARDED.observe(rt::elapsed(started));
                r.map_err(|e| (StatusCode::SERVICE_UNAVAILABLE, format!("{e:#}")).into_response())?;
                Ok::<_, Response>(StatusCode::NO_CONTENT.into_response())
            }),
        )
        .route(
            "/internal/trace/{id}",
            get(|State(node): State<Arc<Node>>, UrlPath(id): UrlPath<String>| async move {
                let tid = crate::api::parse_trace_id(&id).ok_or_else(|| StatusCode::BAD_REQUEST.into_response())?;
                let ((frag, incomplete), dirs) = node.find_trace_local(tid).await.map_err(internal_error)?;
                Ok::<_, Response>(match frag {
                    Some(f) => with_incomplete(with_dirs(otlp::encode(&f), &dirs), incomplete),
                    None => with_incomplete(with_dirs(StatusCode::NOT_FOUND, &dirs), incomplete),
                })
            }),
        )
        .route(
            "/internal/search",
            post(|State(node): State<Arc<Node>>, body: Bytes| async move {
                let req: SearchRequest = serde_json::from_slice(&body).map_err(bad_request)?;
                let (r, dirs) = node.search_local(req).await.map_err(internal_error)?;
                Ok::<_, Response>(with_dirs(serde_json::to_vec(&r).map_err(internal_error)?, &dirs))
            }),
        )
        .route(
            "/internal/metrics",
            post(|State(node): State<Arc<Node>>, body: Bytes| async move {
                let req: MetricsReq = serde_json::from_slice(&body).map_err(bad_request)?;
                let ((p, incomplete), dirs) = node.metrics_local(req.query, req.start, req.end, req.step).await.map_err(internal_error)?;
                Ok::<_, Response>(with_incomplete(with_dirs(p.to_bytes(), &dirs), incomplete))
            }),
        )
        .route(
            "/internal/tags",
            get(|State(node): State<Arc<Node>>, Query(p): Query<SinceParam>| async move {
                let (v, dirs) = node.tag_names_local((p.since.unwrap_or(0), p.until.unwrap_or(u64::MAX))).await.map_err(internal_error)?;
                Ok::<_, Response>(with_dirs(axum::Json(v), &dirs))
            }),
        )
        .route(
            "/internal/tag_values",
            post(|State(node): State<Arc<Node>>, body: Bytes| async move {
                let q: TagValuesReq = serde_json::from_slice(&body).map_err(bad_request)?;
                let (v, dirs) = node.tag_values_local(q.scope, q.key, (q.since, q.until.unwrap_or(u64::MAX))).await.map_err(internal_error)?;
                Ok::<_, Response>(with_dirs(axum::Json(v), &dirs))
            }),
        )
        .route(
            "/internal/members",
            get(|State(node): State<Arc<Node>>| async move {
                match &node.cluster {
                    Some(c) => axum::Json(c.members()).into_response(),
                    None => axum::Json(Vec::<Member>::new()).into_response(),
                }
            }),
        )
}

/// A request to a peer's internal API.
pub struct PeerRequest {
    pub method: axum::http::Method,
    /// The path and query, such as `/internal/search`.
    pub path: String,
    pub body: Bytes,
    /// How long the whole exchange may take; `None` for the transport's default.
    pub timeout: Option<Duration>,
}

impl PeerRequest {
    pub fn get(path: impl Into<String>) -> PeerRequest {
        PeerRequest { method: axum::http::Method::GET, path: path.into(), body: Bytes::new(), timeout: None }
    }

    pub fn post(path: impl Into<String>, body: impl Into<Bytes>) -> PeerRequest {
        PeerRequest { method: axum::http::Method::POST, path: path.into(), body: body.into(), timeout: None }
    }

    pub fn timeout(self, t: Duration) -> PeerRequest {
        PeerRequest { timeout: Some(t), ..self }
    }
}

/// A peer's answer, with its whole body.
pub struct PeerResponse {
    pub status: StatusCode,
    pub headers: axum::http::HeaderMap,
    pub body: Bytes,
}

impl PeerResponse {
    /// Fails for an error status, as `reqwest::Response::error_for_status`.
    pub fn error_for_status(self) -> Result<PeerResponse> {
        if self.status.is_client_error() || self.status.is_server_error() {
            bail!("HTTP status {}: {}", self.status, String::from_utf8_lossy(&self.body[..self.body.len().min(512)]));
        }
        Ok(self)
    }
}

/// How a node sends requests to its peers. A peer that cannot be reached at
/// all, as for a refused connection, fails with an error that [`unreachable`]
/// recognizes; queries then read its directories from the volume.
pub trait Transport: Send + Sync + 'static {
    /// Sends `req` to the peer at `addr`, its advertised address.
    fn send(&self, addr: &str, req: PeerRequest) -> BoxFuture<'static, Result<PeerResponse>>;
}

/// [`Transport`] over HTTP.
pub struct HttpTransport {
    client: reqwest::Client,
}

impl HttpTransport {
    /// Requests without a timeout of their own fail after `request_timeout`.
    pub fn new(request_timeout: Duration) -> Result<HttpTransport> {
        Ok(HttpTransport { client: reqwest::Client::builder().connect_timeout(Duration::from_secs(2)).timeout(request_timeout).build()? })
    }
}

impl Transport for HttpTransport {
    fn send(&self, addr: &str, req: PeerRequest) -> BoxFuture<'static, Result<PeerResponse>> {
        let mut rb = self.client.request(req.method, format!("http://{addr}{}", req.path));
        if !req.body.is_empty() {
            rb = rb.body(req.body);
        }
        if let Some(t) = req.timeout {
            rb = rb.timeout(t);
        }
        Box::pin(async move {
            let r = rb.send().await?;
            let (status, headers) = (r.status(), r.headers().clone());
            Ok(PeerResponse { status, headers, body: r.bytes().await? })
        })
    }
}
