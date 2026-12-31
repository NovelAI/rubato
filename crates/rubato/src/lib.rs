//! rubato: a trace store that accepts OTLP and answers the Tempo query API.

pub mod api;
pub mod catalog;
pub mod cluster;
pub mod grpc;
pub mod latency;
pub mod live;
pub mod membership;
pub mod node;
pub mod otlp;
mod pool;
pub mod rt;
pub mod segment;
pub mod store;
pub mod streaming;
pub mod tee;
pub mod tempo_json;
pub mod tempopb;
pub mod wal;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use tokio::net::TcpListener;
use tokio::sync::watch;

use crate::node::Node;
use crate::store::{Store, StoreConfig};

pub struct ServerConfig {
    /// The data directory shared by all nodes.
    pub data: PathBuf,
    pub node: String,
    pub http: SocketAddr,
    pub grpc: SocketAddr,
    pub store: StoreConfig,
    /// Cluster mode. When `advertise` is empty, the bound HTTP address is used.
    pub cluster: Option<cluster::ClusterConfig>,
    /// Copies every accepted export to an OTLP/HTTP traces URL.
    pub tee: Option<tee::TeeConfig>,
}

/// How long a shutdown waits for the tee's queued copies to be sent.
const TEE_DRAIN: std::time::Duration = std::time::Duration::from_secs(10);

pub struct Running {
    pub node: Arc<Node>,
    pub http: SocketAddr,
    pub grpc: SocketAddr,
    stop: watch::Sender<bool>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    /// A single-node process's mark on its directory.
    marker: Option<standalone::Marker>,
}

impl Running {
    /// Refuses new spans, writes all live traces to segments, releases held
    /// leases, and then stops serving. Queries reach this node's live traces
    /// until they are in segments, and peers treat it as an owner until its
    /// lease is released.
    pub async fn shutdown(self) -> Result<()> {
        let node = self.node.clone();
        let r = rt::blocking_async(move || async move { node.store.shutdown_async().await }).await?;
        if let Some(c) = &self.node.cluster {
            c.membership.release_all(r.is_ok()).await;
        }
        let _ = self.stop.send(true);
        for t in self.tasks {
            let _ = t.await;
        }
        // No export arrives any more; the copies of the last ones leave.
        if let Some(t) = &self.node.tee
            && !t.drain(TEE_DRAIN).await
        {
            tracing::warn!(bytes = t.stats.queued_bytes.load(std::sync::atomic::Ordering::Relaxed), "tee: copies still queued at shutdown are dropped");
        }
        if let Some(m) = self.marker {
            m.remove().await;
        }
        r
    }

    /// Whether another process may own this node's directory now; nothing
    /// this process writes afterwards commits.
    pub fn fenced(&self) -> impl Fn() -> bool + Send + Sync + 'static {
        let c = self.node.cluster.clone();
        let m = self.marker.as_ref().map(|m| m.fenced.clone());
        move || c.as_ref().is_some_and(|c| c.is_fenced()) || m.as_ref().is_some_and(|m| m.load(std::sync::atomic::Ordering::Relaxed))
    }

    /// Stops serving and all background work without writing anything, as a
    /// crash would. Used by tests.
    pub async fn crash(self) {
        let _ = self.stop.send(true);
        for t in self.tasks {
            let _ = t.await;
        }
        if let Some(c) = &self.node.cluster {
            c.membership.halt();
        }
        for s in self.node.local_stores().1 {
            s.halt();
        }
        // A crashed process leaves its marker behind, standing still.
        if let Some(m) = self.marker {
            m.halt().await;
        }
    }
}

/// A process started without `--cluster` writes `<instance> <counter>` to
/// `<dir>/standalone` and renews the counter every second. A process in either
/// mode that finds the counter moving refuses the directory; a counter that
/// stands still was left by a process that stopped or is paused, and is
/// removed. A single-node process whose marker is gone or names another
/// instance, or whose directory has a lease file, is fenced: its store
/// commits nothing and the process exits, as a cluster member does when a
/// newer claim exists.
mod standalone {
    use std::io::ErrorKind;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use anyhow::{Context, Result, bail};

    const RENEW: Duration = Duration::from_secs(1);

    fn path(dir: &Path) -> PathBuf {
        dir.join("standalone")
    }

    /// Only a missing marker reads as `None`: an unreadable one refuses
    /// the directory, as an unreadable lease file does.
    fn read(dir: &Path) -> Result<Option<String>> {
        match crate::rt::fs::read_to_string(path(dir)) {
            Ok(s) => Ok(Some(s)),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e).with_context(|| format!("reading {}", path(dir).display())),
        }
    }

    /// Fails while a single-node process runs on `dir`.
    pub async fn check(dir: &Path) -> Result<()> {
        let d = dir.to_path_buf();
        let Some(first) = crate::rt::try_blocking(move || read(&d)).await? else { return Ok(()) };
        tokio::time::sleep(RENEW * 3).await;
        let d = dir.to_path_buf();
        crate::rt::try_blocking(move || {
            if read(&d)?.is_some_and(|now| now != first) {
                bail!("{} is used by a process started without --cluster; stop it first", d.display());
            }
            match crate::rt::fs::remove_file(path(&d)) {
                Err(e) if e.kind() != ErrorKind::NotFound => Err(e).with_context(|| format!("removing {}", path(&d).display())),
                _ => Ok(()),
            }
        })
        .await
    }

    /// Whether `dir` is still this instance's: the marker names it and no
    /// cluster member claimed the directory.
    fn owned(dir: &Path, instance: &str) -> Result<bool> {
        Ok(!crate::membership::has_lease_files(dir)? && read(dir)?.is_some_and(|m| m.split(' ').next() == Some(instance)))
    }

    fn write(dir: &Path, instance: &str, n: u64) -> Result<()> {
        let tmp = dir.join("standalone.tmp");
        crate::rt::fs::write(&tmp, format!("{instance} {n}"))?;
        crate::rt::fs::rename(&tmp, path(dir))?;
        Ok(())
    }

    pub struct Marker {
        dir: PathBuf,
        instance: Arc<str>,
        pub fenced: Arc<AtomicBool>,
        task: tokio::task::JoinHandle<()>,
    }

    impl Drop for Marker {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    impl Marker {
        /// Writes the marker and renews it every second.
        pub async fn start(dir: PathBuf) -> Result<Marker> {
            let instance: Arc<str> = crate::rt::process_tag().into();
            let (d, i) = (dir.clone(), instance.clone());
            crate::rt::try_blocking(move || {
                crate::rt::fs::create_dir_all(&d)?;
                write(&d, &i, 0)
            })
            .await?;
            let fenced = Arc::new(AtomicBool::new(false));
            let (d, i, f) = (dir.clone(), instance.clone(), fenced.clone());
            let task = crate::rt::spawn(async move {
                let mut n = 0u64;
                loop {
                    tokio::time::sleep(RENEW).await;
                    n += 1;
                    let (d2, i) = (d.clone(), i.clone());
                    let r = crate::rt::try_blocking(move || if owned(&d2, &i)? { write(&d2, &i, n).map(|_| true) } else { Ok(false) }).await;
                    match r {
                        Ok(true) => {}
                        Ok(false) => {
                            tracing::error!("another process took {}; refusing writes", d.display());
                            f.store(true, Ordering::Relaxed);
                            return;
                        }
                        Err(e) => tracing::warn!("renewing the single-node marker in {}: {e:#}", d.display()),
                    }
                }
            });
            Ok(Marker { dir, instance, fenced, task })
        }

        /// The store's commit gate: nothing commits once another process
        /// may have taken the directory. Like a cluster member's gate, the
        /// check that reads files retries an error once and then refuses.
        pub fn gate(&self) -> crate::wal::Gate {
            let (dir, instance, fenced) = (self.dir.clone(), self.instance.clone(), self.fenced.clone());
            Arc::new(move |full| {
                if fenced.load(Ordering::Relaxed) {
                    return false;
                }
                if !full {
                    return true;
                }
                owned(&dir, &instance).unwrap_or_else(|e| {
                    tracing::warn!("checking the single-node marker in {}: {e:#}; retrying", dir.display());
                    crate::rt::thread_sleep(Duration::from_millis(50));
                    owned(&dir, &instance).unwrap_or(false)
                })
            })
        }

        /// Stops renewing and removes the marker.
        pub async fn remove(self) {
            let dir = self.dir.clone();
            self.halt().await;
            let _ = crate::rt::try_blocking(move || Ok(crate::rt::fs::remove_file(path(&dir))?)).await;
        }

        /// Stops renewing and leaves the marker, as a crash would.
        pub async fn halt(mut self) {
            self.task.abort();
            let _ = (&mut self.task).await;
        }
    }
}

pub fn node_dir(data: &std::path::Path, node: &str) -> PathBuf {
    data.join("nodes").join(node)
}

pub async fn start(cfg: ServerConfig) -> Result<Running> {
    // The name is a directory under `nodes/`, and answers name directories
    // as `name@epoch` in comma-separated headers.
    let n = &cfg.node;
    anyhow::ensure!(
        !n.is_empty() && n != "." && n != ".." && n.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b)),
        "node name {n:?}: use ASCII letters, digits, '.', '_' and '-'"
    );
    let http_l = TcpListener::bind(cfg.http).await.with_context(|| format!("binding {}", cfg.http))?;
    let grpc_l = TcpListener::bind(cfg.grpc).await.with_context(|| format!("binding {}", cfg.grpc))?;
    let http = http_l.local_addr()?;
    let grpc = grpc_l.local_addr()?;
    let node_name = cfg.node.clone();
    let search_threads = cfg.store.search_threads;
    let mut running = open(cfg, http, grpc, None).await?;
    let node = running.node.clone();
    let stop_rx = running.stop.subscribe();

    let mut rx = stop_rx.clone();
    let app = api::router(node.clone());
    let t1 = tokio::spawn(async move {
        // Without TCP_NODELAY, a response written in more than one segment
        // can wait for the client's delayed ACK.
        let http_l = axum::serve::ListenerExt::tap_io(http_l, |tcp| {
            let _ = tcp.set_nodelay(true);
        });
        let r = axum::serve(http_l, app).with_graceful_shutdown(async move {
            let _ = rx.wait_for(|s| *s).await;
        });
        if let Err(e) = r.await {
            tracing::error!("HTTP server: {e}");
        }
    });
    let mut rx = stop_rx;
    let svc = grpc::Otlp(node.clone());
    let t2 = tokio::spawn(async move {
        let incoming = tonic::transport::server::TcpIncoming::from(grpc_l).with_nodelay(Some(true));
        // A push averages about 90 KB; with HTTP/2's default 64 KiB windows
        // most pushes would wait for a window update mid-request.
        let r = tonic::transport::Server::builder()
            .initial_stream_window_size(Some(4 << 20))
            .initial_connection_window_size(Some(16 << 20))
            // Fewer DATA frames per push than with the default 16 KiB.
            .max_frame_size(Some(1 << 20))
            .add_service(svc).serve_with_incoming_shutdown(incoming, async move {
            let _ = rx.wait_for(|s| *s).await;
        });
        if let Err(e) = r.await {
            tracing::error!("gRPC server: {e}");
        }
    });
    running.tasks.extend([t1, t2]);
    tracing::info!(node = %node_name, %http, %grpc, search_threads, "rubato started");
    Ok(running)
}

/// Opens a node: joins the cluster in cluster mode, reaching peers through
/// `transport` or else over HTTP, opens the store and starts its background
/// work, without serving the node's ports. `http` is the address peers reach
/// it at when `advertise` is empty. `start` serves the node; a simulation
/// calls this directly.
pub async fn open(cfg: ServerConfig, http: SocketAddr, grpc: SocketAddr, transport: Option<Arc<dyn cluster::Transport>>) -> Result<Running> {
    let dir = node_dir(&cfg.data, &cfg.node);
    let mut scfg = cfg.store;
    scfg.dir = dir;

    // A cluster member may hold this directory; a second writer would corrupt
    // its WAL and catalog, and on NFS this process would move the member's
    // locked catalog aside as a former owner's.
    let clustered = |dir: &std::path::Path| {
        anyhow::anyhow!(
            "{} belongs to a cluster member; start this node with --cluster. One replica with --cluster serves every directory of the data volume",
            dir.display()
        )
    };
    let (cluster, marker) = match cfg.cluster {
        None => {
            if membership::has_lease_files(&scfg.dir)? {
                return Err(clustered(&scfg.dir));
            }
            standalone::check(&scfg.dir).await?;
            let m = standalone::Marker::start(scfg.dir.clone()).await?;
            // Checked again after the marker is written: a cluster process
            // that starts meanwhile claims after its own check of the marker.
            // TODO: A CLUSTER PROCESS WHOSE CHECK RAN BEFORE THE MARKER WAS
            // WRITTEN, OR A SECOND SINGLE-NODE PROCESS STARTED IN THE SAME
            // SECOND, STILL OPENS THE STORE BESIDE THIS ONE; THE GATE THEN
            // FENCES ONE OF THEM, BUT BOTH HAVE REPLAYED THE WAL AND OPENED
            // THE CATALOG.
            if membership::has_lease_files(&scfg.dir)? {
                m.remove().await;
                return Err(clustered(&scfg.dir));
            }
            (None, Some(m))
        }
        Some(mut ccfg) => {
            if ccfg.advertise.is_empty() {
                ccfg.advertise = http.to_string();
            }
            // Peers would connect to 0.0.0.0, which is themselves, and store
            // every forwarded trace locally.
            if ccfg.advertise.parse::<std::net::SocketAddr>().is_ok_and(|a| a.ip().is_unspecified()) {
                anyhow::bail!("the address peers reach this node at, {} (--advertise, or --http without it), is not reachable from peers", ccfg.advertise);
            }
            standalone::check(&scfg.dir).await?;
            let transport = match transport {
                Some(t) => t,
                None => Arc::new(cluster::HttpTransport::new(ccfg.request_timeout)?),
            };
            (Some(cluster::Cluster::join(&cfg.data, &cfg.node, ccfg, scfg.clone(), transport).await.context("joining cluster")?), None)
        }
    };
    // An adopter of this directory falls back to its own retention without it,
    // so a full disk must not stop the node from starting.
    if let Err(e) = store::DirPolicy::write(&scfg.dir, scfg.retention) {
        tracing::warn!("recording the directory's retention: {e:#}");
    }
    let s2 = scfg.clone();
    // The gate is in place before the store's maintenance starts.
    let gate = match (&cluster, &marker) {
        (Some(c), _) => Some(c.gate_for(&cfg.node, c.membership.held_epoch(&cfg.node).context("own directory not held after joining")?)),
        (None, Some(m)) => Some(m.gate()),
        (None, None) => None,
    };
    let store = rt::blocking(move || Store::open_gated(s2, gate)).await?.context("opening store")?;
    let mut node = Node::new(cfg.node.clone(), store, cluster.clone());
    if let Some(t) = cfg.tee {
        tracing::info!(url = %t.url, queue_bytes = t.queue_bytes, "copying accepted exports");
        node.tee = Some(tee::Tee::start(t)?);
    }
    let node = Arc::new(node);
    if let Some(c) = &cluster {
        c.start(&node).await;
    }

    let (stop, _) = watch::channel(false);
    Ok(Running { node, http, grpc, stop, tasks: Vec::new(), marker })
}

/// Maps `f` over `items` on the caller's thread and up to `threads - 1`
/// pool helpers, keeping the order of `items`.
pub(crate) fn par_map<T: Sync, R: Send>(items: &[T], threads: usize, f: impl Fn(&T) -> Result<R> + Sync) -> Vec<Result<R>> {
    let slots: Vec<parking_lot::Mutex<Option<Result<R>>>> = items.iter().map(|_| parking_lot::Mutex::new(None)).collect();
    pool::run(items.len(), threads, &|i| {
        *slots[i].lock() = Some(f(&items[i]));
        true
    });
    slots.into_iter().map(|s| s.into_inner().expect("every item mapped")).collect()
}
