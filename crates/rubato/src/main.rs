use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::Parser;
use rubato::store::StoreConfig;

#[derive(Parser)]
#[command(about = "A trace store that accepts OTLP and answers the Tempo query API")]
struct Args {
    /// Data directory, shared by all nodes of a cluster.
    #[arg(long, env = "RUBATO_DATA")]
    data: PathBuf,
    /// This node's stable name, such as the pod name of a StatefulSet.
    #[arg(long, env = "RUBATO_NODE", default_value = "local")]
    node: String,
    #[arg(long, env = "RUBATO_HTTP", default_value = "0.0.0.0:3200")]
    http: SocketAddr,
    #[arg(long, env = "RUBATO_GRPC", default_value = "0.0.0.0:4317")]
    grpc: SocketAddr,
    /// Seconds without new spans before a live trace is written to a segment.
    #[arg(long, default_value_t = 60)]
    idle_secs: u64,
    /// Retention in hours, at most 100 years.
    #[arg(long, default_value_t = 168, value_parser = clap::value_parser!(u64).range(1..=876_000))]
    retention_hours: u64,
    /// Skip fsync. Only for benchmarks and tests.
    #[arg(long)]
    no_fsync: bool,
    /// Acknowledge a push once it is written to the WAL and fsync the WAL
    /// within this many milliseconds. A machine crash then loses up to this
    /// interval of acknowledged spans. 0 fsyncs before every acknowledgement.
    #[arg(long, env = "RUBATO_WAL_SYNC_MS", default_value_t = 0)]
    wal_sync_ms: u64,
    /// SQLite VFS for the catalog; `unix-excl` is required on NFS.
    #[arg(long)]
    sqlite_vfs: Option<String>,
    #[arg(long, default_value_t = 512)]
    block_cache_mib: u64,
    /// Local disk for building segment indexes; defaults to the system temp directory.
    #[arg(long, env = "RUBATO_SCRATCH")]
    scratch_dir: Option<PathBuf>,
    /// Run as a member of a cluster that shares the data directory.
    #[arg(long, env = "RUBATO_CLUSTER")]
    cluster: bool,
    /// The address peers use to reach this node's HTTP port, such as `$(POD_IP):3200`.
    /// Defaults to the bound HTTP address.
    #[arg(long, env = "RUBATO_ADVERTISE", default_value = "")]
    advertise: String,
    /// Lease heartbeat in milliseconds. A lease expires after 12 of its
    /// holder's or the observer's heartbeats, whichever is longer.
    #[arg(long, default_value_t = 5000, value_parser = clap::value_parser!(u64).range(1..))]
    heartbeat_ms: u64,
    /// Seconds a query waits for its peers before it answers without the
    /// parts that did not arrive, marked partial. The rounds of a search
    /// share this budget. Below Grafana's 30 s data source timeout.
    #[arg(long, env = "RUBATO_QUERY_TIMEOUT_SECS", default_value_t = 25, value_parser = clap::value_parser!(u64).range(1..))]
    query_timeout_secs: u64,
    /// Threads one search or metrics query scans with; defaults to the
    /// number of CPUs, or the container's CPU limit. A metrics query keeps one evaluator per thread, so this
    /// also bounds its memory.
    #[arg(long, env = "RUBATO_SEARCH_THREADS")]
    search_threads: Option<usize>,
    /// The longest range a TraceQL metrics query may span, in seconds, as
    /// Tempo's `query_frontend.metrics.max_duration`; 0 for no limit.
    #[arg(long, env = "RUBATO_METRICS_MAX_DURATION_SECS", default_value_t = 3 * 3600)]
    metrics_max_duration_secs: u64,
    /// Compaction windows in seconds, one per level, by segment creation
    /// time. Only for tests: a backfill that writes past data faster than
    /// real time shortens them by the same factor, so that its segments each
    /// cover the hour of data that production's do.
    #[arg(long, value_delimiter = ',', default_value = "300,3600", value_parser = clap::value_parser!(u64).range(1..))]
    compaction_window_secs: Vec<u64>,
    /// The segment format to write. Format 3 keeps segments readable by
    /// versions before format 4, for a rollout that may roll back; format 4
    /// looks up block sets in one row per value.
    #[arg(long, env = "RUBATO_SEGMENT_FORMAT", default_value_t = rubato::segment::FORMAT_VERSION,
          value_parser = clap::value_parser!(i64).range(rubato::segment::MIN_FORMAT_VERSION..=rubato::segment::FORMAT_VERSION))]
    segment_format: i64,
    /// Free space on the data volume, in GiB, below which pushes are refused
    /// with a retryable error, and into which no merge may take it. Every
    /// node on the volume can merge at once, so it covers each node's
    /// largest merge, an hour of its segments, besides the WAL.
    #[arg(long, env = "RUBATO_DISK_RESERVE_GIB", default_value_t = 16)]
    disk_reserve_gib: u64,
    /// Copy every accepted export to this OTLP/HTTP traces URL, such as
    /// `http://tempo-distributor:4318/v1/traces`. Copies are gzipped and
    /// marked; a rubato that receives a marked export does not copy it again.
    #[arg(long, env = "RUBATO_TEE_URL")]
    tee_url: Option<String>,
    /// MiB of copies that may wait to be sent; copies past it are dropped.
    #[arg(long, env = "RUBATO_TEE_QUEUE_MIB", default_value_t = 256)]
    tee_queue_mib: u64,
    /// A header sent with every copy, as `name=value`, such as
    /// `X-Scope-OrgID=tenant`; repeatable, or comma-separated in the
    /// environment variable.
    #[arg(long, env = "RUBATO_TEE_HEADERS", value_delimiter = ',')]
    tee_header: Vec<String>,
    /// A span or resource attribute key to index from value to trace, for
    /// fast exact-match searches such as `{ span.correlation_id = "x" }`;
    /// repeatable, or comma-separated in the environment variable. Applies to
    /// segments written from then on; each segment records its own list.
    #[arg(long, env = "RUBATO_INDEX_ATTRIBUTES", value_delimiter = ',', default_values_t = rubato::segment::DEFAULT_INDEXED.map(String::from))]
    index_attribute: Vec<String>,
}

// mimalloc keeps per-thread heaps, so the tokio, WAL and scan threads do
// not contend on shared allocator arenas.
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let a = Args::parse();
    let mut scfg = StoreConfig {
        idle: Duration::from_secs(a.idle_secs),
        retention: Duration::from_secs(a.retention_hours * 3600),
        fsync: !a.no_fsync,
        wal_sync_interval: (a.wal_sync_ms > 0).then(|| Duration::from_millis(a.wal_sync_ms)),
        block_cache_bytes: a.block_cache_mib << 20,
        disk_reserve_bytes: a.disk_reserve_gib.saturating_mul(1 << 30),
        ..Default::default()
    };
    scfg.index.format = a.segment_format;
    if a.index_attribute.iter().any(|k| k.trim().is_empty()) {
        anyhow::bail!("--index-attribute takes a non-empty attribute key: {:?}", a.index_attribute);
    }
    scfg.index.indexed = a.index_attribute.iter().map(|k| k.trim().to_string()).collect();
    tracing::info!(indexed = ?a.index_attribute, "indexing attributes");
    let windows = &a.compaction_window_secs;
    // At most 30 days each, which also keeps their nanoseconds within u64.
    if windows.windows(2).any(|w| w[0] >= w[1]) || windows.iter().any(|s| *s > 30 * 24 * 3600) {
        anyhow::bail!("--compaction-window-secs must increase from level to level and stay within 30 days: {windows:?}");
    }
    if windows[..] != [300, 3600] {
        tracing::warn!(?windows, "compaction windows differ from the defaults, which only tests and backfills use");
    }
    scfg.compaction.windows = windows.iter().map(|s| Duration::from_secs(*s)).collect();
    scfg.metrics_max_duration = (a.metrics_max_duration_secs > 0).then(|| Duration::from_secs(a.metrics_max_duration_secs));
    if let Some(n) = a.search_threads {
        scfg.search_threads = n.max(1);
    }
    if let Some(d) = a.scratch_dir {
        scfg.scratch_dir = d;
    }
    if a.sqlite_vfs.is_some() {
        scfg.sqlite_vfs = a.sqlite_vfs;
    }
    let cluster = a.cluster.then(|| rubato::cluster::ClusterConfig {
        heartbeat: Duration::from_millis(a.heartbeat_ms),
        advertise: a.advertise.clone(),
        request_timeout: Duration::from_secs(a.query_timeout_secs),
    });
    // Installed before startup, which joins the cluster and replays the WAL:
    // a SIGTERM meanwhile shuts down cleanly once startup ends, instead of
    // ending the process without releasing its lease.
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let headers = a.tee_header.iter().map(|h| h.split_once('=').map(|(k, v)| (k.trim().to_string(), v.trim().to_string())).with_context(|| format!("--tee-header {h:?} is not name=value"))).collect::<Result<Vec<_>>>()?;
    let tee = a.tee_url.map(|url| rubato::tee::TeeConfig { url, queue_bytes: a.tee_queue_mib << 20, headers });
    let start = rubato::start(rubato::ServerConfig { data: a.data, node: a.node, http: a.http, grpc: a.grpc, store: scfg, cluster, tee });
    tokio::pin!(start);
    // A stop during startup lets startup finish for at most STARTUP_GRACE and
    // then shuts down cleanly; startup can wait minutes for an adopter to
    // release this node's directory, longer than Kubernetes' grace period, so
    // past it the process exits as if killed, which loses nothing.
    const STARTUP_GRACE: Duration = Duration::from_secs(30);
    let mut stop = async || {
        tokio::select! { _ = term.recv() => {}, _ = interrupt.recv() => {} }
    };
    let (running, stopped) = tokio::select! {
        r = &mut start => (r?, false),
        _ = stop() => {
            tracing::info!("stop requested during startup; finishing startup first");
            match tokio::time::timeout(STARTUP_GRACE, &mut start).await {
                Ok(r) => (r?, true),
                Err(_) => {
                    tracing::warn!("startup did not finish within {STARTUP_GRACE:?} of the stop request; exiting without a clean shutdown");
                    std::process::exit(1);
                }
            }
        }
    };
    let fenced = {
        let f = running.fenced();
        async move {
            while !f() {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    };
    if !stopped {
        tokio::select! {
            _ = stop() => {},
            _ = fenced => {
                // Another process may own this node's directory. Exit without
                // writing anything; a restarted cluster member reclaims the
                // directory.
                tracing::error!("node is fenced; exiting");
                std::process::exit(2);
            }
        }
    }
    tracing::info!("shutting down");
    running.shutdown().await
}
