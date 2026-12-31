#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;

use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, KeyValue, any_value::Value};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span, Status, span::Event};
use prost::Message;
use rubato::cluster::ClusterConfig;
use rubato::store::{Store, StoreConfig};

pub fn kv(k: &str, v: Value) -> KeyValue {
    KeyValue { key: k.into(), value: Some(AnyValue { value: Some(v) }), ..Default::default() }
}

pub fn s(v: &str) -> Value {
    Value::StringValue(v.into())
}

pub fn tid(n: u64) -> [u8; 16] {
    let mut t = [0u8; 16];
    t[..8].copy_from_slice(&0xabcd_0000_0000_0000u64.wrapping_add(n).to_be_bytes());
    t[8..].copy_from_slice(&n.to_be_bytes());
    t
}

/// One span of a test trace.
#[derive(Clone)]
pub struct SpanSpec {
    pub service: &'static str,
    pub id: u64,
    pub parent: Option<u64>,
    pub name: String,
    pub start_ms: u64,
    pub dur_ms: u64,
    pub error: bool,
    pub attrs: Vec<KeyValue>,
}

pub fn span(service: &'static str, id: u64, parent: Option<u64>, name: &str) -> SpanSpec {
    SpanSpec { service, id, parent, name: name.into(), start_ms: 0, dur_ms: 10, error: false, attrs: vec![] }
}

/// Builds OTLP resource spans for spans of one trace, grouped by service.
pub fn trace(trace_id: [u8; 16], base_ns: u64, spans: &[SpanSpec]) -> Vec<ResourceSpans> {
    let mut out: Vec<ResourceSpans> = Vec::new();
    for sp in spans {
        let rs = match out.iter_mut().position(|r| r.resource.as_ref().unwrap().attributes[0].value == Some(AnyValue { value: Some(s(sp.service)) })) {
            Some(i) => &mut out[i],
            None => {
                out.push(ResourceSpans {
                    resource: Some(Resource { attributes: vec![kv("service.name", s(sp.service))], ..Default::default() }),
                    scope_spans: vec![ScopeSpans { scope: Some(InstrumentationScope { name: "test".into(), ..Default::default() }), ..Default::default() }],
                    ..Default::default()
                });
                out.last_mut().unwrap()
            }
        };
        let start = base_ns + sp.start_ms * 1_000_000;
        rs.scope_spans[0].spans.push(Span {
            trace_id: trace_id.to_vec(),
            span_id: sp.id.to_be_bytes().to_vec(),
            parent_span_id: sp.parent.map(|p| p.to_be_bytes().to_vec()).unwrap_or_default(),
            name: sp.name.clone(),
            kind: if sp.parent.is_none() { 2 } else { 1 },
            start_time_unix_nano: start,
            end_time_unix_nano: start + sp.dur_ms * 1_000_000,
            attributes: sp.attrs.clone(),
            events: vec![Event { time_unix_nano: start + 1, name: "ev".into(), attributes: vec![kv("result", s("ok"))], ..Default::default() }],
            status: Some(Status { code: if sp.error { 2 } else { 0 }, message: String::new() }),
            ..Default::default()
        });
    }
    out
}

pub fn now_ns() -> u64 {
    rubato::store::now_ns()
}

/// `test_store_config` with traces kept live for an hour, so that only an
/// explicit cut writes them.
pub fn idle_config() -> StoreConfig {
    StoreConfig { idle: Duration::from_secs(3600), ..test_store_config() }
}

pub fn test_store_config() -> StoreConfig {
    // Cuts of more than 4 KiB are written as several segments.
    // No free-space reserve: the suite does not depend on the host's free space.
    let mut c = StoreConfig { idle: Duration::from_millis(300), cut_interval: Duration::from_millis(100), cut_part_bytes: 4096, fsync: false, search_threads: 2, disk_reserve_bytes: 0, ..Default::default() };
    c.compaction.interval = Duration::from_secs(3600);
    c
}

/// A cluster configuration with an empty `advertise`, which takes the bound
/// HTTP address.
pub fn cluster_config(heartbeat: Duration) -> ClusterConfig {
    ClusterConfig { heartbeat, advertise: String::new(), request_timeout: Duration::from_secs(5) }
}

/// A server configuration on free local ports, without a tee.
pub fn server_config(data: &Path, node: &str, store: StoreConfig, cluster: Option<ClusterConfig>) -> rubato::ServerConfig {
    rubato::ServerConfig {
        data: data.to_path_buf(),
        node: node.into(),
        http: "127.0.0.1:0".parse().unwrap(),
        grpc: "127.0.0.1:0".parse().unwrap(),
        store,
        cluster,
        tee: None,
    }
}

pub async fn try_start(data: &Path, node: &str, store: StoreConfig, cluster: Option<ClusterConfig>) -> anyhow::Result<rubato::Running> {
    rubato::start(server_config(data, node, store, cluster)).await
}

/// Starts a single node.
pub async fn start(data: &Path, node: &str, cfg: StoreConfig) -> rubato::Running {
    try_start(data, node, cfg, None).await.expect("start rubato")
}

/// The cluster members that node `r` sees.
pub fn member_names(r: &rubato::Running) -> Vec<String> {
    r.node.cluster.as_ref().unwrap().members().into_iter().map(|m| m.name).collect()
}

/// Writes every live trace of `store` to segments.
pub async fn cut(store: &Arc<Store>) {
    let s = store.clone();
    tokio::task::spawn_blocking(move || s.cut(true)).await.unwrap().unwrap();
}

/// Runs a compaction and retention pass of `store` as at `now`.
pub async fn compact(store: &Arc<Store>, now: u64) {
    let s = store.clone();
    tokio::task::spawn_blocking(move || s.compact_and_expire(now)).await.unwrap().unwrap();
}

/// Deletes the catalog of the node directory `dir`, as a lost volume
/// snapshot or an operator would.
pub fn lose_catalog(dir: &Path) {
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(dir.join(format!("catalog.db{suffix}")));
    }
}

/// A search answer: the trace IDs it returned, and its whole body.
pub struct Search {
    pub ids: BTreeSet<String>,
    pub body: serde_json::Value,
}

impl Search {
    /// Whether the answer says that parts of the data are missing from it.
    pub fn partial(&self) -> bool {
        self.body["metrics"]["totalJobs"].as_u64() > self.body["metrics"]["completedJobs"].as_u64()
    }
}

/// Searches through `base` for `q` over the last hour. The answer must be 200.
pub async fn search(http: &reqwest::Client, base: &str, q: &str, limit: usize) -> Search {
    let now = now_ns() / 1_000_000_000;
    search_with(http, base, &[("q", q), ("limit", &limit.to_string()), ("start", &(now - 3600).to_string()), ("end", &(now + 60).to_string())]).await
}

/// Searches through `base` with the query parameters `params`. The answer must be 200.
pub async fn search_with(http: &reqwest::Client, base: &str, params: &[(&str, &str)]) -> Search {
    let r = http.get(format!("{base}/api/search")).query(params).send().await.unwrap();
    assert_eq!(r.status(), 200, "{params:?}: {}", r.text().await.unwrap());
    let body: serde_json::Value = r.json().await.unwrap();
    let ids = body["traces"].as_array().unwrap().iter().map(|t| t["traceID"].as_str().unwrap().to_string()).collect();
    Search { ids, body }
}

/// A metrics range query through `base` with the query parameters `params`.
pub async fn query_range(http: &reqwest::Client, base: &str, params: &[(&str, &str)]) -> reqwest::Response {
    http.get(format!("{base}/api/metrics/query_range")).query(params).send().await.unwrap()
}

/// The sum of every sample of a metrics answer.
pub fn sample_sum(m: &serde_json::Value) -> f64 {
    m["series"].as_array().unwrap().iter().flat_map(|s| s["samples"].as_array().unwrap().iter()).map(|x| x["value"].as_f64().unwrap()).sum()
}

pub async fn push_http(http: &reqwest::Client, base: &str, rs: Vec<ResourceSpans>) -> reqwest::Response {
    try_push_http(http, base, rs).await.expect("push")
}

pub async fn try_push_http(http: &reqwest::Client, base: &str, rs: Vec<ResourceSpans>) -> reqwest::Result<reqwest::Response> {
    let body = ExportTraceServiceRequest { resource_spans: rs }.encode_to_vec();
    http.post(format!("{base}/v1/traces")).header("content-type", "application/x-protobuf").body(body).send().await
}

/// Span IDs of a Tempo v2 trace-by-ID JSON response, sorted. A missing trace
/// (Tempo answers `{"trace":{}}` with status 200) has none.
pub fn span_ids_v2(v: &serde_json::Value) -> Vec<String> {
    let Some(rs) = v["trace"]["resourceSpans"].as_array() else { return vec![] };
    let mut ids: Vec<String> = rs
        .iter()
        .flat_map(|rs| rs["scopeSpans"].as_array().unwrap().iter())
        .flat_map(|ss| ss["spans"].as_array().unwrap().iter())
        .map(|sp| sp["spanId"].as_str().unwrap().to_string())
        .collect();
    ids.sort();
    ids
}

pub async fn wait_for(what: &str, timeout: Duration, mut f: impl AsyncFnMut() -> bool) {
    let deadline = std::time::Instant::now() + timeout;
    while !f().await {
        assert!(std::time::Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

/// A rubato process, killed when dropped, so a failing assertion does not leave it running.
pub struct Server(pub Child);

/// Starts the rubato binary with `args`, logging at `log` to stderr.
pub fn spawn_rubato(log: &str, args: &[&str]) -> Server {
    Server(
        Command::new(env!("CARGO_BIN_EXE_rubato"))
            .args(args)
            .env("RUST_LOG", log)
            .env("RUBATO_DISK_RESERVE_GIB", "0")
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn rubato"),
    )
}

impl Server {
    /// Waits for the process to exit, at most `timeout`.
    pub async fn wait_exit(&mut self, timeout: Duration) -> ExitStatus {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if let Some(s) = self.0.try_wait().unwrap() {
                return s;
            }
            assert!(std::time::Instant::now() < deadline, "the process still runs after {timeout:?}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Checks that every acknowledged span of every trace is returned, and no span twice.
pub async fn verify_acked(http: &reqwest::Client, base: &str, acked: &BTreeMap<u64, BTreeSet<u64>>, label: &str) {
    let b64 = |n: u64| base64::engine::general_purpose::STANDARD.encode(n.to_be_bytes());
    for (t, spans) in acked {
        let r = http.get(format!("{base}/api/v2/traces/{}", hex::encode(tid(*t)))).send().await.unwrap();
        assert_eq!(r.status(), 200, "{label}: trace {t} missing");
        let got = span_ids_v2(&r.json().await.unwrap());
        let unique: BTreeSet<&String> = got.iter().collect();
        assert_eq!(unique.len(), got.len(), "{label}: trace {t} has duplicate spans");
        for s in spans {
            assert!(unique.contains(&b64(*s)), "{label}: trace {t} lost span {s}");
        }
    }
    eprintln!("{label}: verified {} traces", acked.len());
}

/// What an OTLP/HTTP stub received: the trace IDs of each export it
/// accepted, and whether each request was gzipped and marked as a copy.
#[derive(Default)]
pub struct OtlpStub {
    pub accepted: parking_lot::Mutex<Vec<Vec<[u8; 16]>>>,
    pub requests: std::sync::atomic::AtomicU32,
    pub unmarked: std::sync::atomic::AtomicU32,
    /// Requests left to answer with 429.
    pub refuse: std::sync::atomic::AtomicU32,
    /// How long each answer takes, in milliseconds.
    pub delay_ms: std::sync::atomic::AtomicU64,
}

impl OtlpStub {
    /// The trace IDs of every accepted export, in order.
    pub fn traces(&self) -> Vec<[u8; 16]> {
        self.accepted.lock().iter().flatten().copied().collect()
    }
}

/// Starts an OTLP/HTTP receiver at `/v1/traces` that takes gzipped
/// protobuf exports, as a Tempo distributor does.
pub async fn otlp_stub() -> (std::net::SocketAddr, Arc<OtlpStub>) {
    use std::sync::atomic::Ordering;
    let stub = Arc::new(OtlpStub::default());
    let st = stub.clone();
    let handler = move |headers: axum::http::HeaderMap, body: axum::body::Bytes| {
        let st = st.clone();
        async move {
            st.requests.fetch_add(1, Ordering::Relaxed);
            tokio::time::sleep(Duration::from_millis(st.delay_ms.load(Ordering::Relaxed))).await;
            if st.refuse.load(Ordering::Relaxed) > 0 {
                st.refuse.fetch_sub(1, Ordering::Relaxed);
                return axum::http::StatusCode::TOO_MANY_REQUESTS;
            }
            let gz = headers.get("content-encoding").is_some_and(|v| v == "gzip");
            if !headers.contains_key("x-rubato-tee") {
                st.unmarked.fetch_add(1, Ordering::Relaxed);
            }
            let mut raw = Vec::new();
            let body = if gz {
                std::io::Read::read_to_end(&mut flate2::read::GzDecoder::new(&body[..]), &mut raw).unwrap();
                &raw[..]
            } else {
                &body[..]
            };
            let req = ExportTraceServiceRequest::decode(body).unwrap();
            let ids = req.resource_spans.iter().flat_map(|r| &r.scope_spans).flat_map(|s| &s.spans).map(|s| <[u8; 16]>::try_from(&s.trace_id[..]).unwrap()).collect::<BTreeSet<_>>();
            st.accepted.lock().push(ids.into_iter().collect());
            axum::http::StatusCode::OK
        }
    };
    let app = axum::Router::new().route("/v1/traces", axum::routing::post(handler));
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    (addr, stub)
}

/// A tee to `addr`'s `/v1/traces` with a queue of `queue_bytes`.
pub fn tee_to(addr: std::net::SocketAddr, queue_bytes: u64) -> Option<rubato::tee::TeeConfig> {
    Some(rubato::tee::TeeConfig { url: format!("http://{addr}/v1/traces"), queue_bytes, headers: vec![("X-Scope-OrgID".into(), "single-tenant".into())] })
}
