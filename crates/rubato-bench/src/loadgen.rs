//! `rubato-bench gen`: the OTLP load generator.
//!
//! One thread generates traces at the target span rate and schedules each chunk of a
//! trace for a random delay, as the 45 s batch span processor does. Due chunks are
//! grouped per service into pushes of about `--batch-spans` spans, one resource per
//! push, and handed to `--exporters` concurrent exporters. A second thread writes the
//! manifest.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use clap::{Args, ValueEnum};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, KeyValue, any_value::Value};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
use prost::Message;
use serde_json::json;
use tokio::sync::mpsc;

use crate::client::{new_histogram, percentiles_ms, scrape, wall_ns};
use crate::manifest::{ManifestWriter, Msg};
use crate::workload::{Chunk, SCOPES, SERVICES, Workload, WorkloadConfig};

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
pub enum Protocol {
    /// OTLP/gRPC.
    Grpc,
    /// OTLP/HTTP with protobuf bodies.
    Http,
}

#[derive(Args, Debug, Clone)]
pub struct GenArgs {
    /// OTLP endpoint. Defaults to http://127.0.0.1:4317 for gRPC and
    /// http://127.0.0.1:4318 for HTTP; HTTP appends /v1/traces when no path is given.
    #[arg(long)]
    pub endpoint: Option<String>,
    #[arg(long, value_enum, default_value = "grpc")]
    pub protocol: Protocol,
    /// Target spans per second.
    #[arg(long, default_value_t = 5_000.0)]
    pub rate: f64,
    /// How long to generate traces. Pushes still pending afterwards are drained.
    /// Defaults to 60s unless --traces is given.
    #[arg(long)]
    pub duration: Option<humantime::Duration>,
    /// Stop after generating this many traces.
    #[arg(long)]
    pub traces: Option<u64>,
    /// Concurrent exporters, each with its own connection.
    #[arg(long, default_value_t = 8)]
    pub exporters: usize,
    /// Spans per push.
    #[arg(long, default_value_t = 300)]
    pub batch_spans: usize,
    /// A partially filled push is sent once its oldest chunk has waited this long.
    #[arg(long, default_value = "1s")]
    pub flush_interval: humantime::Duration,
    /// Upper bound of the delay between a trace ending and one of its chunks being pushed.
    #[arg(long, default_value = "45s")]
    pub max_push_delay: humantime::Duration,
    #[arg(long, default_value_t = 1)]
    pub seed: u64,
    /// Where to write the manifest (SQLite). An existing file is replaced.
    #[arg(long, default_value = "manifest.db")]
    pub manifest: PathBuf,
    /// Fraction of traces with a failing operation (payment traces use 5x).
    #[arg(long, default_value_t = 0.03)]
    pub error_rate: f64,
    /// Fraction of eligible spans that carry a large `payload` value.
    #[arg(long, default_value_t = 0.05)]
    pub large_fraction: f64,
    /// Typical size in bytes of a large value.
    #[arg(long, default_value_t = 4096)]
    pub large_bytes: usize,
    #[arg(long, default_value_t = 100_000)]
    pub user_pool: u64,
    /// Timeout of one export call.
    #[arg(long, default_value = "30s")]
    pub export_timeout: humantime::Duration,
    /// Prometheus endpoint of the target (e.g. Tempo's /metrics). Scraped before and
    /// after the run to report received and discarded spans.
    #[arg(long)]
    pub metrics_url: Option<String>,
    /// Also write the summary as JSON to this file.
    #[arg(long)]
    pub summary_out: Option<PathBuf>,
    /// Seconds between progress lines on stderr; 0 disables them.
    #[arg(long, default_value_t = 10)]
    pub progress_every: u64,
    /// Backfill: traces end this long ago at first, and their times advance by
    /// one second per --timeline-rate generated spans instead of with the
    /// clock, so that a run faster than --timeline-rate lays down past data
    /// at that density. Generation stops once the timeline reaches
    /// --timeline-length after its start, or catches up with the present,
    /// which moves on meanwhile: with 168h, a run 14.6 times faster than the
    /// timeline ends after 12.3 h with the last 168 h filled.
    #[arg(long)]
    pub timeline_start: Option<humantime::Duration>,
    /// Spans per second of the backfill timeline.
    #[arg(long, default_value_t = 5_000.0)]
    pub timeline_rate: f64,
    /// How much of the timeline to generate; defaults to up to the present.
    #[arg(long, requires = "timeline_start")]
    pub timeline_length: Option<humantime::Duration>,
    /// Record only every Nth trace in the manifest, for runs whose full
    /// manifest would be too large. `query` runs only its trace-by-ID types
    /// on such a manifest, whose checks stay exact on a sample.
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u64).range(1..))]
    pub manifest_every: u64,
}

struct Push {
    req: ExportTraceServiceRequest,
    /// One trace ID per chunk in the push.
    chunks: Vec<[u8; 16]>,
    spans: u64,
}

#[derive(Default)]
struct Stats {
    pushes_ok: AtomicU64,
    pushes_err: AtomicU64,
    spans_ok: AtomicU64,
    spans_err: AtomicU64,
    bytes_ok: AtomicU64,
    rejected_spans: AtomicU64,
    first_send_ns: AtomicU64,
    last_ack_ns: AtomicU64,
    latency: Mutex<Option<hdrhistogram::Histogram<u64>>>,
    errors: Mutex<BTreeMap<String, u64>>,
}

enum Exporter {
    Grpc(tonic::client::Grpc<tonic::transport::Channel>),
    Http { client: reqwest::Client, url: String },
}

impl Exporter {
    async fn connect(args: &GenArgs) -> Result<Self> {
        let timeout: Duration = args.export_timeout.into();
        match args.protocol {
            Protocol::Grpc => {
                let endpoint = args.endpoint.clone().unwrap_or_else(|| "http://127.0.0.1:4317".into());
                let channel = tonic::transport::Endpoint::from_shared(endpoint.clone())?
                    .connect_timeout(Duration::from_secs(5))
                    .timeout(timeout)
                    .connect()
                    .await
                    .with_context(|| format!("connecting to OTLP/gRPC endpoint {endpoint}"))?;
                Ok(Exporter::Grpc(tonic::client::Grpc::new(channel)))
            }
            Protocol::Http => {
                let mut url = args.endpoint.clone().unwrap_or_else(|| "http://127.0.0.1:4318".into());
                let parsed = reqwest::Url::parse(&url).with_context(|| format!("parsing endpoint {url}"))?;
                if parsed.path() == "/" || parsed.path().is_empty() {
                    url = format!("{}/v1/traces", url.trim_end_matches('/'));
                }
                let client = reqwest::Client::builder().timeout(timeout).pool_max_idle_per_host(4).build()?;
                Ok(Exporter::Http { client, url })
            }
        }
    }

    /// Sends one encoded `ExportTraceServiceRequest` and returns the number of
    /// spans the server rejected in a partial success.
    async fn export(&mut self, body: Vec<u8>) -> Result<i64> {
        match self {
            Exporter::Grpc(c) => {
                c.ready().await.map_err(|e| anyhow!("gRPC connection: {e}"))?;
                let path = tonic::codegen::http::uri::PathAndQuery::from_static("/opentelemetry.proto.collector.trace.v1.TraceService/Export");
                let resp = c.unary(tonic::Request::new(body), path, RawCodec).await.map_err(|s| anyhow!("gRPC {:?}: {}", s.code(), s.message()))?;
                Ok(resp.into_inner().partial_success.map_or(0, |p| p.rejected_spans))
            }
            Exporter::Http { client, url } => {
                let resp = client
                    .post(url.as_str())
                    .header("content-type", "application/x-protobuf")
                    .body(body)
                    .send()
                    .await
                    .map_err(|e| anyhow!("HTTP send: {e}"))?;
                let status = resp.status();
                let body = resp.bytes().await;
                if !status.is_success() {
                    let text = body.as_deref().map(String::from_utf8_lossy).unwrap_or_default();
                    bail!("HTTP {}: {}", status.as_u16(), text.trim());
                }
                // Only a response that decodes acknowledges the spans.
                let body = body.map_err(|e| anyhow!("HTTP response: {e}"))?;
                let resp = ExportTraceServiceResponse::decode(body).map_err(|e| anyhow!("HTTP response is not OTLP: {e}"))?;
                Ok(resp.partial_success.map_or(0, |p| p.rejected_spans))
            }
        }
    }
}

pub async fn run(args: GenArgs) -> Result<serde_json::Value> {
    // A NaN or infinite rate would pass a comparison with zero and never
    // finish a backfill.
    let positive = |x: f64| x.is_finite() && x > 0.0;
    if !positive(args.rate) || !positive(args.timeline_rate) || args.exporters == 0 || args.batch_spans == 0 {
        bail!("--rate, --timeline-rate, --exporters and --batch-spans must be finite and positive");
    }
    let duration: Option<Duration> = match (args.duration, args.traces) {
        (None, None) if args.timeline_start.is_some() => None,
        (None, None) => Some(Duration::from_secs(60)),
        (d, _) => d.map(Into::into),
    };
    let metrics_client = reqwest::Client::builder().timeout(Duration::from_secs(10)).build()?;
    const METRIC_PREFIXES: [&str; 4] = [
        "tempo_discarded_spans_total",
        "tempo_distributor_spans_received_total",
        "tempo_receiver_accepted_spans",
        "tempo_receiver_refused_spans",
    ];
    let metrics_before = match &args.metrics_url {
        Some(u) => Some(scrape(&metrics_client, u, &METRIC_PREFIXES).await.context("scraping --metrics-url")?),
        None => None,
    };

    let mut exporters = Vec::with_capacity(args.exporters);
    for _ in 0..args.exporters {
        exporters.push(Exporter::connect(&args).await?);
    }

    let manifest = ManifestWriter::create(&args.manifest)?;
    let mtx = manifest.sender();
    let params = json!({
        "seed": args.seed,
        "rate": args.rate,
        "protocol": format!("{:?}", args.protocol).to_lowercase(),
        "endpoint": args.endpoint,
        "duration_s": duration.map(|d| d.as_secs_f64()),
        "timeline_start_s": args.timeline_start.map(|d| Duration::from(d).as_secs_f64()),
        "timeline_rate": args.timeline_rate,
        "manifest_every": args.manifest_every,
        "traces": args.traces,
        "exporters": args.exporters,
        "batch_spans": args.batch_spans,
        "max_push_delay_s": Duration::from(args.max_push_delay).as_secs_f64(),
        "error_rate": args.error_rate,
        "large_fraction": args.large_fraction,
        "large_bytes": args.large_bytes,
    });
    mtx.send(Msg::Meta("gen_params".into(), params.to_string()))?;

    let stats = Arc::new(Stats { first_send_ns: AtomicU64::new(u64::MAX), ..Default::default() });
    *stats.latency.lock().unwrap() = Some(new_histogram());
    let (ptx, prx) = mpsc::channel::<Push>(args.exporters * 4);
    let prx = Arc::new(tokio::sync::Mutex::new(prx));
    let mut workers = Vec::new();
    for mut exporter in exporters {
        let (prx, stats, mtx) = (prx.clone(), stats.clone(), mtx.clone());
        workers.push(tokio::spawn(async move {
            loop {
                let Some(push) = prx.lock().await.recv().await else { break };
                // Encoding is not timed: the spans were built up to
                // --max-push-delay earlier and are cold in the cache, which
                // made encoding take longer than the server's work.
                let body = push.req.encode_to_vec();
                let bytes = body.len() as u64;
                let send_ns = wall_ns();
                stats.first_send_ns.fetch_min(send_ns, Relaxed);
                let t = Instant::now();
                let result = exporter.export(body).await;
                let us = t.elapsed().as_micros() as u64;
                let at_ns = wall_ns();
                // A partial success does not say which spans were rejected, so
                // the manifest treats every chunk of such a push as failed.
                let ok = matches!(result, Ok(0));
                match result {
                    Ok(rejected) => {
                        stats.pushes_ok.fetch_add(1, Relaxed);
                        stats.spans_ok.fetch_add(push.spans.saturating_sub(rejected.max(0) as u64), Relaxed);
                        stats.bytes_ok.fetch_add(bytes, Relaxed);
                        stats.rejected_spans.fetch_add(rejected.max(0) as u64, Relaxed);
                    }
                    Err(e) => {
                        stats.pushes_err.fetch_add(1, Relaxed);
                        stats.spans_err.fetch_add(push.spans, Relaxed);
                        let msg = crate::query::truncate(&e.to_string());
                        *stats.errors.lock().unwrap().entry(msg).or_default() += 1;
                    }
                }
                stats.last_ack_ns.fetch_max(at_ns, Relaxed);
                if let Some(h) = stats.latency.lock().unwrap().as_mut() {
                    h.saturating_record(us.max(1));
                }
                let _ = mtx.send(Msg::Pushed { chunks: push.chunks, ok, at_ns });
            }
        }));
    }

    let cfg = WorkloadConfig {
        error_rate: args.error_rate,
        large_fraction: args.large_fraction,
        large_bytes: args.large_bytes,
        max_push_delay_ns: Duration::from(args.max_push_delay).as_nanos() as u64,
        user_pool: args.user_pool,
    };
    let gen_args = args.clone();
    let gen_stats = stats.clone();
    let gen_mtx = mtx.clone();
    drop(mtx);
    let generator = std::thread::Builder::new()
        .name("generator".into())
        .spawn(move || generate(gen_args, cfg, duration, ptx, gen_mtx, gen_stats))?;
    let outcome = tokio::task::spawn_blocking(move || generator.join().map_err(|_| anyhow!("generator panicked"))?).await??;
    for w in workers {
        w.await?;
    }

    // The target may have died during the run; the summary is still worth keeping.
    let metrics = match (&args.metrics_url, metrics_before) {
        (Some(u), Some(before)) => match scrape(&metrics_client, u, &METRIC_PREFIXES).await {
            Ok(after) => {
                let mut diff: BTreeMap<String, serde_json::Value> = BTreeMap::new();
                for (series, v) in after {
                    let b = before.iter().find(|(s, _)| *s == series).map_or(0.0, |(_, v)| *v);
                    if v - b != 0.0 {
                        diff.insert(series, json!(v - b));
                    }
                }
                Some(diff)
            }
            Err(e) => Some(BTreeMap::from([("scrape_error".to_string(), json!(format!("{e:#}")))])),
        },
        _ => None,
    };

    let s = &stats;
    let (first, last) = (s.first_send_ns.load(Relaxed), s.last_ack_ns.load(Relaxed));
    let window_s = if last > first && first != u64::MAX { (last - first) as f64 / 1e9 } else { 0.0 };
    let per_s = |v: u64| if window_s > 0.0 { (v as f64 / window_s).round() } else { 0.0 };
    let latency = s.latency.lock().unwrap().take().unwrap_or_else(new_histogram);
    let summary = json!({
        "protocol": format!("{:?}", args.protocol).to_lowercase(),
        "endpoint": args.endpoint,
        "target_spans_per_s": args.rate,
        "exporters": args.exporters,
        "generation_s": outcome.generation_s,
        "send_window_s": (window_s * 1000.0).round() / 1000.0,
        "traces": outcome.traces,
        "spans_generated": outcome.spans,
        "spans_behind_schedule": outcome.behind,
        "spans_acked": s.spans_ok.load(Relaxed),
        "spans_failed": s.spans_err.load(Relaxed),
        "spans_rejected_partial_success": s.rejected_spans.load(Relaxed),
        "pushes_ok": s.pushes_ok.load(Relaxed),
        "pushes_failed": s.pushes_err.load(Relaxed),
        "acked_spans_per_s": per_s(s.spans_ok.load(Relaxed)),
        "acked_bytes_per_s": per_s(s.bytes_ok.load(Relaxed)),
        "acked_pushes_per_s": per_s(s.pushes_ok.load(Relaxed)),
        "generation_spans_per_s": if outcome.generation_s > 0.0 { (outcome.spans as f64 / outcome.generation_s).round() } else { 0.0 },
        "export_latency_ms": percentiles_ms(&latency),
        "errors": *s.errors.lock().unwrap(),
        "target_metrics_delta": metrics,
    });
    manifest.sender().send(Msg::Meta("gen_summary".into(), summary.to_string()))?;
    manifest.finish()?;
    if let Some(p) = &args.summary_out {
        std::fs::write(p, serde_json::to_string_pretty(&summary)?)?;
    }
    print_summary(&summary);
    Ok(summary)
}

fn print_summary(s: &serde_json::Value) {
    println!("| measure | value |\n|---|---|");
    for k in [
        "protocol",
        "target_spans_per_s",
        "generation_spans_per_s",
        "acked_spans_per_s",
        "acked_bytes_per_s",
        "acked_pushes_per_s",
        "generation_s",
        "send_window_s",
        "traces",
        "spans_generated",
        "spans_behind_schedule",
        "spans_acked",
        "spans_failed",
        "spans_rejected_partial_success",
        "pushes_ok",
        "pushes_failed",
    ] {
        println!("| {k} | {} |", s[k]);
    }
    let l = &s["export_latency_ms"];
    println!("| export latency p50/p90/p99/max ms | {} / {} / {} / {} |", l["p50"], l["p90"], l["p99"], l["max"]);
    if let Some(errs) = s["errors"].as_object() {
        for (e, n) in errs {
            println!("| error ({n}x) | {} |", e.replace('|', "\\|"));
        }
    }
    if let Some(m) = s["target_metrics_delta"].as_object() {
        for (k, v) in m {
            println!("| {} | {v} |", k.replace('|', "\\|"));
        }
    }
}

struct GenOutcome {
    traces: u64,
    spans: u64,
    behind: u64,
    generation_s: f64,
}

struct Scheduled {
    due_ns: u64,
    seq: u64,
    trace_id: [u8; 16],
    chunk: Chunk,
}

impl PartialEq for Scheduled {
    fn eq(&self, o: &Self) -> bool {
        (self.due_ns, self.seq) == (o.due_ns, o.seq)
    }
}
impl Eq for Scheduled {}
impl PartialOrd for Scheduled {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for Scheduled {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        (self.due_ns, self.seq).cmp(&(o.due_ns, o.seq))
    }
}

#[derive(Default)]
struct Batch {
    chunks: Vec<([u8; 16], Chunk)>,
    spans: usize,
    since_ns: u64,
    pushes: u64,
}

const PODS_PER_SERVICE: u64 = 4;

fn resource(service: u8, pod: u64) -> Resource {
    let name = SERVICES[service as usize];
    let short = name.split("-prod").next().unwrap_or(name);
    let s = |k: &str, v: String| KeyValue {
        key: k.into(),
        value: Some(AnyValue { value: Some(Value::StringValue(v)) }),
        ..Default::default()
    };
    Resource {
        attributes: vec![
            s("service.name", name.into()),
            s("service.version", "2026.12.17-3f9c2ab".into()),
            s("deployment.environment", "prod".into()),
            s("k8s.namespace.name", short.into()),
            s("k8s.pod.name", format!("{short}-7d9f8c6b5-{pod:05x}")),
            s("host.name", format!("{short}-7d9f8c6b5-{pod:05x}")),
            s("telemetry.sdk.language", "go".into()),
            s("telemetry.sdk.name", "opentelemetry".into()),
            s("telemetry.sdk.version", "1.38.0".into()),
        ],
        ..Default::default()
    }
}

fn build_push(service: u8, batch: &mut Batch) -> Push {
    let pod = 0x1a2b0 + (batch.pushes % PODS_PER_SERVICE);
    batch.pushes += 1;
    let mut by_scope: [Vec<Span>; 4] = Default::default();
    let mut chunks = Vec::with_capacity(batch.chunks.len());
    let spans = std::mem::take(&mut batch.spans) as u64;
    for (trace_id, chunk) in batch.chunks.drain(..) {
        chunks.push(trace_id);
        for (scope, span) in chunk.spans {
            by_scope[scope as usize].push(span);
        }
    }
    let scope_spans = by_scope
        .into_iter()
        .enumerate()
        .filter(|(_, v)| !v.is_empty())
        .map(|(i, spans)| ScopeSpans {
            scope: Some(InstrumentationScope { name: SCOPES[i].into(), version: "0.63.0".into(), ..Default::default() }),
            spans,
            schema_url: String::new(),
        })
        .collect();
    let req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(resource(service, pod)),
            scope_spans,
            schema_url: "https://opentelemetry.io/schemas/1.26.0".into(),
        }],
    };
    Push { req, chunks, spans }
}

fn generate(
    args: GenArgs,
    cfg: WorkloadConfig,
    duration: Option<Duration>,
    ptx: mpsc::Sender<Push>,
    mtx: std::sync::mpsc::SyncSender<Msg>,
    stats: Arc<Stats>,
) -> Result<GenOutcome> {
    let mut w = Workload::new(args.seed, cfg);
    let start = Instant::now();
    let ns = |i: Instant| i.duration_since(start).as_nanos() as u64;
    let flush_ns = Duration::from(args.flush_interval).as_nanos() as u64;
    let duration_ns = duration.map(|d| d.as_nanos() as u64);
    let mut heap: BinaryHeap<Reverse<Scheduled>> = BinaryHeap::new();
    let mut batches: [Batch; 4] = Default::default();
    // `sched` counts spans against the rate schedule, including skipped debt; `spans`
    // counts spans actually generated.
    let (mut traces, mut spans, mut sched, mut behind, mut seq) = (0u64, 0u64, 0u64, 0u64, 0u64);
    let mut gen_done = false;
    let mut gen_end_ns = 0u64;
    let mut next_progress = args.progress_every * 1_000_000_000;
    let mut last_acked = 0u64;
    let send = |push: Push| ptx.blocking_send(push).map_err(|_| anyhow!("exporters stopped"));
    // The backfill timeline: its start, and where it stops.
    let timeline = args.timeline_start.map(|ago| {
        let start = crate::client::wall_ns().saturating_sub(u64::try_from(Duration::from(ago).as_nanos()).unwrap_or(u64::MAX));
        let stop = args.timeline_length.map_or(u64::MAX, |l| start.saturating_add(u64::try_from(Duration::from(l).as_nanos()).unwrap_or(u64::MAX)));
        (start, stop)
    });
    let trace_end_ns = |spans: u64| match timeline {
        Some((start, _)) => start.saturating_add((spans as f64 * 1e9 / args.timeline_rate) as u64),
        None => crate::client::wall_ns(),
    };
    loop {
        let now = ns(Instant::now());
        if !gen_done {
            let allowed = (args.rate * now as f64 / 1e9) as u64;
            // Never build up more than one second of debt: when the target cannot keep up,
            // the shortfall is reported instead of being sent as a burst later.
            let floor = allowed.saturating_sub(args.rate as u64);
            if sched < floor {
                behind += floor - sched;
                sched = floor;
            }
            let stop = |traces: u64, spans: u64| {
                args.traces.is_some_and(|max| traces >= max)
                    || duration_ns.is_some_and(|d| now >= d)
                    || timeline.is_some_and(|(_, end)| trace_end_ns(spans) >= end.min(crate::client::wall_ns()))
            };
            while sched < allowed {
                if stop(traces, spans) {
                    break;
                }
                let t = w.next_trace(trace_end_ns(spans));
                spans += t.info.span_count as u64;
                sched += t.info.span_count as u64;
                traces += 1;
                for chunk in t.chunks {
                    seq += 1;
                    heap.push(Reverse(Scheduled { due_ns: now + chunk.delay_ns, seq, trace_id: t.info.trace_id, chunk }));
                }
                if traces % args.manifest_every == 0 {
                    mtx.send(Msg::Trace(Box::new(t.info))).map_err(|_| anyhow!("manifest writer stopped"))?;
                }
            }
            if stop(traces, spans) {
                gen_done = true;
                gen_end_ns = now;
            }
        }
        while heap.peek().is_some_and(|Reverse(s)| s.due_ns <= now) {
            let Reverse(s) = heap.pop().unwrap();
            let b = &mut batches[s.chunk.service as usize];
            if b.chunks.is_empty() {
                b.since_ns = now;
            }
            b.spans += s.chunk.spans.len();
            let service = s.chunk.service;
            b.chunks.push((s.trace_id, s.chunk));
            if b.spans >= args.batch_spans {
                send(build_push(service, b))?;
            }
        }
        let draining = gen_done && heap.is_empty();
        for (svc, b) in batches.iter_mut().enumerate() {
            if !b.chunks.is_empty() && (draining || now >= b.since_ns + flush_ns) {
                send(build_push(svc as u8, b))?;
            }
        }
        if draining {
            break;
        }
        if args.progress_every > 0 && now >= next_progress {
            next_progress += args.progress_every * 1_000_000_000;
            let secs = now as f64 / 1e9;
            let gen_secs = if gen_done { gen_end_ns as f64 / 1e9 } else { secs };
            let acked = stats.spans_ok.load(Relaxed);
            eprintln!(
                "[{secs:6.0}s] generated {traces} traces, {spans} spans ({:.0}/s); acked {acked} spans ({:.0}/s over the last interval); failed pushes {}; scheduled chunks {}; behind {behind}",
                spans as f64 / gen_secs.max(1e-9),
                (acked - last_acked) as f64 / args.progress_every as f64,
                stats.pushes_err.load(Relaxed),
                heap.len(),
            );
            last_acked = acked;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    let generation_s = if gen_end_ns > 0 { gen_end_ns as f64 / 1e9 } else { ns(Instant::now()) as f64 / 1e9 };
    Ok(GenOutcome { traces, spans, behind, generation_s })
}

/// Sends an already encoded request and decodes the OTLP response.
struct RawCodec;

impl tonic::codec::Codec for RawCodec {
    type Encode = Vec<u8>;
    type Decode = ExportTraceServiceResponse;
    type Encoder = RawCodec;
    type Decoder = RawCodec;

    fn encoder(&mut self) -> Self::Encoder {
        RawCodec
    }

    fn decoder(&mut self) -> Self::Decoder {
        RawCodec
    }
}

impl tonic::codec::Encoder for RawCodec {
    type Item = Vec<u8>;
    type Error = tonic::Status;

    fn encode(&mut self, item: Vec<u8>, dst: &mut tonic::codec::EncodeBuf<'_>) -> Result<(), tonic::Status> {
        bytes::BufMut::put_slice(dst, &item);
        Ok(())
    }
}

impl tonic::codec::Decoder for RawCodec {
    type Item = ExportTraceServiceResponse;
    type Error = tonic::Status;

    fn decode(&mut self, src: &mut tonic::codec::DecodeBuf<'_>) -> Result<Option<ExportTraceServiceResponse>, tonic::Status> {
        ExportTraceServiceResponse::decode(src).map(Some).map_err(|e| tonic::Status::internal(e.to_string()))
    }
}
