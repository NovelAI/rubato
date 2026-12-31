//! Differential test against Tempo 2.8.2. It starts Tempo in docker, pushes a
//! generated trace set over OTLP/HTTP, and compares Tempo's `/api/search` and
//! `/api/metrics/query_range` answers with this crate's evaluation of the same
//! traces. Run with:
//!
//!     RUBATO_DIFF_TEMPO=1 cargo test -p traceql --test differential -- --nocapture
//!
//! Set `RUBATO_DIFF_KEEP=1` to leave the container running afterwards.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::process::Command;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::*;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value as AV;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue};
use opentelemetry_proto::tonic::trace::v1::ResourceSpans;
use prost::Message;
use serde_json::Value as J;
use traceql::{Literal, QueryKind, TraceView};

const CONTAINER: &str = "rubato-traceql-tempo";

/// Host ports for Tempo's HTTP API, OTLP/gRPC and OTLP/HTTP. The defaults
/// avoid 13200/14317/14318, which other local Tempo containers often use.
/// Override with `RUBATO_DIFF_PORTS=http,grpc,otlphttp`.
fn ports() -> (u16, u16, u16) {
    let v = std::env::var("RUBATO_DIFF_PORTS").unwrap_or_else(|_| "13210,14327,14328".into());
    let p: Vec<u16> = v
        .split(',')
        .map(|x| x.trim().parse().expect("RUBATO_DIFF_PORTS"))
        .collect();
    (p[0], p[1], p[2])
}

fn http_base() -> String {
    format!("http://127.0.0.1:{}", ports().0)
}

fn otlp_url() -> String {
    format!("http://127.0.0.1:{}/v1/traces", ports().2)
}
const N_TRACES: usize = 600;
const SPSS: usize = 100;

const TEMPO_CONFIG: &str = r#"
stream_over_http_enabled: true
server:
  http_listen_port: 3200
  grpc_listen_port: 9095
  log_level: warn
distributor:
  receivers:
    otlp:
      protocols:
        http:
          endpoint: 0.0.0.0:4318
        grpc:
          endpoint: 0.0.0.0:4317
ingester:
  trace_idle_period: 1s
  max_block_duration: 10m
  flush_check_period: 1s
  complete_block_timeout: 1h
query_frontend:
  search:
    max_spans_per_span_set: 0
storage:
  trace:
    backend: local
    blocklist_poll: 2s
    wal:
      path: /tmp/tempo/wal
      ingestion_time_range_slack: 48h
    local:
      path: /tmp/tempo/blocks
metrics_generator:
  metrics_ingestion_time_range_slack: 48h
  storage:
    path: /tmp/tempo/generator/wal
  traces_storage:
    path: /tmp/tempo/generator/traces
    ingestion_time_range_slack: 48h
  processor:
    local_blocks:
      filter_server_spans: false
      flush_to_storage: true
      trace_idle_period: 1s
      flush_check_period: 1s
      max_block_duration: 30s
      complete_block_timeout: 1h
overrides:
  defaults:
    ingestion:
      max_traces_per_user: 0
    metrics_generator:
      processors: [local-blocks]
"#;

fn docker(args: &[&str]) -> String {
    let out = Command::new("docker").args(args).output().expect("docker");
    String::from_utf8_lossy(&out.stdout).to_string() + &String::from_utf8_lossy(&out.stderr)
}

fn start_tempo() {
    docker(&["rm", "-f", CONTAINER]);
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("rubato-traceql-tempo");
    std::fs::create_dir_all(&dir).unwrap();
    let cfg = dir.join("tempo.yaml");
    std::fs::write(&cfg, TEMPO_CONFIG).unwrap();
    let (h, g, o) = ports();
    let out = docker(&[
        "create",
        "--name",
        CONTAINER,
        "-p",
        &format!("{h}:3200"),
        "-p",
        &format!("{g}:4317"),
        "-p",
        &format!("{o}:4318"),
        "grafana/tempo:2.8.2",
        "-config.file=/etc/tempo.yaml",
    ]);
    assert!(!out.contains("Error"), "{out}");
    let out = docker(&[
        "cp",
        cfg.to_str().unwrap(),
        &format!("{CONTAINER}:/etc/tempo.yaml"),
    ]);
    assert!(!out.contains("Error"), "{out}");
    let out = docker(&["start", CONTAINER]);
    assert!(!out.contains("Error"), "{out}");
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        if let Ok(mut r) = ureq::get(&format!("{}/ready", http_base())).call()
            && r.body_mut()
                .read_to_string()
                .unwrap_or_default()
                .contains("ready")
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "tempo did not become ready: {}",
            docker(&["logs", "--tail", "50", CONTAINER])
        );
        std::thread::sleep(Duration::from_millis(500));
    }
}

fn push(traces: &[Vec<ResourceSpans>]) {
    for chunk in traces.chunks(50) {
        let req = ExportTraceServiceRequest {
            resource_spans: chunk.iter().flatten().cloned().collect(),
        };
        ureq::post(otlp_url())
            .header("Content-Type", "application/x-protobuf")
            .send(&req.encode_to_vec()[..])
            .expect("push");
    }
}

fn get_json(path: &str, params: &[(&str, String)]) -> Result<J, String> {
    let mut req = ureq::get(&format!("{}{path}", http_base()));
    for (k, v) in params {
        req = req.query(k, v);
    }
    let mut resp = req.call().map_err(|e| e.to_string())?;
    let body = resp
        .body_mut()
        .read_to_string()
        .map_err(|e| e.to_string())?;
    serde_json::from_str(&body).map_err(|e| format!("{e}: {body}"))
}

fn trace_hex(id: &[u8]) -> String {
    let h: String = id.iter().map(|b| format!("{b:02x}")).collect();
    h.trim_start_matches('0').to_string()
}

fn span_hex(id: &[u8]) -> String {
    let h: String = id.iter().map(|b| format!("{b:02x}")).collect();
    format!("{:0>16}", h.trim_start_matches('0'))
}

/// Canonical text of an OTLP value, matching protojson field names.
fn any_text(v: &AnyValue) -> String {
    match v.value.as_ref() {
        Some(AV::StringValue(s)) => format!("s:{s}"),
        Some(AV::IntValue(i)) => format!("i:{i}"),
        Some(AV::DoubleValue(f)) => format!("d:{f}"),
        Some(AV::BoolValue(b)) => format!("b:{b}"),
        Some(AV::ArrayValue(a)) => format!(
            "a:[{}]",
            a.values.iter().map(any_text).collect::<Vec<_>>().join(",")
        ),
        _ => "?".into(),
    }
}

fn json_any_text(v: &J) -> String {
    if let Some(s) = v.get("stringValue") {
        format!("s:{}", s.as_str().unwrap_or(""))
    } else if let Some(i) = v.get("intValue") {
        format!(
            "i:{}",
            i.as_str()
                .map(|s| s.to_string())
                .unwrap_or_else(|| i.to_string())
        )
    } else if let Some(d) = v.get("doubleValue") {
        format!("d:{}", d.as_f64().unwrap_or(f64::NAN))
    } else if let Some(b) = v.get("boolValue") {
        format!("b:{}", b.as_bool().unwrap_or(false))
    } else if let Some(a) = v.get("arrayValue") {
        let vals: Vec<String> = a["values"]
            .as_array()
            .map(|v| v.iter().map(json_any_text).collect())
            .unwrap_or_default();
        format!("a:[{}]", vals.join(","))
    } else {
        "s:".into()
    }
}

/// Array values are left out of the comparison: Tempo's attribute collector
/// reuses its array buffers between spans, so the arrays it returns in search
/// results often belong to another span (verified against trace by ID).
fn kv_texts(kvs: &[KeyValue]) -> BTreeSet<String> {
    kvs.iter()
        .map(|kv| {
            format!(
                "{}={}",
                kv.key,
                kv.value.as_ref().map(any_text).unwrap_or_default()
            )
        })
        .filter(|t| !t.contains("=a:["))
        .collect()
}

fn json_kv_texts(v: &J) -> BTreeSet<String> {
    v.as_array()
        .map(|a| {
            a.iter()
                .map(|kv| {
                    format!(
                        "{}={}",
                        kv["key"].as_str().unwrap_or(""),
                        json_any_text(&kv["value"])
                    )
                })
                .filter(|t| !t.contains("=a:["))
                .collect()
        })
        .unwrap_or_default()
}

/// One spanset as compared: matched count, spanset attributes, and the
/// returned spans with their attributes.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Clone)]
struct SpansetView {
    matched: u32,
    attrs: BTreeSet<String>,
    spans: BTreeMap<String, BTreeSet<String>>,
}

type SearchView = BTreeMap<String, Vec<SpansetView>>;

/// Tempo combines spansets of one trace that share their `by` attributes and
/// keeps the one with the highest match count.
fn combine(sets: Vec<SpansetView>) -> Vec<SpansetView> {
    let mut by_id: BTreeMap<String, SpansetView> = BTreeMap::new();
    for s in sets {
        let id: String = s
            .attrs
            .iter()
            .filter(|a| a.starts_with("by"))
            .cloned()
            .collect();
        match by_id.get(&id) {
            Some(e) if e.matched >= s.matched => {}
            _ => {
                by_id.insert(id, s);
            }
        }
    }
    by_id.into_values().collect()
}

fn rubato_search(q: &str, traces: &[Vec<ResourceSpans>]) -> SearchView {
    let query = traceql::parse(q).unwrap_or_else(|e| panic!("{q}: {e}"));
    let mut out = SearchView::new();
    for t in traces {
        let tv = TraceView::new(t);
        let sets = query.eval_search(&tv, SPSS);
        if sets.is_empty() {
            continue;
        }
        let tid = trace_hex(&t[0].scope_spans[0].spans[0].trace_id);
        let views = sets
            .into_iter()
            .map(|ss| SpansetView {
                matched: ss.matched,
                attrs: kv_texts(&ss.attributes),
                spans: ss
                    .spans
                    .iter()
                    .map(|m| {
                        let span = &t[m.span.resource].scope_spans[m.span.scope].spans[m.span.span];
                        (span_hex(&span.span_id), kv_texts(&m.attributes))
                    })
                    .collect(),
            })
            .collect();
        out.insert(tid, combine(views));
    }
    out
}

fn tempo_search(q: &str, start: u64, end: u64) -> Result<SearchView, String> {
    let j = get_json(
        "/api/search",
        &[
            ("q", q.to_string()),
            ("start", start.to_string()),
            ("end", end.to_string()),
            ("limit", "100000".into()),
            ("spss", SPSS.to_string()),
        ],
    )?;
    let mut out = SearchView::new();
    for t in j["traces"].as_array().cloned().unwrap_or_default() {
        let tid = t["traceID"].as_str().unwrap_or("").to_string();
        let sets = t["spanSets"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .iter()
            .map(|ss| SpansetView {
                matched: ss["matched"].as_u64().unwrap_or(0) as u32,
                attrs: json_kv_texts(&ss["attributes"]),
                spans: ss["spans"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
                    .iter()
                    .map(|s| {
                        (
                            s["spanID"].as_str().unwrap_or("").to_string(),
                            json_kv_texts(&s["attributes"]),
                        )
                    })
                    .collect(),
            })
            .collect();
        out.insert(tid, combine(sets));
    }
    Ok(out)
}

fn diff_search(tempo: &SearchView, rubato: &SearchView) -> Vec<String> {
    let mut d = Vec::new();
    let tk: BTreeSet<&String> = tempo.keys().collect();
    let rk: BTreeSet<&String> = rubato.keys().collect();
    for t in tk.difference(&rk).take(3) {
        d.push(format!("only tempo: {t} {:?}", tempo[*t]));
    }
    for t in rk.difference(&tk).take(3) {
        d.push(format!("only rubato: {t} {:?}", rubato[*t]));
    }
    let extra_t = tk.difference(&rk).count();
    let extra_r = rk.difference(&tk).count();
    if extra_t + extra_r > 0 {
        d.push(format!(
            "trace sets differ: {} only in tempo, {} only in rubato, {} in both",
            extra_t,
            extra_r,
            tk.intersection(&rk).count()
        ));
    }
    let mut shown = 0;
    for t in tk.intersection(&rk) {
        let (mut a, mut b) = (tempo[*t].clone(), rubato[*t].clone());
        a.sort();
        b.sort();
        if a.len() != b.len()
            || a.iter()
                .zip(&b)
                .any(|(x, y)| x.matched != y.matched || x.attrs != y.attrs)
        {
            if shown < 3 {
                d.push(format!(
                    "trace {t}: spansets differ\n    tempo  {:?}\n    rubato {:?}",
                    a, b
                ));
            }
            shown += 1;
            continue;
        }
        for (x, y) in a.iter().zip(&b) {
            // spans returned when every match fits into spss must agree, with their attributes
            if (x.matched as usize) <= SPSS && x.spans != y.spans {
                if shown < 3 {
                    d.push(format!(
                        "trace {t}: spans differ\n    tempo  {:?}\n    rubato {:?}",
                        x.spans, y.spans
                    ));
                }
                shown += 1;
            }
        }
    }
    if shown > 3 {
        d.push(format!("... {shown} traces with differing spansets"));
    }
    d
}

type MetricsView = BTreeMap<String, BTreeMap<i64, f64>>;

fn label_text(k: &str, v: &str) -> String {
    format!("{k}={v}")
}

fn rubato_metrics(
    q: &str,
    traces: &[Vec<ResourceSpans>],
    start: u64,
    end: u64,
    step: u64,
) -> MetricsView {
    let query = traceql::parse(q).unwrap_or_else(|e| panic!("{q}: {e}"));
    // evaluate in two halves and merge through bytes, as two nodes would
    let mid = traces.len() / 2;
    let mut parts = Vec::new();
    for half in [&traces[..mid], &traces[mid..]] {
        let mut ev = query.metrics(start, end, step).unwrap();
        for t in half {
            ev.observe(&TraceView::new(t));
        }
        parts.push(ev.into_partial().to_bytes());
    }
    let mut p = traceql::MetricsPartial::from_bytes(&parts[0]).unwrap();
    p.merge(traceql::MetricsPartial::from_bytes(&parts[1]).unwrap()).unwrap();
    let mut out = MetricsView::new();
    for s in p.finish(&query) {
        let mut labels: Vec<String> = s
            .labels
            .iter()
            .map(|(k, v)| {
                let v = match v {
                    Literal::Str(s) => format!("s:{s}"),
                    Literal::Int(i) => format!("i:{i}"),
                    Literal::Float(f) => format!("d:{f}"),
                    Literal::Bool(b) => format!("b:{b}"),
                };
                label_text(k, &v)
            })
            .collect();
        labels.sort();
        out.insert(labels.join(","), s.samples.into_iter().collect());
    }
    out
}

fn tempo_metrics(q: &str, start: u64, end: u64, step: u64) -> Result<MetricsView, String> {
    let j = get_json(
        "/api/metrics/query_range",
        &[
            ("q", q.to_string()),
            ("start", (start / 1_000_000_000).to_string()),
            ("end", (end / 1_000_000_000).to_string()),
            ("step", format!("{}s", step / 1_000_000_000)),
        ],
    )?;
    let mut out = MetricsView::new();
    for s in j["series"].as_array().cloned().unwrap_or_default() {
        let mut labels: Vec<String> = s["labels"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .iter()
            .map(|l| label_text(l["key"].as_str().unwrap_or(""), &json_any_text(&l["value"])))
            .collect();
        labels.sort();
        let samples = s["samples"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .iter()
            .map(|x| {
                let ts = x["timestampMs"]
                    .as_str()
                    .and_then(|v| v.parse().ok())
                    .or(x["timestampMs"].as_i64())
                    .unwrap_or(0);
                (ts, x["value"].as_f64().unwrap_or(0.0))
            })
            .collect();
        out.insert(labels.join(","), samples);
    }
    Ok(out)
}

/// topk and bottomk pick among tied values in Go map order, which is random.
/// Steps where every series is 0 are all ties, so zero samples are dropped
/// from both sides for these queries.
fn without_zero_ties(m: &MetricsView) -> MetricsView {
    m.iter()
        .map(|(k, s)| {
            (
                k.clone(),
                s.iter()
                    .filter(|(_, v)| **v != 0.0)
                    .map(|(t, v)| (*t, *v))
                    .collect::<BTreeMap<_, _>>(),
            )
        })
        .filter(|(_, s)| !s.is_empty())
        .collect()
}

/// compare() keeps the top 10 values of each attribute by total count and
/// breaks ties with an unstable sort over map order. For attributes that hit
/// the limit only the fact that they were truncated is compared.
fn without_truncated_groups(m: &MetricsView) -> (MetricsView, BTreeSet<String>) {
    let group = |k: &str| -> String {
        k.split(',')
            .map(|l| {
                if l.starts_with("__meta_type=") {
                    l.to_string()
                } else {
                    l.split('=').next().unwrap().to_string()
                }
            })
            .collect::<Vec<_>>()
            .join(",")
    };
    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    for k in m.keys() {
        *counts.entry(group(k)).or_default() += 1;
    }
    let truncated: BTreeSet<String> = counts
        .into_iter()
        .filter(|(_, n)| *n >= 10)
        .map(|(g, _)| g)
        .collect();
    let kept = m
        .iter()
        .filter(|(k, _)| !truncated.contains(&group(k)))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    (kept, truncated)
}

fn diff_metrics(tempo: &MetricsView, rubato: &MetricsView) -> Vec<String> {
    let mut d = Vec::new();
    for k in tempo.keys().filter(|k| !rubato.contains_key(*k)).take(5) {
        d.push(format!("series only in tempo: {k} {:?}", tempo[k]));
    }
    for k in rubato.keys().filter(|k| !tempo.contains_key(*k)).take(5) {
        d.push(format!("series only in rubato: {k} {:?}", rubato[k]));
    }
    for (k, ts) in tempo {
        let Some(rs) = rubato.get(k) else { continue };
        let close = |a: f64, b: f64| (a - b).abs() <= 1e-9_f64.max(1e-6 * a.abs().max(b.abs()));
        if ts.len() != rs.len()
            || ts
                .iter()
                .zip(rs)
                .any(|((ta, va), (tb, vb))| ta != tb || !close(*va, *vb))
        {
            d.push(format!(
                "series {k} differs\n    tempo  {ts:?}\n    rubato {rs:?}"
            ));
        }
    }
    d
}

#[test]
fn differential_against_tempo() {
    if std::env::var("RUBATO_DIFF_TEMPO").as_deref() != Ok("1") {
        eprintln!("skipped: set RUBATO_DIFF_TEMPO=1 to run against grafana/tempo:2.8.2 in docker");
        return;
    }
    start_tempo();

    // traces 50 to 40 minutes old: older than the query-frontend's ingester and
    // generator windows, so Tempo answers from its backend blocks
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    let minute = 60_000_000_000u64;
    let base = (now - 50 * minute) / minute * minute;
    let traces = gen_traces(42, N_TRACES, base, 1_000_000_000);
    push(&traces);
    ureq::get(&format!("{}/flush", http_base()))
        .call()
        .expect("flush");

    let (start, end) = (
        base / 1_000_000_000 - 60,
        base / 1_000_000_000 + (N_TRACES as u64) + 120,
    );
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        let n = tempo_search("{}", start, end).map(|v| v.len()).unwrap_or(0);
        if n >= N_TRACES {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "tempo returned {n} of {N_TRACES} traces"
        );
        std::thread::sleep(Duration::from_secs(2));
    }

    // TraceQL metrics read only the metrics-generator's blocks, which it
    // flushes after max_block_duration
    let (ms, me, step) = (base, base + 15 * minute, minute);
    let want: usize = traces
        .iter()
        .flatten()
        .flat_map(|r| r.scope_spans.iter())
        .flat_map(|s| s.spans.iter())
        .filter(|s| s.start_time_unix_nano >= ms && s.start_time_unix_nano < me)
        .count();
    let deadline = Instant::now() + Duration::from_secs(240);
    loop {
        let got: f64 = tempo_metrics("{ } | count_over_time()", ms, me, step)
            .map(|m| m.values().flat_map(|s| s.values()).sum())
            .unwrap_or(0.0);
        if got as usize >= want {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "tempo metrics counted {got} of {want} spans"
        );
        std::thread::sleep(Duration::from_secs(3));
    }

    let cid = some_correlation_id(traces.as_slice(), 4);

    let mut report = Vec::new();
    let mut matched = 0;
    let mut total = 0;
    for q in SEARCH_CORPUS.iter().chain(METRICS_CORPUS) {
        let q = q.replace("{CID}", &cid);
        total += 1;
        let parsed = traceql::parse(&q).unwrap_or_else(|e| panic!("{q}: {e}"));
        let diffs = match parsed.kind() {
            QueryKind::Search => match tempo_search(&q, start, end) {
                Ok(t) => {
                    let r = rubato_search(&q, &traces);
                    let mut d = diff_search(&t, &r);
                    if d.is_empty() {
                        d.push(format!("ok ({} traces)", t.len()));
                    }
                    d
                }
                Err(e) => vec![format!("tempo error: {e}")],
            },
            QueryKind::Metrics => match tempo_metrics(&q, ms, me, step) {
                Ok(t) => {
                    let mut r = rubato_metrics(&q, &traces, ms, me, step);
                    let mut t = t;
                    if q.contains("topk") || q.contains("bottomk") {
                        t = without_zero_ties(&t);
                        r = without_zero_ties(&r);
                    }
                    let mut truncated = Vec::new();
                    if q.contains("compare(") {
                        // array values reach compare() through Tempo's reused buffers and
                        // turn into unstable nil-valued series
                        let unstable = |k: &String| {
                            (k.contains("__meta_type=s:baseline,")
                                || k.contains("__meta_type=s:selection,"))
                                && k.ends_with("=s:nil")
                        };
                        t.retain(|k, _| !unstable(k));
                        r.retain(|k, _| !unstable(k));
                        let (tk, tg) = without_truncated_groups(&t);
                        let (rk, rg) = without_truncated_groups(&r);
                        if tg != rg {
                            truncated.push(format!(
                                "truncated attributes differ: tempo {tg:?} rubato {rg:?}"
                            ));
                        }
                        t = tk;
                        r = rk;
                    }
                    let mut d = diff_metrics(&t, &r);
                    d.extend(truncated);
                    if d.is_empty() {
                        d.push(format!("ok ({} series)", t.len()));
                    }
                    d
                }
                Err(e) => vec![format!("tempo error: {e}")],
            },
        };
        let ok = diffs.len() == 1 && diffs[0].starts_with("ok");
        matched += ok as usize;
        report.push(format!(
            "{} {q}\n  {}",
            if ok { "MATCH" } else { "DIFF " },
            diffs.join("\n  ")
        ));
    }
    println!("{}", report.join("\n"));
    println!("\n{matched} of {total} queries match Tempo");

    if std::env::var("RUBATO_DIFF_KEEP").as_deref() != Ok("1") {
        docker(&["rm", "-f", CONTAINER]);
    }
    let failures: Vec<&String> = report.iter().filter(|r| r.starts_with("DIFF")).collect();
    assert!(
        failures.is_empty(),
        "{} queries differ from Tempo",
        failures.len()
    );
}
