//! An in-process stand-in for Tempo: OTLP/gRPC and OTLP/HTTP ingest and the subset of
//! the Tempo HTTP API and TraceQL that the query suite uses. It keeps spans in memory.
//! `drop_fraction` silently discards that share of traces while acknowledging their
//! pushes, which is the failure the query suite's checks must catch.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use opentelemetry_proto::tonic::collector::trace::v1::trace_service_server::{TraceService, TraceServiceServer};
use opentelemetry_proto::tonic::collector::trace::v1::{ExportTraceServiceRequest, ExportTraceServiceResponse};
use opentelemetry_proto::tonic::common::v1::{KeyValue, any_value::Value as AV};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span, TracesData};
use prost::Message;
use serde_json::{Value, json};

#[derive(Default)]
struct Store {
    traces: HashMap<[u8; 16], Vec<(String, Span)>>,
}

#[derive(Clone)]
struct Fake {
    store: Arc<Mutex<Store>>,
    drop_fraction: f64,
}

pub struct FakeTempo {
    /// Tempo HTTP API, also accepting OTLP/HTTP at /v1/traces.
    pub http: SocketAddr,
    pub grpc: SocketAddr,
    store: Arc<Mutex<Store>>,
}

impl FakeTempo {
    /// Moves the spans of traces `ids` `ns` nanoseconds into the past.
    pub fn shift(&self, ids: &[[u8; 16]], ns: u64) {
        let mut store = self.store.lock().unwrap();
        for (id, spans) in &mut store.traces {
            if !ids.contains(id) {
                continue;
            }
            for (_, s) in spans {
                s.start_time_unix_nano -= ns;
                s.end_time_unix_nano -= ns;
            }
        }
    }
}

impl Fake {
    fn ingest(&self, req: ExportTraceServiceRequest) {
        let mut store = self.store.lock().unwrap();
        for rs in req.resource_spans {
            let service = rs
                .resource
                .iter()
                .flat_map(|r| &r.attributes)
                .find(|a| a.key == "service.name")
                .and_then(|a| str_value(a))
                .unwrap_or_default()
                .to_string();
            for ss in rs.scope_spans {
                for s in ss.spans {
                    let Ok(id) = <[u8; 16]>::try_from(s.trace_id.as_slice()) else { continue };
                    if (id[0] as f64) < self.drop_fraction * 256.0 {
                        continue;
                    }
                    store.traces.entry(id).or_default().push((service.clone(), s));
                }
            }
        }
    }
}

#[tonic::async_trait]
impl TraceService for Fake {
    async fn export(
        &self,
        req: tonic::Request<ExportTraceServiceRequest>,
    ) -> Result<tonic::Response<ExportTraceServiceResponse>, tonic::Status> {
        self.ingest(req.into_inner());
        Ok(tonic::Response::new(ExportTraceServiceResponse::default()))
    }
}

pub async fn start(drop_fraction: f64) -> FakeTempo {
    let store: Arc<Mutex<Store>> = Default::default();
    let fake = Fake { store: store.clone(), drop_fraction };
    let grpc_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc = grpc_listener.local_addr().unwrap();
    let svc = TraceServiceServer::new(fake.clone());
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(svc)
            .serve_with_incoming(tonic::transport::server::TcpIncoming::from(grpc_listener))
            .await
            .unwrap();
    });
    let app = axum::Router::new()
        .route("/v1/traces", post(otlp_http))
        .route("/api/traces/{id}", get(trace_v1))
        .route("/api/v2/traces/{id}", get(trace_v2))
        .route("/api/search", get(search))
        .route("/api/search/tags", get(tags_v1))
        .route("/api/v2/search/tags", get(tags_v2))
        .route("/api/v2/search/tag/{name}/values", get(tag_values))
        .route("/api/metrics/query_range", get(|f, q| metrics(f, q, false)))
        .route("/api/metrics/query", get(|f, q| metrics(f, q, true)))
        .with_state(fake);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    FakeTempo { http, grpc, store }
}

async fn otlp_http(State(f): State<Fake>, body: Bytes) -> Response {
    match ExportTraceServiceRequest::decode(body) {
        Ok(req) => {
            f.ingest(req);
            ([(header::CONTENT_TYPE, "application/x-protobuf")], ExportTraceServiceResponse::default().encode_to_vec()).into_response()
        }
        Err(e) => (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    }
}

fn str_value(a: &KeyValue) -> Option<&str> {
    match a.value.as_ref()?.value.as_ref()? {
        AV::StringValue(s) => Some(s),
        _ => None,
    }
}

fn traces_data(spans: &[(String, Span)]) -> TracesData {
    let mut by_service: BTreeMap<&str, Vec<Span>> = BTreeMap::new();
    for (svc, s) in spans {
        by_service.entry(svc).or_default().push(s.clone());
    }
    TracesData {
        resource_spans: by_service
            .into_iter()
            .map(|(svc, spans)| ResourceSpans {
                resource: Some(Resource {
                    attributes: vec![KeyValue {
                        key: "service.name".into(),
                        value: Some(opentelemetry_proto::tonic::common::v1::AnyValue { value: Some(AV::StringValue(svc.into())) }),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                scope_spans: vec![ScopeSpans { spans, ..Default::default() }],
                schema_url: String::new(),
            })
            .collect(),
    }
}

/// Minimal JSON rendering: the query suite only counts spans.
fn trace_json(spans: &[(String, Span)]) -> Value {
    let data = traces_data(spans);
    Value::Array(
        data.resource_spans
            .iter()
            .map(|rs| {
                json!({ "scopeSpans": rs.scope_spans.iter().map(|ss| json!({
                    "spans": ss.spans.iter().map(|s| json!({ "spanId": hex::encode(&s.span_id), "name": s.name })).collect::<Vec<_>>()
                })).collect::<Vec<_>>() })
            })
            .collect(),
    )
}

fn lookup(f: &Fake, id: &str) -> Option<Vec<(String, Span)>> {
    let bytes = hex::decode(format!("{id:0>32}")).ok()?;
    let id = <[u8; 16]>::try_from(bytes.as_slice()).ok()?;
    f.store.lock().unwrap().traces.get(&id).cloned()
}

async fn trace_v1(State(f): State<Fake>, Path(id): Path<String>) -> Response {
    match lookup(&f, &id) {
        Some(spans) => axum::Json(json!({ "batches": trace_json(&spans) })).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

#[derive(Clone, PartialEq, Message)]
struct TraceByIdResponse {
    #[prost(message, optional, tag = "1")]
    trace: Option<TracesData>,
}

async fn trace_v2(State(f): State<Fake>, Path(id): Path<String>, headers: HeaderMap) -> Response {
    let Some(spans) = lookup(&f, &id) else { return StatusCode::NOT_FOUND.into_response() };
    if headers.get(header::ACCEPT).is_some_and(|a| a == "application/protobuf") {
        let body = TraceByIdResponse { trace: Some(traces_data(&spans)) }.encode_to_vec();
        return ([(header::CONTENT_TYPE, "application/protobuf")], body).into_response();
    }
    axum::Json(json!({ "trace": { "resourceSpans": trace_json(&spans) }, "metrics": { "inspectedBytes": "1" } })).into_response()
}

/// A TraceQL condition `lhs op rhs`.
struct Cond {
    lhs: String,
    op: String,
    rhs: String,
}

/// Parses `{ a && b } && { c } | select(...)` into spansets of conditions.
fn parse(q: &str) -> Vec<Vec<Cond>> {
    let q = q.split(" | ").next().unwrap_or_default();
    let mut sets = Vec::new();
    let mut rest = q;
    while let Some(open) = rest.find('{') {
        let close = open + rest[open..].find('}').expect("unclosed spanset");
        let body = &rest[open + 1..close];
        let conds = body
            .split("&&")
            .map(str::trim)
            .filter(|c| !c.is_empty())
            .map(|c| {
                let (at, op) = [">=", "<=", "!=", "=", ">", "<"]
                    .iter()
                    .filter_map(|op| c.find(op).map(|i| (i, *op)))
                    .min_by_key(|(i, op)| (*i, std::cmp::Reverse(op.len())))
                    .expect("condition without operator");
                Cond { lhs: c[..at].trim().into(), op: op.into(), rhs: c[at + op.len()..].trim().trim_matches('"').into() }
            })
            .collect();
        sets.push(conds);
        rest = &rest[close + 1..];
    }
    sets
}

fn cmp<T: PartialOrd>(a: T, op: &str, b: T) -> bool {
    match op {
        "=" => a == b,
        "!=" => a != b,
        ">" => a > b,
        ">=" => a >= b,
        "<" => a < b,
        "<=" => a <= b,
        _ => false,
    }
}

fn duration_ns(s: &str) -> u64 {
    let (num, unit) = s.split_at(s.find(|c: char| c.is_alphabetic()).unwrap_or(s.len()));
    let n: f64 = num.parse().unwrap_or(0.0);
    (n * match unit {
        "ms" => 1e6,
        "us" => 1e3,
        "ns" => 1.0,
        "m" => 60e9,
        _ => 1e9,
    }) as u64
}

fn eval(c: &Cond, service: &str, s: &Span) -> bool {
    match c.lhs.as_str() {
        "resource.service.name" => cmp(service, &c.op, &c.rhs),
        "name" => cmp(s.name.as_str(), &c.op, &c.rhs),
        "status" => {
            let code = match c.rhs.as_str() {
                "error" => 2,
                "ok" => 1,
                _ => 0,
            };
            cmp(s.status.as_ref().map_or(0, |st| st.code), &c.op, code)
        }
        "duration" => cmp(s.end_time_unix_nano - s.start_time_unix_nano, &c.op, duration_ns(&c.rhs)),
        lhs => {
            let key = lhs.trim_start_matches("span.");
            let Some(v) = s.attributes.iter().find(|a| a.key == key).and_then(|a| a.value.as_ref()?.value.as_ref()) else {
                return false;
            };
            match v {
                AV::StringValue(v) => cmp(v.as_str(), &c.op, &c.rhs),
                AV::IntValue(i) => c.rhs.parse::<i64>().is_ok_and(|r| cmp(*i, &c.op, r)),
                _ => false,
            }
        }
    }
}

async fn search(State(f): State<Fake>, Query(p): Query<HashMap<String, String>>) -> Response {
    let sets = parse(&p["q"]);
    let select = p["q"].split(" | select(span.\"").nth(1).map(|s| s.trim_end_matches("\")").to_string());
    let start = p.get("start").and_then(|s| s.parse::<u64>().ok()).unwrap_or(0) * 1_000_000_000;
    let end = p.get("end").and_then(|s| s.parse::<u64>().ok()).map_or(u64::MAX, |e| e * 1_000_000_000);
    let limit: usize = p.get("limit").and_then(|l| l.parse().ok()).unwrap_or(20);
    let store = f.store.lock().unwrap();
    let mut out = Vec::new();
    for (id, spans) in &store.traces {
        let t_start = spans.iter().map(|(_, s)| s.start_time_unix_nano).min().unwrap_or(0);
        let t_end = spans.iter().map(|(_, s)| s.end_time_unix_nano).max().unwrap_or(0);
        if t_start > end || t_end < start {
            continue;
        }
        let matched: Vec<Vec<&Span>> = sets
            .iter()
            .map(|conds| spans.iter().filter(|(svc, s)| conds.iter().all(|c| eval(c, svc, s))).map(|(_, s)| s).collect())
            .collect();
        if matched.iter().any(Vec::is_empty) {
            continue;
        }
        let first = &matched[0];
        let span_json: Vec<Value> = first
            .iter()
            .take(3)
            .map(|s| {
                let attrs: Vec<Value> = s
                    .attributes
                    .iter()
                    .filter(|a| select.as_deref() == Some(a.key.as_str()))
                    .filter_map(|a| str_value(a).map(|v| json!({ "key": a.key, "value": { "stringValue": v } })))
                    .collect();
                json!({ "spanID": hex::encode(&s.span_id), "attributes": attrs })
            })
            .collect();
        // Tempo prints trace IDs without leading zeros.
        let tid = hex::encode(id);
        let tid = tid.trim_start_matches('0');
        out.push(json!({
            "traceID": if tid.is_empty() { "0" } else { tid },
            "rootServiceName": spans.iter().find(|(_, s)| s.parent_span_id.is_empty()).map(|(svc, _)| svc.clone()),
            "startTimeUnixNano": t_start.to_string(),
            "durationMs": (t_end - t_start) / 1_000_000,
            "spanSets": [{ "spans": span_json, "matched": first.len() }],
        }));
        if out.len() >= limit {
            break;
        }
    }
    axum::Json(json!({ "traces": out, "metrics": { "inspectedBytes": "1000" } })).into_response()
}

fn collect_tags(f: &Fake) -> (BTreeSet<String>, BTreeSet<String>) {
    let store = f.store.lock().unwrap();
    let span: BTreeSet<String> = store.traces.values().flatten().flat_map(|(_, s)| s.attributes.iter().map(|a| a.key.clone())).collect();
    (span, ["service.name".to_string()].into())
}

async fn tags_v1(State(f): State<Fake>) -> Response {
    let (span, resource) = collect_tags(&f);
    axum::Json(json!({ "tagNames": span.union(&resource).collect::<Vec<_>>() })).into_response()
}

async fn tags_v2(State(f): State<Fake>) -> Response {
    let (span, resource) = collect_tags(&f);
    axum::Json(json!({ "scopes": [{ "name": "span", "tags": span }, { "name": "resource", "tags": resource }] })).into_response()
}

async fn tag_values(State(f): State<Fake>, Path(name): Path<String>) -> Response {
    let store = f.store.lock().unwrap();
    let mut values: BTreeSet<(&str, String)> = BTreeSet::new();
    for (svc, s) in store.traces.values().flatten() {
        match name.as_str() {
            "resource.service.name" => {
                values.insert(("string", svc.clone()));
            }
            "name" => {
                values.insert(("string", s.name.clone()));
            }
            n => {
                let key = n.trim_start_matches("span.");
                for a in s.attributes.iter().filter(|a| a.key == key) {
                    match a.value.as_ref().and_then(|v| v.value.as_ref()) {
                        Some(AV::IntValue(i)) => values.insert(("int", i.to_string())),
                        Some(AV::StringValue(v)) => values.insert(("string", v.clone())),
                        _ => false,
                    };
                }
            }
        }
    }
    let values: Vec<Value> = values.into_iter().map(|(t, v)| json!({ "type": t, "value": v })).collect();
    axum::Json(json!({ "tagValues": values })).into_response()
}

/// `count_over_time()`, `rate()` and `quantile_over_time(duration, q)` with one
/// `by (...)` label, over spans that start in `[start, end)`. As Tempo's
/// `AlignRequest`, a range query widens the range to whole steps.
async fn metrics(State(f): State<Fake>, Query(p): Query<HashMap<String, String>>, instant: bool) -> Response {
    let q = &p["q"];
    let conds = parse(q).remove(0);
    let func = q.split(" | ").nth(1).unwrap_or_default();
    let by_name = func.contains("by (name)");
    let mut start = p["start"].parse::<u64>().unwrap() * 1_000_000_000;
    let mut end = p["end"].parse::<u64>().unwrap() * 1_000_000_000;
    let step = if instant { end - start } else { duration_ns(&p["step"]) };
    if !instant {
        start -= start % step;
        end = end.next_multiple_of(step);
    }
    let mut groups: BTreeMap<String, BTreeMap<u64, Vec<f64>>> = BTreeMap::new();
    for spans in f.store.lock().unwrap().traces.values() {
        for (svc, s) in spans {
            if s.start_time_unix_nano < start || s.start_time_unix_nano >= end || !conds.iter().all(|c| eval(c, svc, s)) {
                continue;
            }
            let key = if by_name { s.name.clone() } else { svc.clone() };
            let bucket = start + (s.start_time_unix_nano - start) / step * step;
            groups.entry(key).or_default().entry(bucket).or_default().push((s.end_time_unix_nano - s.start_time_unix_nano) as f64 / 1e9);
        }
    }
    let value = |v: &mut Vec<f64>| -> f64 {
        if func.starts_with("rate()") {
            v.len() as f64 / (step as f64 / 1e9)
        } else if func.starts_with("quantile_over_time") {
            v.sort_by(f64::total_cmp);
            v[((v.len() - 1) as f64 * 0.9) as usize]
        } else {
            v.len() as f64
        }
    };
    let series: Vec<Value> = groups
        .into_iter()
        .map(|(k, mut buckets)| {
            let labels = json!([{ "key": if by_name { "name" } else { "resource.service.name" }, "value": { "stringValue": k } }]);
            if instant {
                json!({ "labels": labels, "value": buckets.values_mut().map(value).sum::<f64>() })
            } else {
                let samples: Vec<Value> = buckets.iter_mut().map(|(t, v)| json!({ "timestampMs": (t / 1_000_000).to_string(), "value": value(v) })).collect();
                json!({ "labels": labels, "samples": samples })
            }
        })
        .collect();
    axum::Json(json!({ "series": series })).into_response()
}
