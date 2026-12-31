//! HTTP endpoints: OTLP/HTTP ingest and the Tempo query API.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use opentelemetry_proto::tonic::collector::trace::v1::{ExportTraceServiceRequest, ExportTraceServiceResponse};
use prost::Message;
use serde::Deserialize;
use serde_json::json;

use crate::node::{Node, QueryError, SearchRequest};
use crate::otlp::TraceId;
use crate::segment::{IndexValue, scope};
use crate::store::now_ns;
use crate::tempo_json;

pub fn router(node: Arc<Node>) -> Router {
    Router::new()
        .route("/v1/traces", post(otlp_http))
        .route("/api/traces/{id}", get(trace_v1))
        .route("/api/v2/traces/{id}", get(trace_v2))
        .route("/api/search", get(search))
        .route("/api/search/tags", get(tags_v1))
        .route("/api/v2/search/tags", get(tags_v2))
        .route("/api/search/tag/{name}/values", get(tag_values_v1))
        .route("/api/v2/search/tag/{name}/values", get(tag_values_v2))
        .route("/api/metrics/query_range", get(metrics_range))
        .route("/api/metrics/query", get(metrics_instant))
        .route("/api/echo", get(|| async { "echo" }))
        .route("/api/status/buildinfo", get(buildinfo))
        .route("/ready", get(ready))
        .route("/live", get(live))
        .route("/metrics", get(prom_metrics))
        .merge(crate::cluster::internal_router())
        .layer(tower_http::decompression::RequestDecompressionLayer::new())
        // The same limit as OTLP/gRPC; axum's default of 2 MB refuses large
        // pushes with 413, which OTLP clients do not retry.
        .layer(axum::extract::DefaultBodyLimit::max(MAX_BODY_BYTES))
        .with_state(node.clone())
        .merge(tonic::service::Routes::new(crate::streaming::service(node)).into_axum_router())
        .fallback(not_found)
}

/// Unknown paths. tonic's fallback answers every request with HTTP 200 and
/// a gRPC status, which an OTLP/HTTP client sending to a wrong path, or
/// sending logs, takes for success; only gRPC requests get that answer.
async fn not_found(req: axum::extract::Request) -> Response {
    let grpc = req.headers().get(axum::http::header::CONTENT_TYPE).is_some_and(|v| v.as_bytes().starts_with(b"application/grpc"));
    if grpc {
        return tonic::Status::unimplemented("").into_http();
    }
    (StatusCode::NOT_FOUND, format!("no route for {} {}", req.method(), req.uri().path())).into_response()
}

/// The largest request body, after decompression, that the HTTP API accepts.
pub const MAX_BODY_BYTES: usize = 64 << 20;

pub struct ApiError(StatusCode, String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, self.1).into_response()
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(e: anyhow::Error) -> Self {
        tracing::error!("request failed: {e:#}");
        ApiError(StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}"))
    }
}

impl From<QueryError> for ApiError {
    fn from(e: QueryError) -> Self {
        match e {
            QueryError::BadQuery(m) => ApiError(StatusCode::BAD_REQUEST, m),
            QueryError::Internal(e) => e.into(),
        }
    }
}

fn bad(m: impl Into<String>) -> ApiError {
    ApiError(StatusCode::BAD_REQUEST, m.into())
}

async fn otlp_http(State(node): State<Arc<Node>>, headers: HeaderMap, body: Bytes) -> Result<Response, ApiError> {
    let ct = headers.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()).unwrap_or("application/x-protobuf");
    let json = ct.starts_with("application/json");
    let ingested = if json {
        let req: ExportTraceServiceRequest = serde_json::from_slice(&body).map_err(|e| bad(format!("invalid OTLP JSON: {e}")))?;
        node.ingest(req.resource_spans).await
    } else if headers.contains_key(crate::tee::MARK) {
        node.ingest_copy(&body).await
    } else {
        node.ingest_encoded(&body).await
    };
    let rejected = ingested.map_err(|e| match e.downcast_ref::<crate::node::InvalidExport>() {
        Some(_) => bad(format!("{e:#}")),
        None => ApiError(StatusCode::SERVICE_UNAVAILABLE, format!("{e:#}")),
    })?;
    let resp = ExportTraceServiceResponse { partial_success: crate::grpc::partial_success(rejected) };
    Ok(if json {
        let body = match &resp.partial_success {
            Some(p) => json!({ "partialSuccess": { "rejectedSpans": p.rejected_spans.to_string(), "errorMessage": p.error_message } }).to_string(),
            None => "{}".to_string(),
        };
        ([(header::CONTENT_TYPE, "application/json")], body).into_response()
    } else {
        ([(header::CONTENT_TYPE, "application/x-protobuf")], resp.encode_to_vec()).into_response()
    })
}

pub fn parse_trace_id(s: &str) -> Option<TraceId> {
    let s = s.trim();
    if s.is_empty() || s.len() > 32 || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let padded = format!("{s:0>32}");
    hex::decode(padded).ok()?.try_into().ok()
}

fn wants_protobuf(h: &HeaderMap) -> bool {
    h.get(header::ACCEPT).and_then(|v| v.to_str().ok()).is_some_and(|a| a.contains("application/protobuf"))
}

async fn lookup(node: &Arc<Node>, id: &str) -> Result<(Option<crate::otlp::Fragment>, u32), ApiError> {
    let tid = parse_trace_id(id).ok_or_else(|| bad(format!("invalid trace ID {id:?}")))?;
    Ok(node.find_trace(tid).await?)
}

async fn trace_v1(State(node): State<Arc<Node>>, Path(id): Path<String>, headers: HeaderMap) -> Result<Response, ApiError> {
    let (Some(frag), _) = lookup(&node, &id).await? else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };
    if wants_protobuf(&headers) {
        return Ok(([(header::CONTENT_TYPE, "application/protobuf")], crate::otlp::encode(&frag)).into_response());
    }
    Ok(Json(tempo_json::trace_v1(&frag)).into_response())
}

/// Tempo answers a v2 lookup of a missing trace with 200 and an empty trace,
/// not 404, in both JSON and protobuf.
async fn trace_v2(State(node): State<Arc<Node>>, Path(id): Path<String>, headers: HeaderMap) -> Result<Response, ApiError> {
    let (frag, failed) = lookup(&node, &id).await?;
    if wants_protobuf(&headers) {
        // TraceByIDResponse { trace = 1: Trace, metrics = 2: TraceByIDMetrics,
        // status = 3: PartialStatus, message = 4: string }. A Trace has the
        // wire form of TracesData; both fields 1 and 2 are written also
        // when empty.
        let mut body = Vec::new();
        prost::encoding::bytes::encode(1, &frag.as_deref().map(crate::otlp::encode).unwrap_or_default(), &mut body);
        prost::encoding::bytes::encode(2, &Vec::<u8>::new(), &mut body);
        if failed > 0 {
            prost::encoding::int32::encode(3, &1, &mut body);
            prost::encoding::string::encode(4, &partial_message(failed), &mut body);
        }
        return Ok(([(header::CONTENT_TYPE, "application/protobuf")], body).into_response());
    }
    let body = match frag {
        Some(f) => tempo_json::trace_v2(&f),
        None => json!({ "trace": {}, "metrics": {} }),
    };
    Ok(Json(with_partial(body, failed)).into_response())
}

#[derive(Deserialize)]
struct SearchParams {
    q: Option<String>,
    start: Option<String>,
    end: Option<String>,
    limit: Option<usize>,
    spss: Option<usize>,
    tags: Option<String>,
    #[serde(rename = "minDuration")]
    min_duration: Option<String>,
    #[serde(rename = "maxDuration")]
    max_duration: Option<String>,
}

pub(crate) const DEFAULT_WINDOW_NS: u64 = 3600 * 1_000_000_000;

/// Parses Tempo's `start`/`end`, given in Unix seconds.
fn time_range(start: Option<&str>, end: Option<&str>) -> Result<(u64, u64), ApiError> {
    let parse = |s: &str| {
        s.parse::<f64>().ok().filter(|v| v.is_finite() && *v >= 0.0).map(|v| (v * 1e9) as u64).ok_or_else(|| bad(format!("invalid time {s:?}")))
    };
    let end_ns = match end {
        Some(e) if !e.is_empty() => parse(e)?,
        _ => now_ns(),
    };
    let start_ns = match start {
        Some(s) if !s.is_empty() => parse(s)?,
        _ => end_ns.saturating_sub(DEFAULT_WINDOW_NS),
    };
    if start_ns > end_ns {
        return Err(bad("start is after end"));
    }
    Ok((start_ns, end_ns))
}

/// Builds the TraceQL query of a search request the way Tempo 2.8 answers it.
/// A non-empty `q` is used as is; Tempo's TraceQL engine ignores `minDuration`
/// and `maxDuration` then. Without `q`, Tempo runs its legacy tag search:
/// `tags` are matched with Tempo's label rules and the durations bound the
/// trace duration. Each tag becomes its own spanset, joined with `&&`.
pub fn build_query(q: Option<&str>, tags: &[(String, String)], min_ns: Option<u64>, max_ns: Option<u64>) -> String {
    if let Some(q) = q.filter(|q| !q.trim().is_empty()) {
        return q.to_string();
    }
    let mut conds: Vec<String> = tags.iter().map(|(k, v)| legacy_tag_condition(k, v)).collect();
    if let Some(d) = min_ns.filter(|d| *d > 0) {
        conds.push(format!("{{ traceDuration >= {d}ns }}"));
    }
    if let Some(d) = max_ns.filter(|d| *d > 0) {
        conds.push(format!("{{ traceDuration <= {d}ns }}"));
    }
    if conds.is_empty() { "{}".to_string() } else { conds.join(" && ") }
}

/// One condition of Tempo's legacy tag search (vparquet4 `block_search.go`):
/// well-known labels match a substring, `http.status_code` an integer,
/// `status.code` a status name, and any other key an exact string value on a
/// span or resource attribute.
fn legacy_tag_condition(k: &str, v: &str) -> String {
    let substring = format!("\".*{}.*\"", tql_escape(&regex_escape(v)));
    let exact = format!("\"{}\"", tql_escape(v));
    match k {
        "root.service.name" => format!("{{ rootServiceName =~ {substring} }}"),
        "root.name" => format!("{{ rootName =~ {substring} }}"),
        "service.name" | "cluster" | "namespace" | "pod" | "container" | "k8s.cluster.name" | "k8s.namespace.name"
        | "k8s.pod.name" | "k8s.container.name" => format!("{{ resource.{k} =~ {substring} }}"),
        "name" => format!("{{ name =~ {substring} }}"),
        "http.method" | "http.url" => format!("{{ span.{k} =~ {substring} }}"),
        "http.status_code" if v.parse::<i64>().is_ok() => format!("{{ span.http.status_code = {v} }}"),
        // Tempo maps an unknown status name to code 0, which is unset.
        "status.code" => format!("{{ status = {} }}", match v { "ok" => "ok", "error" => "error", _ => "unset" }),
        _ => format!("{{ {} = {exact} }}", tql_attr(k)),
    }
}

fn tql_escape(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}

fn regex_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        if "\\.+*?()|[]{}^$".contains(c) {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

/// An unscoped attribute reference, quoted when the name has characters that
/// a bare TraceQL attribute name cannot hold.
fn tql_attr(k: &str) -> String {
    if !k.is_empty() && k.chars().all(|c| c.is_ascii_alphanumeric() || "._-/:".contains(c)) {
        format!(".{k}")
    } else {
        format!(".\"{}\"", tql_escape(k))
    }
}

/// Parses logfmt `key=value key2="quoted value"` pairs, as Tempo's `tags` parameter.
fn parse_logfmt(s: &str) -> Result<Vec<(String, String)>, ApiError> {
    let mut out = Vec::new();
    let mut it = s.chars().peekable();
    loop {
        while it.peek().is_some_and(|c| c.is_whitespace()) {
            it.next();
        }
        if it.peek().is_none() {
            return Ok(out);
        }
        let mut key = String::new();
        while let Some(&c) = it.peek() {
            if c == '=' || c.is_whitespace() {
                break;
            }
            key.push(c);
            it.next();
        }
        let mut val = String::new();
        if it.peek() == Some(&'=') {
            it.next();
            if it.peek() == Some(&'"') {
                it.next();
                loop {
                    match it.next() {
                        Some('"') => break,
                        Some('\\') => val.extend(it.next()),
                        Some(c) => val.push(c),
                        None => return Err(bad("unterminated quote in tags")),
                    }
                }
            } else {
                while let Some(&c) = it.peek() {
                    if c.is_whitespace() {
                        break;
                    }
                    val.push(c);
                    it.next();
                }
            }
        }
        if key.is_empty() {
            return Err(bad(format!("invalid tags {s:?}")));
        }
        out.push((key, val));
    }
}

/// Tempo's default `max_spans_per_span_set`.
pub const MAX_SPANS_PER_SPANSET: usize = 100;

/// The search parameters Tempo treats as named; every other parameter is a tag.
const SEARCH_PARAMS: &[&str] = &["q", "tags", "minDuration", "maxDuration", "limit", "spss", "start", "end"];

async fn search(
    State(node): State<Arc<Node>>,
    Query(p): Query<SearchParams>,
    Query(all): Query<Vec<(String, String)>>,
) -> Result<Response, ApiError> {
    let (start_ns, end_ns) = time_range(p.start.as_deref(), p.end.as_deref())?;
    let mut tags = match p.tags.as_deref() {
        Some(t) => parse_logfmt(t)?,
        None => Vec::new(),
    };
    tags.extend(all.into_iter().filter(|(k, _)| !SEARCH_PARAMS.contains(&k.as_str())));
    let dur = |d: Option<&str>| {
        d.filter(|d| !d.is_empty())
            .map(|d| traceql::parse_go_duration(d).and_then(|n| u64::try_from(n).ok()).ok_or_else(|| bad(format!("invalid duration {d:?}"))))
            .transpose()
    };
    let (min_ns, max_ns) = (dur(p.min_duration.as_deref())?, dur(p.max_duration.as_deref())?);
    if let (Some(lo), Some(hi)) = (min_ns, max_ns)
        && lo > hi
        && hi > 0
    {
        return Err(bad("invalid maxDuration: must be greater than minDuration"));
    }
    let query = build_query(p.q.as_deref(), &tags, min_ns, max_ns);
    // Tempo's limits: both must be positive, and the query frontend refuses
    // more than 100 spans per spanset by default.
    let limit = p.limit.unwrap_or(20);
    let spss = p.spss.unwrap_or(3);
    if limit == 0 {
        return Err(bad("invalid limit: must be a positive number"));
    }
    if spss == 0 {
        return Err(bad("invalid spss: must be a positive number"));
    }
    if spss > MAX_SPANS_PER_SPANSET {
        return Err(bad(format!("spans per span set exceeds {MAX_SPANS_PER_SPANSET}. received {spss}")));
    }
    let req = SearchRequest { query, start_ns, end_ns, limit, spss };
    let r = node.search(req).await?;
    // TODO: serialize the response directly instead of building a
    // `serde_json::Value` tree. With 500 hits, building, serializing and
    // dropping the tree is about a quarter of a dashboard search's time.
    Ok(Json(json!({
        "traces": r.hits.iter().map(tempo_json::hit).collect::<Vec<_>>(),
        "metrics": {
            "inspectedTraces": r.inspected_traces,
            "inspectedBytes": r.inspected_bytes.to_string(),
            "totalBlocks": r.segments,
            "completedJobs": r.nodes,
            "totalJobs": r.nodes + r.failed_nodes,
        }
    }))
    .into_response())
}

#[derive(Deserialize)]
struct TagParams {
    start: Option<String>,
    end: Option<String>,
    scope: Option<String>,
    limit: Option<usize>,
}

/// Intrinsics that Tempo 2.8 lists in the `intrinsic` scope.
const INTRINSICS: &[&str] = &[
    "duration", "event:name", "event:timeSinceStart", "instrumentation:name", "instrumentation:version", "kind", "link:spanID",
    "link:traceID", "name", "rootName", "rootServiceName", "span:childCount", "span:duration", "span:id", "span:kind", "span:name",
    "span:parentID", "span:status", "span:statusMessage", "status", "statusMessage", "trace:duration", "trace:id", "trace:rootName",
    "trace:rootService", "traceDuration",
];

/// The attribute scopes by name.
const SCOPES: [(&str, i64); 5] =
    [("span", scope::SPAN), ("resource", scope::RESOURCE), ("event", scope::EVENT), ("link", scope::LINK), ("instrumentation", scope::INSTRUMENTATION)];

fn scope_name(s: i64) -> Option<&'static str> {
    SCOPES.iter().find(|(_, x)| *x == s).map(|(n, _)| *n)
}

/// The `start` and `end` seconds of a tag request as inclusive nanoseconds;
/// either may be absent.
fn tags_window(p: &TagParams) -> (u64, u64) {
    let ns = |v: Option<&str>| v.and_then(|s| s.parse::<f64>().ok()).filter(|s| *s > 0.0).map(|s| (s * 1e9) as u64);
    (ns(p.start.as_deref()).unwrap_or(0), ns(p.end.as_deref()).unwrap_or(u64::MAX))
}

/// The window of a gRPC tag request, whose zero `end` means no bound.
pub fn grpc_tags_window(start: u32, end: u32) -> (u64, u64) {
    (start as u64 * 1_000_000_000, if end == 0 { u64::MAX } else { end as u64 * 1_000_000_000 + 999_999_999 })
}

/// Span, resource and event attribute names, as `/api/search/tags` lists them.
pub async fn tag_names_v1(node: &Arc<Node>, window: (u64, u64)) -> anyhow::Result<Vec<String>> {
    let names: BTreeSet<String> =
        node.tag_names(window).await?.into_iter().filter(|(s, _)| matches!(*s, scope::SPAN | scope::RESOURCE | scope::EVENT)).map(|(_, k)| k).collect();
    Ok(names.into_iter().collect())
}

/// Attribute names per scope, as `/api/v2/search/tags` lists them. `scope`
/// of `None` or `all` returns every scope.
pub async fn tag_names_v2(node: &Arc<Node>, window: (u64, u64), scope: Option<&str>) -> anyhow::Result<Vec<(String, Vec<String>)>> {
    let mut by_scope: BTreeMap<&str, BTreeSet<String>> = BTreeMap::new();
    for (s, k) in node.tag_names(window).await? {
        if let Some(n) = scope_name(s) {
            by_scope.entry(n).or_default().insert(k);
        }
    }
    by_scope.insert("intrinsic", INTRINSICS.iter().map(|s| s.to_string()).collect());
    let want = scope.filter(|s| !s.is_empty() && *s != "all");
    Ok(by_scope.into_iter().filter(|(n, _)| want.is_none_or(|w| w == *n)).map(|(n, tags)| (n.to_string(), tags.into_iter().collect())).collect())
}

async fn tags_v1(State(node): State<Arc<Node>>, Query(p): Query<TagParams>) -> Result<Response, ApiError> {
    Ok(Json(json!({ "tagNames": tag_names_v1(&node, tags_window(&p)).await? })).into_response())
}

async fn tags_v2(State(node): State<Arc<Node>>, Query(p): Query<TagParams>) -> Result<Response, ApiError> {
    let scopes = tag_names_v2(&node, tags_window(&p), p.scope.as_deref()).await?;
    let scopes: Vec<_> = scopes.into_iter().map(|(n, tags)| json!({ "name": n, "tags": tags })).collect();
    Ok(Json(json!({ "scopes": scopes, "metrics": {} })).into_response())
}

/// Values of an unscoped attribute name, as `/api/search/tag/{name}/values` lists them.
pub async fn tag_values_v1_list(node: &Arc<Node>, name: &str, window: (u64, u64), limit: Option<usize>) -> anyhow::Result<Vec<String>> {
    let vals = node.tag_values(None, name.to_string(), window).await?;
    let mut out: Vec<String> = vals
        .into_iter()
        .map(|v| match v {
            IndexValue::Str(s) => s,
            IndexValue::Int(i) => i.to_string(),
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    out.truncate(limit.filter(|l| *l > 0).unwrap_or(usize::MAX));
    Ok(out)
}

async fn tag_values_v1(State(node): State<Arc<Node>>, Path(name): Path<String>, Query(p): Query<TagParams>) -> Result<Response, ApiError> {
    Ok(Json(json!({ "tagValues": tag_values_v1_list(&node, &name, tags_window(&p), p.limit).await? })).into_response())
}

/// Splits a scoped TraceQL attribute name such as `resource.service.name`.
fn split_scoped(name: &str) -> (Option<i64>, String) {
    for (prefix, s) in SCOPES {
        if let Some(k) = name.strip_prefix(prefix).and_then(|k| k.strip_prefix('.')) {
            return (Some(s), k.trim_matches('"').to_string());
        }
    }
    if let Some(k) = name.strip_prefix('.') {
        return (None, k.trim_matches('"').to_string());
    }
    (Some(scope::INTRINSIC), name.to_string())
}

/// Typed values of a scoped attribute or intrinsic, as
/// `/api/v2/search/tag/{name}/values` lists them: `(type, value)` pairs.
pub async fn tag_values_v2_list(node: &Arc<Node>, name: &str, window: (u64, u64), limit: Option<usize>) -> anyhow::Result<Vec<(String, String)>> {
    let keyword = |vals: &[&str]| vals.iter().map(|v| ("keyword".to_string(), v.to_string())).collect();
    let mut list: Vec<(String, String)> = match name {
        "status" | "span:status" => keyword(&["error", "ok", "unset"]),
        "kind" | "span:kind" => keyword(&["client", "consumer", "internal", "producer", "server", "unspecified"]),
        _ => {
            let (scope, key) = split_scoped(name);
            let (scope, key) = match (scope, key.as_str()) {
                (Some(scope::INTRINSIC), "span:name" | "name" | "rootName" | "trace:rootName") => (Some(scope::INTRINSIC), "name".to_string()),
                (Some(scope::INTRINSIC), "rootServiceName" | "trace:rootService") => (Some(scope::RESOURCE), "service.name".to_string()),
                (s, _) => (s, key),
            };
            node.tag_values(scope, key, window)
                .await?
                .into_iter()
                .map(|v| match v {
                    IndexValue::Str(s) => ("string".to_string(), s),
                    IndexValue::Int(i) => ("int".to_string(), i.to_string()),
                })
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect()
        }
    };
    // A limit of 0 means no limit, as in Tempo's gRPC requests.
    list.truncate(limit.filter(|l| *l > 0).unwrap_or(usize::MAX));
    Ok(list)
}

async fn tag_values_v2(State(node): State<Arc<Node>>, Path(name): Path<String>, Query(p): Query<TagParams>) -> Result<Response, ApiError> {
    let list = tag_values_v2_list(&node, &name, tags_window(&p), p.limit).await?;
    Ok(Json(json!({ "tagValues": list.into_iter().map(|(t, v)| json!({"type": t, "value": v})).collect::<Vec<_>>() })).into_response())
}

#[derive(Deserialize)]
struct MetricsParams {
    q: Option<String>,
    query: Option<String>,
    start: Option<String>,
    end: Option<String>,
    since: Option<String>,
    step: Option<String>,
}

/// Tempo's `parseTimestamp`: a decimal number is Unix seconds, an integer of
/// at most 10 digits is Unix seconds and a longer one nanoseconds, and anything
/// else must be RFC3339.
fn parse_timestamp(s: &str) -> Result<u64, ApiError> {
    let invalid = || bad(format!("invalid time {s:?}"));
    if s.contains('.')
        && let Ok(f) = s.parse::<f64>()
    {
        let secs = f.trunc();
        let ms = ((f - secs) * 1000.0).round();
        if !(0.0..=(u64::MAX / 1_000_000_000) as f64).contains(&secs) {
            return Err(invalid());
        }
        return Ok((secs as u64).saturating_mul(1_000_000_000).saturating_add((ms.max(0.0) as u64) * 1_000_000));
    }
    match s.parse::<i64>() {
        Ok(n) if s.len() <= 10 => Ok((n.max(0) as u64).saturating_mul(1_000_000_000)),
        Ok(n) => Ok(n.max(0) as u64),
        Err(_) => parse_rfc3339(s).ok_or_else(invalid),
    }
}

/// Parses `YYYY-MM-DDTHH:MM:SS[.fraction](Z|+HH:MM|-HH:MM)` to Unix nanoseconds.
fn parse_rfc3339(s: &str) -> Option<u64> {
    let b = s.as_bytes();
    let num = |r: std::ops::Range<usize>| -> Option<i64> { s.get(r).filter(|t| t.bytes().all(|c| c.is_ascii_digit()))?.parse().ok() };
    if b.len() < 20 || b[4] != b'-' || b[7] != b'-' || !matches!(b[10], b'T' | b't') || b[13] != b':' || b[16] != b':' {
        return None;
    }
    let (y, mo, d, h, mi, sec) = (num(0..4)?, num(5..7)?, num(8..10)?, num(11..13)?, num(14..16)?, num(17..19)?);
    let leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    let days_in_month = [31, if leap { 29 } else { 28 }, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    if !(1..=12).contains(&mo) || d < 1 || d > days_in_month[(mo - 1) as usize] || h > 23 || mi > 59 || sec > 60 {
        return None;
    }
    let mut i = 19;
    let mut frac_ns = 0i64;
    if b.get(i) == Some(&b'.') {
        let start = i + 1;
        i = start;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        let digits = s.get(start..i)?;
        if digits.is_empty() {
            return None;
        }
        let padded: String = digits.chars().chain(std::iter::repeat('0')).take(9).collect();
        frac_ns = padded.parse().ok()?;
    }
    let offset_s = match s.get(i..)? {
        "Z" | "z" => 0,
        tz if tz.len() == 6 && matches!(tz.as_bytes()[0], b'+' | b'-') && tz.as_bytes()[3] == b':' => {
            let (oh, om) = (num(i + 1..i + 3)?, num(i + 4..i + 6)?);
            if oh > 23 || om > 59 {
                return None;
            }
            let v = oh * 3600 + om * 60;
            if tz.starts_with('-') { -v } else { v }
        }
        _ => return None,
    };
    // Days from 1970-01-01 (Howard Hinnant's days_from_civil).
    let yy = if mo <= 2 { y - 1 } else { y };
    let era = yy.div_euclid(400);
    let yoe = yy - era * 400;
    let mp = (mo + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let secs = days * 86_400 + h * 3600 + mi * 60 + sec - offset_s;
    u64::try_from(secs).ok()?.checked_mul(1_000_000_000)?.checked_add(frac_ns as u64)
}

/// Tempo's `determineBounds` for the metrics endpoints: `end` defaults to now,
/// and `start` to `since` (default 1h) before `end`, or before now when `end`
/// is in the future.
fn metrics_bounds(start: Option<&str>, end: Option<&str>, since: Option<&str>) -> Result<(u64, u64), ApiError> {
    let now = now_ns();
    let since_ns = match since.filter(|s| !s.is_empty()) {
        Some(s) => parse_step(Some(s), 0)?,
        None => DEFAULT_WINDOW_NS,
    };
    let end_ns = match end.filter(|s| !s.is_empty()) {
        Some(e) => parse_timestamp(e)?,
        None => now,
    };
    let start_ns = match start.filter(|s| !s.is_empty()) {
        Some(s) => parse_timestamp(s)?,
        None => end_ns.min(now).saturating_sub(since_ns),
    };
    if start_ns > end_ns {
        return Err(bad("start is after end"));
    }
    Ok((start_ns, end_ns))
}

/// Tempo's default step: a hundredth of the range, at least one second.
pub(crate) fn default_step(range_ns: u64) -> u64 {
    (range_ns / 100).max(1_000_000_000)
}

/// A step in seconds, possibly fractional, or a Go duration.
fn parse_step(s: Option<&str>, range_ns: u64) -> Result<u64, ApiError> {
    let Some(s) = s.filter(|s| !s.is_empty()) else { return Ok(default_step(range_ns)) };
    if let Ok(secs) = s.parse::<f64>() {
        return Ok((secs * 1e9) as u64);
    }
    traceql::parse_go_duration(s).and_then(|n| u64::try_from(n).ok()).ok_or_else(|| bad(format!("invalid step {s:?}")))
}

/// The message of a response that misses the data of `failed` parts: nodes
/// or directories that did not answer, directories claimed again during the
/// query, and stores with segments that they could not open.
pub fn partial_message(failed: u32) -> String {
    format!("{failed} of the parts of the data did not answer or could not be read; the result is missing their data")
}

/// Marks a metrics or trace-by-ID response partial, as Tempo's `status` and
/// `message` fields do, when some parts of the data are missing.
fn with_partial(mut v: serde_json::Value, failed: u32) -> serde_json::Value {
    if failed > 0 {
        v["status"] = json!("PARTIAL");
        v["message"] = json!(partial_message(failed));
    }
    v
}

fn series_json(series: &[traceql::Series], instant: bool) -> serde_json::Value {
    let lit = |l: &traceql::Literal| match l {
        traceql::Literal::Str(s) => json!({ "stringValue": s }),
        traceql::Literal::Int(i) => json!({ "intValue": i.to_string() }),
        traceql::Literal::Float(f) => json!({ "doubleValue": crate::tempo_json::double(*f) }),
        traceql::Literal::Bool(b) => json!({ "boolValue": b }),
    };
    let out: Vec<_> = series
        .iter()
        .map(|s| {
            let labels: Vec<_> = s.labels.iter().map(|(k, v)| json!({ "key": k, "value": lit(v) })).collect();
            let prom = s.prom_labels();
            if instant {
                let v: f64 = s.samples.iter().map(|x| x.1).sum();
                json!({ "labels": labels, "value": crate::tempo_json::double(v), "promLabels": prom })
            } else {
                let samples: Vec<_> = s.samples.iter().map(|(t, v)| json!({ "timestampMs": t.to_string(), "value": crate::tempo_json::double(*v) })).collect();
                json!({ "labels": labels, "samples": samples, "promLabels": prom })
            }
        })
        .collect();
    json!({ "series": out, "metrics": {} })
}

async fn metrics_range(State(node): State<Arc<Node>>, Query(p): Query<MetricsParams>) -> Result<Response, ApiError> {
    let (start_ns, end_ns) = metrics_bounds(p.start.as_deref(), p.end.as_deref(), p.since.as_deref())?;
    let step = parse_step(p.step.as_deref(), end_ns - start_ns)?;
    let q = p.q.or(p.query).ok_or_else(|| bad("missing q"))?;
    let (series, failed) = node.metrics(q, start_ns, end_ns, step).await?;
    Ok(Json(with_partial(series_json(&series, false), failed)).into_response())
}

async fn metrics_instant(State(node): State<Arc<Node>>, Query(p): Query<MetricsParams>) -> Result<Response, ApiError> {
    let (start_ns, end_ns) = metrics_bounds(p.start.as_deref(), p.end.as_deref(), p.since.as_deref())?;
    let q = p.q.or(p.query).ok_or_else(|| bad("missing q"))?;
    let (series, failed) = node.metrics(q, start_ns, end_ns, (end_ns - start_ns).max(1)).await?;
    Ok(Json(with_partial(series_json(&series, true), failed)).into_response())
}

/// Ready while this node accepts spans. A fenced node, one whose WAL failed,
/// and a cluster node without a fresh lease answer 503.
async fn ready(State(node): State<Arc<Node>>) -> Response {
    let ok = node.store.accepting_writes() && node.cluster.as_ref().is_none_or(|c| c.accepting());
    if ok { "ready".into_response() } else { (StatusCode::SERVICE_UNAVAILABLE, "not accepting spans").into_response() }
}

/// Alive unless a WAL failed for good, which only a restart recovers. A lease
/// that cannot be renewed fails readiness only: a stall of the shared volume
/// would otherwise restart every node at once, and a node that lost its
/// directory exits by itself.
async fn live(State(node): State<Arc<Node>>) -> Response {
    if node.local_stores().1.iter().any(|s| s.wal_broken()) {
        (StatusCode::SERVICE_UNAVAILABLE, "WAL failed").into_response()
    } else {
        "alive".into_response()
    }
}

async fn buildinfo() -> Response {
    Json(json!({ "version": "v2.8.2", "revision": concat!("rubato-", env!("CARGO_PKG_VERSION")), "branch": "rubato", "buildUser": "", "buildDate": "", "goVersion": "" })).into_response()
}

async fn prom_metrics(State(node): State<Arc<Node>>) -> Response {
    let s = &node.store.stats;
    // Gauges cover every store this node serves: its own and adopted ones.
    let stores = node.local_stores().1;
    let segs: Vec<_> = stores.iter().flat_map(|st| st.segments()).collect();
    let seg_bytes: u64 = segs.iter().map(|s| s.seg.meta.data_bytes + s.seg.meta.index_bytes).sum();
    let live_traces: usize = stores.iter().map(|st| st.live.traces()).sum();
    let live_bytes: usize = stores.iter().map(|st| st.live.bytes()).sum();
    let mut out = String::new();
    let mut m = |name: &str, kind: &str, v: f64| {
        out.push_str(&format!("# TYPE {name} {kind}\n{name}{{node=\"{}\"}} {v}\n", node.name));
    };
    m("rubato_spans_received_total", "counter", s.spans_received.load(Ordering::Relaxed) as f64);
    m("rubato_segments_written_total", "counter", s.segments_written.load(Ordering::Relaxed) as f64);
    m("rubato_compactions_total", "counter", s.compactions.load(Ordering::Relaxed) as f64);
    m("rubato_searches_total", "counter", s.searches.load(Ordering::Relaxed) as f64);
    m("rubato_pushes_refused_total", "counter", s.pushes_refused.load(Ordering::Relaxed) as f64);
    m("rubato_pushes_refused_disk_total", "counter", s.pushes_refused_disk.load(Ordering::Relaxed) as f64);
    m("rubato_inspected_bytes_total", "counter", s.inspected_bytes.load(Ordering::Relaxed) as f64);
    m("rubato_live_traces", "gauge", live_traces as f64);
    m("rubato_live_bytes", "gauge", live_bytes as f64);
    m("rubato_segments", "gauge", segs.len() as f64);
    m("rubato_segment_bytes", "gauge", seg_bytes as f64);
    m("rubato_unopened_segments", "gauge", stores.iter().map(|st| st.unopened_segments()).sum::<usize>() as f64);
    m("rubato_disk_available_bytes", "gauge", node.store.disk_available() as f64);
    m("rubato_deleted_segment_bytes", "gauge", stores.iter().map(|st| st.stats.deleted_bytes.load(Ordering::Relaxed)).sum::<u64>() as f64);
    m("rubato_compaction_backlog_bytes", "gauge", stores.iter().map(|st| st.stats.compaction_backlog_bytes.load(Ordering::Relaxed)).sum::<u64>() as f64);
    if let Some(t) = &node.tee {
        m("rubato_tee_sent_total", "counter", t.stats.sent.load(Ordering::Relaxed) as f64);
        m("rubato_tee_dropped_total", "counter", t.stats.dropped.load(Ordering::Relaxed) as f64);
        m("rubato_tee_failed_total", "counter", t.stats.failed.load(Ordering::Relaxed) as f64);
        m("rubato_tee_sent_bytes_total", "counter", t.stats.sent_bytes.load(Ordering::Relaxed) as f64);
        m("rubato_tee_retries_total", "counter", t.stats.retries.load(Ordering::Relaxed) as f64);
        m("rubato_tee_looped_total", "counter", t.stats.looped.load(Ordering::Relaxed) as f64);
        m("rubato_tee_queue_bytes", "gauge", t.stats.queued_bytes.load(Ordering::Relaxed) as f64);
    }
    if let Some(c) = &node.cluster {
        m("rubato_cluster_members", "gauge", c.members().len() as f64);
        m("rubato_forwarded_spans_total", "counter", c.stats.forwarded_spans.load(Ordering::Relaxed) as f64);
        m("rubato_forward_fallbacks_total", "counter", c.stats.forward_fallbacks.load(Ordering::Relaxed) as f64);
        m("rubato_adoptions_total", "counter", c.stats.adoptions.load(Ordering::Relaxed) as f64);
        m("rubato_fenced", "gauge", if c.is_fenced() { 1.0 } else { 0.0 });
    }
    crate::latency::render(&node.name, &mut out);
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], out).into_response()
}
