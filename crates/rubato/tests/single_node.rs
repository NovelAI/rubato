//! A trace stays retrievable by ID, with every span exactly once, as it moves
//! from live memory to a segment, through compaction, and across a restart.

mod common;

use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use common::*;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::trace_service_client::TraceServiceClient;
use prost::Message;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn trace_lifecycle_through_live_segment_compaction_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let srv = start(dir.path(), "n1", test_store_config()).await;
    let base = format!("http://{}", srv.http);
    let http = reqwest::Client::new();
    let t0 = now_ns();

    // Trace A arrives in two HTTP pushes, one span repeated as an exporter retry would.
    let mut a_spans = [span("front", 1, None, "GET /a"), span("back", 2, Some(1), "SELECT 1"), span("back", 3, Some(2), "child")];
    a_spans[0].attrs = vec![kv("correlation_id", s("AB12")), kv("user_id", s("u1"))];
    a_spans[1].error = true;
    let (first, second) = (trace(tid(1), t0, &a_spans[..2]), trace(tid(1), t0, &a_spans[1..]));
    assert_eq!(push_http(&http, &base, first).await.status(), 200);
    assert_eq!(push_http(&http, &base, second).await.status(), 200);

    // Trace B arrives over gRPC.
    let b = trace(tid(2), t0, &[span("front", 10, None, "GET /b")]);
    let mut grpc = TraceServiceClient::connect(format!("http://{}", srv.grpc)).await.unwrap();
    grpc.export(ExportTraceServiceRequest { resource_spans: b }).await.unwrap();

    let b64 = |n: u64| base64::engine::general_purpose::STANDARD.encode(n.to_be_bytes());
    let expect_a = vec![b64(1), b64(2), b64(3)];
    let check = async |label: &str| {
        let v: serde_json::Value = http.get(format!("{base}/api/v2/traces/{}", hex::encode(tid(1)))).send().await.unwrap().json().await.unwrap();
        let mut want = expect_a.clone();
        want.sort();
        assert_eq!(span_ids_v2(&v), want, "{label}: trace A spans");
        let v1: serde_json::Value = http.get(format!("{base}/api/traces/{}", hex::encode(tid(2)))).send().await.unwrap().json().await.unwrap();
        assert_eq!(v1["batches"][0]["scopeSpans"][0]["spans"][0]["name"], "GET /b", "{label}: trace B by v1 API");
        let pb = http
            .get(format!("{base}/api/traces/{}", hex::encode(tid(1))))
            .header("accept", "application/protobuf")
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let decoded = rubato::otlp::decode(&pb).unwrap();
        assert_eq!(rubato::otlp::span_count(&decoded), 3, "{label}: protobuf trace A");
        let missing = http.get(format!("{base}/api/v2/traces/{}", hex::encode(tid(99)))).send().await.unwrap();
        assert_eq!(missing.status(), 200, "{label}: Tempo answers 200 for an unknown trace on v2");
        assert_eq!(missing.json::<serde_json::Value>().await.unwrap(), serde_json::json!({"trace": {}, "metrics": {}}));
        let missing_v1 = http.get(format!("{base}/api/traces/{}", hex::encode(tid(99)))).send().await.unwrap();
        assert_eq!(missing_v1.status(), 404, "{label}: v1 answers 404");
    };

    check("live").await;
    assert_eq!(srv.node.store.live.traces(), 2);

    let store = srv.node.store.clone();
    wait_for("segment write", Duration::from_secs(10), async || store.live.traces() == 0 && !store.segments().is_empty()).await;
    check("segment").await;

    // A late span of trace A lands in a second segment; lookups merge both.
    let late = trace(tid(1), t0, &[span("back", 4, Some(1), "late")]);
    push_http(&http, &base, late).await;
    wait_for("second segment", Duration::from_secs(10), async || store.live.traces() == 0 && store.segments().len() >= 2).await;
    let v: serde_json::Value = http.get(format!("{base}/api/v2/traces/{}", hex::encode(tid(1)))).send().await.unwrap().json().await.unwrap();
    assert_eq!(span_ids_v2(&v).len(), 4, "late span merged");

    // Compaction of closed windows merges segments into one level-1 segment per window.
    compact(&store, now_ns() + 2 * 3600 * 1_000_000_000).await;
    assert!(store.segments().iter().all(|s| s.seg.meta.level >= 1), "all segments compacted");
    let v: serde_json::Value = http.get(format!("{base}/api/v2/traces/{}", hex::encode(tid(1)))).send().await.unwrap().json().await.unwrap();
    assert_eq!(span_ids_v2(&v).len(), 4, "after compaction");

    // Tag discovery reflects the stored attributes.
    let tags: serde_json::Value = http.get(format!("{base}/api/v2/search/tags")).send().await.unwrap().json().await.unwrap();
    let scope_tags = |name: &str| -> Vec<String> {
        tags["scopes"].as_array().unwrap().iter().find(|s| s["name"] == name).map(|s| s["tags"].as_array().unwrap().iter().map(|t| t.as_str().unwrap().to_string()).collect()).unwrap_or_default()
    };
    assert!(scope_tags("span").contains(&"correlation_id".to_string()));
    assert!(scope_tags("resource").contains(&"service.name".to_string()));
    let vals: serde_json::Value = http.get(format!("{base}/api/v2/search/tag/resource.service.name/values")).send().await.unwrap().json().await.unwrap();
    let mut svcs: Vec<&str> = vals["tagValues"].as_array().unwrap().iter().map(|v| v["value"].as_str().unwrap()).collect();
    svcs.sort();
    assert_eq!(svcs, ["back", "front"]);
    // Intrinsics have values too, and every list honours the limit; 0 means no limit.
    for (q, want) in [("event:name/values", vec!["ev"]), ("instrumentation:name/values", vec!["test"]), ("status/values?limit=1", vec!["error"]), ("resource.service.name/values?limit=0", vec!["back", "front"])] {
        let v: serde_json::Value = http.get(format!("{base}/api/v2/search/tag/{q}")).send().await.unwrap().json().await.unwrap();
        let got: Vec<&str> = v["tagValues"].as_array().unwrap().iter().map(|x| x["value"].as_str().unwrap()).collect();
        assert_eq!(got, want, "{q}");
    }
    // Tags of spans outside the requested window are left out.
    let t0s = t0 / 1_000_000_000;
    for (window, found) in [((t0s - 7200, t0s - 3600), false), ((t0s - 60, t0s + 60), true), ((t0s + 3600, t0s + 7200), false)] {
        let q = format!("start={}&end={}", window.0, window.1);
        let vals: serde_json::Value = http.get(format!("{base}/api/v2/search/tag/resource.service.name/values?{q}")).send().await.unwrap().json().await.unwrap();
        assert_eq!(!vals["tagValues"].as_array().unwrap().is_empty(), found, "values for {q}");
        let names: serde_json::Value = http.get(format!("{base}/api/search/tags?{q}")).send().await.unwrap().json().await.unwrap();
        assert_eq!(names["tagNames"].as_array().unwrap().iter().any(|t| t == "correlation_id"), found, "names for {q}");
    }

    // A restart keeps everything; a new push before shutdown survives through the final cut.
    push_http(&http, &base, trace(tid(3), t0, &[span("front", 20, None, "GET /c")])).await;
    srv.shutdown().await.unwrap();
    let srv = start(dir.path(), "n1", rubato::store::StoreConfig { search_threads: 4, ..test_store_config() }).await;
    let base = format!("http://{}", srv.http);
    for t in [1, 2, 3] {
        let v: serde_json::Value = http.get(format!("{base}/api/v2/traces/{}", hex::encode(tid(t)))).send().await.unwrap().json().await.unwrap();
        assert!(!span_ids_v2(&v).is_empty(), "trace {t} after restart");
    }
    // Five traces of 3.5 KiB in a cut of four parts make three segments of
    // two, two and one trace, and nothing is left unopened.
    let before = srv.node.store.segments().len();
    let mut big = span("front", 30, None, "big");
    big.attrs = vec![kv("payload", s(&"x".repeat(3500)))];
    let mut rs = Vec::new();
    for t in 10..15 {
        rs.extend(trace(tid(t), t0, std::slice::from_ref(&big)));
    }
    assert_eq!(push_http(&http, &base, rs).await.status(), 200);
    let store = srv.node.store.clone();
    wait_for("big cut", Duration::from_secs(10), async || store.live.traces() == 0).await;
    assert_eq!((store.segments().len() - before, store.unopened_segments()), (3, 0));
    srv.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejects_malformed_requests() {
    let dir = tempfile::tempdir().unwrap();
    let srv = start(dir.path(), "n1", test_store_config()).await;
    let base = format!("http://{}", srv.http);
    let http = reqwest::Client::new();
    let bad_otlp = http.post(format!("{base}/v1/traces")).header("content-type", "application/x-protobuf").body(vec![0xff, 0xff, 0xff]).send().await.unwrap();
    assert_eq!(bad_otlp.status(), 400);
    // An export to a path rubato does not serve is not acknowledged.
    for path in ["/v1/logs", "/otlp/v1/traces"] {
        let r = http.post(format!("{base}{path}")).header("content-type", "application/x-protobuf").body(vec![]).send().await.unwrap();
        assert_eq!(r.status(), 404, "{path}");
    }
    // So is an export whose resource header, copied into each of its 200
    // traces, would take 400 MB.
    let spans: Vec<SpanSpec> = (0..200).map(|i| span("svc", i + 1, None, "op")).collect();
    let mut rs: Vec<_> = (0..200u64).flat_map(|i| trace(tid(1000 + i), now_ns(), &spans[i as usize..=i as usize])).collect();
    let all: Vec<_> = rs.iter_mut().flat_map(|r| r.scope_spans.remove(0).spans).collect();
    let mut one = rs.remove(0);
    one.resource.as_mut().unwrap().attributes.push(kv("big", s(&"x".repeat(2 << 20))));
    one.scope_spans = vec![opentelemetry_proto::tonic::trace::v1::ScopeSpans { spans: all, ..Default::default() }];
    assert_eq!(push_http(&http, &base, vec![one]).await.status(), 400);
    // A span whose unknown fields nest too deeply to decode where the WAL
    // stores it, three messages down, is dropped rather than acknowledged
    // and lost at the next replay; one that still decodes there is stored.
    for (groups, stored) in [(98, false), (90, true)] {
        use prost::encoding::{WireType, encode_key, encode_varint};
        let field = |tag: u32, body: Vec<u8>| {
            let mut out = Vec::new();
            encode_key(tag, WireType::LengthDelimited, &mut out);
            encode_varint(body.len() as u64, &mut out);
            out.extend(body);
            out
        };
        let t = tid(2000 + groups);
        let mut raw = trace(t, now_ns(), &[span("svc", 1, None, "groups")]).remove(0).scope_spans.remove(0).spans.remove(0).encode_to_vec();
        (0..groups).for_each(|_| encode_key(99, WireType::StartGroup, &mut raw));
        (0..groups).for_each(|_| encode_key(99, WireType::EndGroup, &mut raw));
        let r = http.post(format!("{base}/v1/traces")).header("content-type", "application/x-protobuf").body(field(1, field(2, field(2, raw)))).send().await.unwrap();
        assert_eq!(r.status(), 200, "{groups} nested groups");
        let found = http.get(format!("{base}/api/traces/{}", hex::encode(t))).send().await.unwrap().status();
        assert_eq!(found == 200, stored, "{groups} nested groups readable");
    }
    for id in ["zz", "123456789012345678901234567890123"] {
        assert_eq!(http.get(format!("{base}/api/traces/{id}")).send().await.unwrap().status(), 400, "trace ID {id}");
    }
    // OTLP/JSON with hex IDs, as the OTLP spec defines it, is accepted.
    let json = serde_json::json!({"resourceSpans": [{"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "j"}}]},
        "scopeSpans": [{"spans": [{"traceId": "000000000000000000000000000000aa", "spanId": "00000000000000bb", "name": "json",
        "startTimeUnixNano": "1", "endTimeUnixNano": "2"}]}]}]});
    let r = http.post(format!("{base}/v1/traces")).json(&json).send().await.unwrap();
    assert_eq!(r.status(), 200);
    let v: serde_json::Value = http.get(format!("{base}/api/v2/traces/aa")).send().await.unwrap().json().await.unwrap();
    assert_eq!(v["trace"]["resourceSpans"][0]["scopeSpans"][0]["spans"][0]["name"], "json");
    // Non-finite doubles come back in the protobuf JSON mapping's strings.
    let mut nan = span("svc", 1, None, "nan");
    use opentelemetry_proto::tonic::common::v1::any_value::Value as V;
    nan.attrs = vec![kv("x", V::DoubleValue(f64::NAN)), kv("y", V::DoubleValue(f64::NEG_INFINITY))];
    push_http(&http, &base, trace(tid(6), now_ns(), &[nan])).await;
    let v: serde_json::Value = http.get(format!("{base}/api/v2/traces/{}", hex::encode(tid(6)))).send().await.unwrap().json().await.unwrap();
    let attrs = &v["trace"]["resourceSpans"][0]["scopeSpans"][0]["spans"][0]["attributes"];
    assert_eq!((&attrs[0]["value"]["doubleValue"], &attrs[1]["value"]["doubleValue"]), (&serde_json::json!("NaN"), &serde_json::json!("-Infinity")));
    let now = now_ns() / 1_000_000_000;
    let (start, end) = ((now - 600).to_string(), (now + 60).to_string());
    let m: serde_json::Value = query_range(&http, &base, &[("q", r#"{ name = "nan" } | sum_over_time(span.y)"#), ("start", &start), ("end", &end), ("step", "660s")]).await.json().await.unwrap();
    let values: Vec<&serde_json::Value> = m["series"][0]["samples"].as_array().unwrap().iter().map(|x| &x["value"]).collect();
    assert!(values.contains(&&serde_json::json!("-Infinity")), "{m}");
    // A span whose trace ID is not 16 bytes is rejected through OTLP partial success.
    let mut rs = trace(tid(5), now_ns(), &[span("svc", 1, None, "ok"), span("svc", 2, Some(1), "short id")]);
    rs[0].scope_spans[0].spans[1].trace_id = vec![1; 8];
    // So is a span with attribute values nested deeper than stored traces
    // can be decoded again.
    use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, KeyValueList, any_value::Value};
    let mut deep = AnyValue { value: Some(Value::StringValue("leaf".into())) };
    for _ in 0..32 {
        deep = AnyValue { value: Some(Value::KvlistValue(KeyValueList { values: vec![KeyValue { key: "k".into(), value: Some(deep), ..Default::default() }] })) };
    }
    let mut nested = trace(tid(5), now_ns(), &[span("svc", 3, Some(1), "deep")]).remove(0).scope_spans.remove(0).spans.remove(0);
    nested.attributes.push(KeyValue { key: "deep".into(), value: Some(deep), ..Default::default() });
    rs[0].scope_spans[0].spans.push(nested);
    let r = push_http(&http, &base, rs).await;
    assert_eq!(r.status(), 200);
    let resp = opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceResponse::decode(r.bytes().await.unwrap()).unwrap();
    assert_eq!(resp.partial_success.map(|p| p.rejected_spans), Some(2));
    // Search parameters Tempo refuses, and times that are not times.
    for q in ["limit=0", "spss=0", "spss=101", "minDuration=2s&maxDuration=1s", "end=NaN", "start=-1", "end=inf"] {
        assert_eq!(http.get(format!("{base}/api/search?{q}")).send().await.unwrap().status(), 400, "{q}");
    }
    for q in ["start=0&end=18446744073.999&step=1ns", "start=2020-01-01T00:-1:00Z&end=2020-01-01T01:00:00Z&step=1m"] {
        let r = http.get(format!("{base}/api/metrics/query_range?q=%7B%7D%20%7C%20count_over_time()&{q}")).send().await.unwrap();
        assert_eq!(r.status(), 400, "{q}");
    }
    srv.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn grpc_streaming_queries_on_the_http_port() {
    use rubato::tempopb::streaming_querier_client::StreamingQuerierClient;
    use rubato::tempopb::{SearchTagValuesRequest, SearchTagsRequest};
    let dir = tempfile::tempdir().unwrap();
    let srv = start(dir.path(), "n1", test_store_config()).await;
    let base = format!("http://{}", srv.http);
    let http = reqwest::Client::new();
    let mut sp = span("front", 1, None, "GET /a");
    sp.attrs = vec![kv("correlation_id", s("XY9"))];
    push_http(&http, &base, trace(tid(1), now_ns(), &[sp])).await;
    let store = srv.node.store.clone();
    wait_for("segment write", Duration::from_secs(10), async || !store.segments().is_empty()).await;

    let mut c = StreamingQuerierClient::connect(base.clone()).await.unwrap();
    let mut tags = c.search_tags_v2(SearchTagsRequest::default()).await.unwrap().into_inner();
    let first = tags.message().await.unwrap().unwrap();
    let span_scope = first.scopes.iter().find(|s| s.name == "span").unwrap();
    assert!(span_scope.tags.contains(&"correlation_id".to_string()));
    assert!(first.scopes.iter().any(|s| s.name == "intrinsic"));
    assert!(tags.message().await.unwrap().is_none(), "one message per call");

    let req = SearchTagValuesRequest { tag_name: "span.correlation_id".into(), ..Default::default() };
    let vals = c.search_tag_values_v2(req).await.unwrap().into_inner().message().await.unwrap().unwrap();
    assert_eq!(vals.tag_values.iter().map(|v| (v.r#type.as_str(), v.value.as_str())).collect::<Vec<_>>(), [("string", "XY9")]);
    // gRPC search has the HTTP API's spans-per-spanset limit.
    let req = rubato::tempopb::SearchRequest { query: "{ }".into(), spans_per_span_set: 101, ..Default::default() };
    assert_eq!(c.search(req).await.unwrap_err().code(), tonic::Code::InvalidArgument);
    // A trace whose root span has not arrived gets Tempo's placeholder, as in the HTTP search.
    push_http(&http, &base, trace(tid(2), now_ns(), &[span("back", 2, Some(1), "child")])).await;
    let req = rubato::tempopb::SearchRequest { query: r#"{ resource.service.name = "back" }"#.into(), ..Default::default() };
    let found = c.search(req).await.unwrap().into_inner().message().await.unwrap().unwrap();
    assert_eq!(found.traces.iter().map(|t| t.root_service_name.as_str()).collect::<Vec<_>>(), ["<root span not yet received>"]);

    // The HTTP API keeps working on the same port.
    assert_eq!(http.get(format!("{base}/api/echo")).send().await.unwrap().text().await.unwrap(), "echo");
    assert_eq!(http.get(format!("{base}/live")).send().await.unwrap().status(), 200);
    srv.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retention_expires_segments_and_deletes_their_files_after_the_grace_period() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_store_config();
    cfg.retention = Duration::from_secs(3600);
    cfg.delete_grace = Duration::from_secs(60);
    // No compaction window closes during the test, so only retention removes files.
    cfg.compaction.windows = vec![Duration::from_secs(30 * 86400)];
    let srv = start(dir.path(), "n1", cfg).await;
    let base = format!("http://{}", srv.http);
    let http = reqwest::Client::new();
    let old = now_ns() - 2 * 3600 * 1_000_000_000;
    let store = srv.node.store.clone();
    // Retention applies per segment, so the two traces go into separate segments.
    push_http(&http, &base, trace(tid(1), old, &[span("svc", 1, None, "old")])).await;
    wait_for("first segment", Duration::from_secs(10), async || store.live.traces() == 0).await;
    push_http(&http, &base, trace(tid(2), now_ns(), &[span("svc", 2, None, "new")])).await;
    wait_for("second segment", Duration::from_secs(10), async || store.live.traces() == 0).await;
    // A client clock ten years ahead.
    push_http(&http, &base, trace(tid(3), now_ns() + 10 * 365 * 86400 * 1_000_000_000, &[span("svc", 3, None, "future")])).await;
    wait_for("third segment", Duration::from_secs(10), async || store.live.traces() == 0).await;
    let data_files = |d: &std::path::Path| {
        std::fs::read_dir(d.join("nodes/n1/segments")).unwrap().filter(|e| e.as_ref().unwrap().path().extension().is_some_and(|x| x == "data")).count()
    };
    assert_eq!(data_files(dir.path()), 3);

    // The segment holding only the old trace is past retention; it stays on disk during the grace period.
    let now = now_ns();
    compact(&store, now).await;
    let get = async |t| http.get(format!("{base}/api/traces/{}", hex::encode(tid(t)))).send().await.unwrap().status();
    assert_eq!(get(1).await, 404, "expired trace");
    assert_eq!(get(2).await, 200, "recent trace");
    assert_eq!(get(3).await, 200, "future-dated trace");
    assert_eq!(data_files(dir.path()), 3, "files kept during grace");
    compact(&store, now + 61 * 1_000_000_000).await;
    assert_eq!(data_files(dir.path()), 2, "expired files deleted after grace");
    assert_eq!(get(2).await, 200, "recent trace survives");
    // Retention counts from the segment's creation when its spans claim a later time.
    compact(&store, now + 2 * 3600 * 1_000_000_000).await;
    assert_eq!(get(3).await, 404, "future-dated trace expires with its segment");
    push_http(&http, &base, trace(tid(4), now_ns(), &[span("svc", 4, None, "kept")])).await;
    wait_for("fourth segment", Duration::from_secs(10), async || store.live.traces() == 0).await;
    srv.shutdown().await.unwrap();

    // A catalogued segment whose files were removed by hand is dropped from
    // the catalog instead of staying unopened.
    for e in std::fs::read_dir(dir.path().join("nodes/n1/segments")).unwrap() {
        std::fs::remove_file(e.unwrap().path()).unwrap();
    }
    let srv = start(dir.path(), "n1", test_store_config()).await;
    let store = srv.node.store.clone();
    assert_eq!(store.unopened_segments(), 1);
    wait_for("unopened resolved", Duration::from_secs(5), async || store.unopened_segments() == 0).await;
    srv.shutdown().await.unwrap();
}

/// Acknowledged spans survive a crash after a restart that wrote nothing,
/// including a push over 2 MB and both halves of a Zipkin-style shared span.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crash_after_an_empty_restart_keeps_acknowledged_spans() {
    let dir = tempfile::tempdir().unwrap();
    let http = reqwest::Client::new();
    // The first start leaves a WAL file without records; the second reuses its name.
    start(dir.path(), "n1", test_store_config()).await.crash().await;
    let srv = start(dir.path(), "n1", test_store_config()).await;
    let base = format!("http://{}", srv.http);

    let mut big = span("svc", 1, None, "big");
    big.attrs = vec![kv("payload", s(&"x".repeat(3 << 20)))];
    assert_eq!(push_http(&http, &base, trace(tid(1), now_ns(), &[big])).await.status(), 200, "3 MB push");
    let store = srv.node.store.clone();
    wait_for("cut", Duration::from_secs(10), async || store.live.traces() == 0).await;

    // One span ID reported by the client (kind 3) and the server (kind 2).
    let mut shared = trace(tid(2), now_ns(), &[span("front", 7, None, "call")]);
    let mut client_half = shared[0].scope_spans[0].spans[0].clone();
    client_half.kind = 3;
    shared[0].scope_spans[0].spans.push(client_half);
    assert_eq!(push_http(&http, &base, shared).await.status(), 200);
    srv.crash().await;

    let srv = start(dir.path(), "n1", test_store_config()).await;
    let base = format!("http://{}", srv.http);
    let get = async |t| -> serde_json::Value { http.get(format!("{base}/api/v2/traces/{}", hex::encode(tid(t)))).send().await.unwrap().json().await.unwrap() };
    assert_eq!(span_ids_v2(&get(1).await).len(), 1, "trace written before the cut");
    let kinds: Vec<String> = get(2).await["trace"]["resourceSpans"][0]["scopeSpans"][0]["spans"]
        .as_array()
        .expect("trace pushed after the cut survives the crash")
        .iter()
        .map(|sp| sp["kind"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(kinds.len(), 2, "both halves of the shared span: {kinds:?}");
    srv.shutdown().await.unwrap();
}

/// A tee copies each accepted export once, gzipped and marked, sends a
/// copy the target refused with 429 again, and empties its queue before a
/// shutdown ends; a tee whose target does not answer drops copies past its
/// queue's bytes without holding up pushes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tee_copies_each_export_once_and_retries_refused_copies() {
    use std::sync::atomic::Ordering::Relaxed;
    let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (addr, stub) = otlp_stub().await;
    stub.refuse.store(2, Relaxed);
    let srv = rubato::start(rubato::ServerConfig { tee: tee_to(addr, 1 << 20), ..server_config(d1.path(), "tee", test_store_config(), None) }).await.unwrap();
    let (http, base) = (reqwest::Client::new(), format!("http://{}", srv.http));
    push_http(&http, &base, trace(tid(5), now_ns(), &[span("svc", 1, None, "x")])).await;
    wait_for("the copy after two refusals", Duration::from_secs(10), async || stub.traces() == [tid(5)]).await;
    let stats = srv.node.tee.as_ref().unwrap().stats.clone();
    assert_eq!((stats.sent.load(Relaxed), stats.retries.load(Relaxed), stub.requests.load(Relaxed), stub.unmarked.load(Relaxed)), (1, 2, 3, 0));
    let r = http.get(format!("{base}/api/v2/traces/{}", hex::encode(tid(5)))).send().await.unwrap();
    assert_eq!(span_ids_v2(&r.json().await.unwrap()).len(), 1, "the trace is stored here too");
    // Copies still in flight when the shutdown starts are sent before it ends.
    stub.delay_ms.store(300, Relaxed);
    for t in 6..=10 {
        push_http(&http, &base, trace(tid(t), now_ns(), &[span("svc", t, None, "x")])).await;
    }
    srv.shutdown().await.unwrap();
    assert_eq!(stub.traces().into_iter().collect::<std::collections::BTreeSet<_>>(), (5..=10).map(tid).collect(), "every export reached the target once");
    assert_eq!(stub.accepted.lock().len(), 6);
    let metrics = rubato::start(rubato::ServerConfig { tee: tee_to(addr, 1 << 20), ..server_config(d1.path(), "tee", test_store_config(), None) }).await.unwrap();
    let text = http.get(format!("http://{}/metrics", metrics.http)).send().await.unwrap().text().await.unwrap();
    for m in ["rubato_tee_sent_total", "rubato_tee_sent_bytes_total", "rubato_tee_retries_total", "rubato_tee_looped_total", "rubato_tee_queue_bytes"] {
        assert!(text.lines().any(|l| l.starts_with(m)), "{m} is not exported");
    }
    metrics.shutdown().await.unwrap();

    // A target that does not answer: pushes are acknowledged at once, and
    // the queue holds at most its bytes.
    let dead: std::net::SocketAddr = format!("127.0.0.1:{}", free_port()).parse().unwrap();
    let srv = rubato::start(rubato::ServerConfig { tee: tee_to(dead, 4096), ..server_config(d2.path(), "tee", test_store_config(), None) }).await.unwrap();
    let base = format!("http://{}", srv.http);
    let stats = srv.node.tee.as_ref().unwrap().stats.clone();
    for t in 20..60 {
        let started = std::time::Instant::now();
        push_http(&http, &base, trace(tid(t), now_ns(), &[span("svc", t, None, &"x".repeat(200))])).await;
        assert!(started.elapsed() < Duration::from_secs(1), "a push waited {:?} for the tee", started.elapsed());
        assert!(stats.queued_bytes.load(Relaxed) <= 4096);
    }
    assert!(stats.dropped.load(Relaxed) > 0, "no copy was dropped");
    srv.crash().await;
}

/// A tee whose URL leads back to rubato itself stores the copy without
/// copying it again, so an export does not circle.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tee_that_leads_back_to_rubato_copies_each_export_once() {
    use std::sync::atomic::Ordering::Relaxed;
    let d = tempfile::tempdir().unwrap();
    let port = free_port();
    let me: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let srv = rubato::start(rubato::ServerConfig { http: me, tee: tee_to(me, 1 << 20), ..server_config(d.path(), "loop", test_store_config(), None) }).await.unwrap();
    let http = reqwest::Client::new();
    push_http(&http, &format!("http://{me}"), trace(tid(7), now_ns(), &[span("svc", 1, None, "x")])).await;
    let stats = srv.node.tee.as_ref().unwrap().stats.clone();
    wait_for("the copy back", Duration::from_secs(10), async || stats.looped.load(Relaxed) == 1).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!((stats.sent.load(Relaxed), stats.looped.load(Relaxed)), (1, 1), "the copy was copied again");
    let r = http.get(format!("http://{me}/api/v2/traces/{}", hex::encode(tid(7)))).send().await.unwrap();
    assert_eq!(r.status(), 200);
    srv.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn high_cardinality_tags_are_listed_without_values() {
    let dir = tempfile::tempdir().unwrap();
    let srv = start(dir.path(), "n1", test_store_config()).await;
    let base = format!("http://{}", srv.http);
    let http = reqwest::Client::new();
    let spans: Vec<SpanSpec> = (0..150u64)
        .map(|i| {
            let mut sp = span("svc", i + 1, None, "op");
            sp.attrs = vec![kv("request_id", s(&format!("r{i}"))), kv("region", s(if i % 2 == 0 { "eu" } else { "us" })), kv("blob", s(&"x".repeat(500)))];
            sp
        })
        .collect();
    push_http(&http, &base, trace(tid(1), now_ns(), &spans)).await;
    let store = srv.node.store.clone();
    wait_for("segment write", Duration::from_secs(10), async || !store.segments().is_empty()).await;
    let values = async |k: &str| -> Vec<String> {
        let v: serde_json::Value = http.get(format!("{base}/api/v2/search/tag/span.{k}/values")).send().await.unwrap().json().await.unwrap();
        v["tagValues"].as_array().unwrap().iter().map(|x| x["value"].as_str().unwrap().to_string()).collect()
    };
    assert_eq!(values("region").await, ["eu", "us"]);
    assert!(values("request_id").await.is_empty(), "150 distinct values exceed the per-segment cap");
    assert!(values("blob").await.is_empty(), "long values are not kept");
    let tags: serde_json::Value = http.get(format!("{base}/api/search/tags")).send().await.unwrap().json().await.unwrap();
    // v1 lists span, resource and event attribute names, as Tempo does.
    for k in ["region", "request_id", "blob", "service.name", "result"] {
        assert!(tags["tagNames"].as_array().unwrap().iter().any(|t| t == k), "{k} listed");
    }
    srv.shutdown().await.unwrap();
}

/// `--index-attribute` replaces the indexed keys: in a segment, an exact search
/// on a listed key visits only the matching trace, and a key left off the
/// list, even a default one, is still found by a scan. An empty key stops the
/// process at startup.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_index_attribute_flag_chooses_the_indexed_keys() {
    let dir = tempfile::tempdir().unwrap();
    let http = reqwest::Client::new();
    let (addr, grpc) = (format!("127.0.0.1:{}", free_port()), format!("127.0.0.1:{}", free_port()));
    let args = ["--data", dir.path().to_str().unwrap(), "--node", "n1", "--http", &addr, "--grpc", &grpc, "--idle-secs", "1"];
    let mut bad = spawn_rubato("error", &[&args[..], &["--index-attribute", " "]].concat());
    assert!(!bad.wait_exit(Duration::from_secs(10)).await.success(), "an empty key was accepted");
    let _srv = spawn_rubato("warn", &[&args[..], &["--index-attribute", "order_id"]].concat());
    let base = format!("http://{addr}");
    wait_for("ready", Duration::from_secs(20), async || http.get(format!("{base}/ready")).send().await.is_ok_and(|r| r.status() == 200)).await;
    for t in 0..40u64 {
        let mut sp = span("svc", t + 1, None, "op");
        sp.attrs = vec![kv("order_id", s(&format!("o{t}"))), kv("user_id", s(&format!("u{t}")))];
        assert_eq!(push_http(&http, &base, trace(tid(t), now_ns(), &[sp])).await.status(), 200);
    }
    let one = std::collections::BTreeSet::from([rubato::tempo_json::trace_id_hex(&tid(7))]);
    let visited = |r: &Search| r.body["metrics"]["inspectedTraces"].as_u64().unwrap();
    // A live trace is visited by every search; once all are in a segment, the index answers.
    wait_for("an indexed answer", Duration::from_secs(30), async || visited(&search(&http, &base, r#"{ span.order_id = "o7" }"#, 20).await) == 1).await;
    assert_eq!(search(&http, &base, r#"{ span.order_id = "o7" }"#, 20).await.ids, one);
    let scanned = search(&http, &base, r#"{ span.user_id = "u7" }"#, 20).await;
    assert_eq!(scanned.ids, one);
    assert!(visited(&scanned) >= 40, "user_id is off the list, yet the search visited {} traces", visited(&scanned));
}

/// While live data is over twice its limit, a push is refused with 503 so the
/// client retries; once a cut brings it down, pushes are accepted again, and
/// every acknowledged span stays readable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pushes_are_refused_while_live_data_is_over_twice_its_limit() {
    let dir = tempfile::tempdir().unwrap();
    // Only the size limit triggers cuts, at most every 100 ms.
    let cfg = rubato::store::StoreConfig {
        idle: Duration::from_secs(3600),
        max_age: Duration::from_secs(3600),
        cut_interval: Duration::from_secs(3600),
        max_live_bytes: 20_000,
        ..test_store_config()
    };
    let r = start(dir.path(), "n1", cfg).await;
    let base = format!("http://{}", r.http);
    let http = reqwest::Client::new();
    let mut acked = std::collections::BTreeMap::new();
    let (mut refused, mut accepted_after) = (0, 0);
    for t in 0..400u64 {
        let specs: Vec<SpanSpec> = (0..40).map(|i| span("svc", t * 100 + i, (i > 0).then_some(t * 100), "op")).collect();
        match push_http(&http, &base, trace(tid(t), now_ns(), &specs)).await.status().as_u16() {
            200 => {
                acked.insert(t, specs.iter().map(|s| s.id).collect::<std::collections::BTreeSet<u64>>());
                if refused > 0 {
                    accepted_after += 1;
                }
            }
            503 => refused += 1,
            s => panic!("push {t} answered {s}"),
        }
        if accepted_after >= 5 {
            break;
        }
        if refused > 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    assert!(refused > 0, "no push was refused");
    assert!(accepted_after >= 5, "pushes were not accepted again after the cut");
    let metrics = http.get(format!("{base}/metrics")).send().await.unwrap().text().await.unwrap();
    assert!(metrics.lines().any(|l| l.starts_with("rubato_pushes_refused_total") && !l.ends_with(" 0")), "{metrics}");
    verify_acked(&http, &base, &acked, "after refusals").await;
}

/// A segment that cannot be read fails only its own merge: compaction of
/// other groups and the deletion of compacted inputs go on, also when each
/// pass may merge only one group.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_damaged_segment_does_not_stop_compaction_or_deletion() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = test_store_config();
    cfg.delete_grace = Duration::from_secs(60);
    cfg.compaction.pass_bytes = 1;
    let srv = start(dir.path(), "n1", cfg).await;
    let base = format!("http://{}", srv.http);
    let http = reqwest::Client::new();
    let store = srv.node.store.clone();
    let segs = dir.path().join("nodes/n1/segments");
    let data_files = || -> Vec<std::path::PathBuf> {
        let mut v: Vec<_> = std::fs::read_dir(&segs).unwrap().map(|e| e.unwrap().path()).filter(|p| p.extension().is_some_and(|x| x == "data")).collect();
        v.sort();
        v
    };
    for t in 1..3 {
        push_http(&http, &base, trace(tid(t), now_ns(), &[span("svc", t, None, "op")])).await;
        wait_for("segment", Duration::from_secs(10), async || store.live.traces() == 0).await;
    }
    let first_two = data_files();
    assert_eq!(first_two.len(), 2);
    // The two level-0 segments merge into one; their files wait out the grace period.
    let now = now_ns();
    compact(&store, now + 600 * 1_000_000_000).await;
    // A third segment is damaged.
    push_http(&http, &base, trace(tid(3), now_ns(), &[span("svc", 3, None, "op")])).await;
    wait_for("third segment", Duration::from_secs(10), async || store.live.traces() == 0).await;
    let third = data_files().into_iter().find(|p| !first_two.contains(p) && p.file_name().unwrap().to_str().unwrap().contains("-l0-")).unwrap();
    let len = std::fs::metadata(&third).unwrap().len();
    std::fs::OpenOptions::new().write(true).open(&third).unwrap().set_len(len / 2).unwrap();
    let s = store.clone();
    let r = tokio::task::spawn_blocking(move || s.compact_and_expire(now + 7200 * 1_000_000_000)).await.unwrap();
    assert!(r.unwrap_err().to_string().contains("merging segments"), "the damaged group's merge fails");
    assert!(first_two.iter().all(|p| !p.exists()), "compacted inputs are deleted after the grace period");
    assert!(data_files().iter().any(|p| p.file_name().unwrap().to_str().unwrap().contains("-l2-")), "the group after the damaged one merges");
    srv.shutdown().await.unwrap();
}

/// A push admitted before shutdown is written before shutdown returns: its
/// trace is in a segment, not live after the final cut.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_waits_for_admitted_pushes() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let dir = tempfile::tempdir().unwrap();
    // The WAL thread pauses in its first check before a write until released.
    let (paused, release) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
    let gate: rubato::wal::Gate = {
        let (paused, release) = (paused.clone(), release.clone());
        Arc::new(move |full| {
            if !full && std::thread::current().name() == Some("wal") {
                paused.store(true, Ordering::SeqCst);
                while !release.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            true
        })
    };
    let store = rubato::store::Store::open_gated(rubato::store::StoreConfig { dir: dir.path().into(), idle: Duration::from_secs(3600), ..test_store_config() }, Some(gate)).unwrap();
    let rs = trace(tid(1), now_ns(), &[span("svc", 1, None, "op")]);
    let push = tokio::spawn({
        let store = store.clone();
        async move { store.push(vec![rubato::otlp::SplitTrace::from_fragment(tid(1), rs)]).await }
    });
    wait_for("append at the gate", Duration::from_secs(5), async || paused.load(Ordering::SeqCst)).await;
    let shutdown = tokio::task::spawn_blocking({
        let store = store.clone();
        move || store.shutdown()
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    release.store(true, Ordering::SeqCst);
    shutdown.await.unwrap().unwrap();
    push.await.unwrap().unwrap();
    assert_eq!((store.live.traces(), store.find_trace(&tid(1)).unwrap().is_some()), (0, true));
}

/// A data directory whose name holds URI delimiters works: segments open
/// through SQLite file URIs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn data_directory_names_with_uri_delimiters() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("a?b#c%d");
    let srv = start(&data, "n1", test_store_config()).await;
    let base = format!("http://{}", srv.http);
    let http = reqwest::Client::new();
    push_http(&http, &base, trace(tid(1), now_ns(), &[span("svc", 1, None, "op")])).await;
    let store = srv.node.store.clone();
    wait_for("segment write", Duration::from_secs(10), async || store.live.traces() == 0 && !store.segments().is_empty()).await;
    assert!(store.find_trace(&tid(1)).unwrap().is_some());
    assert_eq!(store.unopened_segments(), 0);
    srv.shutdown().await.unwrap();
}

/// A commit gate and its countdown: with the countdown set to n, the nth
/// check that reads files fails; at 0 every check passes.
fn countdown_gate() -> (Arc<std::sync::atomic::AtomicU64>, rubato::wal::Gate) {
    use std::sync::atomic::Ordering::SeqCst;
    let countdown = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let c = countdown.clone();
    (countdown, Arc::new(move |full| !full || c.try_update(SeqCst, SeqCst, |n| n.checked_sub(1)) != Ok(1)))
}

/// Segments left by interrupted merges and cuts are served once: a second
/// merge of the same inputs, a merge of a merge, an input that opens after its merge did, a
/// cut segment whose traces the WAL replays after a catalog rebuild, a
/// merge whose inputs are gone that a catalog rebuild could not read, a cut
/// segment whose trace received more spans after the cut, and a cut segment
/// and a merge whose commits the lease check refused. A segment whose ID lies ahead of the
/// wall clock does not hold up the compaction of later cuts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn segments_of_interrupted_writes_are_served_once() {
    use rubato::segment::{SegmentMeta, SegmentWriter};
    use rubato::store::{Store, StoreConfig};
    use std::os::unix::fs::PermissionsExt;
    let cfg = |dir: &std::path::Path| StoreConfig { dir: dir.into(), scratch_dir: dir.into(), idle: Duration::from_secs(3600), ..test_store_config() };
    let write = |dir: &std::path::Path, n: u64, replaces: &[&SegmentMeta], traces: &[u64]| -> SegmentMeta {
        let level = (!replaces.is_empty()) as i64;
        let sdir = dir.join("segments");
        std::fs::create_dir_all(&sdir).unwrap();
        let mut w = SegmentWriter::create(&sdir, dir, &format!("{n:020}-l{level}-00000001"), level, now_ns(), &Default::default(), false).unwrap();
        w.set_replaces(replaces);
        for t in traces {
            w.push(tid(*t), &trace(tid(*t), now_ns(), &[span("svc", *t, None, "op")])).unwrap();
        }
        w.finish().unwrap().0
    };
    // A and B, in a catalog that knows them, and merges of both it does not know.
    let inputs = |dir: &std::path::Path| {
        let (a, b) = (write(dir, 1, &[], &[1]), write(dir, 2, &[], &[2]));
        let mut cat = rubato::catalog::Catalog::open(&dir.join("catalog.db"), None).unwrap();
        cat.commit_segments(&[(a.clone(), Default::default()), (b.clone(), Default::default())], &[], now_ns()).unwrap();
        (a, b)
    };
    let served = |store: &Store, t: u64| store.segments().iter().filter(|s| s.seg.trace_ids().unwrap().contains(&tid(t))).count();
    let push1 = async |store: &Store, t: u64, s: u64| store.push(vec![rubato::otlp::SplitTrace::from_fragment(tid(t), trace(tid(t), now_ns(), &[span("svc", s, None, "op")]))]).await.unwrap();
    // As a crash leaves the store, once its background work let go of its files.
    let close = async |store: Arc<Store>| {
        store.halt();
        drop(store);
        tokio::time::sleep(Duration::from_millis(300)).await;
    };

    // Two merges of A and B whose commits failed: the first is committed, the second superseded.
    let d1 = tempfile::tempdir().unwrap();
    let (a, b) = inputs(d1.path());
    write(d1.path(), 3, &[&a, &b], &[1, 2]);
    write(d1.path(), 4, &[&a, &b], &[1, 2]);
    let store = Store::open_gated(cfg(d1.path()), None).unwrap();
    assert_eq!((served(&store, 1), served(&store, 2), store.segments().len()), (1, 1, 1), "two merges of the same inputs");
    store.halt();

    // A merge M and a merge L of M, as a former holder left them in a
    // catalog that was moved aside: L is served, M is not.
    let d2 = tempfile::tempdir().unwrap();
    let (a, b) = inputs(d2.path());
    let m = write(d2.path(), 3, &[&a, &b], &[1, 2]);
    let l = write(d2.path(), 4, &[&m], &[1, 2]);
    let store = Store::open_gated(cfg(d2.path()), None).unwrap();
    let ids: Vec<String> = store.segments().iter().map(|s| s.seg.meta.id.clone()).collect();
    assert_eq!((served(&store, 1), served(&store, 2), ids), (1, 1, vec![l.id.clone()]), "a merge of a merge");
    store.halt();

    // A and its merge M cannot be read at startup; M opens first, then A.
    let d3 = tempfile::tempdir().unwrap();
    let (a, b) = inputs(d3.path());
    let m = write(d3.path(), 3, &[&a, &b], &[1, 2]);
    let sdir = d3.path().join("segments");
    let mode = |id: &str, m: u32| std::fs::set_permissions(rubato::segment::index_path(&sdir, id), std::fs::Permissions::from_mode(m)).unwrap();
    mode(&a.id, 0o000);
    mode(&m.id, 0o000);
    let store = Store::open_gated(cfg(d3.path()), None).unwrap();
    assert_eq!(store.unopened_segments(), 2);
    mode(&m.id, 0o644);
    wait_for("the merge opens", Duration::from_secs(10), async || store.segments().iter().any(|s| s.seg.meta.id == m.id)).await;
    mode(&a.id, 0o644);
    wait_for("nothing left to open", Duration::from_secs(10), async || store.unopened_segments() == 0).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!((served(&store, 1), served(&store, 2)), (1, 1), "an input that opens after its merge");
    store.halt();

    // A cut segment written before a crash, with its traces still in the WAL,
    // and a catalog lost with it.
    let d4 = tempfile::tempdir().unwrap();
    let store = Store::open_gated(cfg(d4.path()), None).unwrap();
    push1(&store, 5, 5).await;
    write(d4.path(), 9, &[], &[5]);
    close(store).await;
    lose_catalog(d4.path());
    let store = Store::open_gated(cfg(d4.path()), None).unwrap();
    cut(&store).await;
    assert_eq!(served(&store, 5), 1, "a cut segment after a catalog rebuild");
    store.halt();

    // A merge whose inputs were deleted after their grace period, and a
    // catalog lost with it, which is rebuilt while the merge cannot be read.
    let d5 = tempfile::tempdir().unwrap();
    let (a, b) = (write(d5.path(), 1, &[], &[6]), write(d5.path(), 2, &[], &[7]));
    let m = write(d5.path(), 3, &[&a, &b], &[6, 7]);
    let sdir = d5.path().join("segments");
    for id in [&a.id, &b.id] {
        std::fs::remove_file(rubato::segment::index_path(&sdir, id)).unwrap();
        std::fs::remove_file(rubato::segment::data_path(&sdir, id)).unwrap();
    }
    let set = |mode: u32| std::fs::set_permissions(rubato::segment::index_path(&sdir, &m.id), std::fs::Permissions::from_mode(mode)).unwrap();
    set(0o000);
    let store = Store::open_gated(cfg(d5.path()), None).unwrap();
    assert_eq!(store.unopened_segments(), 1);
    set(0o644);
    wait_for("the merge opens", Duration::from_secs(10), async || store.unopened_segments() == 0).await;
    assert_eq!((served(&store, 6), served(&store, 7)), (1, 1), "a merge whose inputs are gone, after a rebuild skipped it");
    close(store).await;
    let store = Store::open_gated(cfg(d5.path()), None).unwrap();
    assert_eq!((served(&store, 6), served(&store, 7)), (1, 1), "the same merge after a restart");
    store.halt();

    // A trace cut into a segment, then given more spans that only the WAL
    // holds, and a catalog lost with them: the WAL holds the trace, but not
    // the spans of the cut.
    let d6 = tempfile::tempdir().unwrap();
    let store = Store::open_gated(cfg(d6.path()), None).unwrap();
    push1(&store, 8, 81).await;
    cut(&store).await;
    push1(&store, 8, 82).await;
    close(store).await;
    lose_catalog(d6.path());
    let store = Store::open_gated(cfg(d6.path()), None).unwrap();
    let frag = store.find_trace(&tid(8)).unwrap().expect("trace 8");
    let mut ids: Vec<u64> = frag.iter().flat_map(|rs| &rs.scope_spans).flat_map(|ss| &ss.spans).map(|sp| u64::from_be_bytes(sp.span_id[..].try_into().unwrap())).collect();
    ids.sort();
    assert_eq!(ids, [81, 82], "spans of a cut segment whose trace the WAL holds after a catalog rebuild");
    store.halt();

    // A cut whose lease check passes before it writes its segment and fails
    // for a moment after; the next cut writes the trace again and lets the
    // WAL drop it, so a later opening would commit the first copy too.
    let d7 = tempfile::tempdir().unwrap();
    let (countdown, gate) = countdown_gate();
    let store = Store::open_gated(cfg(d7.path()), Some(gate)).unwrap();
    push1(&store, 9, 9).await;
    countdown.store(2, std::sync::atomic::Ordering::SeqCst);
    let s = store.clone();
    assert!(tokio::task::spawn_blocking(move || s.cut(true)).await.unwrap().is_err(), "the cut that lost its check");
    cut(&store).await;
    close(store).await;
    let store = Store::open_gated(cfg(d7.path()), None).unwrap();
    assert_eq!(served(&store, 9), 1, "a cut segment whose commit was refused");
    store.halt();

    // A merge whose lease check fails for a moment after it wrote its
    // output; the next pass merges the same inputs again, and a catalog lost
    // after it is rebuilt from the files on disk.
    let d8 = tempfile::tempdir().unwrap();
    let (countdown, gate) = countdown_gate();
    let store = Store::open_gated(cfg(d8.path()), Some(gate)).unwrap();
    for t in 21..23 {
        push1(&store, t, t).await;
        cut(&store).await;
    }
    let later = now_ns() + 2 * 3600 * 1_000_000_000;
    countdown.store(2, std::sync::atomic::Ordering::SeqCst);
    let s = store.clone();
    let _ = tokio::task::spawn_blocking(move || s.compact_and_expire(later)).await.unwrap();
    assert!(store.segments().iter().all(|s| s.seg.meta.level == 0), "the merge whose check failed was not committed");
    for _ in 0..2 {
        cut(&store).await;
        compact(&store, later).await;
    }
    close(store).await;
    lose_catalog(d8.path());
    let store = Store::open_gated(cfg(d8.path()), None).unwrap();
    assert_eq!((served(&store, 21), served(&store, 22)), (1, 1), "a merge whose commit was refused, after a catalog rebuild");
    store.halt();

    // A segment written while the wall clock was a day ahead holds up
    // neither the creation times of later cuts nor their compaction.
    let d9 = tempfile::tempdir().unwrap();
    let ahead = now_ns() + 24 * 3600 * 1_000_000_000;
    let early = write(d9.path(), ahead, &[], &[10]);
    let mut cat = rubato::catalog::Catalog::open(&d9.path().join("catalog.db"), None).unwrap();
    cat.commit_segments(&[(early, Default::default())], &[], now_ns()).unwrap();
    drop(cat);
    let store = Store::open_gated(cfg(d9.path()), None).unwrap();
    for t in 11..14 {
        push1(&store, t, t).await;
        cut(&store).await;
    }
    compact(&store, now_ns() + 2 * 3600 * 1_000_000_000).await;
    let level = |t: u64| store.segments().iter().find(|s| s.seg.trace_ids().unwrap().contains(&tid(t))).unwrap().seg.meta.level;
    assert!((11..14).all(|t| level(t) > 0), "later cuts were merged");
    store.halt();
}
