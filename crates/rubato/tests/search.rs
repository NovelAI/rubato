//! Search and metrics queries return the same traces whether the data is live,
//! in level-0 segments, or compacted, and use indexes to read less data.

mod common;

use std::collections::BTreeSet;
use std::time::Duration;

use common::*;
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use opentelemetry_proto::tonic::common::v1::{AnyValue, ArrayValue};

/// Builds the test data set: per trace index `t`, starting `t` ms apart,
/// - a front span of media-api with `correlation_id` `C<t>` and `user_id` `u<t%5>`,
///   which is an array `[u<t%5>, alt]` for every tenth trace;
/// - an image or text generation child span, failing for every fourth trace,
///   with `http.status_code` 200 or 500;
/// - for every third trace, backend and payments spans (payments failing for every sixth);
/// - a slow DB span of 3 s for every seventh trace.
fn dataset(base_ns: u64) -> Vec<(u64, Vec<opentelemetry_proto::tonic::trace::v1::ResourceSpans>)> {
    (0..60u64)
        .map(|t| {
            let id = |n: u64| t * 100 + n;
            let mut front = span("media-api-prod-us-east", id(1), None, "POST /ai/generate");
            let user = if t % 10 == 9 {
                Value::ArrayValue(ArrayValue { values: vec![AnyValue { value: Some(s(&format!("u{}", t % 5))) }, AnyValue { value: Some(s("alt")) }] })
            } else {
                s(&format!("u{}", t % 5))
            };
            front.attrs = vec![kv("correlation_id", s(&format!("C{t}"))), kv("user_id", user)];
            let mut gen_span = span("media-api-prod-us-east", id(2), Some(id(1)), if t % 2 == 0 { "Generate Image" } else { "Generate Text" });
            gen_span.error = t % 4 == 0;
            gen_span.attrs = vec![kv("http.status_code", Value::IntValue(if gen_span.error { 500 } else { 200 }))];
            let mut spans = vec![front, gen_span];
            if t % 3 == 0 {
                spans.push(span("backend-prod-us-east", id(3), Some(id(1)), "backend"));
                let mut pay = span("payments-prod-us-east", id(4), Some(id(3)), "charge");
                pay.error = t % 6 == 0;
                spans.push(pay);
            }
            if t % 7 == 0 {
                let mut db = span("media-api-prod-us-east", id(5), Some(id(2)), "SELECT 1");
                db.dur_ms = 3000;
                spans.push(db);
            }
            (t, trace(tid(t), base_ns + t * 1_000_000, &spans))
        })
        .collect()
}

/// Unix seconds as `YYYY-MM-DDTHH:MM:SSZ`.
fn rfc3339(secs: u64) -> String {
    let (days, rem) = ((secs / 86400) as i64, secs % 86400);
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let (era, doe) = (z.div_euclid(146_097), z.rem_euclid(146_097));
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let (d, m) = (doy - (153 * mp + 2) / 5 + 1, if mp < 10 { mp + 3 } else { mp - 9 });
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z", rem / 3600, rem / 60 % 60, rem % 60)
}

fn expected(pred: impl Fn(u64) -> bool) -> BTreeSet<String> {
    (0..60).filter(|t| pred(*t)).map(|t| rubato::tempo_json::trace_id_hex(&tid(t))).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn search_results_agree_across_live_segments_and_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = idle_config();
    cfg.index.block_target_bytes = 2048; // many small blocks, so pruning is visible
    let srv = start(dir.path(), "n1", cfg).await;
    let base = format!("http://{}", srv.http);
    let http = reqwest::Client::new();
    for (_, rs) in dataset(now_ns() - 60 * 1_000_000_000) {
        assert_eq!(push_http(&http, &base, rs).await.status(), 200);
    }

    let cases: Vec<(&str, BTreeSet<String>)> = vec![
        (r#"{ span.correlation_id = "C17" } | select(span."user_id")"#, expected(|t| t == 17)),
        (r#"{ .correlation_id = "C17" }"#, expected(|t| t == 17)),
        (r#"{ span.user_id = "u3" }"#, expected(|t| t % 5 == 3)),
        (r#"{ span.user_id = "alt" }"#, expected(|t| t % 10 == 9)),
        (
            r#"{resource.service.name="media-api-prod-us-east" && name="Generate Text" && status!=error && span.http.status_code=200}"#,
            expected(|t| t % 2 == 1 && t % 4 != 0),
        ),
        (r#"{resource.service.name="media-api-prod-us-east" && name="Generate Image" && status=error}"#, expected(|t| t % 4 == 0)),
        (
            r#"{resource.service.name="backend-prod-us-east"} && {resource.service.name="payments-prod-us-east"} && { status = error }"#,
            expected(|t| t % 6 == 0),
        ),
        (r#"{ name = "POST /ai/generate" } >> { name = "SELECT 1" }"#, expected(|t| t % 7 == 0)),
        (r#"{ duration > 2s }"#, expected(|t| t % 7 == 0)),
        (r#"{ span.http.status_code >= 500 }"#, expected(|t| t % 4 == 0)),
        (r#"{ name = "charge" } | count() > 0"#, expected(|t| t % 3 == 0)),
        (r#"{ span.correlation_id = "nope" }"#, expected(|_| false)),
    ];

    for stage in ["live", "segments", "compacted"] {
        match stage {
            "segments" => {
                cut(&srv.node.store).await;
                assert_eq!(srv.node.store.live.traces(), 0);
            }
            "compacted" => {
                compact(&srv.node.store, now_ns() + 2 * 3600 * 1_000_000_000).await;
                assert!(srv.node.store.segments().iter().all(|s| s.seg.meta.level >= 1));
            }
            _ => {}
        }
        for (q, want) in &cases {
            let got = search(&http, &base, q, 100).await;
            assert_eq!(&got.ids, want, "{stage}: {q}");
        }
        let newest = search(&http, &base, "{ } with(most_recent=true)", 3).await;
        assert_eq!(newest.ids, expected(|t| t >= 57), "{stage}: most_recent");
        // The index narrows a correlation ID search to one block; a scan reads them all.
        let point = search(&http, &base, r#"{ span.correlation_id = "C17" }"#, 20).await;
        let scan = search(&http, &base, r#"{ duration > 2s }"#, 100).await;
        let bytes = |s: &Search| s.body["metrics"]["inspectedBytes"].as_str().unwrap().parse::<u64>().unwrap();
        if stage != "live" {
            assert!(bytes(&point) * 5 < bytes(&scan), "{stage}: indexed search read {} bytes, scan {}", bytes(&point), bytes(&scan));
        }
    }

    // The limit applies, and select() attributes come back.
    let limited = search(&http, &base, r#"{ span.user_id = "u3" }"#, 3).await;
    assert_eq!(limited.ids.len(), 3);
    let sel = search(&http, &base, r#"{ span.correlation_id = "C17" } | select(span."user_id")"#, 20).await;
    let attrs = sel.body["traces"][0]["spanSets"][0]["spans"][0]["attributes"].to_string();
    assert!(attrs.contains("user_id") && attrs.contains("u2"), "selected attribute missing: {attrs}");
    assert_eq!(sel.body["traces"][0]["rootServiceName"], "media-api-prod-us-east");

    // Tempo's legacy tag search, used when q is empty: well-known labels match
    // a substring, other tags an exact value, and durations bound the trace.
    let legacy = async |params: &[(&str, &str)]| -> BTreeSet<String> {
        let now = (now_ns() / 1_000_000_000).to_string();
        let start = (now_ns() / 1_000_000_000 - 3600).to_string();
        let mut q: Vec<(&str, &str)> = vec![("limit", "100"), ("start", &start), ("end", &now)];
        q.extend_from_slice(params);
        search_with(&http, &base, &q).await.ids
    };
    assert_eq!(legacy(&[("tags", r#"service.name=payments name="char""#)]).await, expected(|t| t % 3 == 0));
    assert_eq!(legacy(&[("correlation_id", "C17")]).await, expected(|t| t == 17), "a bare parameter is a tag");
    assert_eq!(legacy(&[("status.code", "error"), ("minDuration", "2s")]).await, expected(|t| (t % 4 == 0 || t % 6 == 0) && t % 7 == 0));
    assert_eq!(
        legacy(&[("q", r#"{ span.correlation_id = "C17" }"#), ("minDuration", "1h")]).await,
        expected(|t| t == 17),
        "Tempo's TraceQL search ignores minDuration"
    );

    // An invalid query is a client error.
    let bad = http.get(format!("{base}/api/search")).query(&[("q", "{ span.x = ")]).send().await.unwrap();
    assert_eq!(bad.status(), 400);

    // Metrics: one series per service, counting spans.
    let now = now_ns() / 1_000_000_000;
    let (start, end) = ((now - 3600).to_string(), now.to_string());
    let m: serde_json::Value = query_range(&http, &base, &[("q", "{ } | count_over_time() by (resource.service.name)"), ("start", &start), ("end", &end), ("step", "3600s")]).await.json().await.unwrap();
    let total = sample_sum(&m);
    let spans: usize = dataset(0).iter().map(|(_, rs)| rubato::otlp::span_count(rs)).sum();
    assert_eq!(total as usize, spans, "count_over_time counts every span once: {m}");
    assert_eq!(m["series"].as_array().unwrap().len(), 3, "one series per service");
    // promLabels is Tempo's Prometheus text: values quoted, also numbers.
    let q = "{ span.http.status_code = 500 } | count_over_time() by (span.http.status_code)";
    let m3: serde_json::Value = query_range(&http, &base, &[("q", q), ("start", &start), ("end", &end), ("step", "3600s")]).await.json().await.unwrap();
    assert_eq!(m3["series"][0]["promLabels"], r#"{span.http.status_code="500"}"#, "{m3}");
    // Tempo also takes metrics times in nanoseconds and RFC3339.
    let end_ns = (now_ns() + 60_000_000_000).to_string();
    let m2: serde_json::Value = query_range(&http, &base, &[("q", "{ } | count_over_time()"), ("start", &rfc3339(now - 2 * 3600)), ("end", &end_ns), ("step", "3600s")]).await.json().await.unwrap();
    let total2 = sample_sum(&m2);
    assert_eq!(total2 as usize, spans, "nanosecond and RFC3339 bounds: {m2}");
    // As Tempo's default max_duration, a range over 3h is refused.
    let long = query_range(&http, &base, &[("q", "{ } | count_over_time()"), ("start", "2000-01-01T00:00:00Z"), ("end", &end_ns), ("step", "86400s")]).await;
    assert_eq!(long.status(), 400, "a metrics range of 26 years");
    let tiny_step = query_range(&http, &base, &[("q", "{ } | count_over_time()"), ("start", &start), ("end", &end), ("step", "1ns")]).await;
    assert_eq!(tiny_step.status(), 400, "a step that would allocate trillions of points is refused");

    // gRPC streaming search returns the same traces.
    use rubato::tempopb::streaming_querier_client::StreamingQuerierClient;
    let mut c = StreamingQuerierClient::connect(base.clone()).await.unwrap();
    let req = rubato::tempopb::SearchRequest { query: r#"{ span.user_id = "u3" }"#.into(), limit: 100, start: (now - 3600) as u32, end: (now + 60) as u32, ..Default::default() };
    let resp = c.search(req).await.unwrap().into_inner().message().await.unwrap().unwrap();
    let ids: BTreeSet<String> = resp.traces.iter().map(|t| t.trace_id.clone()).collect();
    assert_eq!(ids, expected(|t| t % 5 == 3));
    srv.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn matches_in_two_fragments_of_a_trace_combine_into_one_result() {
    let dir = tempfile::tempdir().unwrap();
    let srv = start(dir.path(), "n1", idle_config()).await;
    let base = format!("http://{}", srv.http);
    let http = reqwest::Client::new();
    let t0 = now_ns();
    push_http(&http, &base, trace(tid(1), t0, &[span("split", 1, None, "a")])).await;
    cut(&srv.node.store).await;
    push_http(&http, &base, trace(tid(1), t0, &[span("split", 2, Some(1), "b")])).await;
    cut(&srv.node.store).await;
    assert_eq!(srv.node.store.segments().len(), 2, "one fragment per segment");
    // Of two spans without a parent, Tempo reports the last as the root.
    push_http(&http, &base, trace(tid(2), t0, &[span("roots-a", 21, None, "first-root"), span("roots-b", 22, None, "second-root")])).await;
    let roots = search(&http, &base, r#"{ rootName = "second-root" }"#, 20).await;
    assert_eq!(roots.body["traces"][0]["rootTraceName"], "second-root", "{}", roots.body);
    assert_eq!(roots.body["traces"][0]["rootServiceName"], "roots-b");
    let got = search(&http, &base, r#"{ resource.service.name = "split" }"#, 20).await;
    let traces = got.body["traces"].as_array().unwrap();
    assert_eq!(traces.len(), 1);
    // Tempo combines fragments' service stats with max(), not a sum.
    assert_eq!(traces[0]["serviceStats"]["split"]["spanCount"], 1, "stats as Tempo combines them");
    let spans_counted = async |base: &str| -> f64 {
        let now = now_ns() / 1_000_000_000;
        let (start, end) = ((now - 3600).to_string(), (now + 60).to_string());
        let q = r#"{ resource.service.name = "split" } | count_over_time()"#;
        sample_sum(&query_range(&http, base, &[("q", q), ("start", &start), ("end", &end), ("step", "7200s")]).await.json().await.unwrap())
    };
    assert_eq!(spans_counted(&base).await, 2.0, "each stored span counted once");

    // Compaction replaces both segments; their files wait out the delete grace.
    // A catalog rebuilt from the directory must not serve them next to the merge.
    let segs = dir.path().join("nodes/n1/segments");
    let inputs: Vec<rubato::segment::SegmentMeta> = srv.node.store.segments().iter().map(|s| s.seg.meta.clone()).collect();
    compact(&srv.node.store, now_ns() + 2 * 3600 * 1_000_000_000).await;
    // A later merge of the same inputs, as a merge that failed after writing its files leaves.
    let merge = srv.node.store.segments()[0].seg.meta.id.clone();
    let later = format!("{:020}-l1-00000001", merge.split('-').next().unwrap().parse::<u64>().unwrap() + 1);
    let mut w = rubato::segment::SegmentWriter::create(&segs, dir.path(), &later, 1, t0, &Default::default(), false).unwrap();
    w.set_replaces(&inputs.iter().collect::<Vec<_>>());
    w.push(tid(1), &trace(tid(1), t0, &[span("split", 1, None, "a"), span("split", 2, Some(1), "b")])).unwrap();
    w.finish().unwrap();
    srv.crash().await;
    lose_catalog(&dir.path().join("nodes/n1"));
    // One input cannot be read during the rebuild, and can again later.
    use std::os::unix::fs::PermissionsExt;
    let input_idx = segs.join(format!("{}.idx", inputs[0].id));
    assert!(input_idx.exists(), "inputs wait out the delete grace");
    std::fs::set_permissions(&input_idx, std::fs::Permissions::from_mode(0o000)).unwrap();
    let srv = start(dir.path(), "n1", idle_config()).await;
    let base = format!("http://{}", srv.http);
    assert_eq!(srv.node.store.segments().len(), 1, "only the first merge after a rebuild");
    assert_eq!(spans_counted(&base).await, 2.0, "each span counted once after a rebuild");
    assert_eq!(srv.node.store.unopened_segments(), 0, "the merge supersedes the unreadable input");
    std::fs::set_permissions(&input_idx, std::fs::Permissions::from_mode(0o644)).unwrap();

    // Leftovers: complete segments that no catalog row knows, as a cut that
    // crashed before its catalog commit or a commit to a catalog that a newer
    // holder moved aside leaves them, and a data file without an index.
    // Startup commits a segment whose traces exist nowhere else, removes one
    // whose traces the WAL still holds, and removes the data file.
    push_http(&http, &base, trace(tid(8), t0, &[span("split", 81, None, "in the wal")])).await;
    srv.crash().await;
    let other = tempfile::tempdir().unwrap();
    let side = start(other.path(), "n1", idle_config()).await;
    let side_base = format!("http://{}", side.http);
    push_http(&http, &side_base, trace(tid(9), t0, &[span("split", 91, None, "orphan")])).await;
    cut(&side.node.store).await;
    push_http(&http, &side_base, trace(tid(8), t0, &[span("split", 81, None, "in the wal")])).await;
    cut(&side.node.store).await;
    side.crash().await;
    for e in std::fs::read_dir(other.path().join("nodes/n1/segments")).unwrap() {
        let p = e.unwrap().path();
        if p.extension().is_some_and(|x| x == "data" || x == "idx") {
            std::fs::copy(&p, segs.join(p.file_name().unwrap())).unwrap();
        }
    }
    std::fs::write(segs.join("99999999999999999998-l0.data"), b"partial").unwrap();
    let srv = start(dir.path(), "n1", idle_config()).await;
    let base = format!("http://{}", srv.http);
    assert_eq!(spans_counted(&base).await, 4.0, "the unknown segment with traces nowhere else is served, the redundant one not");
    let orphan: serde_json::Value = http.get(format!("{base}/api/v2/traces/{}", hex::encode(tid(9)))).send().await.unwrap().json().await.unwrap();
    assert_eq!(span_ids_v2(&orphan).len(), 1, "its trace is found by ID");
    assert!(!segs.join("99999999999999999998-l0.data").exists(), "a data file without an index is removed");
    // Trace 8 is still live; a damaged catalog is rebuilt from the segments.
    cut(&srv.node.store).await;
    srv.crash().await;
    damage_catalog(dir.path());
    let srv = start(dir.path(), "n1", idle_config()).await;
    let base = format!("http://{}", srv.http);
    assert_eq!(spans_counted(&base).await, 4.0, "a damaged catalog is rebuilt");
    // Damaged again, under a retention that every segment is past.
    srv.crash().await;
    damage_catalog(dir.path());
    let mut cfg = idle_config();
    cfg.retention = Duration::from_nanos(1);
    let srv = start(dir.path(), "n1", cfg).await;
    let base = format!("http://{}", srv.http);
    assert_eq!(spans_counted(&base).await, 0.0, "segments past retention are not served after a rebuild");
    let stamps: std::collections::BTreeSet<String> = std::fs::read_dir(dir.path().join("nodes/n1"))
        .unwrap()
        .filter_map(|e| e.unwrap().file_name().to_str()?.split_once(".stale-").map(|(_, s)| s.to_string()))
        .collect();
    assert_eq!(stamps.len(), 1, "only the newest moved-aside catalog is kept: {stamps:?}");
    srv.shutdown().await.unwrap();
}

/// Per trace index `t` of 600, starting `t` ms apart: an media-api front span
/// and a "Generate Image" (even `t`) or "Generate Text" (odd `t`) span.
/// - The generation fails for `t % 40` of 0 (image) and 7 (text).
/// - For `t % 40 == 10`, the image generation succeeds and a gallery span
///   fails: an error trace that the image error query does not match.
/// - For `t % 10 == 3`, backend and payments spans, payments failing for `t % 60 == 3`.
fn error_dataset(base_ns: u64, ts: std::ops::Range<u64>) -> Vec<Vec<opentelemetry_proto::tonic::trace::v1::ResourceSpans>> {
    ts.map(|t| {
        let id = |n: u64| t * 100 + n;
        let mut spans = vec![span("media-api-prod-us-east", id(1), None, "POST /ai/generate")];
        let mut gen_span = span("media-api-prod-us-east", id(2), Some(id(1)), if t % 2 == 0 { "Generate Image" } else { "Generate Text" });
        gen_span.error = t % 40 == 0 || t % 40 == 7;
        spans.push(gen_span);
        if t % 40 == 10 {
            let mut other = span("gallery-prod-us-east", id(3), Some(id(1)), "GET /explore/posts");
            other.error = true;
            spans.push(other);
        }
        if t % 10 == 3 {
            spans.push(span("backend-prod-us-east", id(4), Some(id(1)), "backend"));
            let mut pay = span("payments-prod-us-east", id(5), Some(id(4)), "charge");
            pay.error = t % 60 == 3;
            spans.push(pay);
        }
        trace(tid(t), base_ns + t * 1_000_000, &spans)
    })
    .collect()
}

/// An indexed search reads only the blocks of candidates inside its window.
/// In half of the blocks, older traces of the user interleave with newer
/// traces of another user, as random IDs do: those blocks span both times, so
/// only the index's trace times can skip them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn indexed_search_reads_only_candidates_in_its_window() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = idle_config();
    cfg.index.block_target_bytes = 2048;
    let srv = start(dir.path(), "n1", cfg).await;
    let base = format!("http://{}", srv.http);
    let http = reqwest::Client::new();
    let now = now_ns() / 1_000_000_000;
    let (old, new) = ((now - 2400) * 1_000_000_000, (now - 300) * 1_000_000_000);
    let mixed = |t: u64| (t / 8).is_multiple_of(2);
    for t in 0..80u64 {
        let (at, user) = if !mixed(t) { (new, "u") } else if t % 2 == 0 { (old, "u") } else { (new, "v") };
        let mut front = span("media-api-prod-us-east", t * 10 + 1, None, "POST /ai/generate");
        front.attrs = vec![kv("user_id", s(user)), kv("pad", s(&"x".repeat(400)))];
        assert_eq!(push_http(&http, &base, trace(tid(t), at + t * 1_000_000, &[front])).await.status(), 200);
    }
    cut(&srv.node.store).await;
    compact(&srv.node.store, now_ns() + 2 * 3600 * 1_000_000_000).await;
    assert!(srv.node.store.segments().iter().any(|g| g.seg.meta.min_ns <= old + 80_000_000 && g.seg.meta.max_ns >= new), "a segment holds both times");

    let lookup = async |start: u64| -> (BTreeSet<String>, u64) {
        let got = search_with(&http, &base, &[("q", r#"{ span.user_id = "u" }"#), ("limit", "1000"), ("start", &start.to_string()), ("end", &(now + 60).to_string())]).await;
        (got.ids, got.body["metrics"]["inspectedBytes"].as_str().unwrap().parse().unwrap())
    };
    let hex = |p: &dyn Fn(u64) -> bool| -> BTreeSet<String> { (0..80u64).filter(|t| p(*t)).map(|t| rubato::tempo_json::trace_id_hex(&tid(t))).collect() };
    let (all, all_bytes) = lookup(now - 3600).await;
    let (recent, recent_bytes) = lookup(now - 600).await;
    assert_eq!(all, hex(&|t| !mixed(t) || t % 2 == 0));
    assert_eq!(recent, hex(&|t| !mixed(t)));
    assert!(recent_bytes * 3 < all_bytes * 2, "the recent window read {recent_bytes} bytes, the whole hour {all_bytes}");

    // A client time of 2^63 ns or more is stored as a negative integer; the
    // index compares it unsigned, as the block scan does.
    let far = (1u64 << 63) + 5_000_000_000;
    let mut sp = span("media-api-prod-us-east", 9001, None, "POST /ai/generate");
    sp.attrs = vec![kv("user_id", s("far"))];
    assert_eq!(push_http(&http, &base, trace(tid(900), far, &[sp])).await.status(), 200);
    cut(&srv.node.store).await;
    let far_s = far / 1_000_000_000;
    for (start, end, found) in [(far_s - 10, far_s + 10, true), (0, 9_999_999_999, true), (far_s - 20, far_s - 10, false)] {
        let got = search_with(&http, &base, &[("q", r#"{ span.user_id = "far" }"#), ("start", &start.to_string()), ("end", &end.to_string())]).await;
        assert_eq!(got.ids.len(), usize::from(found), "a trace at {far} ns in [{start}, {end}] s");
    }
}

/// Damaged indexes fail rather than answer wrong: a segment whose index
/// records no format, or a block larger than its data file, is not opened, and
/// searches, metrics answers and trace lookups that find nothing report the
/// missing part until it opens or retention deletes it; a block number past the
/// last block in a format 3 index fails the search that reads it; and a
/// trace row that points at another trace's block fails the trace lookup
/// instead of serving the other trace.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn damaged_indexes_leave_segments_unopened_or_fail_searches() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = idle_config();
    cfg.index.format = 3;
    cfg.index.block_target_bytes = 1; // a block per trace
    let srv = start(dir.path(), "n1", cfg.clone()).await;
    let base = format!("http://{}", srv.http);
    let http = reqwest::Client::new();
    for t in [0, 1, 4] {
        push_http(&http, &base, trace(tid(t), now_ns(), &[span("svc", t + 1, None, "op")])).await;
        cut(&srv.node.store).await;
    }
    for t in 2..4 {
        push_http(&http, &base, trace(tid(t), now_ns(), &[span("svc", t + 1, None, "op")])).await;
    }
    cut(&srv.node.store).await;
    let id = |t: u64| srv.node.store.segments().iter().find(|g| g.seg.trace_ids().unwrap().contains(&tid(t))).unwrap().seg.meta.id.clone();
    let (unformatted, past_end, misplaced, oversized) = (id(1), id(0), id(2), id(4));
    srv.shutdown().await.unwrap();
    let idx = |id: &str| rusqlite::Connection::open(dir.path().join(format!("nodes/n1/segments/{id}.idx"))).unwrap();
    idx(&unformatted).execute("DELETE FROM meta WHERE key = 'format'", []).unwrap();
    idx(&past_end).execute("INSERT INTO block_values SELECT id, 'op', 1099511627776 FROM attrs WHERE key = 'name'", []).unwrap();
    idx(&misplaced).execute("UPDATE traces SET block = (SELECT block FROM traces WHERE tid = ?2) WHERE tid = ?1", [&tid(2)[..], &tid(3)[..]]).unwrap();
    idx(&oversized).execute("UPDATE blocks SET clen = 1 << 46", []).unwrap();
    // A copy of the unformatted segment that the catalog does not know, as a
    // crash leaves one between writing a segment and committing it.
    let seg = dir.path().join("nodes/n1/segments");
    let unknown = "00000000000000000001-l0-00000000";
    for ext in ["idx", "data"] {
        std::fs::copy(seg.join(format!("{unformatted}.{ext}")), seg.join(format!("{unknown}.{ext}"))).unwrap();
    }

    let retention = cfg.retention;
    let srv = start(dir.path(), "n1", cfg).await;
    let base = format!("http://{}", srv.http);
    let got = search(&http, &base, "{ }", 20).await;
    assert_eq!(got.ids, expected(|t| [0, 2, 3].contains(&t)));
    assert_eq!((got.body["metrics"]["completedJobs"].as_u64(), got.body["metrics"]["totalJobs"].as_u64()), (Some(1), Some(2)), "the answer is marked partial");
    let metrics = http.get(format!("{base}/metrics")).send().await.unwrap().text().await.unwrap();
    assert!(metrics.lines().any(|l| l.starts_with("rubato_unopened_segments") && l.ends_with(" 3")), "{metrics}");
    let now = now_ns() / 1_000_000_000;
    let (start, end) = ((now - 600).to_string(), (now + 60).to_string());
    let m: serde_json::Value = query_range(&http, &base, &[("q", "{ } | count_over_time()"), ("start", &start), ("end", &end), ("step", "60s")]).await.json().await.unwrap();
    assert_eq!(m["status"], "PARTIAL", "a metrics answer without the unopened segment is marked partial: {m}");
    let r = http.get(format!("{base}/api/traces/{}", rubato::tempo_json::trace_id_hex(&tid(1)))).send().await.unwrap();
    assert!(r.status().is_server_error(), "a lookup of a trace in the unopened segment answered {}", r.status());
    let r = http.get(format!("{base}/api/traces/{}", rubato::tempo_json::trace_id_hex(&tid(4)))).send().await.unwrap();
    assert!(r.status().is_server_error(), "a lookup of a trace in a segment whose block size exceeds its data file answered {}", r.status());
    let r = http.get(format!("{base}/api/search")).query(&[("q", r#"{ name = "op" }"#)]).send().await.unwrap();
    assert!(r.status().is_server_error(), "a block past the end answered {}", r.status());
    let r = http.get(format!("{base}/api/traces/{}", rubato::tempo_json::trace_id_hex(&tid(2)))).send().await.unwrap();
    assert!(r.status().is_server_error(), "a trace row pointing at another trace's block answered {}", r.status());
    let r = http.get(format!("{base}/api/traces/{}", rubato::tempo_json::trace_id_hex(&tid(3)))).send().await.unwrap();
    assert_eq!(r.status(), 200, "the other trace in that segment");
    // Retention deletes the unopened segment with the others.
    compact(&srv.node.store, now_ns() + retention.as_nanos() as u64 + 3_600_000_000_000).await;
    assert_eq!(srv.node.store.unopened_segments(), 0);
    assert!(!seg.join(format!("{unknown}.data")).exists(), "the unknown segment's files are deleted");
    let r = http.get(format!("{base}/api/traces/{}", rubato::tempo_json::trace_id_hex(&tid(1)))).send().await.unwrap();
    assert_eq!(r.status(), 404, "a lookup after retention deleted the unopened segment");
    srv.shutdown().await.unwrap();
}

/// Error-only searches read only the error blocks of format 3 and 4
/// segments, and fall back to block sets for format 2 segments written before
/// error blocks existed. A span name search reads only the blocks that the
/// block sets list, in the per-block rows of formats 2 and 3 and the encoded
/// sets of format 4. Results agree for live data, each format, a mix of all
/// three, a compaction that merges them, and a rebuilt catalog.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn error_searches_read_error_blocks_and_old_segments_still_match() {
    const N: u64 = 600;
    const SPLIT: u64 = 1_000; // a trace whose error span arrives after its first fragment was written
    let dir = tempfile::tempdir().unwrap();
    let config = |format: i64| {
        let mut cfg = idle_config();
        cfg.index.block_target_bytes = 2048;
        cfg.index.format = format;
        cfg
    };
    let ids = |pred: &dyn Fn(u64) -> bool, extra: &[u64]| -> BTreeSet<String> {
        (0..N).filter(|t| pred(*t)).chain(extra.iter().copied()).map(|t| rubato::tempo_json::trace_id_hex(&tid(t))).collect()
    };
    let image_err = r#"{resource.service.name="media-api-prod-us-east" && name="Generate Image" && status=error}"#;
    let text_err = r#"{resource.service.name="media-api-prod-us-east" && name="Generate Text" && status=error}"#;
    let payments_err = r#"{resource.service.name="backend-prod-us-east"} && {resource.service.name="payments-prod-us-east"} && { status = error }"#;
    let any_err = "{ status = error }";
    let full_scan = r#"{ span.not_indexed = "x" }"#;
    // 2.5 % of the traces, in about a tenth of the blocks.
    let explore = r#"{ name = "GET /explore/posts" }"#;
    let bytes = |s: &Search| s.body["metrics"]["inspectedBytes"].as_str().unwrap().parse::<u64>().unwrap();
    let base_ns = now_ns() - 60 * 1_000_000_000;
    let http = reqwest::Client::new();
    let formats = |srv: &rubato::Running| -> BTreeSet<i64> { srv.node.store.segments().iter().map(|s| s.seg.format).collect() };
    // Checks every error query and the span name search, and returns the
    // bytes the image error query read. `split` is 0 before the split trace's
    // error span arrives, 1 after, and 2 once compaction merged its fragments.
    let check = async |base: &str, stage: &str, split: u8| -> u64 {
        let named = search(&http, base, explore, 100).await;
        assert_eq!(named.ids, ids(&|t| t % 40 == 10, &[]), "{stage}: {explore}");
        let scan_bytes = bytes(&search(&http, base, full_scan, 100).await);
        assert!(bytes(&named) * 4 < scan_bytes, "{stage}: {explore} read {} bytes, a full scan {scan_bytes}", bytes(&named));
        let split_err: &[u64] = if split >= 1 { &[SPLIT] } else { &[] };
        let split_merged: &[u64] = if split >= 2 { &[SPLIT] } else { &[] };
        let img = search(&http, base, image_err, 100).await;
        assert_eq!(img.ids, ids(&|t| t % 40 == 0, &[]), "{stage}: {image_err}");
        assert_eq!(search(&http, base, text_err, 100).await.ids, ids(&|t| t % 40 == 7, &[]), "{stage}: {text_err}");
        assert_eq!(search(&http, base, payments_err, 100).await.ids, ids(&|t| t % 60 == 3, split_merged), "{stage}: {payments_err}");
        let all = ids(&|t| [0, 7, 10].contains(&(t % 40)) || t % 60 == 3, split_err);
        assert_eq!(search(&http, base, any_err, 1000).await.ids, all, "{stage}: {any_err}");
        bytes(&img)
    };

    // Format 2: the layout before error blocks.
    let srv = start(dir.path(), "n1", config(2)).await;
    let base = format!("http://{}", srv.http);
    for rs in error_dataset(base_ns, 0..N / 2) {
        assert_eq!(push_http(&http, &base, rs).await.status(), 200);
    }
    // The split trace: backend and payments without an error, then a failing span in a later segment.
    let split_a = trace(tid(SPLIT), base_ns, &[span("backend-prod-us-east", 1, None, "backend"), span("payments-prod-us-east", 2, Some(1), "charge")]);
    assert_eq!(push_http(&http, &base, split_a).await.status(), 200);
    let mut split_b = span("payments-prod-us-east", 3, Some(2), "stripe");
    split_b.error = true;
    let split_b = trace(tid(SPLIT), base_ns, &[split_b]);
    // Live traces of the first half only; the second half arrives later.
    let img = search(&http, &base, image_err, 100).await;
    assert_eq!(img.ids, ids(&|t| t < N / 2 && t % 40 == 0, &[]), "live: {image_err}");
    cut(&srv.node.store).await;
    assert_eq!(formats(&srv), BTreeSet::from([2]));
    let img = search(&http, &base, image_err, 100).await;
    assert_eq!(img.ids, ids(&|t| t < N / 2 && t % 40 == 0, &[]), "format 2: {image_err}");
    let named = search(&http, &base, explore, 100).await;
    assert_eq!(named.ids, ids(&|t| t < N / 2 && t % 40 == 10, &[]), "format 2: {explore}");
    let old_err_bytes = bytes(&img);
    let old_scan_bytes = bytes(&search(&http, &base, full_scan, 100).await);
    assert!(bytes(&named) * 4 < old_scan_bytes, "format 2: {explore} read {} bytes, a full scan {old_scan_bytes}", bytes(&named));
    srv.shutdown().await.unwrap();

    // Format 3 next to format 2, then format 4 holding the split trace's error span.
    let srv = start(dir.path(), "n1", config(3)).await;
    let base = format!("http://{}", srv.http);
    for rs in error_dataset(base_ns, N / 2..N) {
        assert_eq!(push_http(&http, &base, rs).await.status(), 200);
    }
    check(&base, "live and format 2", 0).await;
    cut(&srv.node.store).await;
    srv.shutdown().await.unwrap();
    let srv = start(dir.path(), "n1", config(4)).await;
    let base = format!("http://{}", srv.http);
    assert_eq!(push_http(&http, &base, split_b).await.status(), 200);
    cut(&srv.node.store).await;
    assert_eq!(formats(&srv), BTreeSet::from([2, 3, 4]));
    check(&base, "formats 2, 3 and 4", 1).await;

    // Compaction merges all formats, and the split trace, into one format 4 segment.
    compact(&srv.node.store, now_ns() + 2 * 3600 * 1_000_000_000).await;
    assert_eq!(srv.node.store.segments().len(), 1);
    assert_eq!(formats(&srv), BTreeSet::from([4]));
    let err_bytes = check(&base, "compacted", 2).await;
    let scan_bytes = bytes(&search(&http, &base, full_scan, 100).await);
    // About 9 % of the traces have an error span. In format 4 the search
    // reads only their blocks; in format 2 the per-block values left about
    // half of the blocks.
    assert!(err_bytes * 6 < scan_bytes, "compacted: image error search read {err_bytes} bytes, scan {scan_bytes}");
    assert!(old_err_bytes * 3 > old_scan_bytes, "format 2: image error search read {old_err_bytes} bytes, scan {old_scan_bytes}");

    // A catalog rebuilt from the segment files keeps the error blocks.
    srv.crash().await;
    lose_catalog(&dir.path().join("nodes/n1"));
    let srv = start(dir.path(), "n1", config(4)).await;
    let base = format!("http://{}", srv.http);
    assert_eq!(check(&base, "rebuilt catalog", 2).await, err_bytes);
    srv.shutdown().await.unwrap();
}

/// A block whose value set for an attribute overflows stays a candidate for
/// every value of that attribute.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overflowing_block_value_sets_rule_nothing_out() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = idle_config();
    cfg.index.summary_max_values = 1;
    let srv = start(dir.path(), "n1", cfg).await;
    let base = format!("http://{}", srv.http);
    let http = reqwest::Client::new();
    let t0 = now_ns();
    push_http(&http, &base, trace(tid(1), t0, &[span("svc", 1, None, "first name")])).await;
    push_http(&http, &base, trace(tid(2), t0, &[span("svc", 2, None, "second name")])).await;
    cut(&srv.node.store).await;
    for (name, t) in [("first name", 1), ("second name", 2)] {
        let got = search(&http, &base, &format!(r#"{{ name = "{name}" }}"#), 20).await;
        assert_eq!(got.ids, expected(|x| x == t), "{name} found in a block with two span names and a cap of one");
    }
    srv.shutdown().await.unwrap();
}

/// A span that ends before it starts has a negative duration, as Tempo
/// computes it, and duration searches answer the same live and in segments.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn negative_durations_match_alike_live_and_in_segments() {
    let dir = tempfile::tempdir().unwrap();
    let srv = start(dir.path(), "n1", idle_config()).await;
    let base = format!("http://{}", srv.http);
    let http = reqwest::Client::new();
    let mut rs = trace(tid(1), now_ns(), &[span("svc", 1, None, "backwards")]);
    let sp = &mut rs[0].scope_spans[0].spans[0];
    sp.end_time_unix_nano = sp.start_time_unix_nano - 1_000_000;
    push_http(&http, &base, rs).await;
    for stage in ["live", "segment"] {
        if stage == "segment" {
            cut(&srv.node.store).await;
        }
        assert_eq!(search(&http, &base, "{ duration < 1ms }", 20).await.ids, expected(|t| t == 1), "{stage}: below 1ms");
        assert!(search(&http, &base, "{ duration >= 1ns }", 20).await.ids.is_empty(), "{stage}: not at least 1ns");
    }
    srv.shutdown().await.unwrap();
}

/// Leaves a catalog that SQLite cannot open. Its WAL file goes too: SQLite
/// would read every page from it. The damaged file is a new one, since a
/// crashed in-process store still holds the old one open and closing it
/// checkpoints into it.
fn damage_catalog(data: &std::path::Path) {
    for suffix in ["-wal", "-shm"] {
        let _ = std::fs::remove_file(data.join(format!("nodes/n1/catalog.db{suffix}")));
    }
    std::fs::write(data.join("nodes/n1/catalog.db.damaged"), b"not a database").unwrap();
    std::fs::rename(data.join("nodes/n1/catalog.db.damaged"), data.join("nodes/n1/catalog.db")).unwrap();
}

/// A segment written by a version that indexed other attributes but not this
/// one holds no postings for it; a later version that indexes the attribute
/// still finds the segment's traces, by scanning it, alongside newer
/// segments' postings.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_attribute_indexed_by_a_later_version_still_matches_older_segments() {
    let dir = tempfile::tempdir().unwrap();
    let http = reqwest::Client::new();
    let mut older = test_store_config();
    older.idle = Duration::from_secs(3600);
    older.index.indexed.retain(|k| k != "user_id");
    assert!(!older.index.indexed.is_empty());
    let push_user = async |base: &str, t: u64| {
        let mut sp = span("svc", t + 1, None, "op");
        sp.attrs = vec![kv("user_id", s("later"))];
        assert_eq!(push_http(&http, base, trace(tid(t), now_ns(), &[sp])).await.status(), 200);
    };
    let srv = start(dir.path(), "n1", older.clone()).await;
    for t in 0..3 {
        push_user(&format!("http://{}", srv.http), t).await;
    }
    cut(&srv.node.store).await;
    srv.shutdown().await.unwrap();

    let srv = start(dir.path(), "n1", rubato::store::StoreConfig { index: rubato::segment::IndexConfig::default(), ..older }).await;
    let base = format!("http://{}", srv.http);
    push_user(&base, 3).await;
    cut(&srv.node.store).await;
    assert_eq!(search(&http, &base, r#"{ span.user_id = "later" }"#, 20).await.ids, expected(|t| t < 4));
    srv.shutdown().await.unwrap();
}

/// A metrics query counts every span in its range rounded out to the step,
/// as Tempo aligns it, live and in segments: a trace whose spans lie only in
/// the rounded-out parts before `start` and after `end` still counts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metrics_steps_count_spans_in_the_range_rounded_out_to_the_step() {
    let dir = tempfile::tempdir().unwrap();
    let srv = start(dir.path(), "n1", idle_config()).await;
    let base = format!("http://{}", srv.http);
    let http = reqwest::Client::new();
    const S: u64 = 1_000_000_000;
    let start = (now_ns() / (60 * S) - 10) * 60 * S + 30 * S;
    let end = start + 120 * S;
    push_http(&http, &base, trace(tid(1), start - 10 * S, &[span("svc", 11, None, "edge")])).await;
    push_http(&http, &base, trace(tid(2), end + 10 * S, &[span("svc", 21, None, "edge")])).await;
    let counted = async || -> Vec<f64> {
        let (from, to) = ((start / S).to_string(), (end / S).to_string());
        let m: serde_json::Value = query_range(&http, &base, &[("q", r#"{ name = "edge" } | count_over_time()"#), ("start", &from), ("end", &to), ("step", "60s")]).await.json().await.unwrap();
        m["series"][0]["samples"].as_array().map_or(vec![], |a| a.iter().map(|x| x["value"].as_f64().unwrap()).filter(|v| *v > 0.0).collect())
    };
    assert_eq!(counted().await, [1.0, 1.0], "live");
    cut(&srv.node.store).await;
    assert_eq!(counted().await, [1.0, 1.0], "in a segment");
    srv.shutdown().await.unwrap();
}

/// An index without a data file that no catalog commit names, which a former
/// holder stalled between publishing a segment's data file and its index
/// leaves after a new holder removed the data file as an interrupted write,
/// is removed, and answers are whole again: its traces are in the WAL.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_uncommitted_index_without_its_data_file_is_removed() {
    let dir = tempfile::tempdir().unwrap();
    let srv = start(dir.path(), "n1", test_store_config()).await;
    let http = reqwest::Client::new();
    push_http(&http, &format!("http://{}", srv.http), trace(tid(1), now_ns(), &[span("svc", 1, None, "op")])).await;
    cut(&srv.node.store).await;
    let id = srv.node.store.segments()[0].seg.meta.id.clone();
    srv.shutdown().await.unwrap();
    let seg = dir.path().join("nodes/n1/segments");
    let orphan = seg.join("00000000000000000001-l0-00000000.idx");
    std::fs::copy(seg.join(format!("{id}.idx")), &orphan).unwrap();

    let srv = start(dir.path(), "n1", test_store_config()).await;
    wait_for("the orphan index removed", Duration::from_secs(10), async || srv.node.store.unopened_segments() == 0).await;
    assert!(!orphan.exists());
    let got = search(&http, &format!("http://{}", srv.http), "{ }", 20).await;
    assert_eq!(got.ids, expected(|t| t == 1));
    assert_eq!(got.body["metrics"]["completedJobs"], got.body["metrics"]["totalJobs"], "the answer is whole");
    srv.shutdown().await.unwrap();
}
