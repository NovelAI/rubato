//! Drives `gen`, `query` and `compare` through the CLI against an in-process fake
//! Tempo, and optionally against a real Tempo (set RUBATO_BENCH_TEMPO=1 and start
//! scripts/tempo-local first).

mod fake_tempo;

use std::path::Path;

use clap::Parser;
use serde_json::Value;

async fn cli(args: &[&str]) -> Value {
    let cli = rubato_bench::Cli::try_parse_from(std::iter::once("rubato-bench").chain(args.iter().copied())).unwrap();
    rubato_bench::run(cli).await.unwrap()
}

async fn gen_and_query(protocol: &str, otlp: &str, api: &str, dir: &Path, extra_gen: &[&str], extra_query: &[&str]) -> (Value, Value) {
    let manifest = dir.join("manifest.db");
    let out = dir.join("results.json");
    let (manifest, out) = (manifest.to_str().unwrap(), out.to_str().unwrap());
    let mut args = vec![
        "gen", "--protocol", protocol, "--endpoint", otlp, "--traces", "600", "--rate", "30000", "--exporters", "3",
        "--max-push-delay", "400ms", "--flush-interval", "50ms", "--manifest", manifest, "--seed", "7", "--progress-every", "0",
    ];
    args.extend_from_slice(extra_gen);
    let summary = cli(&args).await;
    let mut args = vec!["query", "--target", api, "--manifest", manifest, "--out", out, "--settle", "0s", "--count", "4", "--instances", "4"];
    args.extend_from_slice(extra_query);
    cli(&args).await;
    let results: Value = serde_json::from_str(&std::fs::read_to_string(out).unwrap()).unwrap();
    (summary, results)
}

fn by_name(results: &Value) -> Vec<(&str, &Value)> {
    results["queries"].as_array().unwrap().iter().map(|q| (q["name"].as_str().unwrap(), q)).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn grpc_run_against_lossless_server_passes_every_check() {
    let fake = fake_tempo::start(0.0).await;
    let dir = tempfile::tempdir().unwrap();
    let (summary, results) = gen_and_query("grpc", &format!("http://{}", fake.grpc), &format!("http://{}", fake.http), dir.path(), &[], &[]).await;

    assert_eq!(summary["traces"], 600);
    assert_eq!(summary["spans_acked"], summary["spans_generated"]);
    assert_eq!(summary["pushes_failed"], 0);
    assert_eq!(results["manifest"]["settled_traces"], 600);
    let queries = by_name(&results);
    assert_eq!(queries.len(), 26);
    for (name, q) in queries {
        assert_eq!(q["errors"], 0, "{name}: {q}");
        assert_eq!(q["checks"]["failed"], 0, "{name}: {q}");
        assert!(q["checks"]["passed"].as_u64().unwrap() >= 1, "{name}: {q}");
        assert!(q["latency_ms"]["p50"].as_f64().is_some(), "{name}");
    }
    let corr = &results["queries"].as_array().unwrap().iter().find(|q| q["name"] == "corr_7d").unwrap();
    assert!(corr["select_user_id_values"].as_u64().unwrap() > 0, "select(span.user_id) returned no values");

    let table = cli(&["compare", dir.path().join("results.json").to_str().unwrap(), dir.path().join("results.json").to_str().unwrap()]).await;
    assert!(table.as_str().unwrap().contains("| corr_7d | "), "{table}");
    assert!(table.as_str().unwrap().contains("1.00x"), "{table}");
    // A target whose requests failed shows it next to its latencies.
    let mut failing = results.clone();
    let q = failing["queries"].as_array_mut().unwrap().iter_mut().find(|q| q["name"] == "corr_7d").unwrap();
    (q["requests"], q["errors"]) = (20.into(), 19.into());
    let path = dir.path().join("failing.json");
    std::fs::write(&path, failing.to_string()).unwrap();
    let table = cli(&["compare", dir.path().join("results.json").to_str().unwrap(), path.to_str().unwrap()]).await;
    let row = table.as_str().unwrap().lines().find(|l| l.starts_with("| corr_7d |")).unwrap().to_string();
    assert!(row.contains("ERR 19/20"), "{row}");
}

#[tokio::test(flavor = "multi_thread")]
async fn http_run_against_lossy_server_reports_missing_traces() {
    // The fake acknowledges every push but keeps only a tenth of the traces.
    // trace_v2_recent checks the four most recently acknowledged traces, so
    // with half kept all four survived in one run of 16; with a tenth kept,
    // in one of 10,000.
    let fake = fake_tempo::start(0.9).await;
    let dir = tempfile::tempdir().unwrap();
    let api = format!("http://{}", fake.http);
    let (summary, results) = gen_and_query("http", &api, &api, dir.path(), &[], &["--only", "trace_v2_recent,corr,payments,tag_values_service,metrics_errors_by"]).await;

    assert_eq!(summary["spans_acked"], summary["spans_generated"], "loss is invisible to the client");
    let strict = rubato_bench::Cli::try_parse_from([
        "rubato-bench", "query", "--target", &api, "--manifest", dir.path().join("manifest.db").to_str().unwrap(),
        "--out", dir.path().join("strict.json").to_str().unwrap(), "--settle", "0s", "--only", "trace_v2", "--strict",
    ])
    .unwrap();
    let err = rubato_bench::run(strict).await.unwrap_err().to_string();
    assert!(err.contains("trace_v2_recent"), "{err}");
    let queries = by_name(&results);
    assert_eq!(queries.iter().map(|(n, _)| *n).collect::<Vec<_>>(), ["trace_v2_recent", "corr_1h", "corr_24h", "corr_7d", "payments_errors_6h", "tag_values_service", "metrics_errors_by_service_1h"]);
    for (name, q) in queries {
        let failed = q["checks"]["failed"].as_u64().unwrap();
        if name == "tag_values_service" {
            assert_eq!(failed, 0, "every service still has some traces");
            continue;
        }
        assert!(failed > 0, "{name} did not notice lost traces: {q}");
        let msg = q["failure_samples"][0]["message"].as_str().unwrap();
        assert!(msg.contains("not found") || msg.contains("missing") || msg.contains("spans, expected"), "{name}: {msg}");
    }
}

/// Tempo widens a metrics range to whole steps, so a span that starts in the
/// step before the requested hour is counted. The suite's bounds must count
/// it too: half of the traces shorter than 2 s move into that step, ending
/// before the hour.
#[tokio::test(flavor = "multi_thread")]
async fn metrics_bounds_match_a_range_widened_to_whole_steps() {
    let fake = fake_tempo::start(0.0).await;
    let dir = tempfile::tempdir().unwrap();
    let api = format!("http://{}", fake.http);
    let manifest = dir.path().join("manifest.db");
    cli(&["gen", "--endpoint", &api, "--protocol", "http", "--traces", "600", "--rate", "30000", "--exporters", "3",
        "--max-push-delay", "400ms", "--flush-interval", "50ms", "--manifest", manifest.to_str().unwrap(), "--seed", "7", "--progress-every", "0"]).await;

    let conn = rusqlite::Connection::open(&manifest).unwrap();
    let which = "id % 2 = 0 AND end_ns - start_ns < 2000000000";
    let moved: Vec<(String, i64, i64)> =
        conn.prepare(&format!("SELECT trace_id, start_ns, end_ns FROM traces WHERE {which}")).unwrap().query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap().map(Result::unwrap).collect();
    let first = moved.iter().map(|t| t.1).min().unwrap();
    let spread = moved.iter().map(|t| t.2).max().unwrap() - first;
    let (s, minute) = (1_000_000_000i64, 60_000_000_000i64);
    // The query's hour starts at its start time plus 1 s, less 1 h; the moved
    // traces start where Tempo's widened range starts and end before the hour,
    // within the same minute.
    let hour_end = loop {
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos() as i64 + s;
        let into = now % minute;
        if into > spread + 2 * s && into < 57 * s {
            break now - into;
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    };
    let by = first - (hour_end - 3600 * s);
    conn.execute(&format!("UPDATE traces SET start_ns = start_ns - ?1, end_ns = end_ns - ?1 WHERE {which}"), [by]).unwrap();
    let ids: Vec<[u8; 16]> = moved.iter().map(|t| hex::decode(&t.0).unwrap().try_into().unwrap()).collect();
    fake.shift(&ids, by as u64);

    let out = dir.path().join("results.json");
    cli(&["query", "--target", &api, "--manifest", manifest.to_str().unwrap(), "--out", out.to_str().unwrap(), "--settle", "0s",
        "--count", "1", "--instances", "1", "--only", "metrics_errors_by,metrics_rate"]).await;
    let results: Value = serde_json::from_str(&std::fs::read_to_string(out).unwrap()).unwrap();
    let queries = by_name(&results);
    assert_eq!(queries.len(), 2);
    for (name, q) in queries {
        assert_eq!(q["errors"], 0, "{name}: {q}");
        assert_eq!(q["checks"]["failed"], 0, "{name}: {q}");
        assert_eq!(q["checks"]["passed"], 1, "{name}: {q}");
    }
}

/// A manifest of every third trace keeps trace by ID exact, so only the
/// trace_* types run on it; every other type is skipped rather than checked
/// against a sample, and a selection of only those is refused.
#[tokio::test(flavor = "multi_thread")]
async fn sampled_manifest_runs_only_trace_by_id() {
    let fake = fake_tempo::start(0.0).await;
    let dir = tempfile::tempdir().unwrap();
    let api = format!("http://{}", fake.http);
    let (summary, results) =
        gen_and_query("grpc", &format!("http://{}", fake.grpc), &api, dir.path(), &["--manifest-every", "3"], &["--strict"]).await;

    assert_eq!(summary["traces"], 600);
    assert_eq!(results["manifest"]["traces"], 200);
    assert_eq!(results["manifest"]["manifest_every"], 3);
    let queries = by_name(&results);
    assert_eq!(queries.len(), 26);
    assert_eq!(queries.iter().filter(|(n, _)| n.starts_with("trace_")).count(), 5);
    for (name, q) in queries {
        if name.starts_with("trace_") {
            assert_eq!(q["checks"]["failed"], 0, "{name}: {q}");
            assert!(q["checks"]["passed"].as_u64().unwrap() >= 1, "{name}: {q}");
        } else {
            assert_eq!(q["requests"], 0, "{name}: {q}");
            assert!(q["skipped_reason"].as_str().unwrap().contains("one trace in 3"), "{name}: {q}");
        }
    }

    let manifest = dir.path().join("manifest.db");
    let only_corr = rubato_bench::Cli::try_parse_from([
        "rubato-bench", "query", "--target", &api, "--manifest", manifest.to_str().unwrap(),
        "--out", dir.path().join("corr.json").to_str().unwrap(), "--settle", "0s", "--only", "corr",
    ])
    .unwrap();
    let err = rubato_bench::run(only_corr).await.unwrap_err().to_string();
    assert!(err.contains("no selected query type can run"), "{err}");

    // Flags that would panic or never finish are refused before any traffic.
    let unused = dir.path().join("unused.db");
    let parse = |extra: &[&str]| rubato_bench::Cli::try_parse_from(["rubato-bench", "gen", "--manifest", unused.to_str().unwrap()].iter().chain(extra));
    assert!(parse(&["--manifest-every", "0"]).is_err());
    assert!(parse(&["--timeline-length", "1h"]).is_err());
    for rate in ["NaN", "inf"] {
        let err = rubato_bench::run(parse(&["--timeline-start", "1h", "--timeline-rate", rate]).unwrap()).await.unwrap_err().to_string();
        assert!(err.contains("finite and positive"), "{rate}: {err}");
    }
}

/// Runs against scripts/tempo-local. Tempo may hold data from earlier runs, so
/// unknown traces are allowed.
#[tokio::test(flavor = "multi_thread")]
async fn real_tempo_returns_correct_results() {
    if std::env::var("RUBATO_BENCH_TEMPO").as_deref() != Ok("1") {
        eprintln!("skipped: set RUBATO_BENCH_TEMPO=1 and start scripts/tempo-local");
        return;
    }
    let api = std::env::var("RUBATO_BENCH_TEMPO_URL").unwrap_or_else(|_| "http://127.0.0.1:23200".into());
    let otlp = std::env::var("RUBATO_BENCH_TEMPO_OTLP").unwrap_or_else(|_| "http://127.0.0.1:24317".into());
    let dir = tempfile::tempdir().unwrap();
    let manifest = dir.path().join("manifest.db");
    let out = dir.path().join("results.json");
    let (manifest, out) = (manifest.to_str().unwrap(), out.to_str().unwrap());
    cli(&["gen", "--endpoint", &otlp, "--traces", "1000", "--rate", "10000", "--max-push-delay", "2s", "--manifest", manifest, "--progress-every", "0"]).await;
    // Tempo makes a trace searchable once it has been idle for trace_idle_period (10 s).
    tokio::time::sleep(std::time::Duration::from_secs(20)).await;
    cli(&["query", "--target", &api, "--manifest", manifest, "--out", out, "--settle", "0s", "--count", "3", "--instances", "3", "--allow-foreign", "--strict"]).await;
    let results: Value = serde_json::from_str(&std::fs::read_to_string(out).unwrap()).unwrap();
    for (name, q) in by_name(&results) {
        assert_eq!(q["errors"], 0, "{name}: {q}");
        assert_eq!(q["checks"]["failed"], 0, "{name}: {q}");
    }
}
