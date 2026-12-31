//! Data written by earlier versions stays readable. Each directory under
//! `tests/fixtures/` holds one cluster node's directory as a release left it
//! after a SIGKILL: segments in that release's format, a catalog, a WAL
//! holding traces not yet written to segments, and an active lease. The
//! current version takes the directory over, replays the WAL, and returns
//! every trace the release acknowledged, by trace ID and by an indexed
//! search, exactly once.
//!
//! A release adds its fixture by running the ignored `write_fixture` test
//! with `RUBATO_FIXTURE_BIN` set to its binary, then committing
//! `tests/fixtures/<RUBATO_FIXTURE_NAME>`.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use common::*;

/// Traces 0..CUT are written to segments; CUT..TRACES stay in the WAL.
const TRACES: u64 = 12;
const CUT: u64 = 6;

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures")
}

/// The spans of trace `t`, with their IDs: a server span carrying the user
/// ID, and one child per trace number modulo 3.
fn fixture_trace(t: u64) -> (Vec<opentelemetry_proto::tonic::trace::v1::ResourceSpans>, BTreeSet<u64>) {
    let mut root = span("svc", t * 10 + 1, None, "op");
    root.attrs = vec![kv("user_id", s(&format!("u{}", t % 2)))];
    let mut spans = vec![root];
    let mut ids = BTreeSet::from([t * 10 + 1]);
    for c in 0..t % 3 {
        spans.push(span("svc", t * 10 + 2 + c, Some(t * 10 + 1), "child"));
        ids.insert(t * 10 + 2 + c);
    }
    (trace(tid(t), now_ns() - 600_000_000_000, &spans), ids)
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        if e.file_type().unwrap().is_dir() {
            copy_dir(&e.path(), &to.join(e.file_name()));
        } else {
            std::fs::copy(e.path(), to.join(e.file_name())).unwrap();
        }
    }
}

/// Writes a fixture with the binary at RUBATO_FIXTURE_BIN into
/// tests/fixtures/RUBATO_FIXTURE_NAME.
#[tokio::test]
#[ignore = "run once per release with RUBATO_FIXTURE_BIN and RUBATO_FIXTURE_NAME"]
async fn write_fixture() {
    let bin = std::env::var("RUBATO_FIXTURE_BIN").expect("RUBATO_FIXTURE_BIN");
    let name = std::env::var("RUBATO_FIXTURE_NAME").expect("RUBATO_FIXTURE_NAME");
    let data = tempfile::tempdir().unwrap();
    let (http_port, grpc_port) = (free_port(), free_port());
    let addr = format!("127.0.0.1:{http_port}");
    let d = data.path().to_str().unwrap().to_string();
    let args = ["--data", &d, "--node", "n1", "--http", &addr, "--grpc", &format!("127.0.0.1:{grpc_port}"), "--cluster", "--advertise", &addr, "--heartbeat-ms", "200", "--idle-secs", "1"];
    let mut child = Command::new(&bin).args(args).env("RUST_LOG", "warn").stdout(Stdio::null()).spawn().unwrap();
    let http = reqwest::Client::new();
    let base = format!("http://{addr}");
    wait_for("ready", Duration::from_secs(30), async || http.get(format!("{base}/ready")).send().await.is_ok_and(|r| r.status() == 200)).await;
    for t in 0..CUT {
        assert_eq!(push_http(&http, &base, fixture_trace(t).0).await.status(), 200);
    }
    let segments = data.path().join("nodes/n1/segments");
    let written = || std::fs::read_dir(&segments).map(|d| d.flatten().any(|e| e.path().extension().is_some_and(|x| x == "idx"))).unwrap_or(false);
    wait_for("a segment", Duration::from_secs(30), async || written()).await;
    for t in CUT..TRACES {
        assert_eq!(push_http(&http, &base, fixture_trace(t).0).await.status(), 200);
    }
    child.kill().unwrap();
    child.wait().unwrap();
    let out = fixtures().join(&name);
    assert!(!out.exists(), "{} exists", out.display());
    copy_dir(&data.path().join("nodes"), &out.join("nodes"));
    eprintln!("wrote {}", out.display());
}

/// Every fixture opens in the current version with all its traces.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_release_fixture_opens_with_all_its_traces() {
    let names: Vec<String> = std::fs::read_dir(fixtures()).unwrap().flatten().filter(|e| e.path().is_dir()).map(|e| e.file_name().into_string().unwrap()).collect();
    assert!(!names.is_empty(), "no fixtures under {}", fixtures().display());
    let expected: BTreeMap<u64, BTreeSet<u64>> = (0..TRACES).map(|t| (t, fixture_trace(t).1)).collect();
    let http = reqwest::Client::new();
    for name in names {
        let data = tempfile::tempdir().unwrap();
        copy_dir(&fixtures().join(&name).join("nodes"), &data.path().join("nodes"));
        // The fixture's traces are as old as the fixture: retention must not
        // expire them, and searches cover all time.
        let store = rubato::store::StoreConfig { retention: Duration::from_secs(100 * 365 * 86400), ..test_store_config() };
        let srv = try_start(data.path(), "n1", store, Some(cluster_config(Duration::from_millis(200)))).await.unwrap_or_else(|e| panic!("{name}: {e:#}"));
        let base = format!("http://{}", srv.http);
        assert_eq!(srv.node.store.unopened_segments(), 0, "{name}: unopened segments");
        verify_acked(&http, &base, &expected, &name).await;
        let end = (now_ns() / 1_000_000_000 + 60).to_string();
        let found = search_with(&http, &base, &[("q", r#"{ span.user_id = "u1" }"#), ("limit", "100"), ("start", "1"), ("end", &end)]).await.ids;
        let want: BTreeSet<String> = (0..TRACES).filter(|t| t % 2 == 1).map(|t| rubato::tempo_json::trace_id_hex(&tid(t))).collect();
        assert_eq!(found, want, "{name}: indexed search");
        srv.shutdown().await.unwrap();
    }
}
