//! A node frozen longer than the lease TTL is adopted by its peer, fences
//! itself when it resumes, acknowledges nothing after that, and every span
//! acknowledged by either node stays retrievable, also after the frozen node
//! restarts and reclaims its directory. A node killed with forwards pending
//! delivers them after its restart.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::*;

/// A cluster member on port `http` with heartbeat `heartbeat_ms`, logging at `log`, with the extra arguments `extra`.
fn spawn(data: &std::path::Path, name: &str, http: u16, heartbeat_ms: u64, log: &str, extra: &[&str]) -> Server {
    let (http, grpc, heartbeat) = (format!("127.0.0.1:{http}"), format!("127.0.0.1:{}", free_port()), heartbeat_ms.to_string());
    let args = ["--data", data.to_str().unwrap(), "--node", name, "--idle-secs", "3600", "--cluster", "--heartbeat-ms", &heartbeat, "--http", &http, "--grpc", &grpc];
    spawn_rubato(log, &[&args[..], extra].concat())
}

async fn members(http: &reqwest::Client, port: u16) -> Vec<String> {
    let Ok(r) = http.get(format!("http://127.0.0.1:{port}/internal/members")).send().await else { return vec![] };
    let v: serde_json::Value = r.json().await.unwrap_or_default();
    v.as_array().map(|a| a.iter().map(|m| m["name"].as_str().unwrap().to_string()).collect()).unwrap_or_default()
}

type Acked = Arc<Mutex<BTreeMap<u64, BTreeSet<u64>>>>;

/// Pushes two-span traces to `port` until `stop`, recording acknowledged spans.
fn writer(http: reqwest::Client, port: u16, first: u64, acked: Acked, stop: Arc<std::sync::atomic::AtomicBool>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut t = first;
        while !stop.load(std::sync::atomic::Ordering::Relaxed) {
            let specs = [span("svc", t * 10 + 1, None, "a"), span("svc", t * 10 + 2, Some(t * 10 + 1), "b")];
            match try_push_http(&http, &format!("http://127.0.0.1:{port}"), trace(tid(t), now_ns(), &specs)).await {
                Ok(r) if r.status() == 200 => {
                    acked.lock().unwrap().entry(t).or_default().extend([t * 10 + 1, t * 10 + 2]);
                }
                _ => tokio::time::sleep(Duration::from_millis(50)).await,
            }
            t += 1;
        }
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn frozen_node_fences_itself_and_loses_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let http = reqwest::Client::builder().timeout(Duration::from_secs(20)).build().unwrap();
    let (pa, pb) = (free_port(), free_port());
    let _a = spawn(dir.path(), "a", pa, 200, "warn", &[]);
    let mut b = spawn(dir.path(), "b", pb, 200, "warn", &[]);
    wait_for("two members", Duration::from_secs(20), async || members(&http, pa).await.len() == 2 && members(&http, pb).await.len() == 2).await;

    let acked: Acked = Arc::default();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let wa = writer(http.clone(), pa, 0, acked.clone(), stop.clone());
    let wb = writer(http.clone(), pb, 1_000_000, acked.clone(), stop.clone());
    tokio::time::sleep(Duration::from_millis(800)).await;

    // Freeze b for twice the lease TTL (12 heartbeats of 200 ms).
    let pid = b.0.id() as i32;
    unsafe { libc::kill(pid, libc::SIGSTOP) };
    let frozen_at = Instant::now();
    // While b is still a member, a push to a with traces that b owns waits for
    // the forward timeout, not the whole request timeout, and keeps the spans.
    let batch: Vec<u64> = (2_000_000..2_000_040).collect();
    let rs: Vec<_> = batch.iter().flat_map(|&t| trace(tid(t), now_ns(), &[span("svc", t * 10 + 1, None, "a")])).collect();
    let pushed_at = Instant::now();
    let r = try_push_http(&http, &format!("http://127.0.0.1:{pa}"), rs).await;
    assert!(r.as_ref().is_ok_and(|r| r.status() == 200), "push during the freeze: {r:?}");
    assert!(pushed_at.elapsed() < Duration::from_secs(5), "push during the freeze took {:?}", pushed_at.elapsed());
    for t in &batch {
        acked.lock().unwrap().entry(*t).or_default().insert(t * 10 + 1);
    }
    wait_for("a alone", Duration::from_secs(20), async || members(&http, pa).await == ["a"]).await;
    tokio::time::sleep(Duration::from_millis(4800).saturating_sub(frozen_at.elapsed())).await;
    let acked_before_resume = acked.lock().unwrap().len();
    unsafe { libc::kill(pid, libc::SIGCONT) };

    // b notices that a holds its lease and exits without acknowledging anything more.
    let status = b.wait_exit(Duration::from_secs(10)).await;
    assert_eq!(status.code(), Some(2), "frozen node exits as fenced");
    tokio::time::sleep(Duration::from_millis(500)).await;
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    wa.await.unwrap();
    wb.await.unwrap();
    let acked_now = acked.lock().unwrap().clone();
    assert!(acked_now.len() > acked_before_resume, "a kept accepting while b was frozen");
    assert!(acked_now.keys().any(|t| *t >= 1_000_000), "b acknowledged pushes before the freeze");
    verify_acked(&http, &format!("http://127.0.0.1:{pa}"), &acked_now, "after fencing").await;

    // b restarts, reclaims its directory from a, and serves everything again.
    drop(b);
    let _b = spawn(dir.path(), "b", pb, 200, "warn", &[]);
    wait_for("b rejoins", Duration::from_secs(30), async || members(&http, pa).await.len() == 2 && members(&http, pb).await.len() == 2).await;
    verify_acked(&http, &format!("http://127.0.0.1:{pb}"), &acked_now, "after reclaim").await;
}

/// Spans of one trace that node `port` holds itself, from its own stores.
async fn local_spans(http: &reqwest::Client, port: u16, t: u64) -> usize {
    use prost::Message;
    let Ok(r) = http.get(format!("http://127.0.0.1:{port}/internal/trace/{}", hex::encode(tid(t)))).send().await else { return 0 };
    if r.status() != 200 {
        return 0;
    }
    let td = opentelemetry_proto::tonic::trace::v1::TracesData::decode(r.bytes().await.unwrap()).unwrap();
    rubato::otlp::span_count(&td.resource_spans)
}

/// A node killed while its forwards to a peer are still pending replays them
/// from its WAL after the restart and forwards them to their owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn pending_forwards_survive_a_kill_of_the_receiving_node() {
    let dir = tempfile::tempdir().unwrap();
    let http = reqwest::Client::builder().timeout(Duration::from_secs(20)).build().unwrap();
    let (pa, pb) = (free_port(), free_port());
    // A 1 s heartbeat gives a 12 s lease, so b does not adopt a's directory
    // while a is down. A forwarding node answers lookups of a forwarded trace
    // for the query timeout, which is short here so that the test sees where
    // each trace lives.
    let spawn = |name: &str, port: u16| spawn(dir.path(), name, port, 1000, "error", &["--query-timeout-secs", "2"]);
    let a = spawn("a", pa);
    let b = spawn("b", pb);
    let both = async || members(&http, pa).await.len() == 2 && members(&http, pb).await.len() == 2;
    wait_for("two members", Duration::from_secs(30), both).await;

    // The first span of each trace, pushed to a, shows which traces b owns.
    let push = async |t: u64, s: u64| {
        let r = push_http(&http, &format!("http://127.0.0.1:{pa}"), trace(tid(t), now_ns(), &[span("svc", t * 10 + s, None, "op")])).await;
        assert_eq!(r.status(), 200, "push of trace {t}");
    };
    for t in 0..40 {
        push(t, 1).await;
    }
    let mut on_b = Vec::new();
    wait_for("first spans forwarded", Duration::from_secs(20), async || {
        on_b.clear();
        for t in 0..40 {
            if local_spans(&http, pb, t).await == 1 {
                on_b.push(t);
            }
        }
        !on_b.is_empty() && on_b.len() < 40 && futures_util::future::join_all((0..40).map(|t| local_spans(&http, pa, t))).await.iter().zip(0..40).all(|(n, t)| (*n == 1) != on_b.contains(&t))
    })
    .await;

    // b stops answering; a acknowledges second spans for b's traces, and its
    // forwards wait for b until a is killed.
    unsafe { libc::kill(b.0.id() as i32, libc::SIGSTOP) };
    for &t in &on_b {
        push(t, 2).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    drop(a);
    unsafe { libc::kill(b.0.id() as i32, libc::SIGCONT) };

    let _a = spawn("a", pa);
    wait_for("a rejoins", Duration::from_secs(30), both).await;
    wait_for("replayed spans forwarded to b", Duration::from_secs(30), async || {
        for &t in &on_b {
            if local_spans(&http, pb, t).await != 2 || local_spans(&http, pa, t).await != 0 {
                return false;
            }
        }
        true
    })
    .await;
    let acked: BTreeMap<u64, BTreeSet<u64>> = (0..40).map(|t| (t, if on_b.contains(&t) { BTreeSet::from([t * 10 + 1, t * 10 + 2]) } else { BTreeSet::from([t * 10 + 1]) })).collect();
    verify_acked(&http, &format!("http://127.0.0.1:{pa}"), &acked, "after the restart").await;
    drop(b);
}
