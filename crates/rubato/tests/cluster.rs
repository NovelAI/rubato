//! In a cluster, every trace is stored whole on one owner, is retrievable from
//! any node, and stays retrievable when its node crashes (another node adopts
//! the directory and replays its WAL) and when the node returns and reclaims it.

mod common;

use std::collections::{BTreeSet, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use common::*;
use rubato::cluster::ClusterConfig;
use rubato::store::StoreConfig;

fn cluster_cfg() -> ClusterConfig {
    ClusterConfig { request_timeout: Duration::from_secs(10), ..cluster_config(Duration::from_millis(200)) }
}

/// A member whose traces stay live, so that a crash leaves them in the WAL only.
async fn start_member(data: &Path, name: &str) -> rubato::Running {
    start_member_with(data, name, cluster_cfg(), idle_config()).await
}

async fn start_member_with(data: &Path, name: &str, cfg: ClusterConfig, store: StoreConfig) -> rubato::Running {
    try_start(data, name, store, Some(cfg)).await.expect("start member")
}

/// Members n1, n2 and n3, once each sees all three.
async fn start_three(data: &Path) -> (rubato::Running, rubato::Running, rubato::Running) {
    let (n1, n2, n3) = (start_member(data, "n1").await, start_member(data, "n2").await, start_member(data, "n3").await);
    wait_for("three members", Duration::from_secs(10), async || [&n1, &n2, &n3].iter().all(|r| member_names(r) == ["n1", "n2", "n3"])).await;
    (n1, n2, n3)
}

/// Whether trace `t` is live on its owner among `members` and on no other node.
fn owned_only(nodes: &[&rubato::Running], members: &[rubato::membership::Member], t: u64) -> bool {
    let owner = rubato::cluster::rendezvous(members, &tid(t)).unwrap().name.clone();
    nodes.iter().all(|r| r.node.store.live.get(&tid(t)).is_some() == (r.node.name == owner))
}

/// A span of trace `t` whose `user_id` is `user`.
fn user_span(t: u64, user: &str) -> SpanSpec {
    let mut sp = span("back", t + 1, None, "SELECT");
    sp.attrs = vec![kv("user_id", s(user))];
    sp
}

/// A TCP proxy to `target` that holds each request that starts with one of
/// the prefixes of `delays` for its delay.
async fn slow_proxy(target: Arc<std::sync::OnceLock<std::net::SocketAddr>>, delays: Vec<(&'static [u8], Duration)>) -> std::net::SocketAddr {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((c, _)) = l.accept().await {
            let (t, delays) = (*target.get().unwrap(), delays.clone());
            tokio::spawn(async move {
                let Ok(s) = tokio::net::TcpStream::connect(t).await else { return };
                let ((mut cr, mut cw), (mut sr, mut sw)) = (c.into_split(), s.into_split());
                tokio::spawn(async move { tokio::io::copy(&mut sr, &mut cw).await });
                let mut buf = vec![0u8; 1 << 16];
                while let Ok(n @ 1..) = cr.read(&mut buf).await {
                    if let Some((_, d)) = delays.iter().find(|(p, _)| buf[..n].starts_with(p)) {
                        tokio::time::sleep(*d).await;
                    }
                    if sw.write_all(&buf[..n]).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    addr
}

async fn push_two_parts(http: &reqwest::Client, a: &rubato::Running, b: &rubato::Running, t: u64) {
    let specs = [span("front", t * 10 + 1, None, "GET"), span("back", t * 10 + 2, Some(t * 10 + 1), "SELECT")];
    let base_ns = now_ns();
    for (srv, spec) in [(a, &specs[..1]), (b, &specs[1..])] {
        let r = push_http(http, &format!("http://{}", srv.http), trace(tid(t), base_ns, spec)).await;
        assert_eq!(r.status(), 200, "push of trace {t}");
    }
    // Readable at once, also while a part still waits on its receiving node
    // to be forwarded.
    let v: serde_json::Value = http.get(format!("http://{}/api/v2/traces/{}", a.http, hex::encode(tid(t)))).send().await.unwrap().json().await.unwrap();
    assert_eq!(span_ids_v2(&v).len(), 2, "trace {t} right after its pushes: {v}");
}

/// Trace IDs that `{ name = "SELECT" }` finds through `via`; every test trace has that span.
async fn search_all(http: &reqwest::Client, via: &rubato::Running) -> BTreeSet<String> {
    search(http, &format!("http://{}", via.http), r#"{ name = "SELECT" }"#, 1000).await.ids
}

fn ids(r: std::ops::Range<u64>) -> BTreeSet<String> {
    r.map(|t| rubato::tempo_json::trace_id_hex(&tid(t))).collect()
}

async fn assert_whole(http: &reqwest::Client, via: &rubato::Running, traces: impl Iterator<Item = u64>, label: &str) {
    for t in traces {
        let r = http.get(format!("http://{}/api/v2/traces/{}", via.http, hex::encode(tid(t)))).send().await.unwrap();
        assert_eq!(r.status(), 200, "{label}: trace {t}");
        assert_eq!(span_ids_v2(&r.json().await.unwrap()).len(), 2, "{label}: trace {t} spans");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn ownership_forwarding_adoption_and_reclaim() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path();
    let http = reqwest::Client::new();
    let (n1, n2, n3) = start_three(data).await;
    let all = |r: &rubato::Running| member_names(r) == ["n1", "n2", "n3"];

    // The two parts of each trace arrive at different nodes and meet at the owner.
    for t in 0..60 {
        push_two_parts(&http, &n1, &n2, t).await;
    }
    // A push is acknowledged once the receiving node stored it; the forwarder
    // then moves each trace to its owner and drops it on the receiving node.
    let holders = |t: u64| -> Vec<String> {
        [&n1, &n2, &n3].iter().filter(|r| r.node.store.live.get(&tid(t)).is_some()).map(|r| r.node.name.clone()).collect()
    };
    wait_for("traces forwarded to their owners", Duration::from_secs(10), async || (0..60).all(|t| holders(t).len() == 1)).await;
    let mut owners = HashSet::new();
    for t in 0..60 {
        let holders = holders(t);
        assert_eq!(holders.len(), 1, "trace {t} is on {holders:?}");
        assert_eq!(rubato::otlp::span_count(&n1.node.store.live.get(&tid(t)).or(n2.node.store.live.get(&tid(t))).or(n3.node.store.live.get(&tid(t))).unwrap()), 2);
        owners.insert(holders[0].clone());
    }
    assert_eq!(owners.len(), 3, "rendezvous hashing spreads traces over all nodes");
    let metrics = http.get(format!("http://{}/metrics", n1.http)).send().await.unwrap().text().await.unwrap();
    for h in ["rubato_push_seconds", "rubato_forward_seconds", "rubato_wal_append_seconds", "rubato_wal_write_seconds", "rubato_wal_sink_seconds"] {
        let count = metrics.lines().find(|l| l.starts_with(&format!("{h}_count"))).and_then(|l| l.rsplit(' ').next()?.parse::<u64>().ok());
        assert!(count.is_some_and(|c| c > 0), "{h} counted no observations");
    }
    assert_whole(&http, &n3, 0..60, "before crash").await;
    assert_eq!(search_all(&http, &n1).await, ids(0..60), "search gathers from all nodes");
    let on_n3: Vec<u64> = (0..60).filter(|t| n3.node.store.live.get(&tid(*t)).is_some()).collect();

    // n3 crashes with its traces only in its WAL. A survivor adopts its directory.
    n3.crash().await;
    let two = |r: &rubato::Running| member_names(r) == ["n1", "n2"];
    wait_for("n3 leaves", Duration::from_secs(10), async || two(&n1) && two(&n2)).await;
    let adopted = |r: &rubato::Running| r.node.adopted.read().iter().any(|(n, _)| n == "n3");
    wait_for("adoption", Duration::from_secs(10), async || adopted(&n1) || adopted(&n2)).await;
    assert!(!on_n3.is_empty());
    assert_whole(&http, &n1, on_n3.iter().copied(), "after adoption").await;
    assert_whole(&http, &n2, 0..60, "after adoption, all").await;
    assert_eq!(search_all(&http, &n2).await, ids(0..60), "search covers the adopted directory");

    // New traces go to the two remaining owners only.
    for t in 60..90 {
        push_two_parts(&http, &n2, &n1, t).await;
    }
    assert_whole(&http, &n1, 60..90, "pushed during the outage").await;

    // n3 returns, asks the adopter to release its directory, and serves it again.
    let n3 = start_member(data, "n3").await;
    wait_for("n3 rejoins", Duration::from_secs(15), async || all(&n1) && all(&n2) && all(&n3)).await;
    assert!(!adopted(&n1) && !adopted(&n2), "adopter released n3");
    assert_whole(&http, &n3, 0..90, "after reclaim").await;
    assert_eq!(search_all(&http, &n1).await, ids(0..90), "search after reclaim");

    // Tag values come from every node: each trace has a unique span name, and
    // each node's segments hold only the traces it owns.
    let base_ns = now_ns();
    for t in 1000..1012u64 {
        push_http(&http, &format!("http://{}", n1.http), trace(tid(t), base_ns, &[span("front", t * 10, None, &format!("unique-{t}"))])).await;
    }
    for r in [&n1, &n2, &n3] {
        cut(&r.node.store).await;
    }
    let owners: HashSet<&str> = (1000..1012u64)
        .flat_map(|t| [&n1, &n2, &n3].into_iter().filter(move |r| r.node.store.find_trace(&tid(t)).unwrap().is_some()).map(|r| r.node.name.as_str()))
        .collect();
    assert!(owners.len() > 1, "unique traces spread over nodes: {owners:?}");
    let v: serde_json::Value = http.get(format!("http://{}/api/v2/search/tag/name/values", n1.http)).send().await.unwrap().json().await.unwrap();
    let names: HashSet<&str> = v["tagValues"].as_array().unwrap().iter().map(|x| x["value"].as_str().unwrap()).collect();
    for t in 1000..1012u64 {
        assert!(names.contains(format!("unique-{t}").as_str()), "tag value unique-{t} missing: {v}");
    }
    // A metrics range that no part can evaluate is the caller's error.
    let now = (now_ns() / 1_000_000_000).to_string();
    for path in ["query_range", "query"] {
        let r = http.get(format!("http://{}/api/metrics/{path}", n1.http)).query(&[("q", "{ } | count_over_time()"), ("start", &now), ("end", &now)]).send().await.unwrap();
        assert_eq!(r.status(), 400, "{path} with start = end");
    }

    let nodes: Vec<Arc<rubato::node::Node>> = vec![n1.node.clone(), n2.node.clone(), n3.node.clone()];
    for r in [n1, n2, n3] {
        r.shutdown().await.unwrap();
    }
    for n in nodes {
        assert_eq!(n.store.live.traces(), 0, "{}: live traces written on shutdown", n.name);
    }
    for name in ["n1", "n2", "n3"] {
        let l = rubato::cluster::read_current_lease(&rubato::node_dir(data, name)).unwrap();
        assert_eq!(l.state, rubato::cluster::LeaseState::Released, "{name} lease released");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn segments_of_a_crashed_node_stay_readable_before_adoption() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path();
    let http = reqwest::Client::new();
    // A long TTL (12 s) keeps the crashed node a member while the test queries.
    let start_slow = async |name: &str| start_member_with(data, name, cluster_config(Duration::from_secs(1)), test_store_config()).await;
    let n1 = start_slow("n1").await;
    let n2 = start_slow("n2").await;
    let both = |r: &rubato::Running| member_names(r) == ["n1", "n2"];
    wait_for("two members", Duration::from_secs(10), async || both(&n1) && both(&n2)).await;
    for t in 0..40 {
        push_two_parts(&http, &n1, &n2, t).await;
    }
    let on_n2: Vec<u64> = (0..40).filter(|t| n2.node.store.live.get(&tid(*t)).is_some()).collect();
    assert!(!on_n2.is_empty());
    for t in 600..620u64 {
        push_http(&http, &format!("http://{}", n2.http), trace(tid(t), now_ns(), &[span("front", t, None, &format!("only-{t}"))])).await;
    }
    let s2 = n2.node.store.clone();
    wait_for("n2 segments", Duration::from_secs(10), async || s2.live.traces() == 0 && n1.node.store.live.traces() == 0).await;
    let names_on_n2: Vec<String> = (600..620u64).filter(|t| n1.node.store.find_trace(&tid(*t)).unwrap().is_none()).map(|t| format!("only-{t}")).collect();
    assert!(!names_on_n2.is_empty());

    // Traces that n2 holds only in its WAL when it crashes.
    for t in 700..710u64 {
        push_http(&http, &format!("http://{}", n2.http), trace(tid(t), now_ns(), &[span("front", t, None, "wal-only")])).await;
    }
    n2.crash().await;
    let wal_only: Vec<u64> = (700..710u64).filter(|t| n1.node.store.find_trace(&tid(*t)).unwrap().is_none()).collect();
    assert!(!wal_only.is_empty());
    assert!(both(&n1), "n2 is still a member, so n1 sends it queries");
    assert_whole(&http, &n1, on_n2.iter().copied(), "through the view of n2's directory").await;
    // The view lacks n2's live traces, so the search reports n2 as missing.
    let v = search(&http, &format!("http://{}", n1.http), "{ }", 5).await.body;
    assert_eq!(v["metrics"]["totalJobs"].as_u64(), v["metrics"]["completedJobs"].as_u64().map(|c| c + 1), "a view counts as a failed part: {}", v["metrics"]);
    let t: serde_json::Value =
        http.get(format!("http://{}/api/v2/traces/{}", n1.http, hex::encode(tid(on_n2[0])))).send().await.unwrap().json().await.unwrap();
    assert_eq!(t["status"], "PARTIAL", "a trace read through a view is marked partial");
    // Tag values come from the view's segments.
    let v: serde_json::Value = http.get(format!("http://{}/api/v2/search/tag/name/values", n1.http)).send().await.unwrap().json().await.unwrap();
    let names: HashSet<&str> = v["tagValues"].as_array().unwrap().iter().map(|x| x["value"].as_str().unwrap()).collect();
    assert!(names_on_n2.iter().all(|n| names.contains(n.as_str())), "{names_on_n2:?} in {v}");
    assert!(both(&n1), "answered before n2's lease expired");

    // n1 adopts n2's directory once its lease expires, and the adoption fails
    // while the segments cannot be written. The released lease says the
    // segments are incomplete, so a lookup that finds nothing through the
    // view reports a missing part instead of an absent trace.
    let n2_segs = rubato::node_dir(data, "n2").join("segments");
    std::fs::set_permissions(&n2_segs, std::os::unix::fs::PermissionsExt::from_mode(0o555)).unwrap();
    let lease = || rubato::cluster::read_current_lease(&rubato::node_dir(data, "n2")).unwrap();
    wait_for("failed adoption", Duration::from_secs(30), async || lease().state == rubato::cluster::LeaseState::Released).await;
    assert!(!lease().complete, "released without its WAL replayed");
    // A heartbeat later, n1 reads the released directory through a view.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let r = http.get(format!("http://{}/api/v2/traces/{}", n1.http, hex::encode(tid(wal_only[0])))).send().await.unwrap();
    let (code, body) = (r.status(), r.text().await.unwrap());
    assert_eq!((code.as_u16(), body.as_str()), (500, "trace not found, and 1 of the parts of the data that may hold it did not answer or could not be read"));
    let c1 = n1.node.cluster.as_ref().unwrap();
    assert_eq!(c1.viewed(), ["n2"]);
    std::fs::set_permissions(&n2_segs, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    // Once n1 adopts the directory, a query a lease TTL (12 s) later drops
    // the view, which keeps the files it last listed open.
    wait_for("adoption", Duration::from_secs(30), async || n1.node.adopted.read().iter().any(|(n, _)| n == "n2")).await;
    tokio::time::sleep(Duration::from_secs(13)).await;
    assert_whole(&http, &n1, on_n2.iter().copied(), "through the adopted store").await;
    assert!(c1.viewed().is_empty(), "views after adoption: {:?}", c1.viewed());

    // A shutdown whose final cut fails leaves the lease unreleased, so views
    // of the directory stay marked incomplete until a holder replays its WAL.
    push_http(&http, &format!("http://{}", n1.http), trace(tid(500), now_ns(), &[span("front", 1, None, "unwritten")])).await;
    let segs = rubato::node_dir(data, "n1").join("segments");
    std::fs::set_permissions(&segs, std::os::unix::fs::PermissionsExt::from_mode(0o555)).unwrap();
    let r = n1.shutdown().await;
    std::fs::set_permissions(&segs, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    assert!(r.is_err(), "the final cut fails");
    let l = rubato::cluster::read_current_lease(&rubato::node_dir(data, "n1")).unwrap();
    assert_ne!(l.state, rubato::cluster::LeaseState::Released);
}

/// A directory released by a clean shutdown is read through a view by every
/// node that coordinates a query, not only by the node that will adopt it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn every_coordinator_reads_a_released_directory() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path();
    let http = reqwest::Client::new();
    let (n1, n2, n3) = start_three(data).await;
    for t in 0..60u64 {
        push_http(&http, &format!("http://{}", n3.http), trace(tid(t), now_ns(), &[span("back", t, None, "SELECT")])).await;
    }
    n3.shutdown().await.unwrap();
    // Within the TTL, before anyone adopts the released directory.
    tokio::time::sleep(Duration::from_millis(500)).await;
    for via in [&n1, &n2] {
        assert_eq!(search_all(&http, via).await, ids(0..60), "via {}", via.node.name);
    }
    for r in [n1, n2] {
        r.shutdown().await.unwrap();
    }
}

/// Search hits and the failed-part count of `{ name = "SELECT" }` through `node`.
async fn search_node(node: &Arc<rubato::node::Node>) -> (HashSet<[u8; 16]>, u32) {
    let now = now_ns();
    let req = rubato::node::SearchRequest { query: r#"{ name = "SELECT" }"#.into(), start_ns: now - 3_600_000_000_000, end_ns: now + 60_000_000_000, limit: 10_000, spss: 3 };
    let r = node.search(req).await.unwrap();
    (r.hits.iter().map(|h| h.trace_id).collect(), r.failed_nodes)
}

/// The total of `count_over_time()` through `node`, with the failed-part count.
async fn count_node(node: &Arc<rubato::node::Node>) -> (f64, u32) {
    let (start, end) = (now_ns() - 3_600_000_000_000, now_ns() + 60_000_000_000);
    let (series, failed) = node.metrics("{ } | count_over_time()".into(), start, end, end - start).await.unwrap();
    (series.iter().flat_map(|s| s.samples.iter()).map(|s| s.1).sum(), failed)
}

/// While a crashed node's directory is adopted, and while its node takes it
/// back, every query through every node counts its spans once and finds them
/// all, or reports a failed part.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn queries_cover_a_directory_once_through_adoption_and_reclaim() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().to_path_buf();
    let http = reqwest::Client::new();
    let (n1, n2, n3) = start_three(&data).await;
    for t in 0..60u64 {
        let r = push_http(&http, &format!("http://{}", n1.http), trace(tid(t), now_ns(), &[span("back", t + 1, None, "SELECT")])).await;
        assert_eq!(r.status(), 200);
    }
    // Each trace on its owner alone: the receiving node holds every trace
    // until the forwarder moves it.
    let members = n1.node.cluster.as_ref().unwrap().members();
    let forwarded = |t: u64| owned_only(&[&n1, &n2, &n3], &members, t);
    wait_for("forwarded", Duration::from_secs(10), async || (0..60).all(forwarded)).await;
    let on_n3: Vec<[u8; 16]> = (0..60u64).filter(|t| n3.node.store.live.get(&tid(*t)).is_some()).map(tid).collect();
    assert!(!on_n3.is_empty());
    for r in [&n1, &n2, &n3] {
        cut(&r.node.store).await;
    }
    n3.crash().await;
    let adopted = |r: &rubato::Running| r.node.adopted.read().iter().any(|(n, _)| n == "n3");
    // Each sample: coordinator, phase, and what went wrong.
    let mut wrong: Vec<(String, &str, String)> = Vec::new();
    let mut check = async |phase: &'static str, nodes: [&rubato::Running; 2]| {
        for r in nodes {
            let (c, failed) = count_node(&r.node).await;
            if c > 60.0 || (c < 60.0 && failed == 0) {
                wrong.push((r.node.name.clone(), phase, format!("count {c} with {failed} failed")));
            }
            let (hits, failed) = search_node(&r.node).await;
            let missing = on_n3.iter().filter(|t| !hits.contains(*t)).count();
            if missing > 0 && failed == 0 {
                wrong.push((r.node.name.clone(), phase, format!("{missing} of n3's traces missing with nothing failed")));
            }
        }
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let mut settled: Option<std::time::Instant> = None;
    while settled.is_none_or(|s| s.elapsed() < Duration::from_secs(2)) && std::time::Instant::now() < deadline {
        check("adoption", [&n1, &n2]).await;
        if settled.is_none() && (adopted(&n1) || adopted(&n2)) {
            settled = Some(std::time::Instant::now());
        }
    }
    assert!(settled.is_some(), "n3 adopted");
    let d = data.clone();
    let restart = tokio::spawn(async move { start_member(&d, "n3").await });
    let mut finished: Option<std::time::Instant> = None;
    while finished.is_none_or(|f| f.elapsed() < Duration::from_secs(1)) {
        check("reclaim", [&n1, &n2]).await;
        if finished.is_none() && restart.is_finished() {
            finished = Some(std::time::Instant::now());
        }
    }
    let n3 = restart.await.unwrap();
    for r in [&n1, &n2, &n3] {
        let (c, failed) = count_node(&r.node).await;
        assert_eq!((c, failed), (60.0, 0), "after the reclaim, through {}", r.node.name);
    }
    for r in [n1, n2, n3] {
        let _ = r.shutdown().await;
    }
    assert!(wrong.is_empty(), "{} wrong answers, e.g. {:?}", wrong.len(), &wrong[..wrong.len().min(5)]);
}

/// A search asks each node for its share of the limit, so a query that every
/// node can fill reads about the limit in all, not the limit per node. When
/// one node holds most matches, or every node holds the same traces, the
/// search still returns the limit within three rounds, without searching a
/// node again that returned all it had; a node holding an adopted directory
/// is asked for both shares; and a most-recent search still returns the
/// newest traces of the whole cluster.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn searches_split_the_limit_over_nodes() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().to_path_buf();
    let http = reqwest::Client::new();
    let (n1, n2, n3) = start_three(&data).await;
    // 60 traces of user "even" spread over the nodes by owner; user "lopsided"
    // has 9 traces owned by n1 and 1 by n2; user "recent" has 2 older traces
    // on each of n2 and n3, and its 3 newest on n1.
    let members = n1.node.cluster.as_ref().unwrap().members();
    let owner = |t: u64| rubato::cluster::rendezvous(&members, &tid(t)).unwrap().name.clone();
    let mut lopsided: Vec<u64> = (1000..2000).filter(|t| owner(*t) == "n1").take(9).collect();
    lopsided.extend((1000..2000).filter(|t| owner(*t) == "n2").take(1));
    let mut recent: Vec<u64> = ["n2", "n3"].iter().flat_map(|n| (2000..3000).filter(|t| owner(*t) == *n).take(2)).collect();
    let newest: Vec<u64> = (3000..4000).filter(|t| owner(*t) == "n1").take(3).collect();
    recent.extend(&newest);
    let base = now_ns() - 10_000_000_000;
    let users = (0..60u64).map(|t| (t, "even")).chain(lopsided.iter().map(|t| (*t, "lopsided"))).chain(recent.iter().map(|t| (*t, "recent")));
    for (t, user) in users {
        assert_eq!(push_http(&http, &format!("http://{}", n2.http), trace(tid(t), base + t * 1_000_000, &[user_span(t, user)])).await.status(), 200);
    }
    let forwarded = |t: u64| owned_only(&[&n1, &n2, &n3], &members, t);
    wait_for("forwarded", Duration::from_secs(10), async || (0..60).chain(lopsided.iter().copied()).chain(recent.iter().copied()).all(forwarded)).await;
    // In segments the index picks the traces a search visits; live, it visits every trace.
    for r in [&n1, &n2, &n3] {
        cut(&r.node.store).await;
    }

    let search = async |q: &str, limit: usize| -> (BTreeSet<String>, u64) {
        let got = search(&http, &format!("http://{}", n3.http), q, limit).await;
        (got.ids, got.body["metrics"]["inspectedTraces"].as_u64().unwrap())
    };
    let (found, visited) = search(r#"{ span.user_id = "even" }"#, 9).await;
    assert_eq!(found.len(), 9);
    assert!(found.is_subset(&ids(0..60)));
    // The whole limit on each node would visit at least 27; a share of 3, at most
    // a few more than 9, as a node's scan threads finish the traces they hold.
    assert!(visited < 18, "a limit of 9 over three nodes visited {visited} traces");
    // Store searches on every node, adopted directories included.
    let searches = |nodes: &[&rubato::Running]| -> usize { nodes.iter().flat_map(|r| r.node.local_stores().1).map(|s| s.stats.searches.load(std::sync::atomic::Ordering::Relaxed)).sum() };
    let before = searches(&[&n1, &n2, &n3]);
    let (found, _) = search(r#"{ span.user_id = "lopsided" }"#, 10).await;
    assert_eq!(found, lopsided.iter().map(|t| rubato::tempo_json::trace_id_hex(&tid(*t))).collect::<BTreeSet<_>>(), "every lopsided match");
    assert_eq!(searches(&[&n1, &n2, &n3]) - before, 4, "round 2 asks only n1, which filled its share of 4");
    // 12 traces of user "shared" stored on every node, as a trace is while
    // its directory moves: each round's distinct hits fall short.
    for t in 5000..5012u64 {
        let rs = trace(tid(t), base, &[user_span(t, "shared")]);
        for r in [&n1, &n2, &n3] {
            r.node.ingest_owned(vec![rubato::otlp::SplitTrace::from_fragment(tid(t), rs.clone())]).await.unwrap();
        }
    }
    // In segments every node visits them in trace ID order and returns the same ones.
    for r in [&n1, &n2, &n3] {
        cut(&r.node.store).await;
    }
    let (found, visited) = search(r#"{ span.user_id = "shared" }"#, 10).await;
    assert_eq!(found.len(), 10);
    // Shares of 4, 6 and the whole limit visit 60; raising the share by one
    // per round would visit 147.
    assert!(visited <= 70, "the shared traces took {visited} visits");
    let (found, _) = search(r#"{ span.user_id = "recent" } with(most_recent=true)"#, 3).await;
    assert_eq!(found, newest.iter().map(|t| rubato::tempo_json::trace_id_hex(&tid(*t))).collect::<BTreeSet<_>>(), "the newest traces of the cluster");

    // After n3 crashes and a survivor adopts its directory, that survivor is
    // asked for two shares of 3, so one round finds 9 of the 60 "even" traces.
    n3.crash().await;
    let adopted = |r: &rubato::Running| r.node.adopted.read().iter().any(|(n, _)| n == "n3");
    wait_for("adoption", Duration::from_secs(10), async || adopted(&n1) || adopted(&n2)).await;
    // The coordinator learns holders from leases, a heartbeat later.
    let adopter = if adopted(&n1) { "n1" } else { "n2" };
    let holder = || n1.node.cluster.as_ref().unwrap().membership.directories().into_iter().find(|d| d.name == "n3").and_then(|d| d.holder);
    wait_for("n1 sees the adopter", Duration::from_secs(10), async || holder().as_deref() == Some(adopter)).await;
    let before = searches(&[&n1, &n2]);
    let found = common::search(&http, &format!("http://{}", n1.http), r#"{ span.user_id = "even" }"#, 9).await;
    assert_eq!(found.ids.len(), 9);
    let rounds = searches(&[&n1, &n2]) - before;
    assert!(rounds <= 3, "one round searches each of the three stores at most once; {rounds} store searches");
    for r in [n1, n2] {
        r.shutdown().await.unwrap();
    }
}

/// All rounds of a search share the query timeout: a peer too slow to answer
/// round 2 in the time left keeps its round 1 answer, marked partial, and the
/// search ends within one timeout. A node whose two stores share traces still
/// fills its share, as each store is asked for all of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn search_rounds_keep_answers_of_slow_peers_and_of_overlapping_stores() {
    let dir = tempfile::tempdir().unwrap();
    let http = reqwest::Client::new();
    let target = Arc::new(std::sync::OnceLock::new());
    let proxy = slow_proxy(target.clone(), vec![(b"POST /internal/search", Duration::from_secs(2))]).await;
    let cfg = |advertise: String| ClusterConfig { advertise, request_timeout: Duration::from_secs(3), ..cluster_cfg() };
    let n1 = start_member_with(dir.path(), "n1", cfg(String::new()), idle_config()).await;
    let n2 = start_member_with(dir.path(), "n2", cfg(proxy.to_string()), idle_config()).await;
    target.set(n2.http).unwrap();
    let both = |r: &rubato::Running| member_names(r) == ["n1", "n2"];
    wait_for("two members", Duration::from_secs(10), async || both(&n1) && both(&n2)).await;
    // n1 owns one match, n2 ten: round 1 asks each for 5 and gets 1 and 5;
    // round 2 asks n2 for 10 with about 1 s left, behind a 2 s delay.
    let members = n1.node.cluster.as_ref().unwrap().members();
    let owned = |n: &str, k: usize| (0..1000u64).filter(|t| rubato::cluster::rendezvous(&members, &tid(*t)).unwrap().name == n).take(k).collect::<Vec<_>>();
    let base = now_ns() - 10_000_000_000;
    for (t, srv) in owned("n1", 1).into_iter().map(|t| (t, &n1)).chain(owned("n2", 10).into_iter().map(|t| (t, &n2))) {
        assert_eq!(push_http(&http, &format!("http://{}", srv.http), trace(tid(t), base + t * 1_000_000, &[user_span(t, "x")])).await.status(), 200);
    }
    let started = std::time::Instant::now();
    let found = search(&http, &format!("http://{}", n1.http), r#"{ span.user_id = "x" }"#, 10).await;
    let elapsed = started.elapsed();
    assert_eq!(found.ids.len(), 6, "round 1's hits, n2's included: {}", found.body);
    assert!(found.partial(), "marked partial: {}", found.body["metrics"]);
    assert!(elapsed < Duration::from_millis(3500), "one 3 s budget for all rounds; took {elapsed:?}");

    // Ten matches over n1's and n2's stores, five of them in both.
    let now = now_ns();
    for t in 2000..2010u64 {
        let rs = trace(tid(t), now + t, &[user_span(t, "both")]);
        let stores: &[&rubato::Running] = if t < 2005 { &[&n1, &n2] } else { &[&n2] };
        for r in stores {
            r.node.ingest_owned(vec![rubato::otlp::SplitTrace::from_fragment(tid(t), rs.clone())]).await.unwrap();
        }
    }
    let req = rubato::node::SearchRequest { query: r#"{ span.user_id = "both" }"#.into(), start_ns: now - 60_000_000_000, end_ns: now + 60_000_000_000, limit: 8, spss: 3 };
    let r = rubato::node::Node::search_in(vec![n1.node.store.clone(), n2.node.store.clone()], req).await.unwrap();
    assert_eq!(r.hits.len(), 8, "a node with 10 matches over two stores answers a limit of 8");
    for r in [n1, n2] {
        r.shutdown().await.unwrap();
    }
}

/// A peer that hands a trace back while this node's forward of it is still
/// in flight, as two nodes that disagree about its owner during a
/// membership change do, leaves the trace live here whole, with the bytes
/// of all its spans counted, once the forward is acknowledged: the peer
/// that acknowledges it has handed it on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spans_handed_back_during_a_forward_stay_live() {
    use rubato::store::{Store, StoreConfig};
    let dir = tempfile::tempdir().unwrap();
    let cfg = StoreConfig { dir: dir.path().into(), scratch_dir: dir.path().into(), idle: Duration::from_secs(3600), ..test_store_config() };
    let store = Store::open_gated(cfg, None).unwrap();
    let node = Arc::new(rubato::node::Node::new("n1".into(), store.clone(), None));
    let spans = trace(tid(1), now_ns(), &[span("svc", 1, None, "op")]);
    node.ingest(spans.clone()).await.unwrap();
    // The forwarder takes the trace for its owner, which hands it back
    // before this node receives its acknowledgement.
    let cut = store.live.cut_one(&tid(1)).unwrap();
    node.ingest_owned(vec![rubato::otlp::SplitTrace::from_fragment(tid(1), spans)]).await.unwrap();
    let bytes = store.live.bytes();
    store.forwarded(&[cut], Duration::from_secs(1));
    assert!(store.live.get(&tid(1)).is_some(), "the spans handed back left live data with the forward");
    assert_eq!(store.live.bytes(), bytes, "live bytes no longer count the spans the trace still holds");
    store.halt();
}

/// A search that reads a released directory through a view holds every
/// segment written before the release, also when the view last listed the
/// directory less than a heartbeat earlier, before the holder wrote them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_view_of_a_directory_released_since_its_last_listing_lists_it_again() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path();
    let http = reqwest::Client::new();
    let heartbeat = Duration::from_secs(8);
    let n1 = start_member_with(data, "n1", ClusterConfig { heartbeat, ..cluster_cfg() }, idle_config()).await;
    // n3's release as n1 last read it, and when.
    let released = |after: Option<std::time::Instant>| {
        n1.node.cluster.as_ref().unwrap().membership.directories().into_iter().find(|d| d.name == "n3" && d.complete).map(|d| d.changed.into_std()).filter(|c| after.is_none_or(|a| *c > a))
    };
    let push = async |n3: &rubato::Running, r: std::ops::Range<u64>| {
        for t in r {
            assert_eq!(push_http(&http, &format!("http://{}", n3.http), trace(tid(t), now_ns(), &[span("back", t * 10 + 2, None, "SELECT")])).await.status(), 200);
        }
    };
    let n3 = start_member(data, "n3").await;
    push(&n3, 0..20).await;
    n3.shutdown().await.unwrap();
    let mut first = None;
    wait_for("n1 reads n3's release", Duration::from_secs(20), async || {
        first = released(None);
        first.is_some()
    })
    .await;
    // The view's first listing, three seconds after n1's lease reads, so
    // the next read, a heartbeat after the last, falls well within a
    // heartbeat of the listing.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let listed = std::time::Instant::now();
    let (got, failed) = search_node(&n1.node).await;
    assert_eq!((got.len(), failed), (20, 0), "traces of the first release");
    let n3 = start_member(data, "n3").await;
    push(&n3, 100..120).await;
    n3.shutdown().await.unwrap();
    wait_for("n1 reads n3's second release", Duration::from_secs(20), async || released(first).is_some()).await;
    let (got, failed) = search_node(&n1.node).await;
    assert!(listed.elapsed() < heartbeat, "the second release took {:?}, so the view was due a refresh anyway", listed.elapsed());
    let want: HashSet<[u8; 16]> = (0..20).chain(100..120).map(tid).collect();
    assert_eq!(failed, 0, "a released directory read through a view");
    assert_eq!(got, want, "{} of 40 traces", got.len());
    n1.shutdown().await.unwrap();
}

/// A trace lookup finds an acknowledged trace that is being forwarded,
/// although the owner answers before the forward arrives and the receiving
/// node answers seconds after the owner acknowledged it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_lookup_finds_a_trace_whose_forward_lands_between_the_answers() {
    let dir = tempfile::tempdir().unwrap();
    let http = reqwest::Client::new();
    let (t1, t2) = (Arc::new(std::sync::OnceLock::new()), Arc::new(std::sync::OnceLock::new()));
    let p1 = slow_proxy(t1.clone(), vec![(b"POST /internal/push", Duration::from_millis(300))]).await;
    let p2 = slow_proxy(t2.clone(), vec![(b"GET /internal/trace", Duration::from_millis(1500))]).await;
    let n1 = start_member_with(dir.path(), "n1", ClusterConfig { advertise: p1.to_string(), ..cluster_cfg() }, idle_config()).await;
    t1.set(n1.http).unwrap();
    let n2 = start_member_with(dir.path(), "n2", ClusterConfig { advertise: p2.to_string(), ..cluster_cfg() }, idle_config()).await;
    t2.set(n2.http).unwrap();
    wait_for("two members", Duration::from_secs(10), async || member_names(&n1) == ["n1", "n2"] && member_names(&n2) == ["n1", "n2"]).await;
    let members = n1.node.cluster.as_ref().unwrap().members();
    let t = (0..1000u64).find(|t| rubato::cluster::rendezvous(&members, &tid(*t)).unwrap().name == "n1").unwrap();
    assert_eq!(push_http(&http, &format!("http://{}", n2.http), trace(tid(t), now_ns(), &[span("svc", t + 1, None, "op")])).await.status(), 200);
    let (found, failed) = n1.node.find_trace(tid(t)).await.unwrap();
    assert!(found.is_some() || failed > 0, "an acknowledged trace in flight was not found, and no part failed");
    for r in [n1, n2] {
        r.shutdown().await.unwrap();
    }
}

/// With a tee on every node, each export reaches the tee's target once,
/// through whichever node received it: traces that nodes forward to their
/// owners are not copied again.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_tee_on_every_node_copies_each_export_once() {
    let dir = tempfile::tempdir().unwrap();
    let (addr, stub) = otlp_stub().await;
    let mut nodes = Vec::new();
    for n in ["n1", "n2", "n3"] {
        nodes.push(rubato::start(rubato::ServerConfig { tee: tee_to(addr, 1 << 20), ..server_config(dir.path(), n, idle_config(), Some(cluster_cfg())) }).await.unwrap());
    }
    wait_for("three members", Duration::from_secs(10), async || nodes.iter().all(|r| member_names(r) == ["n1", "n2", "n3"])).await;
    let http = reqwest::Client::new();
    for t in 0..30u64 {
        let r = &nodes[t as usize % 3];
        assert_eq!(push_http(&http, &format!("http://{}", r.http), trace(tid(t), now_ns(), &[span("svc", t + 1, None, "op")])).await.status(), 200);
    }
    let members = nodes[0].node.cluster.as_ref().unwrap().members();
    let refs: Vec<&rubato::Running> = nodes.iter().collect();
    wait_for("forwarded", Duration::from_secs(10), async || (0..30).all(|t| owned_only(&refs, &members, t))).await;
    wait_for("30 copies", Duration::from_secs(10), async || stub.accepted.lock().len() >= 30).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut got = stub.traces();
    got.sort();
    assert_eq!(got, (0..30).map(tid).collect::<Vec<_>>(), "each export once");
    for r in nodes {
        r.shutdown().await.unwrap();
    }
}
