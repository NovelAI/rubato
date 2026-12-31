//! Network partitions between nodes that all still reach the shared volume.
//! Faults are injected into each node's requests to its peers: refused
//! connections and dropped traffic, one-way and both ways, a node cut off
//! from every peer, a split, and a crash during a split. Clients reach every
//! node throughout. While a partition lasts, every search answer either
//! holds every trace acknowledged a while before it or says it is partial;
//! a node cut off from its peers keeps its lease, as the volume still sees it
//! renew. Once the partitions heal, every node returns every acknowledged
//! span exactly once.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::*;
use rubato::cluster::{ClusterConfig, Fault};
use rubato::store::StoreConfig;

type Acked = Arc<Mutex<BTreeMap<u64, (BTreeSet<u64>, Instant)>>>;

async fn member(data: &Path, name: &str) -> rubato::Running {
    let cluster = ClusterConfig { request_timeout: Duration::from_secs(2), ..cluster_config(Duration::from_millis(200)) };
    try_start(data, name, StoreConfig { idle: Duration::from_secs(1), ..test_store_config() }, Some(cluster)).await.unwrap()
}

/// Pushes two-part traces, each part to another node, until `stop`; records
/// the acknowledged spans of each trace, and when the last was acknowledged.
fn writer(http: reqwest::Client, bases: Arc<Mutex<Vec<String>>>, first: u64, acked: Acked, stop: Arc<AtomicBool>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut t = first;
        while !stop.load(Ordering::Relaxed) {
            let b = bases.lock().unwrap().clone();
            let (a, c) = (&b[t as usize % b.len()], &b[(t as usize + 1) % b.len()]);
            for (base, s, parent, name) in [(a, t * 10 + 1, None, "root"), (c, t * 10 + 2, Some(t * 10 + 1), "child")] {
                // A node removed from `bases` while this push picked it, and
                // since crashed, refuses the connection: not acknowledged.
                let r = try_push_http(&http, base, trace(tid(t), now_ns(), &[span("svc", s, parent, name)])).await;
                if r.is_ok_and(|r| r.status() == 200) {
                    let mut acked = acked.lock().unwrap();
                    let e = acked.entry(t).or_insert_with(|| (BTreeSet::new(), Instant::now()));
                    e.0.insert(s);
                    e.1 = Instant::now();
                }
            }
            t += 1;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
}

fn faults(r: &rubato::Running) -> &rubato::cluster::Faults {
    &r.node.cluster.as_ref().unwrap().faults
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn partitions_lose_no_acknowledged_span_and_answers_say_when_they_are_partial() {
    let dir = tempfile::tempdir().unwrap();
    let http = reqwest::Client::new();
    let mut nodes = vec![member(dir.path(), "n1").await, member(dir.path(), "n2").await, member(dir.path(), "n3").await];
    wait_for("three members", Duration::from_secs(10), async || nodes.iter().all(|r| member_names(r) == ["n1", "n2", "n3"])).await;
    let bases = Arc::new(Mutex::new(nodes.iter().map(|r| format!("http://{}", r.http)).collect::<Vec<_>>()));
    let (acked, stop): (Acked, _) = (Arc::default(), Arc::new(AtomicBool::new(false)));
    let w = writer(http.clone(), bases.clone(), 0, acked.clone(), stop.clone());

    // Searches through every node while a phase lasts: complete answers hold
    // every trace acknowledged three seconds before, the longest a forward or
    // a cut can take here; incomplete ones say so.
    let mut partial_answers = 0;
    let mut probe = async |nodes: &[rubato::Running], what: &str, until: Instant| {
        while Instant::now() < until {
            for r in nodes {
                let t = Instant::now();
                let want: BTreeSet<String> = acked.lock().unwrap().iter().filter(|(_, (_, at))| t.duration_since(*at) > Duration::from_secs(3)).map(|(t, _)| rubato::tempo_json::trace_id_hex(&tid(*t))).collect();
                let got = search(&http, &format!("http://{}", r.http), "{ }", 100_000).await;
                assert!(t.elapsed() < Duration::from_secs(8), "{what}: a search through {} took {:?}", r.node.name, t.elapsed());
                if got.partial() {
                    partial_answers += 1;
                } else {
                    let missing: Vec<&String> = want.difference(&got.ids).collect();
                    assert!(missing.is_empty(), "{what}: a complete answer through {} misses {} traces, e.g. {:?}", r.node.name, missing.len(), &missing[..missing.len().min(3)]);
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    };
    let phase = Duration::from_secs(4);
    let lease_epoch = |n: &str| rubato::cluster::read_current_lease(&rubato::node_dir(dir.path(), n)).unwrap().epoch;

    // n3 cut off from both peers, refused both ways. The volume still sees it
    // renew, so nobody adopts its directory.
    let epoch3 = lease_epoch("n3");
    for (a, b) in [(0, 2), (1, 2)] {
        faults(&nodes[a]).set(&format!("n{}", b + 1), Fault::Refuse);
        faults(&nodes[b]).set(&format!("n{}", a + 1), Fault::Refuse);
    }
    probe(&nodes, "n3 isolated", Instant::now() + phase).await;
    assert_eq!(lease_epoch("n3"), epoch3, "n3's directory was taken while n3 ran");
    nodes.iter().for_each(|r| faults(r).heal_all());

    // n1 cannot reach n2, which still reaches n1; requests are dropped, so
    // they wait out their timeout.
    faults(&nodes[0]).set("n2", Fault::Blackhole);
    probe(&nodes, "n1 to n2 dropped", Instant::now() + phase).await;
    nodes.iter().for_each(|r| faults(r).heal_all());

    // n1 split from n2 and n3, and n2 crashes during the split: n3, the
    // rendezvous winner or not, adopts its directory through the volume.
    for b in [1, 2] {
        faults(&nodes[0]).set(&format!("n{}", b + 1), Fault::Refuse);
        faults(&nodes[b]).set("n1", Fault::Refuse);
    }
    probe(&nodes, "n1 split off", Instant::now() + phase).await;
    let n2 = nodes.remove(1);
    bases.lock().unwrap().remove(1);
    n2.crash().await;
    let adopted = |r: &rubato::Running| r.node.adopted.read().iter().any(|(n, _)| n == "n2");
    wait_for("adoption of n2", Duration::from_secs(10), async || nodes.iter().any(adopted)).await;
    probe(&nodes, "n1 split off, n2 adopted", Instant::now() + phase).await;

    // Heal, bring n2 back, and stop writing.
    nodes.iter().for_each(|r| faults(r).heal_all());
    nodes.insert(1, member(dir.path(), "n2").await);
    *bases.lock().unwrap() = nodes.iter().map(|r| format!("http://{}", r.http)).collect();
    probe(&nodes, "healed", Instant::now() + phase).await;
    stop.store(true, Ordering::Relaxed);
    w.await.unwrap();
    wait_for("three members again", Duration::from_secs(10), async || nodes.iter().all(|r| member_names(r) == ["n1", "n2", "n3"])).await;
    // Live traces are forwarded or written to segments once idle.
    let live = |r: &rubato::Running| r.node.local_stores().1.iter().map(|s| s.live.traces()).sum::<usize>();
    wait_for("live traces written", Duration::from_secs(20), async || nodes.iter().all(|r| live(r) == 0)).await;

    let acked: BTreeMap<u64, BTreeSet<u64>> = acked.lock().unwrap().iter().map(|(t, (s, _))| (*t, s.clone())).collect();
    assert!(acked.len() > 100, "only {} traces acknowledged", acked.len());
    assert!(partial_answers > 0, "no answer was marked partial while nodes were cut off");
    for r in &nodes {
        verify_acked(&http, &format!("http://{}", r.http), &acked, &format!("through {}", r.node.name)).await;
        let got = search(&http, &format!("http://{}", r.http), "{ }", 100_000).await;
        assert!(!got.partial(), "a partial answer through {} after healing", r.node.name);
        assert!(acked.keys().all(|t| got.ids.contains(&rubato::tempo_json::trace_id_hex(&tid(*t)))), "a search through {} after healing misses traces", r.node.name);
    }
    for r in nodes {
        r.shutdown().await.unwrap();
    }
}
