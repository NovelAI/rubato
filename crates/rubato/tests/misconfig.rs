//! Misconfigurations of one node or between nodes either stop a node at
//! startup with a clear error or leave every acknowledged span readable and
//! every answer complete or marked partial.

mod common;

use std::time::Duration;

use common::*;
use rubato::cluster::ClusterConfig;
use rubato::store::StoreConfig;

/// A node name that is not a plain directory name, or that the headers
/// naming directories cannot carry, is refused.
#[tokio::test]
async fn node_names_outside_a_safe_set_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    for name in ["", ".", "..", "../x", "a@b", "a,b", "nöde"] {
        assert!(try_start(dir.path(), name, test_store_config(), None).await.is_err(), "{name:?}");
    }
    assert!(!dir.path().join("nodes").exists() || std::fs::read_dir(dir.path().join("nodes")).unwrap().next().is_none(), "a refused name created a directory");
}

/// A second process with a member's name, in cluster mode or not, refuses to
/// start while the member runs: two writers on one directory would corrupt
/// its WAL and catalog. A taken port is a startup error too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_process_for_a_running_node_refuses_to_start() {
    let dir = tempfile::tempdir().unwrap();
    let n1 = try_start(dir.path(), "n1", idle_config(), Some(cluster_config(Duration::from_millis(200)))).await.unwrap();
    let again = try_start(dir.path(), "n1", idle_config(), Some(cluster_config(Duration::from_millis(200)))).await;
    assert!(again.as_ref().is_err_and(|e| format!("{e:#}").contains("held by a live process")), "a second cluster process: {:?}", again.err());
    let single = try_start(dir.path(), "n1", idle_config(), None).await;
    assert!(single.as_ref().is_err_and(|e| format!("{e:#}").contains("--cluster")), "a single-node process: {:?}", single.err());
    // Also when the newest lease file is unreadable.
    std::fs::create_dir_all(dir.path().join("nodes/n5")).unwrap();
    std::fs::write(dir.path().join("nodes/n5/lease.00000000000000000002"), b"").unwrap();
    let damaged = try_start(dir.path(), "n5", idle_config(), None).await;
    assert!(damaged.as_ref().is_err_and(|e| format!("{e:#}").contains("--cluster")), "a single-node process on a damaged lease: {:?}", damaged.err());
    let taken = rubato::start(rubato::ServerConfig { http: n1.http, ..server_config(dir.path(), "n9", idle_config(), None) }).await;
    assert!(taken.as_ref().is_err_and(|e| format!("{e:#}").contains("binding")), "a taken port: {:?}", taken.err());
    n1.shutdown().await.unwrap();
}

/// A node whose heartbeat is shorter than a peer's does not take the peer's
/// renewal interval for death: it adopts nothing while the peer runs, and the
/// peer is never fenced.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nodes_with_different_heartbeats_do_not_adopt_each_other() {
    let dir = tempfile::tempdir().unwrap();
    // The slow node renews every 4 s, longer than the fast node's TTL of 3 s.
    // Heartbeats much shorter than 250 ms let a busy CI runner's slow fsyncs
    // fence a node.
    let slow = try_start(dir.path(), "slow", idle_config(), Some(cluster_config(Duration::from_millis(4000)))).await.unwrap();
    let fast = try_start(dir.path(), "fast", idle_config(), Some(cluster_config(Duration::from_millis(250)))).await.unwrap();
    let both = |r: &rubato::Running| member_names(r) == ["fast", "slow"];
    wait_for("both members", Duration::from_secs(20), async || both(&slow) && both(&fast)).await;
    // Three of the fast node's TTLs, two of the slow node's renewals apart.
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(fast.node.adopted.read().is_empty(), "the fast node adopted the slow node's directory");
        assert!(!slow.node.cluster.as_ref().unwrap().is_fenced(), "the slow node was fenced");
    }
    for r in [slow, fast] {
        r.shutdown().await.unwrap();
    }
}

/// A node that adopts a crashed peer's directory keeps the peer's retention
/// when it is longer than its own: the adopter's setting does not delete
/// data that the peer still keeps.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_adopter_with_shorter_retention_keeps_the_owners_data() {
    let dir = tempfile::tempdir().unwrap();
    let http = reqwest::Client::new();
    let long = StoreConfig { retention: Duration::from_secs(48 * 3600), ..idle_config() };
    let short = StoreConfig { retention: Duration::from_secs(3600), ..idle_config() };
    let n1 = try_start(dir.path(), "n1", long.clone(), Some(cluster_config(Duration::from_millis(250)))).await.unwrap();
    let n2 = try_start(dir.path(), "n2", short, Some(cluster_config(Duration::from_millis(250)))).await.unwrap();
    let both = |r: &rubato::Running| member_names(r) == ["n1", "n2"];
    wait_for("both members", Duration::from_secs(10), async || both(&n1) && both(&n2)).await;
    // Traces from three hours ago, stored by n1.
    let old = now_ns() - 3 * 3600 * 1_000_000_000;
    let mine: Vec<u64> = (0..200u64).filter(|t| rubato::cluster::rendezvous(&n1.node.cluster.as_ref().unwrap().members(), &tid(*t)).unwrap().name == "n1").take(5).collect();
    for t in &mine {
        assert_eq!(push_http(&http, &format!("http://{}", n1.http), trace(tid(*t), old, &[span("svc", t + 1, None, "op")])).await.status(), 200);
    }
    cut(&n1.node.store).await;
    n1.crash().await;
    let adopted = || n2.node.adopted.read().iter().find(|(n, _)| n == "n1").map(|(_, s)| s.clone());
    wait_for("adoption", Duration::from_secs(10), async || adopted().is_some()).await;
    compact(&adopted().unwrap(), now_ns()).await;
    let n1 = try_start(dir.path(), "n1", long, Some(cluster_config(Duration::from_millis(250)))).await.unwrap();
    for t in &mine {
        let r = http.get(format!("http://{}/api/traces/{}", n1.http, rubato::tempo_json::trace_id_hex(&tid(*t)))).send().await.unwrap();
        assert_eq!(r.status(), 200, "trace {t} after adoption by a node with 1 h retention");
    }
    for r in [n1, n2] {
        r.shutdown().await.unwrap();
    }
}

/// A node that advertises an address its peers cannot reach loses no
/// acknowledged span: traces it owns stay on the node that received them,
/// and answers that miss its part are marked partial.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unreachable_advertised_address_loses_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let http = reqwest::Client::new();
    let n1 = try_start(dir.path(), "n1", idle_config(), Some(cluster_config(Duration::from_millis(250)))).await.unwrap();
    let dead = format!("127.0.0.1:{}", free_port());
    let n2 = try_start(dir.path(), "n2", idle_config(), Some(ClusterConfig { advertise: dead, ..cluster_config(Duration::from_millis(250)) })).await.unwrap();
    let both = |r: &rubato::Running| member_names(r) == ["n1", "n2"];
    wait_for("both members", Duration::from_secs(10), async || both(&n1) && both(&n2)).await;
    let now = now_ns();
    for t in 0..40u64 {
        assert_eq!(push_http(&http, &format!("http://{}", n1.http), trace(tid(t), now, &[span("svc", t + 1, None, "op")])).await.status(), 200);
    }
    let base1 = format!("http://{}", n1.http);
    for t in 0..40u64 {
        let r = http.get(format!("{base1}/api/traces/{}", rubato::tempo_json::trace_id_hex(&tid(t)))).send().await.unwrap();
        assert_eq!(r.status(), 200, "trace {t} through the node that received it");
    }
    let got = search(&http, &base1, r#"{ name = "op" }"#, 1000).await;
    assert!(got.ids.len() == 40 || got.partial(), "{} of 40 traces found, and the answer is not marked partial", got.ids.len());
    for r in [n1, n2] {
        r.shutdown().await.unwrap();
    }
}

/// A scratch directory that cannot be written stops cuts, not pushes: spans
/// are acknowledged from the WAL, stay readable, and are written to segments
/// once the directory is writable again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unwritable_scratch_directory_delays_cuts_and_loses_nothing() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let scratch = dir.path().join("scratch");
    std::fs::create_dir_all(&scratch).unwrap();
    std::fs::set_permissions(&scratch, std::fs::Permissions::from_mode(0o500)).unwrap();
    let cfg = StoreConfig { scratch_dir: scratch.join("sub"), ..test_store_config() };
    let srv = start(dir.path(), "n1", cfg).await;
    let http = reqwest::Client::new();
    let base = format!("http://{}", srv.http);
    let now = now_ns();
    for t in 0..20u64 {
        assert_eq!(push_http(&http, &base, trace(tid(t), now, &[span("svc", t + 1, None, "op")])).await.status(), 200);
    }
    let s = srv.node.store.clone();
    assert!(tokio::task::spawn_blocking(move || s.cut(true)).await.unwrap().is_err(), "a cut with an unwritable scratch directory");
    assert_eq!(search(&http, &base, r#"{ name = "op" }"#, 1000).await.ids.len(), 20, "live traces after the failed cut");
    std::fs::set_permissions(&scratch, std::fs::Permissions::from_mode(0o700)).unwrap();
    wait_for("a segment", Duration::from_secs(10), async || !srv.node.store.segments().is_empty()).await;
    assert_eq!(search(&http, &base, r#"{ name = "op" }"#, 1000).await.ids.len(), 20, "traces in segments");
    srv.shutdown().await.unwrap();
}

/// A node restarted while a peer adopts its crashed directory asks the
/// adopter to release it and starts, rather than taking the adopter's claim
/// for a second process with its name. Restarted with a ten times longer
/// heartbeat, it watches its old lease longer than the adoption takes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_restarted_during_its_adoption_reclaims_its_directory() {
    let dir = tempfile::tempdir().unwrap();
    let http = reqwest::Client::new();
    let n1 = try_start(dir.path(), "n1", idle_config(), Some(cluster_config(Duration::from_millis(200)))).await.unwrap();
    let n2 = try_start(dir.path(), "n2", idle_config(), Some(cluster_config(Duration::from_millis(200)))).await.unwrap();
    let both = |r: &rubato::Running| member_names(r) == ["n1", "n2"];
    wait_for("both members", Duration::from_secs(10), async || both(&n1) && both(&n2)).await;
    let mine: Vec<u64> = (0..200u64).filter(|t| rubato::cluster::rendezvous(&n1.node.cluster.as_ref().unwrap().members(), &tid(*t)).unwrap().name == "n2").take(5).collect();
    for t in &mine {
        assert_eq!(push_http(&http, &format!("http://{}", n2.http), trace(tid(*t), now_ns(), &[span("svc", t + 1, None, "op")])).await.status(), 200);
    }
    n2.crash().await;
    let n2 = try_start(dir.path(), "n2", idle_config(), Some(cluster_config(Duration::from_millis(2000)))).await.unwrap_or_else(|e| panic!("restart during the adoption: {e:#}"));
    assert!(!n1.node.adopted.read().iter().any(|(n, _)| n == "n2"), "n1 released n2's directory");
    for t in &mine {
        let r = http.get(format!("http://{}/api/traces/{}", n2.http, rubato::tempo_json::trace_id_hex(&tid(*t)))).send().await.unwrap();
        assert_eq!(r.status(), 200, "trace {t} after the reclaim");
    }
    for r in [n1, n2] {
        r.shutdown().await.unwrap();
    }
}

/// A second process in either mode refuses a directory while a process
/// started without `--cluster` runs on it, or while its marker is unreadable,
/// and takes it once that process crashed. A failed single-node start leaves
/// no renewing marker behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_directory_a_single_node_process_uses_is_refused_until_it_stops() {
    let dir = tempfile::tempdir().unwrap();
    let single = try_start(dir.path(), "n1", idle_config(), None).await.unwrap();
    for c in [Some(cluster_config(Duration::from_millis(200))), None] {
        let again = try_start(dir.path(), "n1", idle_config(), c.clone()).await;
        assert!(again.as_ref().is_err_and(|e| format!("{e:#}").contains("without --cluster")), "cluster={} beside a single-node process: {:?}", c.is_some(), again.err());
    }
    single.crash().await;
    let marker = rubato::node_dir(dir.path(), "n1").join("standalone");
    std::fs::rename(&marker, dir.path().join("saved")).unwrap();
    std::fs::create_dir(&marker).unwrap();
    let unreadable = try_start(dir.path(), "n1", idle_config(), Some(cluster_config(Duration::from_millis(200)))).await;
    assert!(unreadable.as_ref().is_err_and(|e| format!("{e:#}").contains("reading")), "an unreadable marker: {:?}", unreadable.err());
    std::fs::remove_dir(&marker).unwrap();
    std::fs::rename(dir.path().join("saved"), &marker).unwrap();
    let clustered = try_start(dir.path(), "n1", idle_config(), Some(cluster_config(Duration::from_millis(200)))).await.unwrap_or_else(|e| panic!("after the single-node process crashed: {e:#}"));
    clustered.shutdown().await.unwrap();

    let n2 = rubato::node_dir(dir.path(), "n2");
    std::fs::create_dir_all(&n2).unwrap();
    std::fs::write(n2.join("segments"), b"").unwrap();
    assert!(try_start(dir.path(), "n2", idle_config(), None).await.is_err(), "a store that cannot open");
    std::fs::remove_file(n2.join("segments")).unwrap();
    let n2 = try_start(dir.path(), "n2", idle_config(), Some(cluster_config(Duration::from_millis(200)))).await.unwrap_or_else(|e| panic!("after a failed single-node start: {e:#}"));
    n2.shutdown().await.unwrap();
}

/// A single-node process paused while a cluster process takes its directory
/// acknowledges nothing once it resumes, and exits with status 2; the
/// cluster process serves what the single-node process acknowledged before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_single_node_process_is_fenced_by_a_cluster_process() {
    let dir = tempfile::tempdir().unwrap();
    let http = reqwest::Client::new();
    let (addr, grpc) = (format!("127.0.0.1:{}", free_port()), format!("127.0.0.1:{}", free_port()));
    let mut srv = spawn_rubato("warn", &["--data", dir.path().to_str().unwrap(), "--node", "n1", "--http", &addr, "--grpc", &grpc, "--idle-secs", "3600"]);
    let base = format!("http://{addr}");
    wait_for("the single-node process", Duration::from_secs(30), async || http.get(format!("{base}/ready")).send().await.is_ok_and(|r| r.status() == 200)).await;
    assert_eq!(push_http(&http, &base, trace(tid(1), now_ns(), &[span("svc", 1, None, "op")])).await.status(), 200);
    let pid = srv.0.id() as i32;
    assert_eq!(unsafe { libc::kill(pid, libc::SIGSTOP) }, 0);
    let clustered = try_start(dir.path(), "n1", idle_config(), Some(cluster_config(Duration::from_millis(200)))).await.unwrap_or_else(|e| panic!("beside a paused single-node process: {e:#}"));
    assert_eq!(unsafe { libc::kill(pid, libc::SIGCONT) }, 0);
    let late = try_push_http(&http, &base, trace(tid(2), now_ns(), &[span("svc", 2, None, "op")])).await;
    assert!(!late.as_ref().is_ok_and(|r| r.status() == 200), "the resumed process acknowledged a push");
    let status = srv.wait_exit(Duration::from_secs(10)).await;
    assert_eq!(status.code(), Some(2), "the resumed process ended with {status}");
    for (t, want) in [(1, 200), (2, 404)] {
        let r = http.get(format!("http://{}/api/traces/{}", clustered.http, rubato::tempo_json::trace_id_hex(&tid(t)))).send().await.unwrap();
        assert_eq!(r.status(), want, "trace {t} through the cluster process");
    }
    clustered.shutdown().await.unwrap();
}

/// A SIGTERM while startup waits to take the node's directory over lets
/// startup finish, then shuts down cleanly: the process exits 0 and releases
/// the lease it claimed, rather than dying with the signal and leaving the
/// directory for an adopter.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_during_startup_shuts_down_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let nd = rubato::node_dir(dir.path(), "n1");
    std::fs::create_dir_all(&nd).unwrap();
    // A dead process's lease with a 2 s heartbeat: startup watches it for 4 s.
    let dead = rubato::cluster::Lease {
        node: "n1".into(),
        holder: "n1".into(),
        instance: 1,
        addr: "127.0.0.1:1".into(),
        epoch: 1,
        counter: 1,
        wall_ns: 0,
        state: rubato::cluster::LeaseState::Active,
        complete: true,
        heartbeat_ms: 2000,
    };
    std::fs::write(rubato::membership::lease_path(&nd, 1), serde_json::to_vec(&dead).unwrap()).unwrap();
    let addr = format!("127.0.0.1:{}", free_port());
    let grpc = format!("127.0.0.1:{}", free_port());
    let mut srv = spawn_rubato("info", &["--data", dir.path().to_str().unwrap(), "--node", "n1", "--http", &addr, "--grpc", &grpc, "--cluster", "--advertise", &addr, "--heartbeat-ms", "200"]);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(unsafe { libc::kill(srv.0.id() as i32, libc::SIGTERM) }, 0);
    let status = srv.wait_exit(Duration::from_secs(30)).await;
    assert!(status.success(), "a SIGTERM during startup ended with {status}");
    let lease = rubato::cluster::read_current_lease(&nd).unwrap();
    assert_eq!((lease.epoch, lease.state), (2, rubato::cluster::LeaseState::Released), "the claimed lease is released");
}

/// A node that cannot read a peer directory's lease, as while the volume
/// returns read errors after a start, or cannot look up the directory's
/// segments, marks answers that may miss that directory partial, and answers
/// whole once both read; a directory that holds data but no lease file
/// makes answers partial too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_directory_whose_lease_cannot_be_read_makes_answers_partial() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let http = reqwest::Client::new();
    let n2 = try_start(dir.path(), "n2", test_store_config(), Some(cluster_config(Duration::from_millis(100)))).await.unwrap();
    let base2 = format!("http://{}", n2.http);
    let now = now_ns();
    for t in 0..10u64 {
        assert_eq!(push_http(&http, &base2, trace(tid(t), now, &[span("svc", t + 1, None, "op")])).await.status(), 200);
    }
    let s2 = n2.node.store.clone();
    wait_for("n2's traces in segments", Duration::from_secs(10), async || s2.live.traces() == 0).await;
    n2.shutdown().await.unwrap();
    let leases: Vec<_> = std::fs::read_dir(dir.path().join("nodes/n2"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.file_name().unwrap().to_str().unwrap().starts_with("lease."))
        .collect();
    assert!(!leases.is_empty());
    let mode = |m| leases.iter().for_each(|p| std::fs::set_permissions(p, std::fs::Permissions::from_mode(m)).unwrap());
    mode(0o000);
    let n1 = try_start(dir.path(), "n1", test_store_config(), Some(cluster_config(Duration::from_millis(100)))).await.unwrap();
    let base1 = format!("http://{}", n1.http);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let got = search(&http, &base1, r#"{ name = "op" }"#, 1000).await;
    assert!(got.ids.len() == 10 || got.partial(), "{} of 10 traces of an unread directory, and the answer is not marked partial", got.ids.len());
    mode(0o644);
    let whole = async || {
        let got = search(&http, &base1, r#"{ name = "op" }"#, 1000).await;
        got.ids.len() == 10 && !got.partial()
    };
    wait_for("a whole answer once the lease reads", Duration::from_secs(10), whole).await;
    // A lookup of the segments directory that fails (ELOOP here; EIO or
    // ESTALE on NFS) while the lease reads.
    let segs = dir.path().join("nodes/n2/segments");
    let moved = dir.path().join("nodes/n2/segments.moved");
    std::fs::rename(&segs, &moved).unwrap();
    std::os::unix::fs::symlink("segments", &segs).unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let got = search(&http, &base1, r#"{ name = "op" }"#, 1000).await;
    assert!(got.ids.len() == 10 || got.partial(), "{} of 10 traces of a directory whose segments cannot be looked up, and the answer is not marked partial", got.ids.len());
    std::fs::remove_file(&segs).unwrap();
    std::fs::rename(&moved, &segs).unwrap();
    wait_for("a whole answer once the segments read", Duration::from_secs(10), whole).await;
    // Data without lease files, as a run without --cluster leaves it: no
    // node adopts the directory or replays its WAL.
    leases.iter().for_each(|p| std::fs::remove_file(p).unwrap());
    tokio::time::sleep(Duration::from_millis(500)).await;
    let got = search(&http, &base1, r#"{ name = "op" }"#, 1000).await;
    assert!(got.partial(), "{} of 10 traces of a directory without lease files, and the answer is not marked partial", got.ids.len());
    n1.shutdown().await.unwrap();
}
