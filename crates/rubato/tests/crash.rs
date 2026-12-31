//! Every span acknowledged before a SIGKILL is returned, exactly once, after a
//! restart, across repeated kills while segments are being written, also when
//! the WAL acknowledges before its fsync.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::*;
use rand::{RngExt, SeedableRng};

fn spawn(data: &std::path::Path, http: u16, grpc: u16, wal_sync_ms: u64) -> Server {
    let (sync, http, grpc) = (wal_sync_ms.to_string(), format!("127.0.0.1:{http}"), format!("127.0.0.1:{grpc}"));
    spawn_rubato("warn", &["--data", data.to_str().unwrap(), "--node", "n1", "--idle-secs", "1", "--wal-sync-ms", &sync, "--http", &http, "--grpc", &grpc])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn acknowledged_spans_survive_sigkill() {
    let dir = tempfile::tempdir().unwrap();
    let http = reqwest::Client::builder().timeout(Duration::from_secs(5)).build().unwrap();
    let acked: Arc<Mutex<BTreeMap<u64, BTreeSet<u64>>>> = Arc::default();
    let mut rng = rand::rngs::StdRng::seed_from_u64(7);
    let mut next_trace = 0u64;

    for round in 0..=4 {
        let (hp, gp) = (free_port(), free_port());
        // Odd rounds acknowledge before the fsync, which a SIGKILL does not undo.
        let child = spawn(dir.path(), hp, gp, if round % 2 == 1 { 1000 } else { 0 });
        let base = format!("http://127.0.0.1:{hp}");
        wait_for("ready", Duration::from_secs(20), async || http.get(format!("{base}/ready")).send().await.is_ok_and(|r| r.status() == 200)).await;

        // Spans acknowledged in earlier rounds are all present, each exactly once.
        let snapshot = acked.lock().unwrap().clone();
        verify_acked(&http, &base, &snapshot, &format!("round {round}")).await;
        if round == 4 {
            break;
        }

        let mut writers = Vec::new();
        for w in 0..6u64 {
            let (http, base, acked) = (http.clone(), base.clone(), acked.clone());
            let first = next_trace + w * 100_000;
            writers.push(tokio::spawn(async move {
                for i in 0.. {
                    let t = first + i;
                    // Each trace arrives in two pushes: spans 1-2, then 3.
                    for part in [&[1u64, 2][..], &[3][..]] {
                        let specs: Vec<SpanSpec> = part.iter().map(|&sid| span("svc", t * 10 + sid, (sid > 1).then_some(t * 10 + 1), "op")).collect();
                        let rs = trace(tid(t), now_ns(), &specs);
                        match try_push_http(&http, &base, rs).await {
                            Ok(r) if r.status() == 200 => acked.lock().unwrap().entry(t).or_default().extend(specs.iter().map(|s| s.id)),
                            _ => return,
                        }
                    }
                }
            }));
        }
        next_trace += 1_000_000;
        tokio::time::sleep(Duration::from_millis(rng.random_range(800..2500))).await;
        drop(child);
        for w in writers {
            w.await.unwrap();
        }
        assert!(!acked.lock().unwrap().is_empty(), "round {round} acknowledged nothing");
    }
}
