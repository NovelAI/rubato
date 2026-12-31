//! A late write from a former holder of a directory never lands in a WAL file
//! of the new holder, so truncation by a later holder keeps every record that
//! the new holder acknowledged, also when holders fsync after acknowledging.
//! Acknowledged records waiting for an fsync stay bounded, and live data
//! keeps no empty trace.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
use rubato::otlp::SplitTrace;
use rubato::wal::{Gate, Replayed, Wal, WalOptions};

fn frag(tid: [u8; 16], sid: u8) -> Vec<ResourceSpans> {
    vec![ResourceSpans {
        resource: None,
        scope_spans: vec![ScopeSpans { scope: None, spans: vec![Span { trace_id: tid.to_vec(), span_id: vec![sid; 8], ..Default::default() }], schema_url: String::new() }],
        schema_url: String::new(),
    }]
}

/// One record of trace `t` holding span `sid`.
fn rec(t: [u8; 16], sid: u8) -> Vec<SplitTrace> {
    vec![SplitTrace::from_fragment(t, frag(t, sid))]
}

fn try_open(dir: &Path) -> anyhow::Result<(Wal, Replayed)> {
    let opts = WalOptions { max_file_bytes: 1 << 30, fsync: false, sync_interval: None, gate: Arc::new(|_| true) };
    Wal::open(dir, opts, Box::new(|_| {}))
}

fn open(dir: &Path) -> (Wal, Replayed) {
    try_open(dir).unwrap()
}

/// A gate whose check that reads files fails once the flag is set, as after
/// a newer claim.
fn claim_gate() -> (Arc<AtomicBool>, Gate) {
    let claimed = Arc::new(AtomicBool::new(false));
    let c = claimed.clone();
    (claimed, Arc::new(move |full: bool| !(full && c.load(Ordering::Relaxed))))
}

fn wal_files(dir: &Path) -> BTreeSet<PathBuf> {
    std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().path()).filter(|p| p.extension().is_some_and(|x| x == "wal")).collect()
}

/// With an interval, the WAL fsyncs: data commits after acknowledging them,
/// flushed records before.
fn open_synced(dir: &Path, sync_interval: Option<std::time::Duration>) -> (Wal, Replayed) {
    let opts = WalOptions { max_file_bytes: 1 << 30, fsync: sync_interval.is_some(), sync_interval, gate: Arc::new(|_| true) };
    Wal::open(dir, opts, Box::new(|_| {})).unwrap()
}

#[tokio::test]
async fn late_write_of_a_former_holder_does_not_cost_acknowledged_records() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path().join("wal");
    let (t1, t2, t3) = ([1u8; 16], [2u8; 16], [3u8; 16]);

    // A holds the directory; its current file has no records yet. B takes over.
    let (a, _) = open(&dir);
    let (b, replayed) = open_synced(&dir, Some(std::time::Duration::from_millis(20)));
    assert!(replayed.is_empty());
    b.append(rec(t1, 1)).await.unwrap();
    b.append(rec(t2, 2)).await.unwrap();
    // A was stalled mid-commit; its bytes land, unacknowledged.
    a.append(rec(t3, 3)).await.unwrap();
    drop((a, b));
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    // C takes over, writes T1 and T3 to a segment, and truncates below T2's record.
    let (c, replayed) = open_synced(&dir, Some(std::time::Duration::from_secs(3600)));
    assert!(replayed.contains_key(&t1) && replayed.contains_key(&t2), "C replays B's records");
    let t2_seq = replayed[&t2][0].0;
    // The flushed record is acknowledged after its fsync, long before C's interval.
    tokio::time::timeout(std::time::Duration::from_secs(10), c.flushed(vec![(t1, 1), (t3, 1)])).await.expect("flushed record acknowledged").unwrap();
    c.truncate(t2_seq);
    drop(c);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    let (d, replayed) = open(&dir);
    assert!(replayed.contains_key(&t2), "T2, acknowledged by B, survives C's truncation");
    drop(d);

    // A record that passes its checksum but does not decode is skipped; the
    // records around it still replay.
    let mut body = vec![1u8];
    body.extend_from_slice(&7u64.to_le_bytes());
    body.extend_from_slice(&[4u8; 16]);
    body.extend_from_slice(&[0xff; 7]);
    let mut file = b"RBWAL001".to_vec();
    file.extend_from_slice(&(body.len() as u32).to_le_bytes());
    file.extend_from_slice(&crc32fast::hash(&body).to_le_bytes());
    file.extend_from_slice(&body);
    std::fs::write(dir.join(format!("{:020}-{:016x}.wal", u64::MAX / 2, 0)), file).unwrap();
    let (_e, replayed) = open(&dir);
    assert!(replayed.contains_key(&t2) && !replayed.contains_key(&[4u8; 16]), "the bad record is skipped");
}

/// With a sync interval, the file checks of the gate run with each fsync:
/// once the check fails, the WAL refuses appends within an interval, deletes
/// no WAL file, and accepts appends again an interval after the check passes
/// again.
#[tokio::test]
async fn a_synced_wal_fails_after_a_newer_claim() {
    let dir = tempfile::tempdir().unwrap();
    let (claimed, gate) = claim_gate();
    let opts = WalOptions { max_file_bytes: 1 << 30, fsync: true, sync_interval: Some(std::time::Duration::from_millis(100)), gate };
    let (wal, _) = Wal::open(dir.path(), opts, Box::new(|_| {})).unwrap();
    let t = [9u8; 16];
    wal.append(rec(t, 1)).await.unwrap();
    // The next append goes to a new file, which seals the first.
    tokio::time::sleep(std::time::Duration::from_millis(120)).await;
    claimed.store(true, Ordering::Relaxed);
    wal.append(rec(t, 2)).await.expect("acknowledged before the next fsync checks the claim");
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    assert!(wal.is_failed(), "the syncer noticed the claim");
    assert!(wal.append(rec(t, 3)).await.is_err(), "appends are refused after the claim");
    assert!(!wal.is_broken(), "a failed lease check is not a broken WAL");
    // It deletes no WAL file meanwhile: a newer holder may have replayed the
    // records in it and removed the segment that also held them.
    let before = wal_files(dir.path());
    wal.truncate(u64::MAX);
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(wal_files(dir.path()), before, "a WAL that lost its lease deleted files");
    let (_, replayed) = open(dir.path());
    assert_eq!(replayed.get(&t).map(Vec::len), Some(2), "a newer holder replays both acknowledged records");
    claimed.store(false, Ordering::Relaxed);
    // Refused until the syncer checks again, which does not break the WAL.
    assert!(wal.append(rec(t, 4)).await.is_err());
    assert!(!wal.is_broken(), "a refusal after the check passes again is not a broken WAL");
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    assert!(!wal.is_failed(), "the check repeats while appends are refused");
    wal.append(rec(t, 5)).await.expect("accepted again");
}

/// Without a sync interval, a truncation runs the lease check that reads
/// files before it deletes WAL files: the in-memory check alone passes for
/// up to a heartbeat after a newer claim, and a newer holder may have
/// replayed the files and removed the segment that also held their records.
#[tokio::test]
async fn an_unsynced_wal_deletes_no_file_after_a_newer_claim() {
    let dir = tempfile::tempdir().unwrap();
    let (claimed, gate) = claim_gate();
    // A file per append.
    let opts = WalOptions { max_file_bytes: 1, fsync: false, sync_interval: None, gate };
    let (wal, _) = Wal::open(dir.path(), opts, Box::new(|_| {})).unwrap();
    let t = [8u8; 16];
    for sid in 1..=3 {
        wal.append(rec(t, sid)).await.unwrap();
    }
    let before = wal_files(dir.path());
    claimed.store(true, Ordering::Relaxed);
    wal.truncate(u64::MAX);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(wal_files(dir.path()).is_superset(&before), "a WAL that lost its lease deleted files");
    claimed.store(false, Ordering::Relaxed);
    wal.truncate(u64::MAX);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(!wal_files(dir.path()).is_superset(&before), "the files stayed listed and go once the check passes");
}

/// A former holder that keeps writing after a newer holder opened the WAL
/// numbers its records from a lower range, so its flushed record for a trace
/// does not hide the newer holder's acknowledged records of that trace.
#[tokio::test]
async fn a_former_holders_flushed_record_does_not_hide_newer_records() {
    let dir = tempfile::tempdir().unwrap();
    let (x, y) = ([5u8; 16], [6u8; 16]);
    let a_seqs = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = {
        let a_seqs = a_seqs.clone();
        Box::new(move |c: Vec<rubato::wal::Committed>| a_seqs.lock().unwrap().extend(c.iter().map(|c| c.seq)))
    };
    let opts = WalOptions { max_file_bytes: 1 << 30, fsync: false, sync_interval: None, gate: Arc::new(|_| true) };
    let (a, _) = Wal::open(dir.path(), opts, sink).unwrap();
    let (b, _) = open(dir.path());
    b.append(rec(x, 1)).await.unwrap();
    for sid in 2..5 {
        a.append(rec(y, sid)).await.unwrap();
    }
    a.append(rec(x, 5)).await.unwrap();
    // A forwards its part of X and records that X is stored elsewhere.
    let upto = *a_seqs.lock().unwrap().last().unwrap();
    a.flushed_later(vec![(x, upto)]);
    drop((a, b));
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let (_c, replayed) = open(dir.path());
    let spans: Vec<u8> = replayed.get(&x).into_iter().flatten().flat_map(|r| r.1.iter()).flat_map(|rs| &rs.scope_spans).flat_map(|ss| &ss.spans).map(|s| s.span_id[0]).collect();
    assert_eq!(spans, [1], "B's record of X replays, A's does not");
}

/// With a sync interval, appends slow down to the pace of a slow fsync
/// instead of piling up sealed files that are acknowledged but not synced.
#[tokio::test(flavor = "multi_thread")]
async fn acknowledged_unsynced_files_stay_bounded_when_fsync_is_slow() {
    use std::sync::atomic::AtomicUsize;
    let dir = tempfile::tempdir().unwrap();
    let synced = Arc::new(AtomicUsize::new(0));
    // The lease check after each fsync takes 300 ms, six times the half interval.
    let gate = {
        let synced = synced.clone();
        Arc::new(move |full: bool| {
            if full {
                std::thread::sleep(std::time::Duration::from_millis(300));
                synced.fetch_add(1, Ordering::SeqCst);
            }
            true
        })
    };
    let opts = WalOptions { max_file_bytes: 1 << 30, fsync: true, sync_interval: Some(std::time::Duration::from_millis(100)), gate };
    let (wal, _) = Wal::open(dir.path(), opts, Box::new(|_| {})).unwrap();
    let t = [7u8; 16];
    let until = std::time::Instant::now() + std::time::Duration::from_secs(2);
    let mut acks = 0;
    while std::time::Instant::now() < until {
        wal.append(rec(t, acks as u8)).await.unwrap();
        acks += 1;
    }
    let files = wal_files(dir.path()).len();
    let synced = synced.load(Ordering::SeqCst);
    // The current file, the spare, and the file being synced are not synced.
    assert!(files <= synced + 3, "{files} WAL files, {synced} fsyncs, {acks} acknowledged appends");
}

/// A retried push whose spans all reached a running cut leaves no empty
/// live trace, which the next cut would write with a 0..0 time range.
#[test]
fn a_retry_during_a_cut_leaves_no_empty_live_trace() {
    let live = rubato::live::Live::default();
    let (t, now) = ([9u8; 16], std::time::Instant::now());
    live.insert_one(t, 3, frag(t, 1), 100, now);
    let cut = live.select_cut(std::time::Duration::ZERO, std::time::Duration::MAX, usize::MAX, true);
    live.insert_one(t, 7, frag(t, 1), 100, now);
    live.remove_flushed(&cut);
    assert!(live.get(&t).is_none() && live.traces() == 0 && live.bytes() == 0);
    assert!(live.select_cut(std::time::Duration::ZERO, std::time::Duration::MAX, usize::MAX, true).is_empty());
}

/// A WAL file that cannot be read fails the replay rather than counting as
/// a torn tail, whose records the next truncation would delete with the file.
/// A directory with a WAL file's name stands in for a file whose reads fail,
/// as on an NFS volume that returns EIO.
#[tokio::test]
async fn a_wal_file_that_cannot_be_read_fails_the_replay() {
    let dir = tempfile::tempdir().unwrap();
    let t = [5u8; 16];
    let (wal, _) = open(dir.path());
    wal.append(rec(t, 1)).await.unwrap();
    drop(wal);
    let unreadable = dir.path().join("00000000000000000000-unreadable.wal");
    std::fs::create_dir(&unreadable).unwrap();
    let err = try_open(dir.path()).err().expect("a replay with an unreadable file");
    assert!(format!("{err:#}").contains("reading"), "{err:#}");
    std::fs::remove_dir(&unreadable).unwrap();
    let (_, replayed) = open(dir.path());
    assert_eq!(replayed.get(&t).map(Vec::len), Some(1), "the record replays once the file reads");
}

/// A record of a type this version does not know or too short for its type,
/// a WAL file of another format, and a damaged header fail the replay: a
/// newer version wrote them before a rollback, or the file is damaged, and
/// reading them as a torn tail would drop the acknowledged records in them
/// and after them. A header torn while its file was created does not.
#[tokio::test]
async fn records_of_a_newer_version_fail_the_replay() {
    let dir = tempfile::tempdir().unwrap();
    let t = [6u8; 16];
    let (wal, _) = open(dir.path());
    wal.append(rec(t, 1)).await.unwrap();
    drop(wal);
    let file = std::fs::read_dir(dir.path()).unwrap().map(|e| e.unwrap().path()).find(|p| std::fs::metadata(p).unwrap().len() > 8).expect("a WAL file with a record");
    let original = std::fs::read(&file).unwrap();

    let body = [&[0x7fu8][..], &u64::MAX.to_le_bytes(), &[0u8; 16]].concat();
    let record = [&(body.len() as u32).to_le_bytes()[..], &crc32fast::hash(&body).to_le_bytes(), &body].concat();
    std::fs::write(&file, [&original[..], &record].concat()).unwrap();
    let err = try_open(dir.path()).err().expect("a replay with a record of unknown type");
    assert!(format!("{err:#}").contains("unknown type 127"), "{err:#}");

    std::fs::write(&file, &original).unwrap();
    let newer = dir.path().join(format!("{:020}-{:016x}.wal", u64::MAX / 2, 0));
    std::fs::write(&newer, b"RBWAL002 records of a later format").unwrap();
    let err = try_open(dir.path()).err().expect("a replay with a file of another format");
    assert!(format!("{err:#}").contains("WAL format 002"), "{err:#}");

    // A damaged header, and a record of a known type too short for it.
    std::fs::write(&newer, b"GARBAGE1 records").unwrap();
    let err = try_open(dir.path()).err().expect("a replay with a damaged header");
    assert!(format!("{err:#}").contains("damaged header"), "{err:#}");
    std::fs::remove_file(&newer).unwrap();
    let short = [&[1u8][..], &7u64.to_le_bytes(), &[0u8; 4]].concat();
    let record = [&(short.len() as u32).to_le_bytes()[..], &crc32fast::hash(&short).to_le_bytes(), &short].concat();
    std::fs::write(&file, [&original[..], &record].concat()).unwrap();
    let err = try_open(dir.path()).err().expect("a replay with a short record");
    assert!(format!("{err:#}").contains("too short"), "{err:#}");
    std::fs::write(&file, &original).unwrap();

    // Headers torn while a file was created hold no records and do not
    // stop the replay.
    for (i, torn) in [&b"RBWAL00"[..], &[0u8; 8][..], &b""[..]].into_iter().enumerate() {
        std::fs::write(dir.path().join(format!("{:020}-{:016x}.wal", u64::MAX / 2 + i as u64, 1)), torn).unwrap();
    }
    let (_, replayed) = open(dir.path());
    assert_eq!(replayed.get(&t).map(Vec::len), Some(1), "the record replays once only known records and torn headers remain");
}
