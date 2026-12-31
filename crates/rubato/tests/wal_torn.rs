//! A WAL write that fails partway fails the WAL even when the lease check
//! fails at the same moment, so no later record is acknowledged behind the
//! torn bytes that replay stops at. A separate test binary, because the file
//! size limit that makes the write fail applies to the whole process.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
use rubato::otlp::SplitTrace;
use rubato::wal::{Wal, WalOptions};

fn rec(tid: [u8; 16], value_bytes: usize) -> SplitTrace {
    let attr = KeyValue { key: "v".into(), value: Some(AnyValue { value: Some(Value::StringValue("x".repeat(value_bytes))) }), ..Default::default() };
    let span = Span { trace_id: tid.to_vec(), span_id: vec![1; 8], attributes: vec![attr], ..Default::default() };
    SplitTrace::from_fragment(tid, vec![ResourceSpans { scope_spans: vec![ScopeSpans { spans: vec![span], ..Default::default() }], ..Default::default() }])
}

fn set_file_limit(bytes: u64) {
    let lim = libc::rlimit { rlim_cur: bytes, rlim_max: libc::RLIM_INFINITY };
    assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_FSIZE, &lim) }, 0);
}

#[tokio::test]
async fn a_torn_write_fails_the_wal_while_the_lease_check_fails() {
    unsafe { libc::signal(libc::SIGXFSZ, libc::SIG_IGN) };
    let dir = tempfile::tempdir().unwrap();
    // The lease check fails only in the fourth call: after the second
    // append's write fails.
    let calls = Arc::new(AtomicUsize::new(0));
    let c = calls.clone();
    let opts = WalOptions { max_file_bytes: 1 << 40, fsync: true, sync_interval: None, gate: Arc::new(move |_| c.fetch_add(1, Ordering::SeqCst) != 3) };
    let (wal, _) = Wal::open(dir.path(), opts, Box::new(|_| {})).unwrap();
    let (t1, t2, t3) = ([1; 16], [2; 16], [3; 16]);
    wal.append(vec![rec(t1, 16)]).await.unwrap();
    set_file_limit(128 << 10);
    assert!(wal.append(vec![rec(t2, 256 << 10)]).await.is_err());
    set_file_limit(libc::RLIM_INFINITY);
    let acked = wal.append(vec![rec(t3, 16)]).await.is_ok();
    drop(wal);

    let opts = WalOptions { max_file_bytes: 1 << 40, fsync: true, sync_interval: None, gate: Arc::new(|_| true) };
    let (_wal, replayed) = Wal::open(dir.path(), opts, Box::new(|_| {})).unwrap();
    assert!(replayed.contains_key(&t1));
    assert!(!acked, "appends after a torn write are refused");
}
