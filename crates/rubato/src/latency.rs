//! Process-wide latency histograms of the ingest path, exported by `/metrics`.

use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Upper bounds of the buckets, in seconds.
const BOUNDS: [f64; 16] = [0.00025, 0.0005, 0.001, 0.0015, 0.002, 0.003, 0.004, 0.006, 0.008, 0.012, 0.016, 0.032, 0.064, 0.256, 1.0, 4.0];

pub struct Histogram {
    name: &'static str,
    help: &'static str,
    buckets: [AtomicU64; BOUNDS.len()],
    count: AtomicU64,
    sum_ns: AtomicU64,
}

impl Histogram {
    const fn new(name: &'static str, help: &'static str) -> Self {
        Histogram { name, help, buckets: [const { AtomicU64::new(0) }; BOUNDS.len()], count: AtomicU64::new(0), sum_ns: AtomicU64::new(0) }
    }

    pub fn observe(&self, d: Duration) {
        let s = d.as_secs_f64();
        if let Some(i) = BOUNDS.iter().position(|b| s <= *b) {
            self.buckets[i].fetch_add(1, Ordering::Relaxed);
        }
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum_ns.fetch_add(d.as_nanos() as u64, Ordering::Relaxed);
    }

    fn render(&self, node: &str, out: &mut String) {
        let _ = writeln!(out, "# HELP {} {}\n# TYPE {} histogram", self.name, self.help, self.name);
        let mut cumulative = 0;
        for (b, n) in BOUNDS.iter().zip(&self.buckets) {
            cumulative += n.load(Ordering::Relaxed);
            let _ = writeln!(out, "{}_bucket{{node=\"{node}\",le=\"{b}\"}} {cumulative}", self.name);
        }
        let count = self.count.load(Ordering::Relaxed);
        let _ = writeln!(out, "{}_bucket{{node=\"{node}\",le=\"+Inf\"}} {count}", self.name);
        let _ = writeln!(out, "{}_sum{{node=\"{node}\"}} {}", self.name, self.sum_ns.load(Ordering::Relaxed) as f64 / 1e9);
        let _ = writeln!(out, "{}_count{{node=\"{node}\"}} {count}", self.name);
    }
}

pub static GRPC_EXPORT: Histogram = Histogram::new("rubato_grpc_export_seconds", "Time of an OTLP/gRPC export call on the server, including receiving and decoding the request.");
pub static PUSH: Histogram = Histogram::new("rubato_push_seconds", "Time from a decoded OTLP export to its acknowledgement.");
pub static SPLIT: Histogram = Histogram::new("rubato_push_split_seconds", "Time to split a decoded export by trace.");
pub static FORWARD: Histogram = Histogram::new("rubato_forward_seconds", "Time of one forward of a push's traces to their owner, including encoding them.");
pub static FORWARDED: Histogram = Histogram::new("rubato_forwarded_push_seconds", "Time a node takes to store traces a peer forwarded to it.");
pub static WAL_WAIT: Histogram = Histogram::new("rubato_wal_append_seconds", "Time from handing records to the WAL to their acknowledgement.");
pub static WAL_WRITE: Histogram = Histogram::new("rubato_wal_write_seconds", "Time of one WAL commit's write, with its fsync when inline.");
pub static WAL_SINK: Histogram = Histogram::new("rubato_wal_sink_seconds", "Time of adding one commit's records to the live traces.");

pub fn render(node: &str, out: &mut String) {
    for h in [&GRPC_EXPORT, &PUSH, &SPLIT, &FORWARD, &FORWARDED, &WAL_WAIT, &WAL_WRITE, &WAL_SINK] {
        h.render(node, out);
    }
}
