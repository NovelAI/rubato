//! Copies every accepted OTLP export to another OTLP/HTTP endpoint, such as
//! Tempo's distributor, so that Tempo keeps receiving the traffic that rubato
//! takes. A copy is queued after rubato has stored the spans and never
//! affects rubato's own acknowledgement.
//!
//! Copies wait in a queue bounded by bytes; a copy that does not fit is
//! dropped and counted. A copy that fails with a connection error, a timeout,
//! 429 or a 5xx is sent again with backoff for up to `RETRY_FOR`, then
//! dropped and counted as failed; any other answer fails it at once. A
//! shutdown waits a while for the queue to empty.
//!
//! Copies are sent gzipped, with the header `MARK`. A rubato that receives a
//! marked export stores it without copying it again, so a tee URL that leads
//! back to rubato, such as a Service name that now selects rubato, does not
//! send every export around a loop.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use reqwest::header::{CONTENT_ENCODING, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use tokio::sync::mpsc;

/// The header that marks an export as a copy.
pub const MARK: &str = "x-rubato-tee";
/// Copies sent at once.
const WORKERS: usize = 16;
/// How long one attempt may take.
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(10);
/// How long after its first attempt a copy may still be sent again.
const RETRY_FOR: Duration = Duration::from_secs(30);
/// The longest wait between two attempts.
const MAX_BACKOFF: Duration = Duration::from_secs(5);
/// The shortest interval between two warnings about failed or dropped copies.
const WARN_EVERY_S: u64 = 60;

pub struct TeeConfig {
    /// The full OTLP/HTTP traces URL, such as
    /// `http://tempo-distributor:4318/v1/traces`.
    pub url: String,
    /// Bytes of copies that may wait to be sent, counting those being sent.
    pub queue_bytes: u64,
    /// Headers sent with every copy, such as `X-Scope-OrgID`.
    pub headers: Vec<(String, String)>,
}

#[derive(Default)]
pub struct TeeStats {
    pub sent: AtomicU64,
    /// Bytes of the exports sent, before compression.
    pub sent_bytes: AtomicU64,
    /// Copies that did not fit in the queue.
    pub dropped: AtomicU64,
    /// Copies the target rejected, or that still failed after `RETRY_FOR`.
    pub failed: AtomicU64,
    /// Attempts made again after a retryable failure.
    pub retries: AtomicU64,
    /// Marked exports this node received, which it did not copy again.
    pub looped: AtomicU64,
    /// Bytes of the copies in the queue and being sent.
    pub queued_bytes: AtomicU64,
    last_warn_s: AtomicU64,
}

impl TeeStats {
    /// Logs a warning with the totals, at most once per `WARN_EVERY_S`.
    fn warn(&self, what: &str) {
        let now = crate::rt::wall_ns() / 1_000_000_000;
        let last = self.last_warn_s.load(Ordering::Relaxed);
        if now < last + WARN_EVERY_S || self.last_warn_s.compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed).is_err() {
            return;
        }
        let (failed, dropped, sent) = (self.failed.load(Ordering::Relaxed), self.dropped.load(Ordering::Relaxed), self.sent.load(Ordering::Relaxed));
        tracing::warn!(failed, dropped, sent, "tee: {what}");
    }
}

pub struct Tee {
    tx: mpsc::UnboundedSender<Vec<u8>>,
    cap: u64,
    pub stats: Arc<TeeStats>,
}

impl Tee {
    /// Starts `WORKERS` senders to `cfg.url`. Fails on a header that is not
    /// valid HTTP.
    pub fn start(cfg: TeeConfig) -> Result<Tee> {
        let mut headers = HeaderMap::new();
        for (k, v) in &cfg.headers {
            let name = HeaderName::from_bytes(k.as_bytes()).with_context(|| format!("tee header name {k:?}"))?;
            headers.insert(name, HeaderValue::from_str(v).with_context(|| format!("tee header {k}"))?);
        }
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/x-protobuf"));
        headers.insert(CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        headers.insert(MARK, HeaderValue::from_static("1"));
        let (tx, rx) = mpsc::unbounded_channel::<Vec<u8>>();
        let rx = Arc::new(tokio::sync::Mutex::new(rx));
        let stats = Arc::new(TeeStats::default());
        let client = reqwest::Client::builder().timeout(ATTEMPT_TIMEOUT).build().context("tee HTTP client")?;
        let target = Arc::new((cfg.url, headers));
        for _ in 0..WORKERS {
            let (rx, stats, client, target) = (rx.clone(), stats.clone(), client.clone(), target.clone());
            crate::rt::spawn(async move {
                loop {
                    let Some(body) = rx.lock().await.recv().await else { return };
                    let len = body.len() as u64;
                    match gzip(&body) {
                        Ok(gz) => {
                            if deliver(&client, &target.0, &target.1, gz, &stats).await {
                                stats.sent.fetch_add(1, Ordering::Relaxed);
                                stats.sent_bytes.fetch_add(len, Ordering::Relaxed);
                            } else {
                                stats.failed.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        Err(e) => {
                            stats.failed.fetch_add(1, Ordering::Relaxed);
                            stats.warn(&format!("compressing a copy failed: {e}"));
                        }
                    }
                    stats.queued_bytes.fetch_sub(len, Ordering::Relaxed);
                }
            });
        }
        Ok(Tee { tx, cap: cfg.queue_bytes, stats })
    }

    /// Queues a copy of `body`, or drops it when the queue is full.
    pub fn send(&self, body: Vec<u8>) {
        let len = body.len() as u64;
        let before = self.stats.queued_bytes.fetch_add(len, Ordering::Relaxed);
        if before + len > self.cap || self.tx.send(body).is_err() {
            self.stats.queued_bytes.fetch_sub(len, Ordering::Relaxed);
            self.stats.dropped.fetch_add(1, Ordering::Relaxed);
            self.stats.warn("the copy queue is full; dropping copies");
        }
    }

    /// Waits up to `within` for every queued copy to be sent or given up.
    /// Returns whether the queue emptied.
    pub async fn drain(&self, within: Duration) -> bool {
        let started = crate::rt::now();
        while self.stats.queued_bytes.load(Ordering::Relaxed) > 0 {
            if crate::rt::elapsed(started) >= within {
                return false;
            }
            crate::rt::sleep(Duration::from_millis(50)).await;
        }
        true
    }
}

fn gzip(body: &[u8]) -> std::io::Result<Vec<u8>> {
    use std::io::Write;
    let mut enc = flate2::write::GzEncoder::new(Vec::with_capacity(body.len() / 4), flate2::Compression::fast());
    enc.write_all(body)?;
    enc.finish()
}

/// Sends one copy, again after a retryable failure until `RETRY_FOR` has
/// passed. Returns whether the target accepted it.
async fn deliver(client: &reqwest::Client, url: &str, headers: &HeaderMap, body: Vec<u8>, stats: &TeeStats) -> bool {
    let body = bytes::Bytes::from(body);
    let started = crate::rt::now();
    let mut wait = Duration::from_millis(250);
    loop {
        let (retryable, what) = match client.post(url).headers(headers.clone()).body(body.clone()).send().await {
            Ok(r) if r.status().is_success() => return true,
            Ok(r) => (r.status() == reqwest::StatusCode::TOO_MANY_REQUESTS || r.status().is_server_error(), format!("the target answered {}", r.status())),
            Err(e) => (true, format!("sending failed: {e}")),
        };
        if !retryable || crate::rt::elapsed(started) + wait > RETRY_FOR {
            stats.warn(&format!("a copy failed: {what}"));
            return false;
        }
        stats.retries.fetch_add(1, Ordering::Relaxed);
        crate::rt::sleep(wait).await;
        wait = (wait * 2).min(MAX_BACKOFF);
    }
}
