//! Deterministic synthetic traces of a workload of four services.
//!
//! The generator is stateless apart from its RNG and a small ring of recent
//! correlation IDs, so the same seed, configuration and time base always
//! produce the same traces.

use std::collections::{BTreeMap, VecDeque};

use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};
use opentelemetry_proto::tonic::trace::v1::{Span, Status, span::Event};
use rand::{RngExt, SeedableRng};
use rand_chacha::ChaCha8Rng;

pub const MEDIA_API: &str = "media-api-prod-us-east";
pub const GALLERY: &str = "gallery-prod-us-east";
pub const BACKEND: &str = "backend-prod-us-east";
pub const PAYMENTS: &str = "payments-prod-us-east";

/// Service names, indexed by the `service` field used throughout the crate.
pub const SERVICES: [&str; 4] = [MEDIA_API, GALLERY, BACKEND, PAYMENTS];
pub const SVC_MEDIA_API: u8 = 0;
pub const SVC_GALLERY: u8 = 1;
pub const SVC_BACKEND: u8 = 2;
pub const SVC_PAYMENTS: u8 = 3;

/// Instrumentation scopes, indexed by the scope byte stored with each span.
pub const SCOPES: [&str; 4] = [
    "go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp",
    "github.com/XSAM/otelsql",
    "github.com/redis/go-redis/extra/redisotel",
    "github.com/example/backend",
];
const SCOPE_HTTP: u8 = 0;
const SCOPE_SQL: u8 = 1;
const SCOPE_REDIS: u8 = 2;
const SCOPE_APP: u8 = 3;

/// Span attribute keys recorded in the manifest so that the query suite can
/// compute expected results for lookups by value.
pub const LOOKUP_KEYS: [&str; 7] = [
    "correlation_id",
    "user_id",
    "user.id",
    "account_id",
    "customer_id",
    "subscription_id",
    "payment_intent_id",
];

/// Span attribute keys that every run emits. Tag discovery checks these.
pub const ALWAYS_SPAN_KEYS: [&str; 6] = [
    "correlation_id",
    "user_id",
    "request_id",
    "http.status_code",
    "http.method",
    "db.statement",
];

const KIND_INTERNAL: i32 = 1;
const KIND_SERVER: i32 = 2;
const KIND_CLIENT: i32 = 3;
const STATUS_ERROR: i32 = 2;

const MS: u64 = 1_000_000;
const SEC: u64 = 1_000_000_000;

#[derive(Debug, Clone)]
pub struct WorkloadConfig {
    /// Probability that a trace contains a failing operation (payment traces use 5x).
    pub error_rate: f64,
    /// Probability that an eligible span carries a large `payload` value.
    pub large_fraction: f64,
    /// Typical size of a large value in bytes; actual sizes vary from 1/4x to 2x.
    pub large_bytes: usize,
    /// Upper bound of the delay between generating a trace and pushing one of its chunks.
    pub max_push_delay_ns: u64,
    /// Number of distinct users.
    pub user_pool: u64,
}

impl Default for WorkloadConfig {
    fn default() -> Self {
        Self {
            error_rate: 0.03,
            large_fraction: 0.05,
            large_bytes: 4096,
            max_push_delay_ns: 45 * SEC,
            user_pool: 100_000,
        }
    }
}

/// Spans of one service of one trace that are pushed together.
#[derive(Debug, Clone)]
pub struct Chunk {
    pub service: u8,
    /// Delay after trace generation at which this chunk is pushed.
    pub delay_ns: u64,
    /// `(scope index, span)` pairs.
    pub spans: Vec<(u8, Span)>,
}

/// Distinct `(service, name, error, http.status_code)` combination within a trace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpanGroup {
    pub service: u8,
    pub name: String,
    pub error: bool,
    pub http_status: Option<i64>,
    pub count: u32,
    pub max_duration_ns: u64,
}

/// What the manifest records about a trace.
#[derive(Debug, Clone)]
pub struct TraceInfo {
    pub trace_id: [u8; 16],
    pub start_ns: u64,
    pub end_ns: u64,
    pub root_name: String,
    pub error: bool,
    pub span_count: u32,
    /// Bit `i` set when service `i` emitted a span.
    pub services: u8,
    pub chunks: u32,
    /// Distinct `(key, value)` pairs for keys in [`LOOKUP_KEYS`].
    pub attrs: Vec<(String, String)>,
    pub groups: Vec<SpanGroup>,
}

#[derive(Debug, Clone)]
pub struct GeneratedTrace {
    pub info: TraceInfo,
    pub chunks: Vec<Chunk>,
}

pub struct Workload {
    rng: ChaCha8Rng,
    cfg: WorkloadConfig,
    recent_corr: VecDeque<String>,
    corpus: String,
}

/// Per-request context shared by the server spans of every hop in a trace.
struct Request {
    correlation_id: String,
    user: Option<String>,
    request_id: String,
}

struct Builder<'a> {
    w: &'a mut Workload,
    trace_id: [u8; 16],
    spans: [Vec<(u8, Span)>; 4],
}

impl Workload {
    pub fn new(seed: u64, cfg: WorkloadConfig) -> Self {
        let mut corpus_rng = ChaCha8Rng::seed_from_u64(0x5eed_c0de);
        let words = [
            "lorem", "ipsum", "dolor", "sit", "amet", "consectetur", "adipiscing", "elit", "sed", "do",
            "eiusmod", "tempor", "incididunt", "ut", "labore", "et", "dolore", "magna", "aliqua", "enim",
            "ad", "minim", "veniam", "quis", "nostrud", "{", "}", "\"id\":", "\"value\":", "[", "]", "0.5", "-1", "\\n",
        ];
        let mut corpus = String::with_capacity(70_000);
        while corpus.len() < 65_536 {
            corpus.push_str(words[corpus_rng.random_range(0..words.len())]);
            corpus.push(' ');
        }
        Self { rng: ChaCha8Rng::seed_from_u64(seed), cfg, recent_corr: VecDeque::new(), corpus }
    }

    /// Generates one trace whose latest span ends at `end_ns`.
    pub fn next_trace(&mut self, end_ns: u64) -> GeneratedTrace {
        let mut trace_id = [0u8; 16];
        self.rng.fill(&mut trace_id[..]);
        let mut b = Builder { w: self, trace_id, spans: Default::default() };
        let pick = b.w.rng.random_range(0..100u32);
        let root_name = match pick {
            0..30 => b.generation(end_ns, true),
            30..55 => b.generation(end_ns, false),
            55..75 => b.explore(end_ns),
            75..94 => b.backend(end_ns),
            _ => b.payment(end_ns),
        };
        let Builder { spans, trace_id, .. } = b;
        self.finish(trace_id, root_name, spans)
    }

    fn finish(&mut self, trace_id: [u8; 16], root_name: String, spans: [Vec<(u8, Span)>; 4]) -> GeneratedTrace {
        // (service, name, error, http.status_code) -> (span count, max duration)
        type GroupKey = (u8, String, bool, Option<i64>);
        let mut groups: BTreeMap<GroupKey, (u32, u64)> = BTreeMap::new();
        let mut attrs: Vec<(String, String)> = Vec::new();
        let (mut start_ns, mut end_ns, mut span_count, mut services, mut error) = (u64::MAX, 0, 0u32, 0u8, false);
        for (svc, list) in spans.iter().enumerate() {
            if !list.is_empty() {
                services |= 1 << svc;
            }
            for (_, s) in list {
                span_count += 1;
                start_ns = start_ns.min(s.start_time_unix_nano);
                end_ns = end_ns.max(s.end_time_unix_nano);
                let is_err = s.status.as_ref().is_some_and(|st| st.code == STATUS_ERROR);
                error |= is_err;
                let mut http_status = None;
                for kv in &s.attributes {
                    match (kv.key.as_str(), kv.value.as_ref().and_then(|v| v.value.as_ref())) {
                        ("http.status_code", Some(Value::IntValue(i))) => http_status = Some(*i),
                        (k, Some(Value::StringValue(v)))
                            if LOOKUP_KEYS.contains(&k) && !attrs.iter().any(|(ak, av)| ak == k && av == v) =>
                        {
                            attrs.push((k.to_string(), v.clone()));
                        }
                        _ => {}
                    }
                }
                let e = groups.entry((svc as u8, s.name.clone(), is_err, http_status)).or_default();
                e.0 += 1;
                e.1 = e.1.max(s.end_time_unix_nano - s.start_time_unix_nano);
            }
        }
        let groups = groups
            .into_iter()
            .map(|((service, name, error, http_status), (count, max_duration_ns))| SpanGroup {
                service,
                name,
                error,
                http_status,
                count,
                max_duration_ns,
            })
            .collect();

        // Each service exports its spans through its own batch span processor, so the
        // parts of one trace arrive independently. A part is sometimes split across two
        // exports when it straddles a batch boundary.
        let mut chunks = Vec::new();
        for (svc, list) in spans.into_iter().enumerate() {
            if list.is_empty() {
                continue;
            }
            let split = list.len() > 1 && self.rng.random_bool(0.15);
            let max_delay = self.cfg.max_push_delay_ns;
            let mut delay = || if max_delay == 0 { 0 } else { self.rng.random_range(0..=max_delay) };
            if split {
                let mut list = list;
                let at = list.len() / 2;
                let rest = list.split_off(at);
                let (d1, d2) = (delay(), delay());
                chunks.push(Chunk { service: svc as u8, delay_ns: d1.min(d2), spans: list });
                chunks.push(Chunk { service: svc as u8, delay_ns: d1.max(d2), spans: rest });
            } else {
                chunks.push(Chunk { service: svc as u8, delay_ns: delay(), spans: list });
            }
        }
        GeneratedTrace {
            info: TraceInfo {
                trace_id,
                start_ns,
                end_ns,
                root_name,
                error,
                span_count,
                services,
                chunks: chunks.len() as u32,
                attrs,
                groups,
            },
            chunks,
        }
    }

    fn alnum(&mut self, n: usize) -> String {
        const A: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
        (0..n).map(|_| A[self.rng.random_range(0..A.len())] as char).collect()
    }

    fn hex(&mut self, n: usize) -> String {
        const H: &[u8] = b"0123456789abcdef";
        (0..n).map(|_| H[self.rng.random_range(0..16)] as char).collect()
    }

    /// Eight lowercase hex digits.
    fn correlation_id(&mut self) -> String {
        let p = self.rng.random_range(0..100u32);
        let id = match p {
            0..5 => String::new(),
            5..10 if !self.recent_corr.is_empty() => {
                // A client retried or reused its correlation ID: several traces share it.
                let i = self.rng.random_range(0..self.recent_corr.len());
                return self.recent_corr[i].clone();
            }
            _ => format!("{:08x}", self.rng.random::<u32>()),
        };
        if !id.is_empty() {
            if self.recent_corr.len() >= 512 {
                self.recent_corr.pop_front();
            }
            self.recent_corr.push_back(id.clone());
        }
        id
    }

    fn user(&mut self) -> String {
        // Skewed toward low indexes: a few users produce many traces.
        let u: f64 = self.rng.random();
        let idx = (self.cfg.user_pool as f64 * u * u * u) as u64;
        format!("{:016x}", splitmix64(idx ^ 0x00a1_1a7a))
    }

    fn large(&mut self) -> Option<String> {
        if !self.rng.random_bool(self.cfg.large_fraction) {
            return None;
        }
        let max = self.cfg.large_bytes.max(4);
        let len = self.rng.random_range(max / 4..=(max * 2).min(self.corpus.len()));
        let off = self.rng.random_range(0..=self.corpus.len() - len);
        Some(self.corpus[off..off + len].to_string())
    }

    fn log_uniform(&mut self, lo_ns: u64, hi_ns: u64) -> u64 {
        let (lo, hi) = ((lo_ns as f64).ln(), (hi_ns as f64).ln());
        self.rng.random_range(lo..hi).exp() as u64
    }
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

fn kv_str(k: &str, v: impl Into<String>) -> KeyValue {
    KeyValue { key: k.into(), value: Some(AnyValue { value: Some(Value::StringValue(v.into())) }), ..Default::default() }
}

fn kv_int(k: &str, v: i64) -> KeyValue {
    KeyValue { key: k.into(), value: Some(AnyValue { value: Some(Value::IntValue(v)) }), ..Default::default() }
}


/// One operation inside a request handler.
enum Op {
    Sql(&'static str),
    /// A statement that fails, for example on a statement timeout.
    SqlFail(&'static str),
    Redis(&'static str, &'static str),
    App(&'static str),
    /// Outgoing HTTP call to a host outside the traced services.
    External { method: &'static str, url: &'static str, status: i64, fail: bool },
    /// Outgoing HTTP call to another traced service, which records its own server span.
    Hop { service: u8, route: &'static str, method: &'static str, fail: bool },
}

const SQL_USER: &str = "SELECT id, plan, created_at FROM accounts WHERE id = $1";
const SQL_SUB: &str = "SELECT plan, active, renews_at FROM plans WHERE account_id = $1";
const SQL_BALANCE: &str = "UPDATE credits SET amount = amount - $2 WHERE account_id = $1 RETURNING amount";
const SQL_USAGE: &str = "INSERT INTO usage_events (account_id, kind, units, cost, created_at) VALUES ($1, $2, $3, $4, now())";
const SQL_POSTS: &str = "SELECT p.id, p.title, p.created_at, u.display_name FROM gallery_items p JOIN accounts u ON u.id = p.owner_id WHERE p.visible ORDER BY p.created_at DESC LIMIT $1 OFFSET $2";
const SQL_POST: &str = "SELECT id, title, media_ids, like_count FROM gallery_items WHERE id = $1";
const SQL_LIKE: &str = "INSERT INTO gallery_likes (item_id, account_id) VALUES ($1, $2) ON CONFLICT DO NOTHING";
const SQL_TAGS: &str = "SELECT tag, count(*) FROM gallery_tags WHERE item_id = ANY($1) GROUP BY tag";
const SQL_PREFS: &str = "SELECT preferences FROM account_preferences WHERE account_id = $1";
const SQL_SETTINGS: &str = "UPDATE account_settings SET settings = $2, updated_at = now() WHERE account_id = $1";
const SQL_DOCUMENTS: &str = "SELECT id, title, changed_at FROM documents WHERE account_id = $1 AND kind = $2";
const SQL_CUSTOMER: &str = "SELECT customer_id, default_method FROM billing_customers WHERE account_id = $1";
const SQL_ATTEMPT: &str = "INSERT INTO billing_attempts (id, customer_id, item_id, amount, currency, status) VALUES ($1, $2, $3, $4, $5, 'pending')";
const SQL_ATTEMPT_DONE: &str = "UPDATE billing_attempts SET status = $2, payment_intent_id = $3, finished_at = now() WHERE id = $1";
const SQL_SUB_UPDATE: &str = "UPDATE plans SET plan = $2, renews_at = $3, active = true WHERE account_id = $1";

const EXPLORE_ROUTES: [(&str, &str); 5] = [
    ("GET", "/explore/posts"),
    ("GET", "/explore/posts/{id}"),
    ("POST", "/explore/posts/{id}/like"),
    ("GET", "/explore/tags"),
    ("GET", "/explore/users/{id}/posts"),
];
const BACKEND_ROUTES: [(&str, &str); 6] = [
    ("GET", "/user/data"),
    ("GET", "/user/subscription"),
    ("GET", "/user/preferences"),
    ("PUT", "/user/settings"),
    ("GET", "/user/documents"),
    ("POST", "/user/login"),
];
const CLIENT_EVENTS: [&str; 12] = [
    "http.getconn.start",
    "http.dns.start",
    "http.dns.done",
    "http.connect.start",
    "http.connect.done",
    "http.tls.start",
    "http.tls.done",
    "http.getconn.done",
    "http.send.start",
    "http.send.done",
    "http.receive.start",
    "http.receive.done",
];

impl Builder<'_> {
    fn rand_bool(&mut self, p: f64) -> bool {
        self.w.rng.random_bool(p.clamp(0.0, 1.0))
    }

    fn pick<T: Copy>(&mut self, items: &[T]) -> T {
        items[self.w.rng.random_range(0..items.len())]
    }

    fn request(&mut self, authed: bool) -> Request {
        let correlation_id = self.w.correlation_id();
        let user = authed.then(|| self.w.user());
        let request_id = self.w.hex(16);
        Request { correlation_id, user, request_id }
    }

    fn span_id(&mut self) -> Vec<u8> {
        let mut id = [0u8; 8];
        self.w.rng.fill(&mut id[..]);
        id.to_vec()
    }

    #[allow(clippy::too_many_arguments)]
    fn push(
        &mut self,
        service: u8,
        scope: u8,
        span_id: Vec<u8>,
        parent: &[u8],
        name: impl Into<String>,
        kind: i32,
        (start, end): (u64, u64),
        attributes: Vec<KeyValue>,
        events: Vec<Event>,
        error: Option<String>,
    ) {
        let span = Span {
            trace_id: self.trace_id.to_vec(),
            span_id,
            parent_span_id: parent.to_vec(),
            flags: 0x101,
            name: name.into(),
            kind,
            start_time_unix_nano: start,
            end_time_unix_nano: end,
            attributes,
            events,
            status: error.map(|message| Status { message, code: STATUS_ERROR }),
            ..Default::default()
        };
        self.spans[service as usize].push((scope, span));
    }

    /// Records an HTTP server span with its operations laid out sequentially inside
    /// it. Returns true when the request failed.
    #[allow(clippy::too_many_arguments)]
    fn server(
        &mut self,
        service: u8,
        parent: &[u8],
        name: &str,
        (method, route): (&str, &str),
        req: &Request,
        user_key: &str,
        span: (u64, u64),
        mut extra: Vec<KeyValue>,
        ops: Vec<Op>,
    ) -> bool {
        let id = self.span_id();
        let failed = self.ops(service, &id, span, req, ops);
        let status = if failed {
            self.pick(&[500, 502, 503])
        } else if self.rand_bool(0.03) {
            self.pick(&[400, 401, 402, 404, 429])
        } else {
            200
        };
        let target = route.replace("{id}", &self.w.hex(8));
        let peer = format!("10.0.{}.{}", self.w.rng.random_range(0..255), self.w.rng.random_range(1..255));
        let mut attrs = vec![
            kv_str("http.method", method),
            kv_str("http.scheme", "http"),
            kv_str("net.host.name", "api.example.com"),
            kv_str("http.target", target),
            kv_str("http.route", route),
            kv_str("user_agent.original", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0"),
            kv_str("net.sock.peer.addr", peer),
            kv_int("http.status_code", status),
            kv_int("http.response_content_length", self.w.rng.random_range(80..40_000)),
            kv_str("correlation_id", req.correlation_id.clone()),
            kv_str("request_id", req.request_id.clone()),
        ];
        if let Some(u) = &req.user {
            attrs.push(kv_str(user_key, u.clone()));
            if user_key == "user.id" && self.rand_bool(0.5) {
                attrs.push(kv_str("user_id", u.clone()));
            }
        }
        attrs.append(&mut extra);
        let error = failed.then(String::new);
        self.push(service, SCOPE_HTTP, id, parent, name, KIND_SERVER, span, attrs, vec![], error);
        failed
    }

    /// Lays `ops` out inside `(start, end)` and records them. Returns true when any failed.
    fn ops(&mut self, service: u8, parent: &[u8], (start, end): (u64, u64), req: &Request, ops: Vec<Op>) -> bool {
        let total = end - start;
        let weights: Vec<f64> = ops
            .iter()
            .map(|op| match op {
                Op::External { .. } | Op::Hop { .. } => self.w.rng.random_range(8.0..20.0),
                _ => self.w.rng.random_range(0.2..1.0),
            })
            .collect();
        let sum: f64 = weights.iter().sum::<f64>() * 1.1;
        let mut t = start + total / 40;
        let mut failed = false;
        for (op, w) in ops.into_iter().zip(weights) {
            let d = ((total as f64) * w / sum) as u64;
            let span = (t.min(end), (t + d.max(1000)).min(end));
            t = span.1 + total / 200;
            let id = self.span_id();
            match op {
                Op::Sql(sql) | Op::SqlFail(sql) => {
                    let fail = matches!(op, Op::SqlFail(_));
                    let attrs = vec![
                        kv_str("db.system", "postgresql"),
                        kv_str("db.statement", sql),
                        kv_str("db.name", "app"),
                        kv_str("db.operation", sql.split(' ').next().unwrap_or_default()),
                    ];
                    let err = fail.then(|| "pq: canceling statement due to statement timeout".to_string());
                    self.push(service, SCOPE_SQL, id, parent, sql, KIND_CLIENT, span, attrs, vec![], err);
                    failed |= fail;
                }
                Op::Redis(cmd, key) => {
                    let attrs = vec![
                        kv_str("db.system", "redis"),
                        kv_str("db.statement", format!("{cmd} {key}:{}", self.w.hex(12))),
                        kv_str("server.address", "redis.internal"),
                    ];
                    self.push(service, SCOPE_REDIS, id, parent, cmd, KIND_CLIENT, span, attrs, vec![], None);
                }
                Op::App(name) => {
                    let mut attrs = vec![kv_str("component", "handler")];
                    if let Some(u) = &req.user {
                        attrs.push(kv_str("user_id", u.clone()));
                    }
                    self.push(service, SCOPE_APP, id, parent, name, KIND_INTERNAL, span, attrs, vec![], None);
                }
                Op::External { method, url, status, fail } => {
                    let status = if fail { self.pick(&[500, 502, 503, 402]) } else { status };
                    let mut attrs = vec![
                        kv_str("http.method", method),
                        kv_str("http.url", url),
                        kv_str("net.peer.name", url.split('/').nth(2).unwrap_or_default()),
                        kv_int("http.status_code", status),
                    ];
                    if fail {
                        attrs.push(kv_str("error.type", status.to_string()));
                    }
                    let events = self.client_events(span);
                    let err = fail.then(|| format!("HTTP {status}"));
                    self.push(service, SCOPE_HTTP, id, parent, format!("HTTP {method}"), KIND_CLIENT, span, attrs, events, err);
                    failed |= fail;
                }
                Op::Hop { service: child, route, method, fail } => {
                    let user_key = if child == SVC_PAYMENTS { "account_id" } else { "user_id" };
                    let child_ops = self.child_ops(child, fail);
                    let extra = self.payment_attrs(child, req);
                    let inner = (span.0 + (span.1 - span.0) / 50, span.1 - (span.1 - span.0) / 50);
                    let route_name = format!("{method} {route}");
                    let child_failed = self.server(child, &id, &route_name, (method, route), req, user_key, inner, extra, child_ops);
                    let status = if child_failed { 500 } else { 200 };
                    let url = format!("http://{}.internal{route}", SERVICES[child as usize]);
                    let attrs = vec![
                        kv_str("http.method", method),
                        kv_str("http.url", url),
                        kv_int("http.status_code", status),
                    ];
                    let events = self.client_events(span);
                    let err = child_failed.then(|| format!("HTTP {status}"));
                    self.push(service, SCOPE_HTTP, id, parent, format!("HTTP {method}"), KIND_CLIENT, span, attrs, events, err);
                    failed |= child_failed;
                }
            }
        }
        failed
    }

    fn client_events(&mut self, (s, e): (u64, u64)) -> Vec<Event> {
        let n = self.w.rng.random_range(8..=CLIENT_EVENTS.len());
        CLIENT_EVENTS[..n]
            .iter()
            .enumerate()
            .map(|(i, name)| Event {
                time_unix_nano: s + (e - s) * i as u64 / n as u64,
                name: (*name).into(),
                attributes: if i == 0 { vec![kv_str("host", "upstream:443")] } else { vec![] },
                dropped_attributes_count: 0,
            })
            .collect()
    }

    fn extra_ops(&mut self, ops: &mut Vec<Op>, max: u32, sqls: &[&'static str]) {
        for _ in 0..self.w.rng.random_range(0..=max) {
            if self.rand_bool(0.3) {
                ops.push(Op::Redis(self.pick(&["get", "set", "expire"]), "cache"));
            } else {
                ops.push(Op::Sql(self.pick(sqls)));
            }
        }
    }

    /// Image or text generation in media-api: the dashboards' main subject.
    fn generation(&mut self, end: u64, image: bool) -> String {
        let req = self.request(true);
        let dur = if image { self.w.log_uniform(1500 * MS, 20 * SEC) } else { self.w.log_uniform(400 * MS, 25 * SEC) };
        let fail = self.rand_bool(self.w.cfg.error_rate);
        let (name, route, url) = if image {
            let route = self.pick(&["/ai/generate-image", "/ai/generate-image-stream"]);
            ("Generate Image", route, "https://image-inference.internal/generate")
        } else {
            let route = self.pick(&["/ai/generate", "/ai/generate-stream"]);
            ("Generate Text", route, "https://text-inference.internal/v1/completions")
        };
        let mut ops = vec![
            Op::Redis("get", "session"),
            Op::Sql(SQL_USER),
            Op::Sql(SQL_SUB),
            Op::App(if image { "image.validateRequest" } else { "text.buildContext" }),
            Op::Redis("evalsha", "ratelimit"),
            Op::External { method: "POST", url, status: 200, fail },
        ];
        if image {
            ops.push(Op::Sql(SQL_BALANCE));
        }
        ops.push(Op::Sql(SQL_USAGE));
        self.extra_ops(&mut ops, 10, &[SQL_PREFS, SQL_SUB, SQL_USER]);
        self.server(SVC_MEDIA_API, &[], name, ("POST", route), &req, "user_id", (end - dur, end), vec![], ops);
        name.to_string()
    }

    fn explore(&mut self, end: u64) -> String {
        let authed = self.rand_bool(0.7);
        let req = self.request(authed);
        let dur = self.w.log_uniform(5 * MS, 400 * MS);
        let (method, route) = self.pick(&EXPLORE_ROUTES);
        let mut ops = Vec::new();
        if authed {
            ops.push(Op::Redis("get", "session"));
        }
        for _ in 0..self.w.rng.random_range(2..=20) {
            ops.push(Op::Sql(self.pick(&[SQL_POSTS, SQL_POST, SQL_TAGS, SQL_LIKE])));
        }
        if self.rand_bool(self.w.cfg.error_rate) {
            ops.push(Op::SqlFail(SQL_POSTS));
        }
        self.extra_ops(&mut ops, 3, &[SQL_POST]);
        let name = format!("{method} {route}");
        // A large listing response, the one place the workload carries large values.
        let extra = self.w.large().map(|p| vec![kv_str("payload", p)]).unwrap_or_default();
        self.server(SVC_GALLERY, &[], &name, (method, route), &req, "user_id", (end - dur, end), extra, ops);
        name
    }

    fn backend(&mut self, end: u64) -> String {
        let authed = self.rand_bool(0.85);
        let req = self.request(authed);
        let dur = self.w.log_uniform(3 * MS, 600 * MS);
        let (method, route) = self.pick(&BACKEND_ROUTES);
        let mut ops = vec![Op::Redis("get", "session"), Op::Sql(SQL_USER)];
        for _ in 0..self.w.rng.random_range(2..=16) {
            ops.push(Op::Sql(self.pick(&[SQL_PREFS, SQL_SETTINGS, SQL_DOCUMENTS, SQL_SUB])));
        }
        if self.rand_bool(self.w.cfg.error_rate) {
            ops.push(Op::SqlFail(SQL_DOCUMENTS));
        }
        if self.rand_bool(0.08) {
            ops.push(Op::Hop { service: SVC_MEDIA_API, route: "/ai/suggest", method: "GET", fail: false });
        }
        self.extra_ops(&mut ops, 3, &[SQL_SUB]);
        let name = format!("{method} {route}");
        self.server(SVC_BACKEND, &[], &name, (method, route), &req, "user.id", (end - dur, end), vec![], ops);
        name
    }

    /// A purchase: the backend calls the payments service, which calls a payment provider.
    fn payment(&mut self, end: u64) -> String {
        let req = self.request(true);
        let dur = self.w.log_uniform(300 * MS, 4 * SEC);
        let fail = self.rand_bool(self.w.cfg.error_rate * 5.0);
        let (method, route) = self.pick(&[("POST", "/user/subscription/change"), ("POST", "/user/purchase-credits"), ("POST", "/user/subscription/renew")]);
        let payments_route = self.pick(&["/v1/charge", "/v1/subscriptions/upgrade"]);
        let mut ops = vec![
            Op::Redis("get", "session"),
            Op::Sql(SQL_USER),
            Op::Sql(SQL_SUB),
            Op::Hop { service: SVC_PAYMENTS, route: payments_route, method: "POST", fail },
        ];
        if !fail {
            ops.push(Op::Sql(SQL_SUB_UPDATE));
        }
        ops.push(Op::App("analytics.emit"));
        let name = format!("{method} {route}");
        self.server(SVC_BACKEND, &[], &name, (method, route), &req, "user.id", (end - dur, end), vec![], ops);
        name
    }

    fn child_ops(&mut self, child: u8, fail: bool) -> Vec<Op> {
        if child == SVC_PAYMENTS {
            let mut ops = vec![
                Op::Sql(SQL_CUSTOMER),
                Op::Sql(SQL_ATTEMPT),
                Op::External { method: "POST", url: "https://payment-provider.example/v1/payment_intents", status: 200, fail },
                Op::External { method: "GET", url: "https://payment-provider.example/v1/customers", status: 200, fail: false },
                Op::Sql(SQL_ATTEMPT_DONE),
                Op::App("webhook.enqueue"),
            ];
            self.extra_ops(&mut ops, 4, &[SQL_CUSTOMER]);
            ops
        } else {
            vec![Op::Redis("get", "tags"), Op::Sql(SQL_TAGS)]
        }
    }

    fn payment_attrs(&mut self, child: u8, req: &Request) -> Vec<KeyValue> {
        if child != SVC_PAYMENTS {
            return vec![];
        }
        let seed = req.user.as_deref().map_or(0, |u| u64::from_str_radix(u, 16).unwrap_or(0));
        let customer = format!("cus_{:014x}", splitmix64(seed) >> 8);
        vec![
            kv_str("customer_id", customer),
            kv_str("subscription_id", format!("sub_{:016x}", splitmix64(seed ^ 1))),
            kv_str("plan_id", self.pick(&["basic", "plus", "pro", "credits_10k"])),
            kv_str("payment_intent_id", format!("pi_{}", self.w.alnum(24))),
            kv_str("attempt_id", format!("{}-{}", self.w.hex(8), self.w.hex(12))),
            kv_str("item_id", self.pick(&["item_basic_monthly", "item_plus_monthly", "item_pro_monthly", "item_credits_10000"])),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    const T0: u64 = 1_800_000_000 * SEC;

    fn traces(seed: u64, n: usize) -> Vec<GeneratedTrace> {
        let mut w = Workload::new(seed, WorkloadConfig::default());
        (0..n).map(|i| w.next_trace(T0 + i as u64 * MS)).collect()
    }

    fn encode(ts: &[GeneratedTrace]) -> Vec<u8> {
        let mut out = Vec::new();
        for t in ts {
            for c in &t.chunks {
                for (_, s) in &c.spans {
                    s.encode(&mut out).unwrap();
                }
            }
        }
        out
    }

    #[test]
    fn same_seed_same_bytes_different_seed_different_bytes() {
        assert_eq!(encode(&traces(1, 200)), encode(&traces(1, 200)));
        assert_ne!(encode(&traces(1, 200)), encode(&traces(2, 200)));
    }

    #[test]
    fn shape_matches_the_target_profile() {
        let ts = traces(42, 20_000);
        let counts: Vec<f64> = ts.iter().map(|t| t.info.span_count as f64).collect();
        let mean = counts.iter().sum::<f64>() / counts.len() as f64;
        let var = counts.iter().map(|c| (c - mean).powi(2)).sum::<f64>() / counts.len() as f64;
        assert!((13.0..=15.0).contains(&mean), "mean spans/trace {mean}");
        assert!(var.sqrt() > 3.0, "spans/trace stddev {}", var.sqrt());

        let mut services = 0u8;
        let (mut payments, mut errors, mut large, mut empty_corr, mut shared_corr) = (0, 0, 0, 0, 0);
        let mut corr_seen = std::collections::HashMap::<String, u32>::new();
        let mut client_events = Vec::new();
        let mut bytes = 0usize;
        for t in &ts {
            let i = &t.info;
            services |= i.services;
            errors += i.error as u32;
            assert_eq!(i.span_count as usize, t.chunks.iter().map(|c| c.spans.len()).sum::<usize>());
            assert!(t.chunks.iter().all(|c| c.delay_ns <= 45 * SEC));
            // Every service hop has an HTTP server span with correlation_id, request_id and an int status code.
            for c in &t.chunks {
                for (_, s) in &c.spans {
                    bytes += s.encoded_len();
                    let keys: Vec<&str> = s.attributes.iter().map(|a| a.key.as_str()).collect();
                    if s.kind == KIND_SERVER {
                        for k in ["correlation_id", "request_id", "http.status_code"] {
                            assert!(keys.contains(&k), "server span {} lacks {k}", s.name);
                        }
                    }
                    if s.kind == KIND_CLIENT && s.name.starts_with("HTTP ") {
                        client_events.push(s.events.len() as f64);
                    }
                    if keys.contains(&"payload") {
                        large += 1;
                    }
                }
            }
            match i.attrs.iter().find(|(k, _)| k == "correlation_id") {
                Some((_, v)) if v.is_empty() => empty_corr += 1,
                Some((_, v)) => {
                    let n = corr_seen.entry(v.clone()).or_default();
                    *n += 1;
                    if *n == 2 {
                        shared_corr += 1;
                    }
                    assert!(v.len() == 8 && v.chars().all(|c| c.is_ascii_hexdigit()), "correlation_id {v:?}");
                }
                None => panic!("trace without correlation_id"),
            }
            if i.services & (1 << SVC_PAYMENTS) != 0 {
                payments += 1;
                assert!(i.services & (1 << SVC_BACKEND) != 0);
                for k in ["customer_id", "payment_intent_id", "account_id", "user.id"] {
                    assert!(i.attrs.iter().any(|(ak, _)| ak == k), "payment trace lacks {k}");
                }
            }
        }
        assert_eq!(services, 0b1111);
        let n = ts.len() as f64;
        assert!((0.04..0.08).contains(&(payments as f64 / n)), "payments {payments}");
        assert!((0.02..0.08).contains(&(errors as f64 / n)), "errors {errors}");
        assert!((0.02..0.08).contains(&(empty_corr as f64 / n)), "empty correlation ids {empty_corr}");
        assert!(shared_corr > 100, "shared correlation ids {shared_corr}");
        assert!(large > 100, "large values {large}");
        let ev = client_events.iter().sum::<f64>() / client_events.len() as f64;
        assert!((9.0..=11.0).contains(&ev), "events per HTTP client span {ev}");
        let per_span = bytes as f64 / counts.iter().sum::<f64>();
        eprintln!("mean spans/trace {mean:.2} stddev {:.2} bytes/span {per_span:.0} events/client span {ev:.1} errors {errors} payments {payments} large {large}", var.sqrt());
        assert!((250.0..=550.0).contains(&per_span), "bytes per span {per_span}");
        // The dashboard queries have something to find.
        let groups = ts.iter().flat_map(|t| &t.info.groups);
        let image_ok = groups.clone().filter(|g| g.service == SVC_MEDIA_API && g.name == "Generate Image" && !g.error && g.http_status == Some(200)).count();
        let image_err = groups.filter(|g| g.name == "Generate Image" && g.error).count();
        assert!(image_ok > 4000 && image_err > 50, "image ok {image_ok} err {image_err}");
    }
}
