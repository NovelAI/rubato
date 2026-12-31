//! Shared test data: a deterministic generator of synthetic traces and
//! the TraceQL query corpus used by the differential and property tests.
#![allow(dead_code)]

use opentelemetry_proto::tonic::common::v1::any_value::Value as AV;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, InstrumentationScope, KeyValue,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::span::{Event, Link};
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span, Status};

pub const MEDIA_API: &str = "media-api-prod-us-east";
pub const BACKEND: &str = "backend-prod-us-east";
pub const PAYMENTS: &str = "payments-prod-us-east";
pub const GALLERY: &str = "gallery-prod-us-east";

pub const SERVER: i32 = 2;
pub const CLIENT: i32 = 3;
pub const INTERNAL: i32 = 1;
pub const PRODUCER: i32 = 4;
pub const CONSUMER: i32 = 5;

pub const UNSET: i32 = 0;
pub const OK: i32 = 1;
pub const ERROR: i32 = 2;

pub const MS: u64 = 1_000_000;

/// splitmix64
pub struct Rng(pub u64);

impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E3779B97F4A7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
        z ^ (z >> 31)
    }
    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    pub fn chance(&mut self, p: f64) -> bool {
        ((self.next() >> 11) as f64 / ((1u64 << 53) as f64)) < p
    }
    pub fn range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.below(hi - lo + 1)
    }
    pub fn pick<'a, T>(&mut self, v: &'a [T]) -> &'a T {
        &v[self.below(v.len() as u64) as usize]
    }
    pub fn alnum(&mut self, len: usize) -> String {
        const C: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
        (0..len)
            .map(|_| C[self.below(C.len() as u64) as usize] as char)
            .collect()
    }
    pub fn bytes<const N: usize>(&mut self) -> [u8; N] {
        let mut out = [0u8; N];
        for b in out.iter_mut() {
            *b = self.next() as u8;
        }
        // avoid leading zero bytes, which Tempo trims from hex IDs
        if out[0] == 0 {
            out[0] = 1;
        }
        out
    }
}

pub fn s(v: &str) -> AnyValue {
    AnyValue {
        value: Some(AV::StringValue(v.to_string())),
    }
}
pub fn i(v: i64) -> AnyValue {
    AnyValue {
        value: Some(AV::IntValue(v)),
    }
}
pub fn f(v: f64) -> AnyValue {
    AnyValue {
        value: Some(AV::DoubleValue(v)),
    }
}
pub fn b(v: bool) -> AnyValue {
    AnyValue {
        value: Some(AV::BoolValue(v)),
    }
}
pub fn arr(v: &[&str]) -> AnyValue {
    AnyValue {
        value: Some(AV::ArrayValue(ArrayValue {
            values: v.iter().map(|x| s(x)).collect(),
        })),
    }
}
pub fn kv(k: &str, v: AnyValue) -> KeyValue {
    KeyValue {
        key: k.to_string(),
        value: Some(v),
        ..Default::default()
    }
}

/// Builds one trace resource by resource.
pub struct TraceBuilder {
    pub trace_id: [u8; 16],
    pub resources: Vec<ResourceSpans>,
}

pub struct SpanSpec<'a> {
    pub parent: Option<[u8; 8]>,
    pub name: &'a str,
    pub kind: i32,
    pub start: u64,
    pub dur: u64,
    pub status: i32,
    pub message: &'a str,
    pub attrs: Vec<KeyValue>,
    pub events: Vec<Event>,
    pub links: Vec<Link>,
}

impl<'a> SpanSpec<'a> {
    pub fn new(name: &'a str, kind: i32, start: u64, dur: u64) -> Self {
        SpanSpec {
            parent: None,
            name,
            kind,
            start,
            dur,
            status: UNSET,
            message: "",
            attrs: Vec::new(),
            events: Vec::new(),
            links: Vec::new(),
        }
    }
}

impl TraceBuilder {
    pub fn new(trace_id: [u8; 16]) -> Self {
        TraceBuilder {
            trace_id,
            resources: Vec::new(),
        }
    }

    /// Adds a resource with one instrumentation scope and returns its index.
    pub fn resource(&mut self, service: &str, extra: Vec<KeyValue>, scope: &str) -> usize {
        let mut attrs = vec![kv("service.name", s(service))];
        attrs.extend(extra);
        self.resources.push(ResourceSpans {
            resource: Some(Resource {
                attributes: attrs,
                ..Default::default()
            }),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: scope.to_string(),
                    version: "0.49.0".into(),
                    attributes: vec![kv("library.language", s("go"))],
                    ..Default::default()
                }),
                spans: Vec::new(),
                ..Default::default()
            }],
            ..Default::default()
        });
        self.resources.len() - 1
    }

    pub fn span(&mut self, res: usize, id: [u8; 8], spec: SpanSpec<'_>) -> [u8; 8] {
        let span = Span {
            trace_id: self.trace_id.to_vec(),
            span_id: id.to_vec(),
            parent_span_id: spec.parent.map(|p| p.to_vec()).unwrap_or_default(),
            name: spec.name.to_string(),
            kind: spec.kind,
            start_time_unix_nano: spec.start,
            end_time_unix_nano: spec.start + spec.dur,
            attributes: spec.attrs,
            events: spec.events,
            links: spec.links,
            status: Some(Status {
                code: spec.status,
                message: spec.message.to_string(),
            }),
            ..Default::default()
        };
        self.resources[res].scope_spans[0].spans.push(span);
        id
    }
}

fn http_code(rng: &mut Rng) -> i64 {
    match rng.below(20) {
        0 => 500,
        1 => 429,
        2..=3 => 400,
        _ => 200,
    }
}

fn user_attr(rng: &mut Rng) -> KeyValue {
    let key = *rng.pick(&["user_id", "user_id", "user.id", "account_id"]);
    kv(key, s(&format!("u{}", rng.below(40))))
}

fn correlation(rng: &mut Rng) -> String {
    if rng.chance(0.1) {
        String::new()
    } else {
        let n = rng.range(1, 6) as usize;
        rng.alnum(n)
    }
}

fn status(rng: &mut Rng, p_err: f64) -> i32 {
    if rng.chance(p_err) {
        ERROR
    } else if rng.chance(0.3) {
        OK
    } else {
        UNSET
    }
}

fn http_client_events(rng: &mut Rng, start: u64, dur: u64) -> Vec<Event> {
    let n = rng.range(3, 10);
    (0..n)
        .map(|k| {
            let name = if rng.chance(0.2) { "retry" } else { "message" };
            let mut attrs = vec![kv("attempt", i(k as i64))];
            if rng.chance(0.5) {
                let body = if rng.chance(0.2) {
                    "upstream error: overloaded"
                } else {
                    "{\"ok\":true}"
                };
                attrs.push(kv("result", s(body)));
            }
            Event {
                time_unix_nano: start + dur * k / n,
                name: name.into(),
                attributes: attrs,
                ..Default::default()
            }
        })
        .collect()
}

/// Generates one synthetic trace. `t0` is its start in unix nanoseconds.
pub fn gen_trace(rng: &mut Rng, t0: u64) -> Vec<ResourceSpans> {
    let tid = rng.bytes::<16>();
    let mut tb = TraceBuilder::new(tid);
    let kind = rng.below(100);
    match kind {
        0..=59 => {
            // media-api generation request
            let op = if kind < 35 {
                "Generate Image"
            } else {
                "Generate Text"
            };
            let r = tb.resource(
                MEDIA_API,
                vec![
                    kv("k8s.namespace.name", s("media-api")),
                    kv("k8s.pod.name", s(&format!("media-api-{}", rng.below(4)))),
                    kv("deployment.environment", s("prod")),
                ],
                "go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp",
            );
            let total = rng.range(50, 6000) * MS;
            let code = http_code(rng);
            let mut root = SpanSpec::new(op, SERVER, t0, total);
            root.status = if code >= 500 {
                ERROR
            } else if rng.chance(0.2) {
                OK
            } else {
                UNSET
            };
            if root.status == ERROR {
                root.message = "boom";
            }
            root.attrs = vec![
                kv("http.method", s("POST")),
                kv(
                    "http.url",
                    s(if op == "Generate Image" {
                        "/ai/generate-image"
                    } else {
                        "/ai/generate"
                    }),
                ),
                kv("http.status_code", i(code)),
                kv("correlation_id", s(&correlation(rng))),
                user_attr(rng),
            ];
            if rng.chance(0.3) {
                root.attrs.push(kv(
                    "tags",
                    arr(&["gen", if code == 200 { "ok" } else { "fail" }]),
                ));
            }
            let root_id = tb.span(r, rng.bytes(), root);
            // auth
            let mut auth = SpanSpec::new("auth check", INTERNAL, t0 + MS, 5 * MS);
            auth.parent = Some(root_id);
            auth.attrs = vec![kv("cache.hit", b(rng.chance(0.7)))];
            if rng.chance(0.5) {
                // shadows the resource attribute of the same name
                auth.attrs.push(kv("deployment.environment", s("canary")));
            }
            tb.span(r, rng.bytes(), auth);
            // work span
            let work_name = if op == "Generate Image" {
                "render queue"
            } else {
                "llm infer"
            };
            let mut work = SpanSpec::new(
                work_name,
                INTERNAL,
                t0 + 10 * MS,
                total.saturating_sub(20 * MS).max(MS),
            );
            work.parent = Some(root_id);
            work.status = status(rng, 0.15);
            work.attrs = vec![
                kv("gpu.load", f((rng.below(100) as f64) / 100.0)),
                kv("steps", i(rng.range(10, 50) as i64)),
                kv(
                    "label",
                    s(rng.pick(&["cat", "dog", "sea"])),
                ),
            ];
            let work_id = tb.span(r, rng.bytes(), work);
            for k in 0..rng.range(3, 7) {
                let mut c =
                    SpanSpec::new("redis GET", CLIENT, t0 + (2 + k) * MS, rng.range(1, 3) * MS);
                c.parent = Some(root_id);
                c.attrs = vec![kv("db.system", s("redis"))];
                tb.span(r, rng.bytes(), c);
            }
            let nq = rng.range(3, 7);
            for k in 0..nq {
                let mut db = SpanSpec::new(
                    "db query",
                    CLIENT,
                    t0 + (12 + k) * MS,
                    rng.range(1, 40) * MS,
                );
                db.parent = Some(work_id);
                db.attrs = vec![
                    kv("db.system", s("postgresql")),
                    kv("db.statement", s("SELECT * FROM jobs WHERE id = $1")),
                ];
                db.status = status(rng, 0.05);
                tb.span(r, rng.bytes(), db);
            }
            let nh = rng.range(2, 4);
            for k in 0..nh {
                let st = t0 + (20 + k * 10) * MS;
                let d = rng.range(20, 3000) * MS;
                let mut h = SpanSpec::new("HTTP POST", CLIENT, st, d);
                h.parent = Some(work_id);
                h.attrs = vec![
                    kv("http.method", s("POST")),
                    kv("http.status_code", i(http_code(rng))),
                ];
                h.events = http_client_events(rng, st, d);
                h.status = status(rng, 0.1);
                if rng.chance(0.2) {
                    h.links = vec![Link {
                        trace_id: rng.bytes::<16>().to_vec(),
                        span_id: rng.bytes::<8>().to_vec(),
                        attributes: vec![kv("link.kind", s("follows"))],
                        ..Default::default()
                    }];
                }
                let hid = tb.span(r, rng.bytes(), h);
                if rng.chance(0.3) {
                    let mut c = SpanSpec::new("decode", INTERNAL, st + MS, MS);
                    c.parent = Some(hid);
                    tb.span(r, rng.bytes(), c);
                }
            }
            if rng.chance(0.05) {
                // an orphan whose parent never arrived
                let mut o = SpanSpec::new("late callback", INTERNAL, t0 + 30 * MS, 2 * MS);
                o.parent = Some(rng.bytes());
                tb.span(r, rng.bytes(), o);
            }
        }
        60..=84 => {
            // backend calling payments
            let r = tb.resource(
                BACKEND,
                vec![kv("k8s.namespace.name", s("backend"))],
                "otelhttp",
            );
            let total = rng.range(30, 3000) * MS;
            let code = http_code(rng);
            let mut root = SpanSpec::new("POST /user/subscription", SERVER, t0, total);
            root.status = if code >= 500 { ERROR } else { UNSET };
            root.attrs = vec![
                kv("http.method", s("POST")),
                kv("http.url", s("/user/subscription")),
                kv("http.status_code", i(code)),
                kv("correlation_id", s(&correlation(rng))),
                user_attr(rng),
            ];
            let root_id = tb.span(r, rng.bytes(), root);
            for k in 0..rng.range(3, 7) {
                let mut q = SpanSpec::new(
                    "SELECT users",
                    CLIENT,
                    t0 + (1 + k) * MS,
                    rng.range(1, 30) * MS,
                );
                q.parent = Some(root_id);
                q.attrs = vec![kv("db.system", s("postgresql"))];
                tb.span(r, rng.bytes(), q);
            }
            let mut call = SpanSpec::new("HTTP POST", CLIENT, t0 + 5 * MS, total / 2);
            call.parent = Some(root_id);
            call.attrs = vec![
                kv("http.method", s("POST")),
                kv("http.url", s("http://payments/charge")),
            ];
            call.events = http_client_events(rng, t0 + 5 * MS, total / 2);
            let call_id = tb.span(r, rng.bytes(), call);
            if rng.chance(0.85) {
                let p = tb.resource(
                    PAYMENTS,
                    vec![kv("k8s.namespace.name", s("payments"))],
                    "grpc",
                );
                let mut srv =
                    SpanSpec::new("POST /payments/charge", SERVER, t0 + 6 * MS, total / 3);
                srv.parent = Some(call_id);
                srv.status = status(rng, 0.3);
                srv.attrs = vec![
                    kv("customer_id", s(&format!("cus_{}", rng.alnum(4)))),
                    kv("payment_intent_id", s(&format!("pi_{}", rng.alnum(6)))),
                    kv(
                        "http.status_code",
                        i(if srv.status == ERROR { 502 } else { 200 }),
                    ),
                ];
                let srv_id = tb.span(p, rng.bytes(), srv);
                let mut stripe = SpanSpec::new("stripe call", CLIENT, t0 + 7 * MS, total / 4);
                stripe.parent = Some(srv_id);
                stripe.status = status(rng, 0.2);
                stripe.events = http_client_events(rng, t0 + 7 * MS, total / 4);
                tb.span(p, rng.bytes(), stripe);
                let mut sub =
                    SpanSpec::new("subscription_id lookup", INTERNAL, t0 + 8 * MS, 2 * MS);
                sub.parent = Some(srv_id);
                sub.attrs = vec![kv("subscription_id", s(&format!("sub_{}", rng.below(30))))];
                tb.span(p, rng.bytes(), sub);
            }
        }
        85..=95 => {
            // backend read path
            let r = tb.resource(
                BACKEND,
                vec![kv("k8s.namespace.name", s("backend"))],
                "otelhttp",
            );
            let total = rng.range(5, 800) * MS;
            let code = http_code(rng);
            let mut root = SpanSpec::new("GET /user/data", SERVER, t0, total);
            root.status = if code >= 500 { ERROR } else { UNSET };
            root.attrs = vec![
                kv("http.method", s("GET")),
                kv("http.status_code", i(code)),
                kv("http.status_text", s(&code.to_string())),
                kv("correlation_id", s(&correlation(rng))),
                user_attr(rng),
                kv("tags", arr(&["a", "b"])),
            ];
            let root_id = tb.span(r, rng.bytes(), root);
            for k in 0..rng.range(6, 14) {
                let mut q =
                    SpanSpec::new("SELECT data", CLIENT, t0 + k * MS, rng.range(1, 20) * MS);
                q.parent = Some(root_id);
                q.attrs = vec![
                    kv("db.system", s("postgresql")),
                    kv("rows", i(rng.below(100) as i64)),
                ];
                tb.span(r, rng.bytes(), q);
            }
        }
        _ => {
            // gallery queue processing
            let r = tb.resource(GALLERY, vec![], "gallery");
            let total = rng.range(5, 500) * MS;
            let mut root = SpanSpec::new("GET /explore", SERVER, t0, total);
            root.attrs = vec![
                kv("http.status_code", i(200)),
                kv("correlation_id", s(&correlation(rng))),
            ];
            let root_id = tb.span(r, rng.bytes(), root);
            let mut prod = SpanSpec::new("enqueue", PRODUCER, t0 + MS, MS);
            prod.parent = Some(root_id);
            let prod_id = tb.span(r, rng.bytes(), prod);
            let mut cons = SpanSpec::new("dequeue", CONSUMER, t0 + 3 * MS, total / 2);
            cons.parent = Some(prod_id);
            cons.status = status(rng, 0.2);
            tb.span(r, rng.bytes(), cons);
        }
    }
    tb.resources
}

/// Generates `n` traces starting at `base_ns`, one every `spacing_ns`.
pub fn gen_traces(seed: u64, n: usize, base_ns: u64, spacing_ns: u64) -> Vec<Vec<ResourceSpans>> {
    let mut rng = Rng(seed);
    (0..n)
        .map(|k| gen_trace(&mut rng, base_ns + k as u64 * spacing_ns))
        .collect()
}

/// Search queries. `{CID}` is replaced with a correlation ID from the data.
pub const SEARCH_CORPUS: &[&str] = &[
    // lookups and dashboard queries
    r#"{ span.correlation_id = "{CID}" } | select(span."user_id")"#,
    r#"{resource.service.name="media-api-prod-us-east" && name="Generate Text" && status!=error && span.http.status_code=200}"#,
    r#"{resource.service.name="media-api-prod-us-east" && name="Generate Image" && status!=error && span.http.status_code=200}"#,
    r#"{resource.service.name="media-api-prod-us-east" && name="Generate Image" && status=error}"#,
    r#"{resource.service.name="backend-prod-us-east"} && {resource.service.name="payments-prod-us-east"} && { status =error }"#,
    r#"{resource.service.name="media-api" && duration > 2s}"#,
    r#"{resource.service.name="media-api-prod-us-east" && duration > 2s}"#,
    // intrinsics
    r#"{ name = "db query" }"#,
    r#"{ kind = server && status = unset }"#,
    r#"{ span:kind = client && span:status = ok }"#,
    r#"{ statusMessage = "boom" }"#,
    r#"{ duration >= 1s && duration < 2s }"#,
    r#"{ traceDuration > 3s }"#,
    r#"{ rootServiceName = "backend-prod-us-east" && status = error }"#,
    r#"{ rootName = "Generate Image" && kind = client }"#,
    r#"{ trace:rootService = "gallery-prod-us-east" }"#,
    r#"{ kind = producer } | select(kind, status)"#,
    r#"{ nestedSetLeft > 0 }"#,
    r#"{ name = "db query" } | select(nestedSetLeft, nestedSetRight, nestedSetParent)"#,
    r#"{ span:parentID = "0000000000000000" }"#,
    r#"{ span:parentID = "0000000000000000" || name = "nothing" }"#,
    // attributes and types
    r#"{ span.http.status_code >= 500 }"#,
    r#"{ span.http.status_code = 429 || span.http.status_code = 400 }"#,
    r#"{ span.http.status_code != 200 }"#,
    r#"{ span.http.status_code = "200" }"#,
    r#"{ span.http.status_text = "500" }"#,
    r#"{ span.gpu.load > 0.5 }"#,
    r#"{ span.steps > 20.5 }"#,
    r#"{ span.steps * 2 > 60 }"#,
    r#"{ span.gpu.load + 0.5 > 1.2 }"#,
    r#"{ span.cache.hit = true }"#,
    r#"{ span.cache.hit }"#,
    r#"{ !span.cache.hit }"#,
    r#"{ span.cache.hit != true }"#,
    r#"{ span.correlation_id = "" }"#,
    r#"{ span.correlation_id != nil && span.correlation_id != "" } | count() > 0"#,
    r#"{ span.user_id != nil }"#,
    r#"{ span."user.id" =~ "u1.*" }"#,
    r#"{ resource.k8s.namespace.name = "payments" }"#,
    r#"{ resource.k8s.pod.name =~ "media-api-[01]" }"#,
    r#"{ resource.service.name =~ "(backend|payments)-.*" && kind = server }"#,
    r#"{ resource.service.name !~ "(backend|payments)-.*" && kind = server }"#,
    r#"{ name !~ "Generate.*" && kind = server }"#,
    r#"{ span.http.url =~ ".*generate.*" }"#,
    r#"{ span.tags = "a" }"#,
    r#"{ span.tags != "fail" }"#,
    r#"{ span.db.system = "postgresql" && span.rows > 50 }"#,
    // unscoped
    r#"{ .user_id = "u3" }"#,
    r#"{ .k8s.namespace.name = "backend" && kind = client }"#,
    r#"{ .http.status_code = 502 }"#,
    r#"{ .service.name = "gallery-prod-us-east" }"#,
    r#"{ .deployment.environment = "prod" && name = "auth check" }"#,
    r#"{ .deployment.environment = "canary" }"#,
    r#"{ name = "db query" } | select(.deployment.environment)"#,
    r#"{ status = error } | select(span.http.url) | { span.http.url != nil }"#,
    // negation and boolean logic
    r#"{ !(span.http.status_code = 200) }"#,
    r#"{ !(name = "db query") && kind = client }"#,
    r#"{ status != ok && kind = client }"#,
    r#"{ name = "auth check" || status = error }"#,
    r#"{ (name = "HTTP POST" || name = "stripe call") && status = error }"#,
    r#"{ name = "db query" && status = error || kind = consumer }"#,
    r#"{ span.http.status_code = 500 || true }"#,
    r#"{ false }"#,
    r#"{ 1 = 1 }"#,
    r#"{ }"#,
    // events, links, instrumentation
    r#"{ event:name = "retry" }"#,
    r#"{ event.attempt = 7 }"#,
    r#"{ event.result =~ ".*error.*" }"#,
    r#"{ event:name = "retry" && event.attempt > 5 }"#,
    r#"{ event.attempt = 1 || name = "auth check" }"#,
    r#"{ link.link.kind = "follows" }"#,
    r#"{ instrumentation:name = "grpc" }"#,
    r#"{ instrumentation.library.language = "go" && kind = consumer }"#,
    // structural
    r#"{ resource.service.name = "backend-prod-us-east" } >> { status = error }"#,
    r#"{ kind = server } > { kind = client }"#,
    r#"{ name = "render queue" } > { name = "db query" }"#,
    r#"{ name = "db query" } < { }"#,
    r#"{ name = "decode" } << { kind = server }"#,
    r#"{ } ~ { name = "db query" }"#,
    r#"{ name = "auth check" } ~ { kind = internal }"#,
    r#"{ kind = server } !> { kind = server }"#,
    r#"{ kind = client } !< { kind = internal }"#,
    r#"{ status = error } !>> { kind = server }"#,
    r#"{ name = "decode" } !<< { name = "HTTP POST" }"#,
    r#"{ name = "db query" } !~ { name = "HTTP POST" }"#,
    r#"{ kind = server } &> { kind = client }"#,
    r#"{ kind = client } &< { kind = internal }"#,
    r#"{ kind = server } &>> { status = error }"#,
    r#"{ name = "decode" } &<< { kind = internal }"#,
    r#"{ name = "db query" } &~ { name = "HTTP POST" }"#,
    r#"{ } >> { } >> { name = "decode" }"#,
    r#"({ kind = server } > { kind = client }) && { status = error }"#,
    r#"{ resource.service.name = "backend-prod-us-east" } > { resource.service.name = "payments-prod-us-east" }"#,
    // aggregates and pipelines
    r#"{ kind = client } | count() > 3"#,
    r#"{ } | count() = 4"#,
    r#"{ } | avg(duration) > 1s"#,
    r#"{ name = "HTTP POST" } | max(duration) > 500ms"#,
    r#"{ } | min(span.gpu.load) < 0.2"#,
    r#"{ } | sum(span.steps) > 30"#,
    r#"{ kind = client } | count() > 1 | { status = error }"#,
    r#"({ kind = client } | count() > 3) && ({ status = error })"#,
    r#"{ } | by(resource.service.name) | count() > 4"#,
    r#"{ } | by(kind) | coalesce()"#,
    r#"{ status = error } | by(name) | select(span.http.url)"#,
    r#"{ status = error } | select(span.http.url, resource.k8s.pod.name, event:name)"#,
    r#"{ name = "Generate Image" } | select(span.label, span.gpu.load, statusMessage)"#,
    r#"{ status = error } with(most_recent=true)"#,
];

pub const METRICS_CORPUS: &[&str] = &[
    r#"{ } | rate()"#,
    r#"{ resource.service.name = "media-api-prod-us-east" } | count_over_time() by (name)"#,
    r#"{ } | rate() by (resource.service.name, status)"#,
    r#"{ kind = server } | quantile_over_time(duration, .5, .9, .99) by (resource.service.name)"#,
    r#"{ } | histogram_over_time(duration)"#,
    r#"{ } | min_over_time(duration) by (name)"#,
    r#"{ } | max_over_time(span.steps)"#,
    r#"{ } | sum_over_time(span.gpu.load) by (resource.service.name)"#,
    r#"{ } | avg_over_time(duration) by (kind)"#,
    r#"{ status = error } | rate() by (span.http.status_code)"#,
    r#"{ } | count_over_time() by (span.http.status_code) | topk(2)"#,
    r#"{ } | count_over_time() by (resource.service.name) | bottomk(2)"#,
    r#"{ resource.service.name = "backend-prod-us-east" } >> { status = error } | rate()"#,
    r#"{ span.correlation_id = "" } | count_over_time() by (.user_id)"#,
    r#"{ name = "render queue" } | quantile_over_time(span.steps, .5)"#,
    r#"{ } | compare({ status = error })"#,
    r#"{ .user_id != "" } | count_over_time() by (nestedSetLeft)"#,
];

/// A `correlation_id` value of at least `min_len` bytes found in `traces`.
pub fn some_correlation_id(traces: &[Vec<ResourceSpans>], min_len: usize) -> String {
    traces
        .iter()
        .flatten()
        .flat_map(|r| &r.scope_spans)
        .flat_map(|s| &s.spans)
        .flat_map(|s| &s.attributes)
        .find_map(|kv| match kv.value.as_ref().and_then(|v| v.value.as_ref()) {
            Some(opentelemetry_proto::tonic::common::v1::any_value::Value::StringValue(v)) if kv.key == "correlation_id" && v.len() >= min_len => Some(v.clone()),
            _ => None,
        })
        .expect("a correlation ID in the generated traces")
}

