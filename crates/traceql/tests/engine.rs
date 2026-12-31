//! Table-driven tests of search evaluation through the public interface
//! (`parse` then `eval_search`) on one small trace. Expectations follow Tempo
//! 2.8.2, including the effects of its fetch layer.

mod common;

use common::*;
use opentelemetry_proto::tonic::trace::v1::ResourceSpans;
use opentelemetry_proto::tonic::trace::v1::span::Event;
use traceql::{SpanSet, TraceView};

const T0: u64 = 1_700_000_000_000_000_000;

/// GET / (server, svc-a)
///   work (internal, error)
///     db (client, ok)
///     http (client, 2s, two events)
///       charge (server, svc-b, error)
///         stripe (client, svc-b)
/// late (orphan, svc-a)
fn fixture() -> Vec<ResourceSpans> {
    let mut tb = TraceBuilder::new([7; 16]);
    let a = tb.resource("svc-a", vec![kv("k8s.namespace.name", s("ns"))], "otelhttp");
    let b = tb.resource("svc-b", vec![], "grpc");
    let mut root = SpanSpec::new("GET /", SERVER, T0, 100 * MS);
    root.attrs = vec![
        kv("http.status_code", i(200)),
        kv("correlation_id", s("abc")),
        kv("user_id", s("u1")),
        kv("cache.hit", common::b(true)),
    ];
    let root = tb.span(a, [1; 8], root);
    let mut work = SpanSpec::new("work", INTERNAL, T0 + MS, 50 * MS);
    work.parent = Some(root);
    work.status = ERROR;
    work.message = "boom";
    work.attrs = vec![
        kv("steps", i(10)),
        kv("load", f(0.5)),
        kv("label", s("cat")),
        kv("tags", arr(&["a", "b"])),
    ];
    let work = tb.span(a, [2; 8], work);
    let mut db = SpanSpec::new("db", CLIENT, T0 + 2 * MS, 10 * MS);
    db.parent = Some(work);
    db.status = OK;
    db.attrs = vec![kv("rows", i(5))];
    tb.span(a, [3; 8], db);
    let mut http = SpanSpec::new("http", CLIENT, T0 + 3 * MS, 2000 * MS);
    http.parent = Some(work);
    http.attrs = vec![kv("http.status_code", i(500))];
    http.events = vec![
        Event {
            time_unix_nano: T0 + 4 * MS,
            name: "message".into(),
            attributes: vec![kv("attempt", i(0))],
            ..Default::default()
        },
        Event {
            time_unix_nano: T0 + 5 * MS,
            name: "retry".into(),
            attributes: vec![kv("attempt", i(1)), kv("result", s("error"))],
            ..Default::default()
        },
    ];
    let http = tb.span(a, [4; 8], http);
    let mut charge = SpanSpec::new("charge", SERVER, T0 + 6 * MS, 20 * MS);
    charge.parent = Some(http);
    charge.status = ERROR;
    charge.attrs = vec![kv("customer_id", s("c1")), kv("delta", i(-4)), kv("mix", i(1)), kv("temp", f(-1.0))];
    let charge = tb.span(b, [5; 8], charge);
    let mut stripe = SpanSpec::new("stripe", CLIENT, T0 + 7 * MS, 5 * MS);
    stripe.parent = Some(charge);
    stripe.attrs = vec![kv("delta", i(-2)), kv("mix", f(2.0)), kv("temp", f(-2.0))];
    tb.span(b, [6; 8], stripe);
    let mut late = SpanSpec::new("late", INTERNAL, T0 + 8 * MS, MS);
    late.parent = Some([0, 0, 0, 0, 9, 9, 9, 9]);
    tb.span(a, [0, 0, 0, 0, 0, 0, 0, 8], late);
    tb.resources
}

/// Renders results as span names: spans sorted within a spanset, spansets
/// sorted and separated by `|`.
fn render(trace: &[ResourceSpans], sets: &[SpanSet]) -> String {
    let mut out: Vec<String> = sets
        .iter()
        .map(|ss| {
            assert_eq!(ss.matched as usize, ss.spans.len());
            let mut names: Vec<&str> = ss
                .spans
                .iter()
                .map(|m| {
                    trace[m.span.resource].scope_spans[m.span.scope].spans[m.span.span]
                        .name
                        .as_str()
                })
                .collect();
            names.sort();
            names.join(",")
        })
        .collect();
    out.sort();
    out.join("|")
}

#[test]
fn search_semantics() {
    let trace = fixture();
    let tv = TraceView::new(&trace);
    let all = "GET /,charge,db,http,late,stripe,work";
    let cases: &[(&str, &str)] = &[
        ("{ }", all),
        ("{ true }", all),
        ("{ 1 = 1 }", all),
        ("{ false }", ""),
        // && and || share one precedence level and associate to the left
        ("{ true || false && false }", ""),
        ("{ false && false || true }", all),
        ("{ 1 + 2 * 3 = 7 }", all),
        ("{ -2 * 3 = -6 }", all),
        ("{ !true = false }", all),
        // Tempo evaluates integer a ^ b as b ^ a
        ("{ 2 ^ 3 = 9 }", all),
        ("{ 2.0 ^ 3 = 8 }", all),
        ("{ 7 / 2 = 3 }", all),
        ("{ 7.0 / 2 = 3.5 }", all),
        (
            "{ 1h = 60m && 1.5s = 1500ms && 1d = 24h && 1w = 7d && 1h30m = 90m && 10us = 10000ns }",
            all,
        ),
        // Fractions that Prometheus' parser refuses fall back to Go's
        // time.ParseDuration, which truncates sub-nanosecond parts.
        ("{ 0.5ns = 0ns && 1.5ns = 1ns && 0.3s = 300ms && .5s = 500ms }", all),
        (r#"{ "abc" =~ "a.c" && "abc" !~ "b" && "b" > "a" }"#, all),
        // Go's strconv.Unquote: \x and octal escapes are bytes; RE2's \Q...\E quotes.
        (r#"{ "\xC3\xBF" = "ÿ" && "\303\277" = "ÿ" && "\u00ff" = "ÿ" }"#, all),
        (r#"{ "a.c" =~ "\\Qa.c\\E" && "abc" !~ "\\Qa.c\\E" && "a.c" =~ "\\Qa.\\E." }"#, all),
        // RE2's Perl classes and word boundaries are ASCII-only.
        (r#"{ "Zoe" =~ "\\w+" && "Zoë" !~ "\\w+" && "ë" =~ "\\W" && "order ٣" !~ "order \\d" && "x٣" !~ "x[\\d]" && "a\u00a0b" !~ "a\\sb" && "a\u00a0b" =~ "a\\Sb" && "café" =~ ".*f\\b.*" }"#, all),
        // Go's strconv.ParseFloat reads hexadecimal floats.
        ("{ 0x1p2 = 4.0 && 0x1.8p1 = 3.0 && 0x_1p-1 = 0.5 }", all),
        // A root's empty parent ID matches eight zero bytes, as in Tempo.
        (r#"{ span:parentID = "0000000000000000" }"#, "GET /"),
        (r#"{ name = "db" } // a comment"#, "db"),
        (r#"{ resource.service.name = "svc-b" }"#, "charge,stripe"),
        (
            r#"{ resource.k8s.namespace.name = "ns" && kind = server }"#,
            "GET /",
        ),
        ("{ status = error }", "charge,work"),
        ("{ kind = client && status != error }", "db,http,stripe"),
        (r#"{ statusMessage = "boom" }"#, "work"),
        ("{ duration > 1s }", "http"),
        ("{ duration >= 20ms && duration <= 50ms }", "charge,work"),
        ("{ span.http.status_code >= 500 }", "http"),
        (r#"{ span.http.status_code = "500" }"#, ""),
        ("{ span.load > 0.4 }", "work"),
        ("{ span.steps > 9 }", "work"),
        // a float literal only matches float attributes in Tempo's fetch
        // layer, and an int literal only int attributes
        ("{ span.steps > 9.5 }", ""),
        ("{ span.load > 0 }", ""),
        ("{ span.steps * 2 = 20 }", "work"),
        ("{ span.cache.hit }", "GET /"),
        (
            "{ span.cache.hit = true && span.http.status_code = 200 }",
            "GET /",
        ),
        // Tempo fetches only spans with name = "db", then the engine negates
        (r#"{ !(name = "db") }"#, ""),
        (r#"{ name != "db" && kind = client }"#, "http,stripe"),
        (r#"{ name = "db" || kind = server }"#, "GET /,charge,db"),
        (
            r#"{ name = "db" && status = ok || kind = server }"#,
            "GET /,charge,db",
        ),
        (r#"{ .user_id = "u1" }"#, "GET /"),
        (r#"{ .service.name = "svc-b" }"#, "charge,stripe"),
        (r#"{ span.tags = "a" }"#, "work"),
        (r#"{ span.tags != "a" }"#, "work"),
        (r#"{ span.correlation_id != nil }"#, "GET /"),
        (r#"{ event:name = "retry" }"#, "http"),
        (r#"{ event.attempt = 1 }"#, "http"),
        (r#"{ event.result =~ "err.*" }"#, "http"),
        // in OR mode the first event's value is the one the engine sees
        (r#"{ event.attempt = 0 || name = "db" }"#, "db,http"),
        (r#"{ event.attempt = 1 || name = "db" }"#, "db"),
        (r#"{ instrumentation:name = "grpc" }"#, "charge,stripe"),
        (
            r#"{ rootServiceName = "svc-a" && kind = server }"#,
            "GET /,charge",
        ),
        (r#"{ rootName = "nope" }"#, ""),
        ("{ traceDuration > 1s }", all),
        ("{ traceDuration = 2003ms }", all),
        (r#"{ span:id = "0303030303030303" }"#, "db"),
        // IDs with leading zero bytes, which Tempo never matches
        (r#"{ span:id = "0000000000000008" && span:parentID = "0000000009090909" }"#, "late"),
        (r#"{ span:parentID = "0202020202020202" }"#, "db,http"),
        // the engine compares against Tempo's hex form, which drops leading zeros
        (r#"{ trace:id = "7070707070707070707070707070707" }"#, all),
        (r#"{ trace:id = "07070707070707070707070707070707" }"#, ""),
        // structural
        (r#"{ name = "work" } > { }"#, "db,http"),
        (r#"{ name = "work" } >> { }"#, "charge,db,http,stripe"),
        (r#"{ name = "db" } < { }"#, "work"),
        (r#"{ name = "stripe" } << { }"#, "GET /,charge,http,work"),
        (r#"{ name = "db" } ~ { }"#, "http"),
        (r#"{ name = "late" } ~ { }"#, ""),
        (r#"{ name = "work" } !> { kind = client }"#, "stripe"),
        (r#"{ kind = server } !~ { kind = server }"#, "GET /,charge"),
        (r#"{ name = "work" } !>> { kind = client }"#, ""),
        (r#"{ name = "nothing" } !> { kind = client }"#, ""),
        (r#"{ kind = server } &> { kind = client }"#, "charge,stripe"),
        (r#"{ kind = client } &< { kind = server }"#, "charge,stripe"),
        (r#"{ name = "db" } &~ { kind = client }"#, "db,http"),
        (r#"{ } >> { } >> { name = "stripe" }"#, "stripe"),
        (
            r#"{ resource.service.name = "svc-a" } >> { resource.service.name = "svc-b" && status = error }"#,
            "charge",
        ),
        // spanset operators
        (r#"{ name = "db" } && { name = "http" }"#, "db,http"),
        (r#"{ name = "db" } && { name = "none" }"#, ""),
        (r#"{ name = "db" } || { name = "none" }"#, "db"),
        (r#"({ name = "db" }) && ({ name = "http" })"#, "db,http"),
        (r#"{ name = "db" } | { name = "http" }"#, ""),
        // pipelines and aggregates
        ("{ kind = client } | count() > 2", "db,http,stripe"),
        ("{ kind = client } | count() > 3", ""),
        ("{ } | avg(duration) > 300ms", all),
        ("{ } | avg(duration) > 400ms", ""),
        ("{ } | max(duration) = 2s", all),
        ("{ } | min(span.load) < 1", all),
        ("{ } | sum(span.rows) = 5", all),
        // Tempo averages negative integers as unsigned and skips operands
        // whose type differs from the running sum.
        ("{ } | avg(span.delta) = -3", all),
        ("{ } | sum(span.mix) = 3", all),
        // Tempo orders negative doubles backwards.
        ("{ } | min(span.temp) = -2", all),
        ("{ } | max(span.temp) = -1", all),
        // Tempo evaluates a ^ b as b ^ a by repeated multiplication.
        ("{ 9223372036854775807 ^ 2 = 0 }", all),
        (
            "{ status = error } | count() = 2 | { kind = server }",
            "charge",
        ),
        (
            "{ } | by(resource.service.name)",
            "GET /,db,http,late,work|charge,stripe",
        ),
        (
            "{ } | by(resource.service.name) | count() > 2",
            "GET /,db,http,late,work",
        ),
        ("{ } | by(kind) | coalesce()", all),
        ("{ status = error } | select(span.label)", "charge,work"),
        (
            "({ kind = client } | count() > 2) && ({ status = error })",
            "charge,db,http,stripe,work",
        ),
    ];
    let mut failures = Vec::new();
    for (q, want) in cases {
        let query = traceql::parse(q).unwrap_or_else(|e| panic!("{q}: {e}"));
        let got = render(&trace, &query.eval_search(&tv, 100));
        if got != *want {
            failures.push(format!("{q}\n  got  {got:?}\n  want {want:?}"));
        }
    }
    assert!(
        failures.is_empty(),
        "{} cases failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

fn attrs_text(kvs: &[opentelemetry_proto::tonic::common::v1::KeyValue]) -> String {
    use opentelemetry_proto::tonic::common::v1::any_value::Value as AV;
    let mut v: Vec<String> = kvs
        .iter()
        .map(|kv| {
            let val = match kv.value.as_ref().and_then(|v| v.value.as_ref()) {
                Some(AV::StringValue(s)) => s.clone(),
                Some(AV::IntValue(i)) => i.to_string(),
                Some(AV::DoubleValue(f)) => f.to_string(),
                Some(AV::BoolValue(b)) => b.to_string(),
                other => format!("{other:?}"),
            };
            format!("{}={}", kv.key, val)
        })
        .collect();
    v.sort();
    v.join(" ")
}

#[test]
fn returned_attributes_spss_and_spanset_attributes() {
    let trace = fixture();
    let tv = TraceView::new(&trace);
    // (query, spss, rendering of first spanset: "matched; span attrs / span attrs; spanset attrs")
    let cases: &[(&str, usize, &str)] = &[
        (
            r#"{ span.correlation_id = "abc" } | select(span."user_id")"#,
            3,
            "1; correlation_id=abc user_id=u1; ",
        ),
        (
            "{ status = error && kind = server }",
            3,
            "1; kind=server status=error; ",
        ),
        (r#"{ .user_id = "u1" }"#, 3, "1; user_id=u1; "),
        (
            r#"{ resource.service.name = "svc-b" && name = "stripe" }"#,
            3,
            "1; service.name=svc-b; ",
        ),
        ("{ duration > 1s }", 3, "1; ; "),
        (r#"{ event:name = "retry" }"#, 3, "1; event:name=retry; "),
        (r#"{ event.attempt >= 0 }"#, 3, "1; attempt=1; "),
        (
            r#"{ name = "http" } | select(event:name, span.missing)"#,
            3,
            "1; event:name=retry; ",
        ),
        (
            r#"{ name = "db" } | select(event:name)"#,
            3,
            "1; event:name=; ",
        ),
        ("{ kind = client }", 2, "3; kind=client / kind=client; "),
        (
            "{ kind = client }",
            0,
            "3; kind=client / kind=client / kind=client; ",
        ),
        (
            "{ kind = client } | count() > 1",
            1,
            "3; kind=client; count()=3",
        ),
        (
            "{ kind = client } | avg(duration) > 1ms",
            1,
            "3; kind=client; avg(duration)=671.666666ms",
        ),
        (
            "{ kind = client } | max(span.rows) > 1",
            1,
            "3; kind=client rows=5; max(span.rows)=5",
        ),
        (
            "{ status = ok } | by(span.rows)",
            1,
            "1; rows=5 status=ok; by(span.rows)=5",
        ),
    ];
    let mut failures = Vec::new();
    for (q, spss, want) in cases {
        let query = traceql::parse(q).unwrap_or_else(|e| panic!("{q}: {e}"));
        let sets = query.eval_search(&tv, *spss);
        let got = match sets.first() {
            None => "none".to_string(),
            Some(ss) => format!(
                "{}; {}; {}",
                ss.matched,
                ss.spans
                    .iter()
                    .map(|m| attrs_text(&m.attributes))
                    .collect::<Vec<_>>()
                    .join(" / "),
                attrs_text(&ss.attributes)
            ),
        };
        if got != *want {
            failures.push(format!(
                "{q} (spss {spss})\n  got  {got:?}\n  want {want:?}"
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "{} cases failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[test]
fn parse_errors_carry_offsets() {
    let cases: &[(&str, usize)] = &[("{ .a = }", 7), ("{ .a = 1 } && foo", 14), ("{ .a = 1", 8)];
    for (q, offset) in cases {
        let e = traceql::parse(q).expect_err(q);
        assert_eq!(e.offset, *offset, "{q}: {e}");
    }
    // A query cut short reports the end of input at its length, wherever the
    // parser stops.
    let mut failures = Vec::new();
    for q in [
        "{ } with (",
        "{ } with (a = 1",
        "-",
        "{ .a = 1 } | count() > -",
        "{} | compare({},",
        "{} | quantile_over_time(duration,",
        "{} | rate() | topk(",
        "{ span:",
    ] {
        let got = traceql::parse(q).expect_err(q).to_string();
        let want = format!("syntax error: unexpected $end at offset {}", q.len());
        if got != want {
            failures.push(format!("{q:?}\n  got  {got}\n  want {want}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    // Numbers Tempo's strconv.Atoi and ParseFloat refuse.
    for q in ["{ .a = 0x10 }", "{ .a = 1_000 }", "{ .a = 1e999 }", "{ .a = 0x1.8 }", "{ .a = 1_0ms }"] {
        assert!(traceql::parse(q).is_err(), "{q}");
    }
}

/// Hostile queries return in bounded time and stack on a 2 MiB thread, the
/// size of a tokio worker's stack.
#[test]
fn hostile_queries_are_bounded() {
    std::thread::Builder::new()
        .stack_size(2 << 20)
        .spawn(|| {
            let trace = fixture();
            let tv = TraceView::new(&trace);
            let n = 200;
            let deep = [
                format!("{{ {}true }}", "!".repeat(n)),
                format!("{{ {}true{} }}", "(".repeat(n), ")".repeat(n)),
                format!("{}{{ }}{}", "(".repeat(n), ")".repeat(n)),
                format!("{{ {}1 = -1 }}", "-".repeat(n)),
            ];
            for q in &deep {
                let e = traceql::parse(q).expect_err(&q[..20]);
                assert!(e.message.contains("nested"), "{e}");
            }
            // Long flat chains parse up to the token limit and evaluate.
            for (q, want) in [
                (format!("{{ true{} }}", " && true".repeat(1020)), "GET /,charge,db,http,late,stripe,work"),
                (format!("{{ 1{} = 1 }}", " + 0".repeat(1020)), "GET /,charge,db,http,late,stripe,work"),
                (format!("{{ }}{}", " >> { }".repeat(680)), ""),
                (format!("{{ }}{}", " | { }".repeat(680)), "GET /,charge,db,http,late,stripe,work"),
            ] {
                let query = traceql::parse(&q).unwrap_or_else(|e| panic!("{}: {e}", &q[..20]));
                assert_eq!(render(&trace, &query.eval_search(&tv, 100)), want, "{}", &q[..20]);
            }
            let e = traceql::parse(&format!("{{ true{} }}", " && true".repeat(1100))).expect_err("long");
            assert!(e.message.contains("long"), "{e}");
        })
        .unwrap()
        .join()
        .unwrap();
}

/// A trace starting at the Unix epoch has its duration measured from 0.
#[test]
fn trace_starting_at_zero() {
    let mut tb = TraceBuilder::new([1; 16]);
    let a = tb.resource("svc", vec![], "lib");
    let root = tb.span(a, [1; 8], SpanSpec::new("root", SERVER, 0, 100));
    let mut child = SpanSpec::new("child", CLIENT, 50, 10);
    child.parent = Some(root);
    tb.span(a, [2; 8], child);
    let trace = tb.resources;
    let tv = TraceView::new(&trace);
    let query = traceql::parse("{ traceDuration = 100ns }").unwrap();
    assert_eq!(render(&trace, &query.eval_search(&tv, 100)), "child,root");
}

/// The root name does not depend on the root's resource, which OTLP makes optional.
#[test]
fn root_name_without_a_resource() {
    let mut trace = fixture();
    trace[0].resource = None;
    let tv = TraceView::new(&trace);
    let q = traceql::parse(r#"{ rootName = "GET /" && rootServiceName = "" }"#).unwrap();
    assert_eq!(render(&trace, &q.eval_search(&tv, 100)), "GET /,charge,db,http,late,stripe,work");
}
