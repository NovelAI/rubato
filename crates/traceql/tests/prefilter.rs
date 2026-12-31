//! The prefilter must be conservative: whenever a query matches a trace, the
//! prefilter holds for it. It should also be selective for the common forms.

mod common;

use common::*;
use opentelemetry_proto::tonic::trace::v1::span::{Event, Link};
use traceql::{AttrScope, Literal, Prefilter, Query, QueryKind, SpanKind, StatusCode, TraceView};

fn corpus_with_cid(
    traces: &[Vec<opentelemetry_proto::tonic::trace::v1::ResourceSpans>],
) -> Vec<String> {
    let cid = some_correlation_id(traces, 3);
    SEARCH_CORPUS
        .iter()
        .chain(METRICS_CORPUS)
        .map(|q| q.replace("{CID}", &cid))
        .collect()
}

/// Whether the query matches the trace: a search returns a spanset, or a
/// metrics query over the hour from `start` returns a series.
fn matches(query: &Query, tv: &TraceView<'_>, start: u64) -> bool {
    match query.kind() {
        QueryKind::Search => !query.eval_search(tv, 3).is_empty(),
        QueryKind::Metrics => {
            let mut ev = query.metrics(start, start + 3_600_000_000_000, 60_000_000_000).unwrap();
            ev.observe(tv);
            !ev.into_partial().finish(query).is_empty()
        }
    }
}

#[test]
fn prefilter_is_conservative_over_generated_traces() {
    let base = 1_700_000_000_000_000_000u64;
    let traces = gen_traces(7, 400, base, 2_000_000_000);
    let views: Vec<TraceView<'_>> = traces.iter().map(|t| TraceView::new(t)).collect();
    let mut violations = Vec::new();
    let mut matched_queries = 0;
    for q in corpus_with_cid(&traces) {
        let query = traceql::parse(&q).unwrap_or_else(|e| panic!("{q}: {e}"));
        let pf = query.prefilter();
        let mut any = false;
        for (n, tv) in views.iter().enumerate() {
            let matched = matches(&query, tv, base);
            any |= matched;
            if matched && !pf.holds_for(tv) {
                violations.push(format!(
                    "{q}: trace #{n} matches but prefilter {pf:?} is false"
                ));
            }
        }
        matched_queries += any as usize;
    }
    assert!(violations.is_empty(), "{}", violations.join("\n"));
    assert!(
        matched_queries > 60,
        "too few corpus queries matched anything: {matched_queries}"
    );
}

fn eq(scope: AttrScope, key: &str, value: Literal) -> Prefilter {
    Prefilter::AttrEq {
        scope,
        key: key.into(),
        value,
    }
}

fn st(v: &str) -> Literal {
    Literal::Str(v.into())
}

#[test]
fn prefilter_is_selective_for_common_forms() {
    use Prefilter::*;
    let svc = |s: &str| eq(AttrScope::Resource, "service.name", st(s));
    let cases: Vec<(&str, Prefilter)> = vec![
        (
            r#"{ span.correlation_id = "ab12" } | select(span."user_id")"#,
            eq(AttrScope::Span, "correlation_id", st("ab12")),
        ),
        (
            r#"{resource.service.name="media-api-prod-us-east" && name="Generate Text" && status!=error && span.http.status_code=200}"#,
            And(vec![
                svc(MEDIA_API),
                SpanName("Generate Text".into()),
                eq(AttrScope::Span, "http.status_code", Literal::Int(200)),
            ]),
        ),
        (
            r#"{resource.service.name="backend-prod-us-east"} && {resource.service.name="payments-prod-us-east"} && { status =error }"#,
            And(vec![svc(BACKEND), svc(PAYMENTS), Status(StatusCode::Error)]),
        ),
        (
            r#"{resource.service.name="media-api" && duration > 2s}"#,
            And(vec![
                svc("media-api"),
                SpanDuration {
                    min_ns: Some(2_000_000_001),
                    max_ns: None,
                },
            ]),
        ),
        (
            r#"{ duration >= 1s && duration <= 2s }"#,
            And(vec![
                SpanDuration {
                    min_ns: Some(1_000_000_000),
                    max_ns: None,
                },
                SpanDuration {
                    min_ns: None,
                    max_ns: Some(2_000_000_000),
                },
            ]),
        ),
        (
            r#"{ kind = server } >> { .user_id = "u1" }"#,
            And(vec![
                Kind(SpanKind::Server),
                eq(AttrScope::Unscoped, "user_id", st("u1")),
            ]),
        ),
        (
            r#"{ name = "a" } !> { name = "b" }"#,
            And(vec![SpanName("a".into()), SpanName("b".into())]),
        ),
        (
            r#"{ name = "a" } || { name = "b" }"#,
            Or(vec![SpanName("a".into()), SpanName("b".into())]),
        ),
        (
            r#"{ name = "a" || span.x = 1.5 }"#,
            Or(vec![
                SpanName("a".into()),
                eq(AttrScope::Span, "x", Literal::Float(1.5)),
            ]),
        ),
        (
            r#"{ event.result = "x" && link.l = true }"#,
            And(vec![
                eq(AttrScope::Event, "result", st("x")),
                eq(AttrScope::Link, "l", Literal::Bool(true)),
            ]),
        ),
        (
            r#"{ name = "a" } | count() > 2 | { status = ok }"#,
            And(vec![SpanName("a".into()), Status(StatusCode::Ok)]),
        ),
        (
            r#"{ status = error } | rate() by (name)"#,
            Status(StatusCode::Error),
        ),
        // Values a second pass reads for select() or by() never add a span,
        // so they leave the first pass's prefilter alone.
        (
            r#"{ span.http.status_code = 500 } | select(span.user_id)"#,
            eq(AttrScope::Span, "http.status_code", Literal::Int(500)),
        ),
        (
            r#"{ span.n = 5 } | rate() by (span.y)"#,
            eq(AttrScope::Span, "n", Literal::Int(5)),
        ),
        (
            r#"{ span.n = 5 } | quantile_over_time(span.dur, 0.9)"#,
            eq(AttrScope::Span, "n", Literal::Int(5)),
        ),
        // negations, inequalities, regexes and ORs with unknowns give up
        (r#"{ name != "a" }"#, True),
        (r#"{ !(name = "a") }"#, True),
        (r#"{ name =~ "a.*" }"#, True),
        (r#"{ name = "a" || span.x != 1 }"#, True),
        (
            r#"{ .x = "v" && event.x = "w" }"#,
            eq(AttrScope::Event, "x", st("w")),
        ),
        // An aggregate in a scalar filter makes x an event attribute too.
        (r#"{ .x = 1 } | avg(event.x) > 0"#, True),
        // An unscoped name falls through to an intrinsic the query reads,
        // and the intrinsic to the attribute of its name.
        (r#"{ .name = "a" && name = "a" }"#, True),
        (r#"{ }"#, True),
        (r#"{ false }"#, Or(vec![])),
    ];
    let mut failures = Vec::new();
    for (q, want) in cases {
        let query = traceql::parse(q).unwrap_or_else(|e| panic!("{q}: {e}"));
        let got = query.prefilter();
        if *got != want {
            failures.push(format!("{q}\n  got  {got:?}\n  want {want:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// A lookup that falls through between an intrinsic and an attribute of the
/// same name, or to the nested-set intrinsics a structural operator reads,
/// still has a prefilter that holds; so does an int literal that the engine
/// compares with a double attribute at any level, a float literal with an int
/// one, and a literal on the left, which Tempo's metrics fetch layer does not
/// flip.
#[test]
fn prefilter_holds_where_lookups_fall_through() {
    let mut tb = TraceBuilder::new([3; 16]);
    let r = tb.resource("svc", vec![], "lib");
    let root = tb.span(r, [1; 8], SpanSpec::new("root", SERVER, 1_000, 100));
    let mut child = SpanSpec::new("actual-name", CLIENT, 1_010, 50);
    child.parent = Some(root);
    child.attrs = vec![kv("name", s("attribute-name")), kv("duration", i(5)), kv("ratio", f(5.0))];
    let numeric = || vec![kv("x", f(5.0)), kv("y", i(1))];
    child.events = vec![Event {
        name: "e".into(),
        time_unix_nano: 1_020,
        attributes: numeric(),
        ..Default::default()
    }];
    child.links = vec![Link {
        trace_id: vec![1; 16],
        span_id: vec![1; 8],
        attributes: numeric(),
        ..Default::default()
    }];
    tb.span(r, [2; 8], child);
    tb.resources[r].scope_spans[0].scope.as_mut().unwrap().attributes.push(kv("x", f(5.0)));
    let tv = TraceView::new(&tb.resources);
    for q in [
        r#"{ name = "attribute-name" && .name != nil }"#,
        r#"{ .name = "attribute-name" && name = "attribute-name" }"#,
        "{ duration = 5 && .duration != nil }",
        "{ } >> { .nestedSetLeft = 2 }",
        "{ } >> { .nestedSetLeft = 2 } | rate()",
        "{ span.ratio = 5 } | by(span.ratio)",
        "{ span.duration = 5.0 && span.duration != nil }",
        "{ 10ns > duration } | rate()",
        "{ event.x = 5 && event.y != nil }",
        "{ link.x = 5 && link.y != nil }",
        "{ instrumentation.x = 5 && instrumentation.library.language != nil }",
        "{ event.x = 5 && event.y != nil } | rate() by (event.y)",
        "{ span.duration = 5 } | select(span.ratio)",
        "{ span.duration = 5 } | rate() by (span.ratio)",
    ] {
        let query = traceql::parse(q).unwrap();
        assert!(matches(&query, &tv, 1), "{q} matches the trace");
        assert!(query.prefilter().holds_for(&tv), "{q}: prefilter {:?}", query.prefilter());
    }
}
