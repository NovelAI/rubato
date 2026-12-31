//! Metrics through the public interface: known values on a small trace, and
//! exact merging of partial states across evaluators.

mod common;

use common::*;
use opentelemetry_proto::tonic::trace::v1::ResourceSpans;
use traceql::{Literal, Series, TraceView};

const MIN: u64 = 60_000_000_000;
/// 1_699_999_980 s is a multiple of one minute
const START: u64 = 1_699_999_980_000_000_000;

/// Seven spans 20 s after START, durations 100ms, 50ms, 10ms, 2s, 20ms, 5ms
/// and 1ms, in two services.
fn fixture() -> Vec<ResourceSpans> {
    let t0 = START + 20_000_000_000;
    let mut tb = TraceBuilder::new([9; 16]);
    let a = tb.resource("svc-a", vec![], "otelhttp");
    let b = tb.resource("svc-b", vec![], "grpc");
    let mk = |name, kind, off: u64, dur| SpanSpec::new(name, kind, t0 + off * MS, dur * MS);
    let root = tb.span(a, [1; 8], mk("GET /", SERVER, 0, 100));
    let mut work = mk("work", INTERNAL, 1, 50);
    work.parent = Some(root);
    work.attrs = vec![kv("steps", i(10))];
    let work = tb.span(a, [2; 8], work);
    let mut db = mk("db", CLIENT, 2, 10);
    db.parent = Some(work);
    db.attrs = vec![kv("rows", i(5))];
    tb.span(a, [3; 8], db);
    let mut http = mk("http", CLIENT, 3, 2000);
    http.parent = Some(work);
    let http = tb.span(a, [4; 8], http);
    let mut charge = mk("charge", SERVER, 6, 20);
    charge.parent = Some(http);
    charge.status = ERROR;
    let charge = tb.span(b, [5; 8], charge);
    let mut stripe = mk("stripe", CLIENT, 7, 5);
    stripe.parent = Some(charge);
    tb.span(b, [6; 8], stripe);
    let mut late = mk("late", INTERNAL, 8, 1);
    late.parent = Some([7; 8]);
    tb.span(a, [8; 8], late);
    tb.resources
}

fn render(series: &[Series]) -> String {
    series
        .iter()
        .map(|s| {
            let labels: Vec<String> = s
                .labels
                .iter()
                .map(|(k, v)| match v {
                    Literal::Str(x) => format!("{k}={x}"),
                    Literal::Int(x) => format!("{k}={x}"),
                    Literal::Float(x) => format!("{k}={x}"),
                    Literal::Bool(x) => format!("{k}={x}"),
                })
                .collect();
            let samples: Vec<String> = s
                .samples
                .iter()
                .map(|(t, v)| format!("{}:{}", (*t as u64 * 1_000_000 - START) / MIN, v))
                .collect();
            format!("{{{}}} {}", labels.join(","), samples.join(" "))
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn run(q: &str, traces: &[Vec<ResourceSpans>], start: u64, end: u64, step: u64) -> Vec<Series> {
    let query = traceql::parse(q).unwrap_or_else(|e| panic!("{q}: {e}"));
    let mut ev = query.metrics(start, end, step).unwrap();
    for t in traces {
        ev.observe(&TraceView::new(t));
    }
    ev.into_partial().finish(&query)
}

#[test]
fn metrics_values() {
    let traces = vec![fixture()];
    let end = START + 5 * MIN;
    // samples render as "<minute>:<value>"; the range has 6 aligned steps
    let cases: &[(&str, &str)] = &[
        (
            "{ } | count_over_time()",
            "{__name__=count_over_time} 0:7 1:0 2:0 3:0 4:0 5:0",
        ),
        (
            "{ } | rate()",
            "{__name__=rate} 0:0.11666666666666667 1:0 2:0 3:0 4:0 5:0",
        ),
        (
            "{ kind = client } | count_over_time() by (name)",
            "{name=db} 0:1 1:0 2:0 3:0 4:0 5:0\n{name=http} 0:1 1:0 2:0 3:0 4:0 5:0\n{name=stripe} 0:1 1:0 2:0 3:0 4:0 5:0",
        ),
        (
            "{ status = error } | count_over_time() by (span.rows)",
            "{span.rows=nil} 0:1 1:0 2:0 3:0 4:0 5:0",
        ),
        (
            "{ } | min_over_time(duration)",
            "{__name__=min_over_time} 0:0.001",
        ),
        (
            "{ } | max_over_time(duration) by (resource.service.name)",
            "{resource.service.name=svc-a} 0:2\n{resource.service.name=svc-b} 0:0.02",
        ),
        (
            "{ } | avg_over_time(span.steps)",
            "{__name__=avg_over_time} 0:10",
        ),
        (
            "{ } | avg_over_time(duration) by (kind)",
            "{kind=client} 0:0.6716666666666665\n{kind=internal} 0:0.025500000000000002\n{kind=server} 0:0.060000000000000005",
        ),
        // as in Tempo, a span without the attribute after one with it makes the sum NaN
        ("{ } | sum_over_time(span.rows)", ""),
        (
            "{ span.rows != nil } | sum_over_time(span.rows)",
            "{__name__=sum_over_time} 0:5",
        ),
        (
            "{ } | quantile_over_time(duration, 0.5)",
            "{p=0.5} 0:0.033554432 1:0 2:0 3:0 4:0 5:0",
        ),
        (
            "{ } | quantile_over_time(duration, 0, 1) by (resource.service.name)",
            "{resource.service.name=svc-a,p=0} 0:0.001048576 1:0 2:0 3:0 4:0 5:0\n{resource.service.name=svc-b,p=0} 0:0.008388608 1:0 2:0 3:0 4:0 5:0\n{resource.service.name=svc-a,p=1} 0:2.147483648 1:0 2:0 3:0 4:0 5:0\n{resource.service.name=svc-b,p=1} 0:0.033554432 1:0 2:0 3:0 4:0 5:0",
        ),
        (
            "{ name = \"http\" || name = \"db\" } | histogram_over_time(duration)",
            "{__bucket=0.016777216} 0:1 1:0 2:0 3:0 4:0 5:0\n{__bucket=2.147483648} 0:1 1:0 2:0 3:0 4:0 5:0",
        ),
        (
            "{ } | count_over_time() by (resource.service.name) | topk(1)",
            "{resource.service.name=svc-a} 0:5 1:0 2:0 3:0 4:0 5:0",
        ),
        (
            "{ } | count_over_time() by (resource.service.name) | bottomk(1)",
            "{resource.service.name=svc-a} 1:0 2:0 3:0 4:0 5:0\n{resource.service.name=svc-b} 0:2",
        ),
        ("{ name = \"db\" } >> { } | count_over_time()", ""),
        (
            "{ name = \"work\" } >> { } | count_over_time()",
            "{__name__=count_over_time} 0:4 1:0 2:0 3:0 4:0 5:0",
        ),
        (
            "{ } | compare({ status = error })",
            "{__meta_type=baseline,instrumentation:name=otelhttp} 0:5 1:0 2:0 3:0 4:0 5:0",
        ),
    ];
    let mut failures = Vec::new();
    for (q, want) in cases {
        let got = render(&run(q, &traces, START, end, MIN));
        let got = if q.contains("compare") {
            got.lines()
                .filter(|l| l.contains("instrumentation:name=otelhttp"))
                .collect::<Vec<_>>()
                .join("\n")
        } else {
            got
        };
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

#[test]
fn instant_query_has_one_sample() {
    let traces = vec![fixture()];
    let got = render(&run(
        "{ } | count_over_time() by (kind)",
        &traces,
        START,
        START + 5 * MIN,
        5 * MIN,
    ));
    assert_eq!(
        got,
        "{kind=client} 0:3\n{kind=internal} 0:2\n{kind=server} 0:2"
    );
}

#[test]
fn partials_merge_exactly() {
    let base = START;
    let traces = gen_traces(3, 300, base, 1_000_000_000);
    let (start, end, step) = (base, base + 6 * MIN, MIN);
    for q in METRICS_CORPUS {
        let query = traceql::parse(q).unwrap();
        let whole = run(q, &traces, start, end, step);
        let mut merged: Option<traceql::MetricsPartial> = None;
        for part in traces.chunks(70) {
            let mut ev = query.metrics(start, end, step).unwrap();
            for t in part {
                ev.observe(&TraceView::new(t));
            }
            let bytes = ev.into_partial().to_bytes();
            // A range without a finite number of intervals is refused: a zero
            // step, an end before the start, or a step of 1 ns over all time.
            for (at, v) in [(21, 0), (13, 0), (21, 1)] {
                let mut bad = bytes.clone();
                bad[at..at + 8].copy_from_slice(&u64::to_le_bytes(v));
                if at == 21 && v == 1 {
                    bad[5..21].copy_from_slice(&[[0; 8], [0xff; 8]].concat());
                }
                assert!(traceql::MetricsPartial::from_bytes(&bad).is_err(), "{q}: {at} {v}");
            }
            // A corrupted byte in the header or the first series is refused
            // or still finishes.
            if merged.is_none() {
                for at in 0..bytes.len().min(256) {
                    for v in [0x07, 0xff] {
                        let mut bad = bytes.clone();
                        bad[at] = v;
                        if let Ok(p) = traceql::MetricsPartial::from_bytes(&bad) {
                            p.finish(&query);
                        }
                    }
                }
            }
            let p = traceql::MetricsPartial::from_bytes(&bytes).unwrap();
            match merged.as_mut() {
                None => merged = Some(p),
                Some(m) => m.merge(p).unwrap(),
            }
        }
        // A partial of another range does not merge.
        let other = query.metrics(start + step, end + step, step).unwrap().into_partial();
        let mut merged = merged.unwrap();
        assert!(merged.merge(other).is_err(), "{q}");
        let merged = merged.finish(&query);
        assert_eq!(whole.len(), merged.len(), "{q}");
        for (a, b) in whole.iter().zip(&merged) {
            assert_eq!(a.labels, b.labels, "{q}");
            assert_eq!(a.samples.len(), b.samples.len(), "{q}");
            for ((ta, va), (tb, vb)) in a.samples.iter().zip(&b.samples) {
                assert_eq!(ta, tb, "{q}");
                assert!(
                    (va - vb).abs() <= 1e-9 * va.abs().max(1.0),
                    "{q}: {va} != {vb}"
                );
            }
        }
        assert!(
            !whole.is_empty() || q.contains("sum_over_time"),
            "{q} produced no series"
        );
    }
    assert!(traceql::MetricsPartial::from_bytes(b"garbage").is_err());
}

/// A `sum_over_time` step that became NaN in one partial leaves the other
/// partials' sum, in either merge order. Tempo's `SeriesSet.ToProto` drops
/// NaN samples before every hop between its components, so its frontend
/// merges the same way.
#[test]
fn a_nan_sum_partial_keeps_the_other_partials_sum() {
    let mut tb = TraceBuilder::new([7; 16]);
    let r = tb.resource("svc-c", vec![], "otelhttp");
    let mut db = SpanSpec::new("db", CLIENT, START + 30_000_000_000, 4 * MS);
    db.attrs = vec![kv("rows", i(7))];
    tb.span(r, [9; 8], db);
    let q = "{ } | sum_over_time(span.rows)";
    let query = traceql::parse(q).unwrap();
    let partial = |t: Vec<ResourceSpans>| {
        let mut ev = query.metrics(START, START + MIN, MIN).unwrap();
        ev.observe(&TraceView::new(&t));
        traceql::MetricsPartial::from_bytes(&ev.into_partial().to_bytes()).unwrap()
    };
    // The fixture alone ends NaN: `http` follows `db` without `rows`.
    assert_eq!(render(&run(q, &[fixture()], START, START + MIN, MIN)), "");
    for nan_first in [true, false] {
        let (nan, sum) = (partial(fixture()), partial(tb.resources.clone()));
        let (mut a, b) = if nan_first { (nan, sum) } else { (sum, nan) };
        a.merge(b).unwrap();
        assert_eq!(render(&a.finish(&query)), "{__name__=sum_over_time} 0:7", "nan_first={nan_first}");
    }
}
