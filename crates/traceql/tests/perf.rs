//! Throughput of `eval_search` over generated traces. Ignored by default:
//!
//!     cargo test --release -p traceql --test perf -- --ignored --nocapture

mod common;

use std::time::Instant;

use common::*;
use traceql::TraceView;

#[test]
#[ignore]
fn eval_search_throughput() {
    let traces = gen_traces(11, 20_000, 1_700_000_000_000_000_000, 1_000_000_000);
    let spans: usize = traces
        .iter()
        .flatten()
        .flat_map(|r| r.scope_spans.iter())
        .map(|s| s.spans.len())
        .sum();
    println!(
        "{} traces, {:.1} spans per trace",
        traces.len(),
        spans as f64 / traces.len() as f64
    );

    let start = Instant::now();
    for t in &traces {
        std::hint::black_box(TraceView::new(t));
    }
    let views = start.elapsed();
    println!(
        "TraceView::new alone: {:.0} traces/s",
        traces.len() as f64 / views.as_secs_f64()
    );

    let cid = some_correlation_id(traces.as_slice(), 4);
    let correlation = format!(r#"{{ span.correlation_id = "{cid}" }} | select(span."user_id")"#);
    let queries = [
        correlation.as_str(),
        r#"{resource.service.name="media-api-prod-us-east" && name="Generate Text" && status!=error && span.http.status_code=200}"#,
        r#"{resource.service.name="backend-prod-us-east"} && {resource.service.name="payments-prod-us-east"} && { status =error }"#,
        r#"{ kind = server } >> { status = error }"#,
        r#"{ } | by(resource.service.name) | count() > 4"#,
    ];
    for q in queries {
        let query = traceql::parse(q).unwrap();
        let mut matched = 0usize;
        let rounds = 3;
        let start = Instant::now();
        for _ in 0..rounds {
            for t in &traces {
                let tv = TraceView::new(t);
                matched += !query.eval_search(&tv, 3).is_empty() as usize;
            }
        }
        let el = start.elapsed();
        println!(
            "{:>10.0} traces/s ({:>5.2} us/trace, {} matches)  {q}",
            (traces.len() * rounds) as f64 / el.as_secs_f64(),
            el.as_secs_f64() * 1e6 / (traces.len() * rounds) as f64,
            matched / rounds
        );
    }
}
