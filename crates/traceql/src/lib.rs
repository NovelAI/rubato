//! TraceQL parsing, planning, and evaluation over OTLP traces.
//!
//! The storage engine uses this crate in three steps: `parse` a query, read
//! `Query::prefilter` to choose candidate traces from indexes and block
//! summaries, then evaluate each candidate trace with `Query::eval_search` or
//! feed it to a `MetricsEvaluator`. Evaluation is the source of truth; the
//! prefilter only has to be conservative.

use opentelemetry_proto::tonic::common::v1::KeyValue;
use opentelemetry_proto::tonic::trace::v1::ResourceSpans;

mod ast;
mod conditions;
mod eval;
mod fetch;
mod lexer;
mod metrics;
mod parser;
mod prefilter;
mod trace;
mod value;

use ast::{Attr, Intrinsic, Scope};
use conditions::Cond;
use fetch::{Fetch, Fetched, Plan, Sub};

pub use lexer::parse_go_duration;

/// A parsed TraceQL query.
#[derive(Debug, Clone)]
pub struct Query {
    root: ast::RootExpr,
    prefilter: Prefilter,
    search_first: Plan,
    search_second: Plan,
    output: Vec<OutKey>,
    metrics_first: Plan,
    metrics_second: Plan,
    metrics_engine: bool,
}

/// An attribute that Tempo returns for matched spans.
#[derive(Debug, Clone, PartialEq)]
enum OutKey {
    Span(String),
    Resource(String),
    Event(String),
    Link(String),
    Instr(String),
    Intr(Intrinsic),
}

#[derive(Debug, Clone, PartialEq)]
pub struct ParseError {
    pub message: String,
    /// Byte offset into the query text.
    pub offset: usize,
}

impl std::fmt::Display for ParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} at offset {}", self.message, self.offset)
    }
}

impl std::error::Error for ParseError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryKind {
    /// A spanset pipeline, answered by `/api/search`.
    Search,
    /// A pipeline that ends in a metrics function, answered by `/api/metrics/query_range`.
    Metrics,
}

pub fn parse(src: &str) -> Result<Query, ParseError> {
    let root = parser::parse_root(src)?;
    let err = |m: String| ParseError {
        message: m,
        offset: 0,
    };

    let search = conditions::search_request(&root);
    let search_first = Plan::build(&search.conds, search.all).map_err(err)?;
    let search_second = Plan::build(&search.second, false).map_err(err)?;
    let mut output = Vec::new();
    for c in search.conds.iter().chain(search.second.iter()) {
        out_keys(&c.attr, &mut output);
    }

    let mreq = conditions::metrics_request(&root);
    let metrics_first = Plan::build(&mreq.conds, mreq.all).map_err(err)?;
    let mut second = mreq.second;
    if let Some(ast::FirstStage::Compare { filter, .. }) = &root.metrics {
        // compare() selects all attributes in the second pass
        let mut attrs = Vec::new();
        filter.attrs(&mut attrs);
        second.extend(attrs.into_iter().map(|a| Cond::fetch(a.clone())));
    }
    let metrics_second = Plan::build(&second, false).map_err(err)?;

    // Second-pass values only fill in returned attributes and metrics labels
    // and values, which never add a span, so the first-pass plans decide
    // which traces match.
    Ok(Query {
        prefilter: prefilter::derive(&root, &[&search_first, &metrics_first]),
        root,
        search_first,
        search_second,
        output,
        metrics_first,
        metrics_second,
        metrics_engine: mreq.engine,
    })
}

fn out_keys(a: &Attr, out: &mut Vec<OutKey>) {
    let mut push = |k: OutKey| {
        if !out.contains(&k) {
            out.push(k);
        }
    };
    match a.scope {
        Scope::Span => push(OutKey::Span(a.name.clone())),
        Scope::Resource => push(OutKey::Resource(a.name.clone())),
        Scope::Event => push(OutKey::Event(a.name.clone())),
        Scope::Link => push(OutKey::Link(a.name.clone())),
        Scope::Instrumentation => push(OutKey::Instr(a.name.clone())),
        Scope::None => match a.intrinsic {
            Intrinsic::None => {
                push(OutKey::Span(a.name.clone()));
                push(OutKey::Resource(a.name.clone()));
            }
            // Tempo leaves these out of search results
            Intrinsic::Name
            | Intrinsic::Duration
            | Intrinsic::TraceDuration
            | Intrinsic::TraceRootService
            | Intrinsic::TraceRootSpan
            | Intrinsic::TraceId
            | Intrinsic::SpanId
            | Intrinsic::SpanStartTime
            | Intrinsic::StructuralChild
            | Intrinsic::StructuralDescendant
            | Intrinsic::StructuralSibling
            | Intrinsic::Parent
            | Intrinsic::ChildCount => {}
            i => push(OutKey::Intr(i)),
        },
    }
}

fn out_value<'t>(f: &Fetch<'t, '_>, k: &OutKey, i: usize) -> Fetched<'t> {
    match k {
        OutKey::Span(n) => f.span_scoped(i, n),
        OutKey::Resource(n) => f.res_scoped(i, n),
        OutKey::Event(n) => f.sub_scoped(i, Sub::Event, n, true),
        OutKey::Link(n) => f.sub_scoped(i, Sub::Link, n, true),
        OutKey::Instr(n) => f.instr_scoped(i, n),
        OutKey::Intr(intr @ (Intrinsic::EventName | Intrinsic::EventTimeSinceStart)) => {
            f.sub_intr(i, Sub::Event, *intr, true)
        }
        OutKey::Intr(intr @ (Intrinsic::LinkTraceId | Intrinsic::LinkSpanId)) => {
            f.sub_intr(i, Sub::Link, *intr, true)
        }
        OutKey::Intr(intr) => f.lookup(i, &Attr::intrinsic(*intr)),
    }
}

impl Query {
    pub fn kind(&self) -> QueryKind {
        if self.root.metrics.is_some() {
            QueryKind::Metrics
        } else {
            QueryKind::Search
        }
    }

    /// A trace-level predicate that holds for every trace the query can match.
    /// The storage engine drops a trace only when this predicate is false for it.
    /// `Prefilter::Or(vec![])` means that no trace can match.
    pub fn prefilter(&self) -> &Prefilter {
        &self.prefilter
    }

    /// The value of a `with(name = value)` query hint, if the query sets it.
    /// Tempo uses `most_recent = true` to return the most recent traces.
    pub fn hint(&self, name: &str) -> Option<Literal> {
        let h = self.root.hints.iter().find(|h| h.name == name)?;
        Some(match &h.value {
            ast::Static::Str(s) => Literal::Str(s.clone()),
            ast::Static::Int(i) => Literal::Int(*i),
            ast::Static::Float(f) => Literal::Float(*f),
            ast::Static::Bool(b) => Literal::Bool(*b),
            other => Literal::Str(other.as_val().encode()),
        })
    }

    /// Evaluates a search query against one whole trace. An empty result means
    /// the trace does not match. `spans_per_spanset` is Tempo's `spss` limit on
    /// the spans returned per spanset; `matched` still counts all of them.
    /// A limit of 0 means Tempo's default of 3.
    pub fn eval_search(&self, trace: &TraceView<'_>, spans_per_spanset: usize) -> Vec<SpanSet> {
        if self.prefilter == Prefilter::Or(vec![]) {
            return Vec::new();
        }
        let spss = if spans_per_spanset == 0 {
            3
        } else {
            spans_per_spanset
        };
        let first = trace.fetch(&self.search_first);
        let second = trace.fetch(&self.search_second);
        first
            .run(&self.root.pipeline)
            .into_iter()
            .map(|ss| {
                let matched = ss.spans.len() as u32;
                let spans = ss
                    .spans
                    .iter()
                    .take(spss)
                    .map(|&i| {
                        let rec = &trace.d.spans[i as usize];
                        MatchedSpan {
                            span: SpanRef {
                                resource: rec.rs as usize,
                                scope: rec.ss as usize,
                                span: rec.idx as usize,
                            },
                            attributes: self.span_attributes(&first, &second, i as usize),
                        }
                    })
                    .collect();
                let attributes = ss
                    .attrs
                    .iter()
                    .map(|(k, v)| KeyValue {
                        key: k.clone(),
                        value: Some(value::as_any_value(&v.as_val())),
                        ..Default::default()
                    })
                    .collect();
                SpanSet {
                    spans,
                    matched,
                    attributes,
                }
            })
            .collect()
    }

    fn span_attributes(
        &self,
        first: &Fetch<'_, '_>,
        second: &Fetch<'_, '_>,
        i: usize,
    ) -> Vec<KeyValue> {
        let mut out = Vec::new();
        for k in &self.output {
            let get = |f| out_value(f, k, i);
            let v = match get(second) {
                Fetched::Val(v) => Some(v),
                _ => match get(first) {
                    Fetched::Val(v) => Some(v),
                    _ => None,
                },
            };
            let Some(v) = v else { continue };
            let key = match k {
                OutKey::Span(n)
                | OutKey::Resource(n)
                | OutKey::Event(n)
                | OutKey::Link(n)
                | OutKey::Instr(n) => n.clone(),
                OutKey::Intr(intr) => intr.as_str().to_string(),
            };
            out.push(KeyValue {
                key,
                value: Some(value::as_any_value(&v)),
                ..Default::default()
            });
        }
        out
    }

    /// Starts a metrics evaluation over `[start_ns, end_ns)` in steps of `step_ns`.
    /// The range is aligned to the step as Tempo's query-frontend does, unless
    /// it is an instant query (`end_ns - start_ns == step_ns`).
    pub fn metrics(
        &self,
        start_ns: u64,
        end_ns: u64,
        step_ns: u64,
    ) -> Result<MetricsEvaluator, ParseError> {
        let err = |m: &str| {
            Err(ParseError {
                message: m.into(),
                offset: 0,
            })
        };
        if self.root.metrics.is_none() {
            return err("not a metrics query");
        }
        if start_ns == 0 {
            return err("start required");
        }
        if end_ns == 0 {
            return err("end required");
        }
        if end_ns <= start_ns {
            return err("end must be greater than start");
        }
        if step_ns == 0 {
            return err("step required");
        }
        let range = metrics::Range::aligned(start_ns, end_ns, step_ns);
        Ok(MetricsEvaluator {
            state: metrics::PartialState::new(&self.root, range),
            query: self.clone(),
        })
    }
}

/// A conservative trace-level predicate derived from a query.
#[derive(Debug, Clone, PartialEq)]
pub enum Prefilter {
    /// Nothing can be excluded.
    True,
    And(Vec<Prefilter>),
    Or(Vec<Prefilter>),
    /// Some span in the trace has an attribute `key` in `scope` equal to `value`.
    AttrEq {
        scope: AttrScope,
        key: String,
        value: Literal,
    },
    /// Some span in the trace has this name.
    SpanName(String),
    /// Some span in the trace has this status.
    Status(StatusCode),
    /// Some span in the trace has this kind.
    Kind(SpanKind),
    /// Some span in the trace has a duration within the bounds, in nanoseconds, inclusive.
    SpanDuration {
        min_ns: Option<u64>,
        max_ns: Option<u64>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AttrScope {
    Span,
    Resource,
    /// An unscoped attribute (`.foo`), which matches span or resource attributes.
    Unscoped,
    Event,
    Link,
    Instrumentation,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Literal {
    Str(String),
    Int(i64),
    Float(f64),
    Bool(bool),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StatusCode {
    Unset,
    Ok,
    Error,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SpanKind {
    Unspecified,
    Internal,
    Server,
    Client,
    Producer,
    Consumer,
}

/// A read-only view of one trace, with the derived data that evaluation needs
/// (span tree, root span, trace duration).
pub struct TraceView<'a> {
    pub resource_spans: &'a [ResourceSpans],
    d: trace::Derived<'a>,
}

impl<'a> TraceView<'a> {
    pub fn new(resource_spans: &'a [ResourceSpans]) -> Self {
        TraceView {
            resource_spans,
            d: trace::Derived::new(resource_spans),
        }
    }

    fn fetch<'t>(&'t self, plan: &'t Plan) -> Fetch<'t, 'a> {
        Fetch { rs: self.resource_spans, d: &self.d, plan }
    }
}

impl Prefilter {
    /// Evaluates the prefilter against a whole trace. This is the reference
    /// semantics of each variant:
    ///
    /// - `AttrEq` holds when some span has an attribute `key` in `scope` whose
    ///   value has the literal's type and equals it, or is an array containing
    ///   it. `Unscoped` checks span and resource attributes; `Event`, `Link`
    ///   and `Instrumentation` check the span's events, links and scope.
    /// - `SpanDuration` compares `end - start` as a signed 64-bit number.
    /// - `Or(vec![])` never holds.
    pub fn holds_for(&self, trace: &TraceView<'_>) -> bool {
        prefilter::holds(self, trace)
    }
}

/// Identifies a span inside the `ResourceSpans` slice of a `TraceView`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SpanRef {
    pub resource: usize,
    pub scope: usize,
    pub span: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MatchedSpan {
    pub span: SpanRef,
    /// The attributes Tempo returns for this span: those named in the query's
    /// conditions and in `select(...)`.
    pub attributes: Vec<KeyValue>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SpanSet {
    /// At most `spans_per_spanset` spans.
    pub spans: Vec<MatchedSpan>,
    /// The number of spans in the spanset before the `spss` limit.
    pub matched: u32,
    /// Spanset-level attributes, such as aggregate results and `by(...)` values.
    pub attributes: Vec<KeyValue>,
}

/// Accumulates a metrics query over many traces. Partial states from different
/// nodes merge, so each node evaluates its own traces and the coordinator merges.
pub struct MetricsEvaluator {
    query: Query,
    state: metrics::PartialState,
}

impl MetricsEvaluator {
    pub fn observe(&mut self, trace: &TraceView<'_>) {
        if self.query.prefilter == Prefilter::Or(vec![]) {
            return;
        }
        self.state.observe(&self.query, trace);
    }

    pub fn into_partial(self) -> MetricsPartial {
        MetricsPartial { state: self.state }
    }

    /// The span start times this evaluator counts, `[start, end)`: the
    /// requested range rounded out to the step, as Tempo aligns it. A scan
    /// that feeds the evaluator covers this window, not the requested one.
    pub fn window(&self) -> (u64, u64) {
        (self.state.range.start, self.state.range.end)
    }
}

/// A mergeable, serializable intermediate metrics state.
#[derive(Debug, Clone)]
pub struct MetricsPartial {
    state: metrics::PartialState,
}

impl MetricsPartial {
    /// Adds another partial of the same query and range; partials of
    /// different ranges or kinds are refused.
    pub fn merge(&mut self, other: MetricsPartial) -> Result<(), String> {
        self.state.merge(other.state)
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        self.state.to_bytes()
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<MetricsPartial, ParseError> {
        Ok(MetricsPartial {
            state: metrics::PartialState::from_bytes(bytes)?,
        })
    }

    /// Applies second-stage functions (such as `topk`) and returns the series,
    /// sorted by their Prometheus label text as Tempo sorts them.
    pub fn finish(self, query: &Query) -> Vec<Series> {
        self.state.finish(&query.root)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Series {
    pub labels: Vec<(String, Literal)>,
    /// `(timestamp in milliseconds, value)` per step.
    pub samples: Vec<(i64, f64)>,
}

impl Series {
    /// Tempo's `promLabels` text: the labels in Prometheus form, sorted, with
    /// `<nil>` and `<empty>` for nil and empty values.
    pub fn prom_labels(&self) -> String {
        metrics::prom_key(&self.labels)
    }
}
