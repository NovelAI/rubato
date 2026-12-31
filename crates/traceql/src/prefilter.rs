//! Derivation of the conservative trace-level prefilter, and its reference
//! evaluation against a whole trace.

use opentelemetry_proto::tonic::common::v1::any_value::Value as AV;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue};

use crate::ast::*;
use crate::fetch::{Level, Plan};
use crate::trace::resource_attrs;
use crate::{AttrScope, Literal, Prefilter, SpanKind, StatusCode, TraceView};

pub(crate) fn derive(root: &RootExpr, plans: &[&Plan]) -> Prefilter {
    let mut cx = Cx {
        plans,
        non_span_names: Vec::new(),
        unscoped_names: Vec::new(),
    };
    collect_names(&root.pipeline, &mut cx);
    simplify(cx.pipeline(&root.pipeline))
}

/// Collects the names that make a lookup fall through in Tempo. An unscoped
/// lookup can fall through to attributes of event, link or instrumentation
/// scope and to the span intrinsics the query reads, including the nested-set
/// intrinsics a structural operator reads, so unscoped equality on such a
/// name yields no prefilter. An intrinsic lookup can fall through to an
/// unscoped attribute of its name the query also reads, so a comparison of
/// that intrinsic yields none either.
fn collect_names(p: &[PipelineElem], out: &mut Cx<'_>) {
    fn field(e: &FieldExpr, out: &mut Cx<'_>) {
        let mut attrs = Vec::new();
        e.attrs(&mut attrs);
        for a in attrs {
            if matches!(a.scope, Scope::Event | Scope::Link | Scope::Instrumentation) {
                out.non_span_names.push(a.name.clone());
            }
            if a.intrinsic != Intrinsic::None {
                out.non_span_names.push(a.intrinsic.as_str().to_string());
            } else if a.scope == Scope::None {
                out.unscoped_names.push(a.name.clone());
            }
        }
    }
    fn spanset(s: &SpansetExpr, out: &mut Cx<'_>) {
        match s {
            SpansetExpr::Filter(e) => field(e, out),
            SpansetExpr::Op { op, lhs, rhs } => {
                if !matches!(op, SpansetOp::And | SpansetOp::Union) {
                    for i in [Intrinsic::NestedSetLeft, Intrinsic::NestedSetRight, Intrinsic::NestedSetParent] {
                        out.non_span_names.push(i.as_str().to_string());
                    }
                }
                spanset(lhs, out);
                spanset(rhs, out);
            }
            SpansetExpr::Pipeline(p) => collect_names(p, out),
        }
    }
    for e in p {
        match e {
            PipelineElem::Spanset(s) => spanset(s, out),
            PipelineElem::GroupBy(e) => field(e, out),
            // An aggregate in a scalar filter reads attributes too.
            PipelineElem::Aggregate(Aggregate { expr: Some(e), .. })
            | PipelineElem::ScalarFilter {
                agg: Aggregate { expr: Some(e), .. },
                ..
            } => field(e, out),
            _ => {}
        }
    }
}

struct Cx<'p> {
    /// The first-pass fetch plans, which decide what the engine sees.
    plans: &'p [&'p Plan],
    non_span_names: Vec<String>,
    unscoped_names: Vec<String>,
}

fn false_() -> Prefilter {
    Prefilter::Or(Vec::new())
}

impl Cx<'_> {
    fn pipeline(&self, p: &[PipelineElem]) -> Prefilter {
        let parts: Vec<Prefilter> = p
            .iter()
            .map(|e| match e {
                PipelineElem::Spanset(s) => self.spanset(s),
                _ => Prefilter::True,
            })
            .collect();
        Prefilter::And(parts)
    }

    fn spanset(&self, s: &SpansetExpr) -> Prefilter {
        match s {
            SpansetExpr::Filter(e) => self.field(e),
            SpansetExpr::Pipeline(p) => self.pipeline(p),
            SpansetExpr::Op { op, lhs, rhs } => {
                let (l, r) = (self.spanset(lhs), self.spanset(rhs));
                match op {
                    SpansetOp::Union => Prefilter::Or(vec![l, r]),
                    // && and every structural operator need both sides to be non-empty
                    _ => Prefilter::And(vec![l, r]),
                }
            }
        }
    }

    fn field(&self, e: &FieldExpr) -> Prefilter {
        match e {
            FieldExpr::Static(Static::Bool(true)) => Prefilter::True,
            FieldExpr::Static(_) => false_(),
            FieldExpr::Binary {
                op: Op::And,
                lhs,
                rhs,
                ..
            } => Prefilter::And(vec![self.field(lhs), self.field(rhs)]),
            FieldExpr::Binary {
                op: Op::Or,
                lhs,
                rhs,
                ..
            } => Prefilter::Or(vec![self.field(lhs), self.field(rhs)]),
            FieldExpr::Binary { op, lhs, rhs, .. } => {
                // A literal on the left yields none: Tempo's metrics fetch
                // layer, which the engine follows, does not flip the operator,
                // while search evaluates it flipped.
                let (FieldExpr::Attr(attr), FieldExpr::Static(lit)) = (lhs.as_ref(), rhs.as_ref()) else {
                    return Prefilter::True;
                };
                self.comparison(attr, lit, *op)
            }
            _ => Prefilter::True,
        }
    }

    fn comparison(&self, a: &Attr, lit: &Static, op: Op) -> Prefilter {
        if a.parent || (a.intrinsic != Intrinsic::None && self.unscoped_names.iter().any(|n| n == a.intrinsic.as_str())) {
            return Prefilter::True;
        }
        match a.intrinsic {
            Intrinsic::Duration => {
                let v = match lit {
                    Static::Duration(d) | Static::Int(d) => *d,
                    _ => return Prefilter::True,
                };
                let (min, max) = match op {
                    Op::Equal => (Some(v), Some(v)),
                    Op::Greater => (Some(v.saturating_add(1)), None),
                    Op::GreaterEqual => (Some(v), None),
                    Op::Less => (None, Some(v.saturating_sub(1))),
                    Op::LessEqual => (None, Some(v)),
                    _ => return Prefilter::True,
                };
                if max.is_some_and(|m| m < 0) {
                    // a negative upper bound can only match malformed spans
                    return Prefilter::True;
                }
                let min_ns = min.map(|m| m.max(0) as u64).filter(|m| *m > 0);
                let max_ns = max.map(|m| m as u64);
                if min_ns.is_none() && max_ns.is_none() {
                    return Prefilter::True;
                }
                return Prefilter::SpanDuration { min_ns, max_ns };
            }
            Intrinsic::Name if op == Op::Equal => {
                if let Static::Str(s) = lit {
                    return Prefilter::SpanName(s.clone());
                }
                return Prefilter::True;
            }
            Intrinsic::Status if op == Op::Equal => {
                if let Static::Status(s) = lit {
                    return Prefilter::Status(match s {
                        0 => StatusCode::Error,
                        1 => StatusCode::Ok,
                        _ => StatusCode::Unset,
                    });
                }
                return Prefilter::True;
            }
            Intrinsic::Kind if op == Op::Equal => {
                if let Static::Kind(k) = lit {
                    return Prefilter::Kind(match k {
                        0 => SpanKind::Unspecified,
                        1 => SpanKind::Internal,
                        2 => SpanKind::Client,
                        3 => SpanKind::Server,
                        4 => SpanKind::Producer,
                        _ => SpanKind::Consumer,
                    });
                }
                return Prefilter::True;
            }
            Intrinsic::None => {}
            _ => return Prefilter::True,
        }
        if op != Op::Equal {
            return Prefilter::True;
        }
        let scope = match a.scope {
            Scope::Span => AttrScope::Span,
            Scope::Resource => AttrScope::Resource,
            Scope::Event => AttrScope::Event,
            Scope::Link => AttrScope::Link,
            Scope::Instrumentation => AttrScope::Instrumentation,
            Scope::None => {
                if self.non_span_names.contains(&a.name) {
                    return Prefilter::True;
                }
                AttrScope::Unscoped
            }
        };
        // The engine compares ints and floats by value, so an int literal also
        // matches a double attribute that a plan lets through at a level the
        // scope reads, and the reverse. An unscoped name reaches the event,
        // link and instrumentation levels only if the query reads it there,
        // and such names have already given up above.
        let other = match lit {
            Static::Int(_) => Some(SType::Float),
            Static::Float(_) => Some(SType::Int),
            _ => None,
        };
        let reads = |p: &Plan, t: SType| {
            let levels: &[&Level] = match scope {
                AttrScope::Span => &[&p.span],
                AttrScope::Resource => &[&p.resource],
                AttrScope::Unscoped => &[&p.span, &p.resource],
                AttrScope::Event => &[&p.event],
                AttrScope::Link => &[&p.link],
                AttrScope::Instrumentation => &[&p.instr],
            };
            levels.iter().any(|lv| lv.generic.reads(t))
        };
        if let Some(t) = other
            && self.plans.iter().any(|p| reads(p, t))
        {
            return Prefilter::True;
        }
        let value = match lit {
            Static::Str(s) => Literal::Str(s.clone()),
            Static::Int(i) => Literal::Int(*i),
            Static::Float(f) => Literal::Float(*f),
            Static::Bool(b) => Literal::Bool(*b),
            _ => return Prefilter::True,
        };
        Prefilter::AttrEq {
            scope,
            key: a.name.clone(),
            value,
        }
    }
}

/// Flattens nested And/Or nodes and removes trivial members.
pub(crate) fn simplify(p: Prefilter) -> Prefilter {
    match p {
        Prefilter::And(parts) => {
            let mut out = Vec::new();
            for part in parts.into_iter().map(simplify) {
                match part {
                    Prefilter::True => {}
                    Prefilter::Or(v) if v.is_empty() => return false_(),
                    Prefilter::And(v) => out.extend(v),
                    other => {
                        if !out.contains(&other) {
                            out.push(other)
                        }
                    }
                }
            }
            match out.len() {
                0 => Prefilter::True,
                1 => out.pop().unwrap(),
                _ => Prefilter::And(out),
            }
        }
        Prefilter::Or(parts) => {
            let mut out = Vec::new();
            for part in parts.into_iter().map(simplify) {
                match part {
                    Prefilter::True => return Prefilter::True,
                    Prefilter::Or(v) => out.extend(v),
                    other => {
                        if !out.contains(&other) {
                            out.push(other)
                        }
                    }
                }
            }
            match out.len() {
                0 => false_(),
                1 => out.pop().unwrap(),
                _ => Prefilter::Or(out),
            }
        }
        other => other,
    }
}

fn value_matches(v: &AnyValue, lit: &Literal) -> bool {
    match (v.value.as_ref(), lit) {
        (Some(AV::StringValue(s)), Literal::Str(l)) => s == l,
        (Some(AV::IntValue(i)), Literal::Int(l)) => i == l,
        (Some(AV::DoubleValue(f)), Literal::Float(l)) => f == l,
        (Some(AV::BoolValue(b)), Literal::Bool(l)) => b == l,
        (Some(AV::ArrayValue(a)), lit) => a.values.iter().any(|e| value_matches(e, lit)),
        _ => false,
    }
}

fn attrs_match(attrs: &[KeyValue], key: &str, lit: &Literal) -> bool {
    attrs
        .iter()
        .any(|kv| kv.key == key && kv.value.as_ref().is_some_and(|v| value_matches(v, lit)))
}

pub(crate) fn holds(p: &Prefilter, t: &TraceView<'_>) -> bool {
    match p {
        Prefilter::True => true,
        Prefilter::And(v) => v.iter().all(|p| holds(p, t)),
        Prefilter::Or(v) => v.iter().any(|p| holds(p, t)),
        _ => t.d.spans.iter().any(|rec| {
            let s = rec.span;
            let rs = &t.resource_spans[rec.rs as usize];
            match p {
                Prefilter::SpanName(n) => s.name == *n,
                Prefilter::Status(st) => {
                    let code = s.status.as_ref().map(|x| x.code).unwrap_or(0);
                    matches!(
                        (st, code),
                        (StatusCode::Unset, 0) | (StatusCode::Ok, 1) | (StatusCode::Error, 2)
                    )
                }
                Prefilter::Kind(k) => *k as i32 == s.kind,
                Prefilter::SpanDuration { min_ns, max_ns } => {
                    let d = s.end_time_unix_nano.wrapping_sub(s.start_time_unix_nano) as i64;
                    min_ns.is_none_or(|m| d >= m as i64) && max_ns.is_none_or(|m| d <= m as i64)
                }
                Prefilter::AttrEq { scope, key, value } => match scope {
                    AttrScope::Span => attrs_match(&s.attributes, key, value),
                    AttrScope::Resource => attrs_match(resource_attrs(rs), key, value),
                    AttrScope::Unscoped => {
                        attrs_match(&s.attributes, key, value)
                            || attrs_match(resource_attrs(rs), key, value)
                    }
                    AttrScope::Event => s
                        .events
                        .iter()
                        .any(|e| attrs_match(&e.attributes, key, value)),
                    AttrScope::Link => s
                        .links
                        .iter()
                        .any(|l| attrs_match(&l.attributes, key, value)),
                    AttrScope::Instrumentation => {
                        let sc = rs.scope_spans[rec.ss as usize].scope.as_ref();
                        sc.is_some_and(|sc| attrs_match(&sc.attributes, key, value))
                    }
                },
                _ => unreachable!(),
            }
        }),
    }
}
