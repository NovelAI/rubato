//! The TraceQL engine: pipeline evaluation over the spans that the fetch
//! emulation selected. Ports `ast_execute.go` and the structural operators of
//! `vparquet4/block_traceql.go`.

use std::collections::HashMap;

use crate::ast::*;
use crate::fetch::Fetch;
use crate::value::{self, EvalError, OwnedVal, Val};

/// A spanset during evaluation. Spans are indexes into the trace's span table.
#[derive(Debug, Clone, Default)]
pub(crate) struct SS {
    pub spans: Vec<u32>,
    pub scalar: Option<OwnedVal>,
    pub attrs: Vec<(String, OwnedVal)>,
}

impl SS {
    fn with_spans(&self, spans: Vec<u32>) -> SS {
        SS {
            spans,
            scalar: self.scalar.clone(),
            attrs: self.attrs.clone(),
        }
    }
}

pub(crate) fn eval_static(e: &FieldExpr) -> Result<Val<'_>, EvalError> {
    eval_with(e, &|_| Val::Nil)
}

/// Evaluates a field expression with the given attribute lookup.
pub(crate) fn eval_with<'x, L: Fn(&'x Attr) -> Val<'x>>(
    e: &'x FieldExpr,
    look: &L,
) -> Result<Val<'x>, EvalError> {
    match e {
        FieldExpr::Static(s) => Ok(s.as_val()),
        FieldExpr::Attr(a) => Ok(look(a)),
        FieldExpr::Unary { op, expr } => value::unary(*op, eval_with(expr, look)?),
        FieldExpr::Binary {
            op,
            lhs,
            rhs,
            regex,
        } => {
            let l = eval_with(lhs, look)?;
            if let Val::Bool(b) = l {
                if *op == Op::And && !b {
                    return Ok(Val::Bool(false));
                }
                if *op == Op::Or && b {
                    return Ok(Val::Bool(true));
                }
            }
            let r = eval_with(rhs, look)?;
            value::binary(*op, l, r, regex.as_ref())
        }
    }
}

/// Pipeline evaluation over the spans and values this fetch emulation passes.
impl<'t, 'a> Fetch<'t, 'a> {
    pub(crate) fn field<'x>(&'x self, e: &'x FieldExpr, span: u32) -> Result<Val<'x>, EvalError>
    where
        't: 'x,
    {
        eval_with(e, &|a: &'x Attr| self.lookup(span as usize, a).val())
    }

    /// The spansets the pipeline yields from the fetch layer's candidates;
    /// none when there are no candidates or evaluation fails.
    pub(crate) fn run(&self, pipeline: &[PipelineElem]) -> Vec<SS> {
        let spans = self.candidates();
        if spans.is_empty() {
            return Vec::new();
        }
        self.pipeline(pipeline, vec![SS { spans, ..Default::default() }]).unwrap_or_default()
    }

    pub(crate) fn pipeline(
        &self,
        elems: &[PipelineElem],
        input: Vec<SS>,
    ) -> Result<Vec<SS>, EvalError> {
        let mut cur = input;
        for e in elems {
            cur = self.elem(e, cur)?;
            if cur.is_empty() {
                return Ok(cur);
            }
        }
        Ok(cur)
    }

    fn elem(&self, e: &PipelineElem, input: Vec<SS>) -> Result<Vec<SS>, EvalError> {
        match e {
            PipelineElem::Spanset(s) => self.spanset(s, input),
            PipelineElem::ScalarFilter { op, agg, value } => {
                let out = self.aggregate(agg, input)?;
                let rv = value.as_val();
                Ok(out
                    .into_iter()
                    .filter(|ss| {
                        ss.scalar
                            .as_ref()
                            .is_some_and(|s| value::scalar_bin_op(*op, &s.as_val(), &rv))
                    })
                    .collect())
            }
            PipelineElem::GroupBy(expr) => {
                let name = format!("by({expr})");
                let mut out = Vec::new();
                for ss in input {
                    let mut groups: Vec<(OwnedVal, Vec<u32>)> = Vec::new();
                    let mut index: HashMap<GroupKey, usize> = HashMap::new();
                    for &sp in &ss.spans {
                        let v = self.field(expr, sp)?;
                        let k = GroupKey::of(&v);
                        match index.get(&k) {
                            Some(&g) => groups[g].1.push(sp),
                            None => {
                                index.insert(k, groups.len());
                                groups.push((v.to_static(), vec![sp]));
                            }
                        }
                    }
                    for (v, spans) in groups {
                        let mut attrs = ss.attrs.clone();
                        attrs.push((name.clone(), v));
                        out.push(SS {
                            spans,
                            scalar: None,
                            attrs,
                        });
                    }
                }
                Ok(out)
            }
            PipelineElem::Coalesce => {
                let spans = input.into_iter().flat_map(|ss| ss.spans).collect();
                Ok(vec![SS {
                    spans,
                    scalar: None,
                    attrs: Vec::new(),
                }])
            }
            PipelineElem::Select(_) => Ok(input),
            PipelineElem::Aggregate(_) => Err(EvalError("aggregate not supported here".into())),
        }
    }

    fn aggregate(&self, a: &Aggregate, input: Vec<SS>) -> Result<Vec<SS>, EvalError> {
        let name = a.to_string();
        let mut out = Vec::new();
        for ss in input {
            let result = match a.op {
                AggOp::Count => Some(OwnedVal::Static(Static::Int(ss.spans.len() as i64))),
                op => {
                    let e = a.expr.as_ref().expect("validated");
                    let mut acc: Option<OwnedVal> = None;
                    let mut count = 0usize;
                    for &sp in &ss.spans {
                        let v = self.field(e, sp)?;
                        if v.is_nil() {
                            continue;
                        }
                        count += 1;
                        acc = Some(match (op, acc) {
                            (_, None) => v.to_static(),
                            (AggOp::Sum | AggOp::Avg, Some(cur)) => sum_into(cur, &v),
                            (AggOp::Max, Some(cur)) => {
                                if v.compare(&cur.as_val()) == std::cmp::Ordering::Greater {
                                    v.to_static()
                                } else {
                                    cur
                                }
                            }
                            (AggOp::Min, Some(cur)) => {
                                if v.compare(&cur.as_val()) == std::cmp::Ordering::Less {
                                    v.to_static()
                                } else {
                                    cur
                                }
                            }
                            (AggOp::Count, Some(cur)) => cur,
                        });
                    }
                    match (op, acc) {
                        (_, None) => None,
                        (AggOp::Avg, Some(sum)) => Some(divide_by(sum, count as f64)),
                        (_, Some(v)) => Some(v),
                    }
                }
            };
            let Some(result) = result else {
                continue;
            };
            let mut cpy = ss;
            cpy.attrs.push((name.clone(), result.clone()));
            cpy.scalar = Some(result);
            out.push(cpy);
        }
        Ok(out)
    }

    fn spanset(&self, s: &SpansetExpr, input: Vec<SS>) -> Result<Vec<SS>, EvalError> {
        match s {
            SpansetExpr::Filter(e) => {
                let mut out = Vec::with_capacity(input.len());
                for ss in input {
                    let mut keep = Vec::new();
                    for &sp in &ss.spans {
                        if let Val::Bool(true) = self.field(e, sp)? {
                            keep.push(sp);
                        }
                    }
                    if keep.is_empty() {
                        continue;
                    }
                    if keep.len() == ss.spans.len() {
                        out.push(ss);
                    } else {
                        out.push(ss.with_spans(keep));
                    }
                }
                Ok(out)
            }
            SpansetExpr::Pipeline(p) => self.pipeline(p, input),
            SpansetExpr::Op { op, lhs, rhs } => {
                let mut out = Vec::new();
                for ss in input {
                    let l = self.spanset(lhs, vec![ss.clone()])?;
                    let r = self.spanset(rhs, vec![ss.clone()])?;
                    match op {
                        SpansetOp::And => {
                            if !l.is_empty() && !r.is_empty() {
                                out.push(ss.with_spans(unique_spans(&l, &r)));
                            }
                        }
                        SpansetOp::Union => {
                            let spans = unique_spans(&l, &r);
                            if !spans.is_empty() {
                                out.push(ss.with_spans(spans));
                            }
                        }
                        _ => {
                            if l.is_empty() || r.is_empty() {
                                continue;
                            }
                            if l.len() > 1 || r.len() > 1 {
                                return Err(EvalError(
                                    "spanset operators are not supported for multiple spansets per trace. consider using coalesce()"
                                        .into(),
                                ));
                            }
                            let spans = self.structural(*op, &l[0].spans, &r[0].spans);
                            if !spans.is_empty() {
                                out.push(ss.with_spans(spans));
                            }
                        }
                    }
                }
                Ok(out)
            }
        }
    }

    fn structural(&self, op: SpansetOp, lhs: &[u32], rhs: &[u32]) -> Vec<u32> {
        let n = self.d.nested();
        let desc = |a: u32, b: u32| descends(n, a, b);
        // c is a child of p
        let child = |p: u32, c: u32| {
            let (p, c) = (n[p as usize], n[c as usize]);
            c.parent != 0 && p.left == c.parent
        };
        let sibling = |a: u32, b: u32| {
            let (na, nb) = (n[a as usize], n[b as usize]);
            na.parent != 0 && na.parent == nb.parent && a != b
        };
        use SpansetOp::*;
        let rhs_filter = |pred: &dyn Fn(u32, u32) -> bool, negate: bool| -> Vec<u32> {
            rhs.iter()
                .copied()
                .filter(|&r| lhs.iter().any(|&l| pred(l, r)) != negate)
                .collect()
        };
        let union = |pred: &dyn Fn(u32, u32) -> bool| -> Vec<u32> {
            // pred(l, r) relates an lhs span to an rhs span; both sides of a match are returned
            let mut keep = vec![false; n.len()];
            for &l in lhs {
                for &r in rhs {
                    if pred(l, r) {
                        keep[l as usize] = true;
                        keep[r as usize] = true;
                    }
                }
            }
            (0..n.len() as u32).filter(|i| keep[*i as usize]).collect()
        };
        match op {
            Descendant => rhs_filter(&|l, r| desc(r, l), false),
            NotDescendant => rhs_filter(&|l, r| desc(r, l), true),
            Ancestor => rhs_filter(&|l, r| desc(l, r), false),
            NotAncestor => rhs_filter(&|l, r| desc(l, r), true),
            Child => rhs_filter(&|l, r| child(l, r), false),
            NotChild => rhs_filter(&|l, r| child(l, r), true),
            Parent => rhs_filter(&|l, r| child(r, l), false),
            NotParent => rhs_filter(&|l, r| child(r, l), true),
            Sibling => rhs_filter(&|l, r| sibling(l, r), false),
            NotSibling => rhs_filter(&|l, r| sibling(l, r), true),
            UnionDescendant => descendant_of_union(n, lhs, rhs, false),
            UnionAncestor => descendant_of_union(n, lhs, rhs, true),
            UnionChild => union(&|l, r| child(l, r)),
            UnionParent => union(&|l, r| child(r, l)),
            UnionSibling => union(&|l, r| sibling(l, r)),
            And | Union => unreachable!(),
        }
    }
}

/// A literal port of Tempo's `descendantOfUnion` (vparquet4). Its merge walk
/// does not find every pair: a right-side span is only tested against the
/// left-side span that is current when the walk reaches it. Results follow
/// Tempo, including that behaviour.
fn descendant_of_union(
    n: &[crate::trace::Nested],
    lhs: &[u32],
    rhs: &[u32],
    invert: bool,
) -> Vec<u32> {
    let mut lhs = lhs.to_vec();
    let mut rhs = rhs.to_vec();
    lhs.sort_by_key(|&s| n[s as usize].left);
    rhs.sort_by_key(|&s| n[s as usize].left);
    if invert {
        std::mem::swap(&mut lhs, &mut rhs);
    }
    let is_after = |a: u32, b: u32| n[b as usize].left > n[a as usize].right;
    let is_match = |a: u32, d: u32| descends(n, d, a);
    let mut out: Vec<u32> = Vec::new();
    let add = |s: u32, out: &mut Vec<u32>| {
        if !out.contains(&s) {
            out.push(s);
        }
    };
    let (mut lidx, mut ridx) = (0usize, 0usize);
    while lidx < lhs.len() && ridx < rhs.len() {
        let mut l_span = lhs[lidx];
        let mut r_span = rhs[ridx];
        while ridx < rhs.len() {
            r_span = rhs[ridx];
            if is_match(l_span, r_span) {
                add(r_span, &mut out);
            }
            if ridx + 1 < rhs.len() && is_after(r_span, rhs[ridx + 1]) {
                ridx += 1;
                break;
            }
            ridx += 1;
        }
        while lidx < lhs.len() {
            l_span = lhs[lidx];
            if is_after(r_span, l_span) {
                break;
            }
            if is_match(l_span, r_span) {
                add(l_span, &mut out);
                if ridx < rhs.len() && is_match(l_span, rhs[ridx]) {
                    break;
                }
            }
            lidx += 1;
        }
    }
    out
}

/// Whether span `a` is a descendant of span `b`. A span outside the tree
/// has all zeros, so it is neither.
fn descends(n: &[crate::trace::Nested], a: u32, b: u32) -> bool {
    let (a, b) = (n[a as usize], n[b as usize]);
    a.left > b.left && a.right < b.right
}

/// Tempo's `uniqueSpans`: the smaller side first, then new spans of the larger side.
fn unique_spans(a: &[SS], b: &[SS]) -> Vec<u32> {
    let ca: usize = a.iter().map(|s| s.spans.len()).sum();
    let cb: usize = b.iter().map(|s| s.spans.len()).sum();
    let (small, large) = if ca < cb { (a, b) } else { (b, a) };
    let mut out: Vec<u32> = Vec::with_capacity(ca + cb);
    for s in small {
        for &sp in &s.spans {
            if !out.contains(&sp) {
                out.push(sp);
            }
        }
    }
    let n_small = out.len();
    for s in large {
        for &sp in &s.spans {
            if !out[..n_small].contains(&sp) {
                out.push(sp);
            }
        }
    }
    out
}

fn sum_into(cur: OwnedVal, v: &Val<'_>) -> OwnedVal {
    match (&cur, v) {
        (OwnedVal::Static(Static::Int(a)), Val::Int(b)) => {
            OwnedVal::Static(Static::Int(a.wrapping_add(*b)))
        }
        (OwnedVal::Static(Static::Duration(a)), Val::Duration(b)) => {
            OwnedVal::Static(Static::Duration(a.wrapping_add(*b)))
        }
        (OwnedVal::Static(Static::Float(a)), Val::Float(b)) => {
            OwnedVal::Static(Static::Float(a + b))
        }
        // Tempo skips an operand whose type differs from the running sum;
        // an attribute that is an integer on some spans and a double on
        // others is summed as a double instead.
        (OwnedVal::Static(Static::Int(a)), Val::Float(b)) => {
            OwnedVal::Static(Static::Float(*a as f64 + b))
        }
        (OwnedVal::Static(Static::Float(a)), Val::Int(b)) => {
            OwnedVal::Static(Static::Float(a + *b as f64))
        }
        _ => cur,
    }
}

fn divide_by(v: OwnedVal, f: f64) -> OwnedVal {
    match v {
        OwnedVal::Static(Static::Int(i)) => OwnedVal::Static(Static::Float(i as f64 / f)),
        OwnedVal::Static(Static::Duration(d)) => OwnedVal::Static(Static::Duration(d / (f as i64))),
        OwnedVal::Static(Static::Float(x)) => OwnedVal::Static(Static::Float(x / f)),
        other => other,
    }
}

/// Tempo's `Static.MapKey`, used to group spans by value.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum GroupKey {
    Nil,
    Scalar(SType, u64),
    Str(String),
    Arr(SType, String),
}

impl GroupKey {
    pub(crate) fn of(v: &Val<'_>) -> GroupKey {
        match v {
            Val::Nil => GroupKey::Nil,
            Val::Str(s) => GroupKey::Str(s.to_string()),
            Val::Array(a) => GroupKey::Arr(a.ty, v.encode()),
            Val::Int(i) | Val::Duration(i) | Val::Status(i) | Val::Kind(i) => {
                GroupKey::Scalar(v.stype(), *i as u64)
            }
            Val::Float(f) => GroupKey::Scalar(SType::Float, f.to_bits()),
            Val::Bool(b) => GroupKey::Scalar(SType::Boolean, *b as u64),
        }
    }
}
