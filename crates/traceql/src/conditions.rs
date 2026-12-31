//! Port of Tempo's condition extraction (`ast_conditions.go`, the
//! `extractConditions` methods in `ast.go` and `ast_metrics.go`). The
//! conditions drive the fetch emulation: they decide which spans the engine
//! sees and which attribute values are visible to it.

use crate::ast::*;

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Cond {
    pub attr: Attr,
    /// `None` is Tempo's `OpNone`: fetch the column without filtering.
    pub op: Option<Op>,
    pub operand: Option<Static>,
}

impl Cond {
    /// Fetches the column of `attr` without filtering it.
    pub(crate) fn fetch(attr: Attr) -> Cond {
        Cond { attr, op: None, operand: None }
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct FetchReq {
    pub conds: Vec<Cond>,
    pub all: bool,
    pub second: Vec<Cond>,
    pub select_all: bool,
    /// False when Tempo's metrics `optimize` removes the second pass, so the
    /// engine does not evaluate the pipeline at all.
    pub engine: bool,
}

impl FetchReq {
    fn push(&mut self, attr: &Attr, op: Option<Op>, operand: Option<Static>) {
        self.conds.push(Cond {
            attr: attr.clone(),
            op,
            operand,
        });
    }

    pub(crate) fn has_attribute(&self, a: &Attr) -> bool {
        self.conds
            .iter()
            .chain(self.second.iter())
            .any(|c| c.attr == *a)
    }

    fn second_has_attribute(&self, a: &Attr) -> bool {
        self.second.iter().any(|c| c.attr == *a)
    }

    fn has_unfiltered_attribute(&self, a: &Attr) -> bool {
        self.conds
            .iter()
            .chain(self.second.iter())
            .any(|c| c.attr == *a && c.op.is_none())
    }
}

pub(crate) fn search_request(root: &RootExpr) -> FetchReq {
    let mut req = FetchReq { all: true, engine: true, ..Default::default() };
    extract_pipeline(&root.pipeline, &mut req);
    if let Some(m) = &root.metrics {
        extract_metrics(m, &mut req);
    }
    req
}

pub(crate) fn metrics_request(root: &RootExpr) -> FetchReq {
    let mut req = search_request(root);
    let start = Attr::intrinsic(Intrinsic::SpanStartTime);
    if !req.has_attribute(&start) {
        req.second.push(Cond::fetch(start));
    }
    optimize(&mut req);
    req
}

fn optimize(req: &mut FetchReq) {
    if !req.all || req.select_all {
        return;
    }
    if req
        .conds
        .iter()
        .any(|c| c.attr.scope == Scope::None && c.attr.intrinsic == Intrinsic::None)
    {
        return;
    }
    for (i, c) in req.conds.iter().enumerate() {
        if req.conds[..i].iter().any(|d| d.attr == c.attr) {
            return;
        }
    }
    if !req.second.is_empty() {
        if !all_intrinsics(&req.second) {
            return;
        }
        let second = std::mem::take(&mut req.second);
        req.conds.extend(second);
    }
    if req.conds.len() == 1 {
        req.engine = false;
        return;
    }
    if !req.conds.is_empty() && all_intrinsics(&req.conds) {
        req.engine = false;
    }
}

fn all_intrinsics(conds: &[Cond]) -> bool {
    conds.iter().all(|c| {
        c.attr.intrinsic != Intrinsic::None
            || (c.attr.scope == Scope::Resource && c.attr.name == "service.name")
    })
}

fn extract_pipeline(p: &[PipelineElem], req: &mut FetchReq) {
    let mut force_second = false;
    for e in p {
        if force_second {
            let mut req2 = FetchReq::default();
            extract_elem(e, &mut req2);
            for c in req2.conds.into_iter().chain(req2.second) {
                if !req.has_unfiltered_attribute(&c.attr) {
                    req.second.push(c);
                }
            }
        } else {
            extract_elem(e, req);
        }
        if matches!(e, PipelineElem::Select(_)) {
            force_second = true;
        }
    }
}

fn extract_elem(e: &PipelineElem, req: &mut FetchReq) {
    match e {
        PipelineElem::Spanset(s) => extract_spanset(s, req),
        PipelineElem::ScalarFilter { agg, .. } => extract_aggregate(agg, req),
        PipelineElem::GroupBy(f) => {
            extract_field(f, req);
            req.all = false;
        }
        PipelineElem::Coalesce => {}
        PipelineElem::Select(attrs) => {
            for a in attrs {
                req.second.push(Cond::fetch(a.clone()));
            }
        }
        PipelineElem::Aggregate(a) => extract_aggregate(a, req),
    }
}

fn extract_aggregate(a: &Aggregate, req: &mut FetchReq) {
    req.all = false;
    if let Some(e) = &a.expr {
        extract_field(e, req);
    }
}

fn extract_spanset(s: &SpansetExpr, req: &mut FetchReq) {
    match s {
        SpansetExpr::Filter(f) => {
            extract_field(f, req);
            if let FieldExpr::Static(st) = f {
                if *st != Static::Bool(true) {
                    return;
                }
                if req
                    .conds
                    .iter()
                    .any(|c| c.attr.intrinsic != Intrinsic::None && c.op.is_none())
                {
                    return;
                }
                req.push(&Attr::intrinsic(Intrinsic::SpanStartTime), None, None);
            }
        }
        SpansetExpr::Op { op, lhs, rhs } => {
            use SpansetOp::*;
            let structural = match op {
                Descendant | Ancestor | NotDescendant | NotAncestor | UnionDescendant
                | UnionAncestor => Some(Intrinsic::StructuralDescendant),
                Child | Parent | NotChild | NotParent | UnionChild | UnionParent => {
                    Some(Intrinsic::StructuralChild)
                }
                Sibling | NotSibling | UnionSibling => Some(Intrinsic::StructuralSibling),
                And | Union => None,
            };
            if let Some(i) = structural {
                req.push(&Attr::intrinsic(i), None, None);
            }
            extract_spanset(lhs, req);
            extract_spanset(rhs, req);
            req.all = false;
        }
        SpansetExpr::Pipeline(p) => extract_pipeline(p, req),
    }
}

pub(crate) fn extract_field(f: &FieldExpr, req: &mut FetchReq) {
    match f {
        FieldExpr::Static(_) => {}
        FieldExpr::Attr(a) => req.push(a, None, None),
        FieldExpr::Unary { expr, .. } => extract_field(expr, req),
        FieldExpr::Binary { op, lhs, rhs, .. } => match (lhs.as_ref(), rhs.as_ref()) {
            (FieldExpr::Attr(a), FieldExpr::Static(s))
            | (FieldExpr::Static(s), FieldExpr::Attr(a)) => {
                // Tempo does not flip the operator when the static is on the left
                let fetch_all = (*s == Static::Nil && *op == Op::NotEqual)
                    || !op.is_boolean()
                    || (matches!(s, Static::Bool(_)) && matches!(op, Op::Or | Op::And));
                if fetch_all {
                    req.push(a, None, None);
                } else {
                    req.push(a, Some(*op), Some(s.clone()));
                }
            }
            (FieldExpr::Attr(a), other) => {
                req.push(a, None, None);
                extract_field(other, req);
            }
            (FieldExpr::Static(_), other) => extract_field(other, req),
            (l, r) => {
                extract_field(l, req);
                extract_field(r, req);
                req.all = req.all && *op != Op::Or;
            }
        },
    }
}

fn extract_metrics(m: &FirstStage, req: &mut FetchReq) {
    match m {
        FirstStage::Aggregate { op, attr, by, .. } => {
            if let Some(a) = attr
                && !req.has_attribute(a)
            {
                req.second.push(Cond::fetch(a.clone()));
            }
            for b in by {
                let add = if *op == MetricsOp::AvgOverTime || req.all {
                    !req.has_attribute(b)
                } else {
                    !req.second_has_attribute(b)
                };
                if add {
                    req.second.push(Cond::fetch(b.clone()));
                }
            }
        }
        FirstStage::Compare { .. } => {
            req.select_all = true;
            let start = Attr::intrinsic(Intrinsic::SpanStartTime);
            if !req.has_attribute(&start) {
                req.second.push(Cond::fetch(start));
            }
        }
    }
}
