//! Emulation of Tempo's vparquet4 fetch layer (`block_traceql.go`).
//!
//! Tempo does not evaluate a query against every span of a trace. The fetch
//! layer first reads the columns named by the extracted conditions, applies
//! their predicates, and hands the engine only the spans that pass, with only
//! the attribute values that passed. Several observable behaviours follow:
//! with all-conditions semantics a span must satisfy every condition; a value
//! that fails a predicate is invisible (nil) to the engine; a float literal
//! only matches float attributes; and so on. This module reproduces those
//! rules so that results match Tempo.

use opentelemetry_proto::tonic::common::v1::KeyValue;
use opentelemetry_proto::tonic::trace::v1::ResourceSpans;

use crate::ast::*;
use crate::conditions::Cond;
use crate::trace::{Derived, resource_attrs};
use crate::value::{Arr, Val, any_to_val, compile_regex};

#[derive(Debug, Clone)]
pub(crate) enum Pred {
    Any,
    Str(Op, String, Option<regex::Regex>),
    Int(Op, i64),
    Float(Op, f64),
    Bool(Op, bool),
    Bytes(Op, Vec<u8>),
}

fn cmp_op<T: PartialOrd + ?Sized>(op: Op, a: &T, b: &T) -> bool {
    match op {
        Op::Equal => a == b,
        Op::NotEqual => a != b,
        Op::Greater => a > b,
        Op::GreaterEqual => a >= b,
        Op::Less => a < b,
        Op::LessEqual => a <= b,
        _ => false,
    }
}

/// A raw column value as Tempo stores it.
#[derive(Clone, Copy)]
pub(crate) enum Raw<'a> {
    Str(&'a str),
    Int(i64),
    Bytes(&'a [u8]),
}

impl Pred {
    fn keep(&self, raw: Raw<'_>) -> bool {
        match (self, raw) {
            (Pred::Any, _) => true,
            (Pred::Str(op, s, re), Raw::Str(v)) => match op {
                Op::Regex | Op::NotRegex => {
                    let m = re.as_ref().is_some_and(|re| re.is_match(v));
                    if *op == Op::Regex { m } else { !m }
                }
                _ => cmp_op(*op, v.as_bytes(), s.as_bytes()),
            },
            (Pred::Int(op, i), Raw::Int(v)) => cmp_op(*op, &v, i),
            (Pred::Bytes(op, b), Raw::Bytes(v)) => cmp_op(*op, v, &b[..]),
            _ => false,
        }
    }

    fn keep_val(&self, v: &Val<'_>) -> bool {
        match (self, v) {
            (Pred::Any, _) => true,
            (Pred::Str(..), Val::Str(s)) => self.keep(Raw::Str(s)),
            (Pred::Int(..), Val::Int(i)) => self.keep(Raw::Int(*i)),
            (Pred::Float(op, f), Val::Float(v)) => cmp_op(*op, v, f),
            (Pred::Bool(op, b), Val::Bool(v)) => cmp_op(*op, v, b),
            _ => false,
        }
    }
}

fn string_pred(c: &Cond) -> Result<Pred, String> {
    let (Some(op), Some(operand)) = (c.op, &c.operand) else {
        return Ok(Pred::Any);
    };
    let Static::Str(s) = operand else {
        return Err(format!(
            "operand is not string: {}",
            operand.as_val().encode()
        ));
    };
    match op {
        Op::Equal | Op::NotEqual | Op::Greater | Op::GreaterEqual | Op::Less | Op::LessEqual => {
            Ok(Pred::Str(op, s.clone(), None))
        }
        Op::Regex | Op::NotRegex => {
            let re = compile_regex(s).map_err(|e| e.0)?;
            Ok(Pred::Str(op, s.clone(), Some(re)))
        }
        _ => Err(format!(
            "operator not supported for strings: {}",
            op.as_str()
        )),
    }
}

/// Status and kind operands are translated to OTLP numbers, durations to nanoseconds.
fn int_pred(c: &Cond) -> Result<Pred, String> {
    let (Some(op), Some(operand)) = (c.op, &c.operand) else {
        return Ok(Pred::Any);
    };
    let i = match operand {
        Static::Int(i) | Static::Duration(i) => *i,
        // both translations are their own inverses
        Static::Status(s @ 0..=2) => tql_status(*s as i32),
        Static::Kind(k @ 0..=5) => tql_kind(*k as i32),
        Static::Status(_) | Static::Kind(_) => 0,
        other => {
            return Err(format!(
                "operand is not int, duration, status or kind: {}",
                other.as_val().encode()
            ));
        }
    };
    match op {
        Op::Equal | Op::NotEqual | Op::Greater | Op::GreaterEqual | Op::Less | Op::LessEqual => {
            Ok(Pred::Int(op, i))
        }
        _ => Err(format!(
            "operator not supported for integers: {}",
            op.as_str()
        )),
    }
}

fn bytes_pred(c: &Cond, span: bool) -> Result<Pred, String> {
    let (Some(op), Some(operand)) = (c.op, &c.operand) else {
        return Ok(Pred::Any);
    };
    let Static::Str(s) = operand else {
        return Err(format!(
            "operand is not string: {}",
            operand.as_val().encode()
        ));
    };
    let Some(id) = hex_to_id(s, span) else {
        return Ok(Pred::Any);
    };
    match op {
        Op::Equal | Op::NotEqual => Ok(Pred::Bytes(op, id)),
        _ => Err(format!("operator not supported for IDs: {}", op.as_str())),
    }
}

fn hex_to_id(s: &str, span: bool) -> Option<Vec<u8>> {
    let mut s = s.to_string();
    if span {
        s = s.trim_start_matches('0').to_string();
    }
    if !s.chars().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    if s.len() % 2 == 1 {
        s.insert(0, '0');
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    for i in (0..s.len()).step_by(2) {
        out.push(u8::from_str_radix(&s[i..i + 2], 16).ok()?);
    }
    // The stored span IDs are eight bytes, so a trimmed span ID is padded
    // back. Tempo leaves it short and never matches an ID with a leading zero
    // byte; this differs from Tempo on purpose.
    let width = if span { 8 } else { 16 };
    if out.len() > width {
        return None;
    }
    let mut padded = vec![0; width - out.len()];
    padded.extend(out);
    Some(padded)
}

fn typed_pred(c: &Cond) -> Result<Pred, String> {
    match &c.operand {
        Some(Static::Str(_)) => string_pred(c),
        Some(Static::Int(_)) => int_pred(c),
        Some(Static::Float(f)) => match c.op {
            Some(
                op @ (Op::Equal
                | Op::NotEqual
                | Op::Greater
                | Op::GreaterEqual
                | Op::Less
                | Op::LessEqual),
            ) => Ok(Pred::Float(op, *f)),
            Some(op) => Err(format!(
                "operator not supported for floats: {}",
                op.as_str()
            )),
            None => Ok(Pred::Any),
        },
        Some(Static::Bool(b)) => match c.op {
            Some(op @ (Op::Equal | Op::NotEqual)) => Ok(Pred::Bool(op, *b)),
            Some(op) => Err(format!(
                "operator not supported for booleans: {}",
                op.as_str()
            )),
            None => Ok(Pred::Any),
        },
        Some(other) => Err(format!(
            "cannot create predicate for operand: {}",
            other.as_val().encode()
        )),
        None => Ok(Pred::Any),
    }
}

/// One column. Each iterator is an OR of predicates; Tempo sometimes merges
/// all conditions on a column into one iterator and sometimes creates one
/// iterator per condition.
#[derive(Debug, Clone, Default)]
pub(crate) struct Column {
    iters: Vec<Vec<Pred>>,
}

impl Column {
    fn add_merged(&mut self, p: Pred) {
        if self.iters.is_empty() {
            self.iters.push(Vec::new());
        }
        self.iters[0].push(p);
    }

    fn add_separate(&mut self, p: Pred) {
        self.iters.push(vec![p]);
    }

    // `None` is a null value, which only a predicate-free read keeps.
    fn keeps(it: &[Pred], raw: Option<Raw<'_>>) -> bool {
        it.iter().any(|p| match raw {
            Some(r) => p.keep(r),
            None => matches!(p, Pred::Any),
        })
    }

    fn any_pass<'a>(&self, raw: impl Into<Option<Raw<'a>>>) -> bool {
        let raw = raw.into();
        self.iters.iter().any(|it| Self::keeps(it, raw))
    }

    fn all_pass<'a>(&self, raw: impl Into<Option<Raw<'a>>>) -> bool {
        let raw = raw.into();
        self.iters.iter().all(|it| Self::keeps(it, raw))
    }

    fn passing<'a>(&self, raw: impl Into<Option<Raw<'a>>>) -> usize {
        let raw = raw.into();
        self.iters.iter().filter(|it| Self::keeps(it, raw)).count()
    }
}

/// Generic attribute columns of one level (span, resource, event, link, scope).
#[derive(Debug, Clone, Default)]
pub(crate) struct Generic {
    keys: Vec<String>,
    strs: Option<Vec<Pred>>,
    ints: Option<Vec<Pred>>,
    floats: Option<Vec<Pred>>,
    bools: Option<Vec<Pred>>,
    join: bool,
}

impl Generic {
    fn add(&mut self, c: &Cond) -> Result<(), String> {
        if !self.keys.contains(&c.attr.name) {
            self.keys.push(c.attr.name.clone());
        }
        if c.op.is_none() {
            for l in [
                &mut self.strs,
                &mut self.ints,
                &mut self.floats,
                &mut self.bools,
            ] {
                l.get_or_insert_with(Vec::new).push(Pred::Any);
            }
            return Ok(());
        }
        let target = match &c.operand {
            Some(Static::Str(_)) => &mut self.strs,
            Some(Static::Int(_)) => &mut self.ints,
            Some(Static::Float(_)) => &mut self.floats,
            Some(Static::Bool(_)) => &mut self.bools,
            _ => return Ok(()),
        };
        target.get_or_insert_with(Vec::new).push(typed_pred(c)?);
        Ok(())
    }

    fn value_iters(&self) -> usize {
        [&self.strs, &self.ints, &self.floats, &self.bools]
            .iter()
            .filter(|l| l.is_some())
            .count()
    }

    fn active(&self) -> bool {
        self.value_iters() > 0
    }

    /// Whether the engine sees generic values of type `t` at this level.
    pub(crate) fn reads(&self, t: SType) -> bool {
        self.preds_for(t).is_some()
    }

    fn preds_for(&self, t: SType) -> Option<&Vec<Pred>> {
        match t {
            SType::String | SType::StringArray => self.strs.as_ref(),
            SType::Int | SType::IntArray => self.ints.as_ref(),
            SType::Float | SType::FloatArray => self.floats.as_ref(),
            SType::Boolean | SType::BooleanArray => self.bools.as_ref(),
            _ => None,
        }
    }

    /// The entry the attribute collector produces for `name`, given the raw
    /// attribute value. `wk` is the type Tempo writes to a dedicated column
    /// for this name; values of that type are absent here.
    fn entry<'a>(&self, name: &str, raw: Option<&'a KeyValue>, wk: Option<SType>) -> Fetched<'a> {
        if !self.active() || !self.keys.iter().any(|k| k == name) {
            return Fetched::Absent;
        }
        let Some(kv) = raw else {
            return Fetched::Absent;
        };
        let miss = if self.join {
            Fetched::Absent
        } else {
            Fetched::Nil
        };
        let Some(v) = kv.value.as_ref().and_then(any_to_val) else {
            return miss;
        };
        if let Some(t) = wk
            && v.stype() == t
        {
            return Fetched::Absent;
        }
        let Some(preds) = self.preds_for(v.stype()) else {
            return miss;
        };
        match v {
            Val::Array(a) => {
                let mut passing = 0;
                let mut last = Val::Nil;
                for e in a.iter() {
                    if preds.iter().any(|p| p.keep_val(&e)) {
                        passing += 1;
                        last = e;
                    }
                }
                match passing {
                    0 => miss,
                    1 => Fetched::Val(last),
                    _ => Fetched::Val(Val::Array(Arr {
                        elems: a.elems,
                        ty: a.ty,
                    })),
                }
            }
            v => {
                if preds.iter().any(|p| p.keep_val(&v)) {
                    Fetched::Val(v)
                } else {
                    miss
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum Fetched<'a> {
    Absent,
    Nil,
    Val(Val<'a>),
}

impl<'a> Fetched<'a> {
    pub(crate) fn present(&self) -> bool {
        !matches!(self, Fetched::Absent)
    }

    pub(crate) fn non_nil(&self) -> bool {
        matches!(self, Fetched::Val(_))
    }

    pub(crate) fn or_else(self, f: impl FnOnce() -> Fetched<'a>) -> Fetched<'a> {
        if self.present() { self } else { f() }
    }

    pub(crate) fn val(self) -> Val<'a> {
        match self {
            Fetched::Val(v) => v,
            _ => Val::Nil,
        }
    }
}

#[derive(Debug, Clone)]
struct WellKnown {
    name: &'static str,
    typ: SType,
    col: Column,
}

impl WellKnown {
    /// The value of this column's attribute in `attrs`, with its raw form,
    /// when it has the column's type.
    fn value<'t>(&self, attrs: &'t [KeyValue]) -> Option<(Val<'t>, Raw<'t>)> {
        let v = find_kv(attrs, self.name)?.value.as_ref().and_then(any_to_val)?;
        let raw = match v {
            Val::Str(s) if self.typ == SType::String => Raw::Str(s),
            Val::Int(n) if self.typ == SType::Int => Raw::Int(n),
            _ => return None,
        };
        Some((v, raw))
    }
}

const SPAN_WELL_KNOWN: [(&str, SType); 3] = [
    ("http.status_code", SType::Int),
    ("http.method", SType::String),
    ("http.url", SType::String),
];
const RESOURCE_WELL_KNOWN: [&str; 9] = [
    "service.name",
    "cluster",
    "namespace",
    "pod",
    "container",
    "k8s.cluster.name",
    "k8s.namespace.name",
    "k8s.pod.name",
    "k8s.container.name",
];

#[derive(Debug, Clone, Default)]
pub(crate) struct Level {
    pub(crate) generic: Generic,
    well_known: Vec<WellKnown>,
    intrinsics: Vec<(Intrinsic, Column)>,
    min: usize,
    has_conds: bool,
}

impl Level {
    fn col_mut(&mut self, i: Intrinsic) -> &mut Column {
        if let Some(p) = self.intrinsics.iter().position(|(x, _)| *x == i) {
            return &mut self.intrinsics[p].1;
        }
        self.intrinsics.push((i, Column::default()));
        &mut self.intrinsics.last_mut().unwrap().1
    }

    pub(crate) fn col(&self, i: Intrinsic) -> Option<&Column> {
        self.intrinsics
            .iter()
            .find(|(x, _)| *x == i)
            .map(|(_, c)| c)
    }

    fn wk_mut(&mut self, name: &'static str, typ: SType) -> &mut Column {
        if let Some(p) = self.well_known.iter().position(|w| w.name == name) {
            return &mut self.well_known[p].col;
        }
        self.well_known.push(WellKnown {
            name,
            typ,
            col: Column::default(),
        });
        &mut self.well_known.last_mut().unwrap().col
    }

    /// The type stored in a dedicated column for this name, whether or not the
    /// query reads that column. Values of this type never appear in the
    /// generic columns.
    fn dedicated_type(level: LevelKind, name: &str) -> Option<SType> {
        match level {
            LevelKind::Span => SPAN_WELL_KNOWN
                .iter()
                .find(|(n, _)| *n == name)
                .map(|(_, t)| *t),
            LevelKind::Resource => RESOURCE_WELL_KNOWN.contains(&name).then_some(SType::String),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum LevelKind {
    Span,
    Resource,
    Instrumentation,
    Event,
    Link,
    Trace,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct Plan {
    pub all: bool,
    pub require_one: bool,
    pub span: Level,
    pub resource: Level,
    pub instr: Level,
    pub event: Level,
    pub link: Level,
    pub trace: Level,
    pub nested_explicit: [bool; 3],
}

fn level_of(c: &Cond) -> Option<(LevelKind, bool)> {
    use Intrinsic as I;
    let l = match c.attr.scope {
        Scope::Span => LevelKind::Span,
        Scope::Resource => LevelKind::Resource,
        Scope::Event => LevelKind::Event,
        Scope::Link => LevelKind::Link,
        Scope::Instrumentation => LevelKind::Instrumentation,
        Scope::None => match c.attr.intrinsic {
            I::None => return Some((LevelKind::Span, true)),
            I::Name
            | I::Status
            | I::StatusMessage
            | I::Duration
            | I::Kind
            | I::SpanId
            | I::ParentId
            | I::SpanStartTime
            | I::StructuralDescendant
            | I::StructuralChild
            | I::StructuralSibling
            | I::NestedSetLeft
            | I::NestedSetRight
            | I::NestedSetParent => LevelKind::Span,
            I::TraceRootService
            | I::TraceRootSpan
            | I::TraceDuration
            | I::TraceId => LevelKind::Trace,
            I::EventName | I::EventTimeSinceStart => LevelKind::Event,
            I::LinkTraceId | I::LinkSpanId => LevelKind::Link,
            I::InstrumentationName | I::InstrumentationVersion => LevelKind::Instrumentation,
            I::Parent | I::ChildCount => return None,
        },
    };
    Some((l, false))
}

impl Plan {
    pub(crate) fn build(conds: &[Cond], all: bool) -> Result<Plan, String> {
        let mut p = Plan::default();
        let mut mingled = false;
        let mut by_level: Vec<(LevelKind, &Cond)> = Vec::new();
        for c in conds {
            let Some((l, unscoped)) = level_of(c) else {
                return Err(format!("unsupported traceql scope: {}", c.attr));
            };
            if unscoped {
                mingled = true;
                by_level.push((LevelKind::Span, c));
                by_level.push((LevelKind::Resource, c));
            } else {
                by_level.push((l, c));
            }
        }
        let has_trace = by_level.iter().any(|(l, _)| *l == LevelKind::Trace);
        p.require_one = !conds.is_empty() && !has_trace;
        p.all = all && !mingled;

        for (l, c) in &by_level {
            use Intrinsic as I;
            let intr = c.attr.intrinsic;
            if matches!(intr, I::NestedSetLeft | I::NestedSetRight | I::NestedSetParent) {
                p.nested_explicit[intr.nested_index()] = true;
            }
            let lv = match l {
                LevelKind::Span => &mut p.span,
                LevelKind::Resource => &mut p.resource,
                LevelKind::Instrumentation => &mut p.instr,
                LevelKind::Event => &mut p.event,
                LevelKind::Link => &mut p.link,
                LevelKind::Trace => &mut p.trace,
            };
            lv.has_conds = true;
            // Tempo merges the conditions on a span column into one iterator,
            // and gives each condition on another level's column its own.
            let add = |col: &mut Column, pr: Pred| {
                if *l == LevelKind::Span {
                    col.add_merged(pr)
                } else {
                    col.add_separate(pr)
                }
            };
            match intr {
                I::None => {
                    let wk = match l {
                        LevelKind::Span => {
                            SPAN_WELL_KNOWN.iter().find(|(n, _)| *n == c.attr.name).copied()
                        }
                        LevelKind::Resource => RESOURCE_WELL_KNOWN
                            .iter()
                            .find(|n| **n == c.attr.name)
                            .map(|n| (*n, SType::String)),
                        _ => None,
                    };
                    match wk {
                        Some((name, t)) if c.op.is_none() => {
                            lv.wk_mut(name, t).add_merged(Pred::Any)
                        }
                        Some((name, t)) if c.operand.as_ref().map(|o| o.stype()) == Some(t) => {
                            let pr = typed_pred(c)?;
                            add(lv.wk_mut(name, t), pr);
                        }
                        _ => lv.generic.add(c)?,
                    }
                }
                I::StructuralDescendant => {
                    add_nil_once(lv.col_mut(I::NestedSetLeft));
                    add_nil_once(lv.col_mut(I::NestedSetRight));
                }
                I::StructuralChild => {
                    add_nil_once(lv.col_mut(I::NestedSetLeft));
                    add_nil_once(lv.col_mut(I::NestedSetParent));
                }
                I::StructuralSibling => add_nil_once(lv.col_mut(I::NestedSetParent)),
                _ => {
                    let pr = match intr {
                        I::SpanId | I::ParentId | I::LinkSpanId => bytes_pred(c, true)?,
                        I::TraceId | I::LinkTraceId => bytes_pred(c, false)?,
                        I::Name
                        | I::StatusMessage
                        | I::InstrumentationName
                        | I::InstrumentationVersion
                        | I::EventName
                        | I::TraceRootSpan
                        | I::TraceRootService => string_pred(c)?,
                        _ => int_pred(c)?,
                    };
                    add(lv.col_mut(intr), pr);
                }
            }
        }

        if p.all {
            for (kind, lv) in [
                (LevelKind::Span, &mut p.span),
                (LevelKind::Resource, &mut p.resource),
                (LevelKind::Instrumentation, &mut p.instr),
                (LevelKind::Event, &mut p.event),
                (LevelKind::Link, &mut p.link),
            ] {
                let mut names: Vec<&str> = Vec::new();
                for (l, c) in &by_level {
                    if *l == kind && !names.contains(&c.attr.name.as_str()) {
                        names.push(&c.attr.name);
                    }
                }
                lv.min = names.len();
                lv.generic.join = lv.generic.value_iters() == 1;
            }
        }
        Ok(p)
    }
}

fn add_nil_once(c: &mut Column) {
    if c.iters
        .first()
        .is_some_and(|it| it.iter().any(|p| matches!(p, Pred::Any)))
    {
        return;
    }
    c.add_merged(Pred::Any);
}

/// Converts an OTLP status code to TraceQL's numbering.
pub(crate) fn tql_status(otlp: i32) -> i64 {
    match otlp {
        0 => 2,
        1 => 1,
        2 => 0,
        n => n as i64,
    }
}

/// Converts an OTLP span kind to TraceQL's numbering.
pub(crate) fn tql_kind(otlp: i32) -> i64 {
    match otlp {
        2 => 3,
        3 => 2,
        n => n as i64,
    }
}

/// Fetch emulation for one trace and one plan.
#[derive(Clone, Copy)]
pub(crate) struct Fetch<'t, 'a> {
    pub rs: &'a [ResourceSpans],
    pub d: &'t Derived<'a>,
    pub plan: &'t Plan,
}

impl<'t, 'a> Fetch<'t, 'a> {
    pub(crate) fn span_raw(&self, i: usize, intr: Intrinsic) -> (Raw<'t>, Val<'t>) {
        let s = self.d.spans[i].span;
        match intr {
            Intrinsic::Name => (Raw::Str(&s.name), Val::Str(&s.name)),
            Intrinsic::StatusMessage => {
                let m = s.status.as_ref().map(|x| x.message.as_str()).unwrap_or("");
                (Raw::Str(m), Val::Str(m))
            }
            Intrinsic::Status => {
                let code = s.status.as_ref().map(|x| x.code).unwrap_or(0);
                (Raw::Int(code as i64), Val::Status(tql_status(code)))
            }
            Intrinsic::Kind => (Raw::Int(s.kind as i64), Val::Kind(tql_kind(s.kind))),
            Intrinsic::Duration => {
                let d = s.end_time_unix_nano.wrapping_sub(s.start_time_unix_nano) as i64;
                (Raw::Int(d), Val::Duration(d))
            }
            Intrinsic::SpanId => (Raw::Bytes(&s.span_id), Val::Nil),
            // A root's empty parent ID reads as eight zero bytes, as Tempo
            // stores it.
            Intrinsic::ParentId if s.parent_span_id.is_empty() => (Raw::Bytes(&[0; 8]), Val::Nil),
            Intrinsic::ParentId => (Raw::Bytes(&s.parent_span_id), Val::Nil),
            Intrinsic::SpanStartTime => (Raw::Int(s.start_time_unix_nano as i64), Val::Nil),
            Intrinsic::NestedSetLeft => {
                let v = self.d.nested()[i].left as i64;
                (Raw::Int(v), Val::Int(v))
            }
            Intrinsic::NestedSetRight => {
                let v = self.d.nested()[i].right as i64;
                (Raw::Int(v), Val::Int(v))
            }
            Intrinsic::NestedSetParent => {
                let v = self.d.nested()[i].parent as i64;
                (Raw::Int(v), Val::Int(v))
            }
            _ => (Raw::Int(0), Val::Nil),
        }
    }

    fn span_val(&self, i: usize, intr: Intrinsic) -> Val<'t> {
        match intr {
            Intrinsic::SpanId => Val::Str(&self.ids().span_ids[i]),
            Intrinsic::ParentId => Val::Str(&self.ids().parent_ids[i]),
            _ => self.span_raw(i, intr).1,
        }
    }

    fn ids(&self) -> &'t crate::trace::Ids {
        self.d.ids()
    }

    fn span_attrs(&self, i: usize) -> &'t [KeyValue] {
        &self.d.spans[i].span.attributes
    }

    fn res_attrs(&self, i: usize) -> &'t [KeyValue] {
        resource_attrs(&self.rs[self.d.spans[i].rs as usize])
    }

    fn scope_attrs(&self, i: usize) -> &'t [KeyValue] {
        let r = &self.d.spans[i];
        self.rs[r.rs as usize].scope_spans[r.ss as usize]
            .scope
            .as_ref()
            .map(|s| &s.attributes[..])
            .unwrap_or(&[])
    }

    pub(crate) fn scope_intr(&self, i: usize, intr: Intrinsic) -> &'t str {
        let r = &self.d.spans[i];
        let sc = self.rs[r.rs as usize].scope_spans[r.ss as usize]
            .scope
            .as_ref();
        match intr {
            Intrinsic::InstrumentationName => sc.map(|s| s.name.as_str()).unwrap_or(""),
            _ => sc.map(|s| s.version.as_str()).unwrap_or(""),
        }
    }

    // ---- span level ----

    pub(crate) fn span_intr_entry(&self, i: usize, intr: Intrinsic) -> Fetched<'t> {
        intr_entry(self.plan.span.col(intr), || self.span_raw(i, intr).0, || self.span_val(i, intr))
    }

    fn level_scoped(
        &self,
        lv: &Level,
        kind: LevelKind,
        attrs: &'t [KeyValue],
        name: &str,
    ) -> Fetched<'t> {
        let raw = find_kv(attrs, name);
        let g = lv
            .generic
            .entry(name, raw, Level::dedicated_type(kind, name));
        if g.present() {
            return g;
        }
        if let Some(w) = lv.well_known.iter().find(|w| w.name == name)
            && let Some((v, raw)) = w.value(attrs)
            && w.col.any_pass(raw)
        {
            return Fetched::Val(v);
        }
        Fetched::Absent
    }

    pub(crate) fn span_scoped(&self, i: usize, name: &str) -> Fetched<'t> {
        self.level_scoped(&self.plan.span, LevelKind::Span, self.span_attrs(i), name)
    }

    pub(crate) fn res_scoped(&self, i: usize, name: &str) -> Fetched<'t> {
        self.level_scoped(
            &self.plan.resource,
            LevelKind::Resource,
            self.res_attrs(i),
            name,
        )
    }

    pub(crate) fn instr_scoped(&self, i: usize, name: &str) -> Fetched<'t> {
        self.level_scoped(
            &self.plan.instr,
            LevelKind::Instrumentation,
            self.scope_attrs(i),
            name,
        )
    }

    pub(crate) fn trace_entry(&self, intr: Intrinsic) -> Fetched<'t> {
        intr_entry(self.plan.trace.col(intr), || self.trace_raw(intr).0, || self.trace_val(intr))
    }

    pub(crate) fn trace_raw(&self, intr: Intrinsic) -> (Raw<'t>, Val<'t>) {
        match intr {
            Intrinsic::TraceRootSpan => (Raw::Str(self.d.root_name), Val::Str(self.d.root_name)),
            Intrinsic::TraceRootService => {
                (Raw::Str(self.d.root_service), Val::Str(self.d.root_service))
            }
            Intrinsic::TraceDuration => (
                Raw::Int(self.d.duration() as i64),
                Val::Duration(self.d.duration() as i64),
            ),
            _ => (Raw::Bytes(&self.d.trace_id_padded), Val::Nil),
        }
    }

    pub(crate) fn trace_val(&self, intr: Intrinsic) -> Val<'t> {
        match intr {
            Intrinsic::TraceId => Val::Str(&self.ids().trace_id),
            _ => self.trace_raw(intr).1,
        }
    }

    fn trace_ok(&self) -> bool {
        if !self.plan.all {
            return true;
        }
        self.plan
            .trace
            .intrinsics
            .iter()
            .all(|(intr, c)| c.all_pass(self.trace_raw(*intr).0))
    }

    // ---- events and links ----
    //
    // In OR mode Tempo's event and link iterators are left joins on a column
    // read without a predicate. A span without events still yields one null
    // row there, so it behaves as if it had one empty "phantom" event whose
    // name reads as "" and whose time since start reads as 0.

    fn sub_level(&self, k: Sub) -> &'t Level {
        match k {
            Sub::Event => &self.plan.event,
            Sub::Link => &self.plan.link,
        }
    }

    fn sub_len(&self, i: usize, k: Sub) -> usize {
        let s = self.d.spans[i].span;
        match k {
            Sub::Event => s.events.len(),
            Sub::Link => s.links.len(),
        }
    }

    /// `e` is None for the phantom event or link, which has no attributes.
    fn sub_attrs(&self, i: usize, k: Sub, e: Option<usize>) -> &'t [KeyValue] {
        let Some(e) = e else { return &[] };
        let s = self.d.spans[i].span;
        match k {
            Sub::Event => &s.events[e].attributes,
            Sub::Link => &s.links[e].attributes,
        }
    }

    /// The raw column value and engine value of an event or link intrinsic.
    /// `None` is a null column value (the phantom event or link).
    fn sub_raw(&self, i: usize, k: Sub, e: Option<usize>, intr: Intrinsic) -> (Option<Raw<'t>>, Val<'t>) {
        let s = self.d.spans[i].span;
        let Some(e) = e else {
            let v = match intr {
                Intrinsic::EventName | Intrinsic::LinkTraceId => Val::Str(""),
                Intrinsic::EventTimeSinceStart => Val::Duration(0),
                _ => Val::Str("0000000000000000"),
            };
            return (None, v);
        };
        match (k, intr) {
            (Sub::Event, Intrinsic::EventName) => (
                Some(Raw::Str(&s.events[e].name)),
                Val::Str(&s.events[e].name),
            ),
            (Sub::Event, _) => {
                let d = s.events[e]
                    .time_unix_nano
                    .wrapping_sub(s.start_time_unix_nano) as i64;
                (Some(Raw::Int(d)), Val::Duration(d))
            }
            (Sub::Link, Intrinsic::LinkTraceId) => (
                Some(Raw::Bytes(&s.links[e].trace_id)),
                Val::Str(&self.ids().links[i][e].0),
            ),
            (Sub::Link, _) => (
                Some(Raw::Bytes(&s.links[e].span_id)),
                Val::Str(&self.ids().links[i][e].1),
            ),
        }
    }

    /// Whether an event or link meets all event or link conditions (AND mode).
    fn sub_qualifies(&self, i: usize, k: Sub, e: usize) -> bool {
        let lv = self.sub_level(k);
        let attrs = self.sub_attrs(i, k, Some(e));
        let mut count = 0;
        for (intr, c) in &lv.intrinsics {
            let raw = self.sub_raw(i, k, Some(e), *intr).0;
            if !c.all_pass(raw) {
                return false;
            }
            count += c.passing(raw);
        }
        if lv.generic.active() {
            let n = lv
                .generic
                .keys
                .iter()
                .filter(|key| lv.generic.entry(key, find_kv(attrs, key), None).present())
                .count();
            if n == 0 {
                return false;
            }
            count += n;
        }
        count >= lv.min
    }

    /// The events or links Tempo attaches to the span, in order. None is
    /// the phantom row a span with none of them gets in an OR plan.
    // TODO: EXPOSE THE PHANTOM ROW TO PREDICATES AS TEMPO'S VPARQUET4 DOES
    // (`event:name = ""` MATCHES, `event:name =~ ""` DOES NOT); SEE THE
    // KNOWN DIFFERENCES IN README.md.
    fn emitted(&self, i: usize, k: Sub) -> Vec<Option<usize>> {
        if !self.sub_level(k).has_conds {
            return Vec::new();
        }
        let n = self.sub_len(i, k);
        if self.plan.all {
            (0..n).filter(|e| self.sub_qualifies(i, k, *e)).map(Some).collect()
        } else if n == 0 {
            vec![None]
        } else {
            (0..n).map(Some).collect()
        }
    }

    pub(crate) fn sub_scoped(&self, i: usize, k: Sub, name: &str, last: bool) -> Fetched<'t> {
        let lv = self.sub_level(k);
        let mut found = Fetched::Absent;
        for e in self.emitted(i, k) {
            let f = lv
                .generic
                .entry(name, find_kv(self.sub_attrs(i, k, e), name), None);
            if !last && f.present() {
                return f;
            }
            if f.non_nil() || (!found.present() && f.present()) {
                found = f;
            }
        }
        found
    }

    pub(crate) fn sub_intr(&self, i: usize, k: Sub, intr: Intrinsic, last: bool) -> Fetched<'t> {
        let Some(c) = self.sub_level(k).col(intr) else {
            return Fetched::Absent;
        };
        let mut found = Fetched::Absent;
        for e in self.emitted(i, k) {
            let (raw, v) = self.sub_raw(i, k, e, intr);
            if c.any_pass(raw) {
                if !last {
                    return Fetched::Val(v);
                }
                found = Fetched::Val(v);
            }
        }
        found
    }

    pub(crate) fn instr_intr(&self, i: usize, intr: Intrinsic) -> Fetched<'t> {
        let v = || self.scope_intr(i, intr);
        intr_entry(self.plan.instr.col(intr), || Raw::Str(v()), || Val::Str(v()))
    }

    // ---- the engine's attribute lookup ----

    /// Tempo's `span.AttributeFor` over the values this plan fetched.
    pub(crate) fn lookup(&self, i: usize, a: &Attr) -> Fetched<'t> {
        use Intrinsic as I;
        match a.scope {
            Scope::Resource => return self.res_scoped(i, &a.name),
            Scope::Span => return self.span_scoped(i, &a.name),
            Scope::Event => return self.sub_scoped(i, Sub::Event, &a.name, false),
            Scope::Link => return self.sub_scoped(i, Sub::Link, &a.name, false),
            Scope::Instrumentation => return self.instr_scoped(i, &a.name),
            Scope::None => {}
        }
        let f = match a.intrinsic {
            I::NestedSetLeft | I::NestedSetRight | I::NestedSetParent => {
                return self.span_intr_entry(i, a.intrinsic);
            }
            I::None => Fetched::Absent,
            intr => self
                .span_intr_entry(i, intr)
                .or_else(|| self.trace_entry(intr))
                .or_else(|| self.sub_intr(i, Sub::Event, intr, false))
                .or_else(|| self.sub_intr(i, Sub::Link, intr, false))
                .or_else(|| self.instr_intr(i, intr)),
        };
        // unscoped: span, resource, event, link, instrumentation by name
        f.or_else(|| self.span_scoped(i, &a.name))
            .or_else(|| {
                let span_intrs = self.plan.span.intrinsics.iter().map(|(x, _)| *x);
                span_intrs
                    .filter(|x| x.as_str() == a.name)
                    .map(|x| self.span_intr_entry(i, x))
                    .find(Fetched::present)
                    .unwrap_or(Fetched::Absent)
            })
            .or_else(|| self.res_scoped(i, &a.name))
            .or_else(|| self.sub_scoped(i, Sub::Event, &a.name, false))
            .or_else(|| self.sub_scoped(i, Sub::Link, &a.name, false))
            .or_else(|| self.instr_scoped(i, &a.name))
    }

    // ---- span selection ----

    /// Counts non-nil entries of a level for `attributesMatched`.
    fn level_count(&self, lv: &Level, kind: LevelKind, attrs: &'t [KeyValue]) -> (usize, usize) {
        let mut non_nil = 0;
        let mut all = 0;
        for k in &lv.generic.keys {
            let f = lv
                .generic
                .entry(k, find_kv(attrs, k), Level::dedicated_type(kind, k));
            if f.present() {
                all += 1;
            }
            if f.non_nil() {
                non_nil += 1;
            }
        }
        for w in &lv.well_known {
            if let Some((_, raw)) = w.value(attrs) {
                let n = w.col.passing(raw);
                all += n;
                non_nil += n;
            }
        }
        (non_nil, all)
    }

    fn level_required_ok(&self, lv: &Level, kind: LevelKind, attrs: &'t [KeyValue]) -> bool {
        for w in &lv.well_known {
            match w.value(attrs) {
                Some((_, raw)) if w.col.all_pass(raw) => {}
                _ => return false,
            }
        }
        if lv.generic.active() {
            let any = lv.generic.keys.iter().any(|k| {
                lv.generic
                    .entry(k, find_kv(attrs, k), Level::dedicated_type(kind, k))
                    .present()
            });
            if !any {
                return false;
            }
        }
        true
    }

    fn span_count(&self, i: usize) -> usize {
        let plan = self.plan;
        let s = self.d.spans[i].span;
        let mut n = self
            .level_count(&plan.span, LevelKind::Span, self.span_attrs(i))
            .0;
        let mut nested_fetched = [0i64; 3];
        let mut nested_any = false;
        for (intr, c) in &plan.span.intrinsics {
            let raw = self.span_raw(i, *intr).0;
            let pass = c.any_pass(raw);
            match intr {
                Intrinsic::SpanStartTime => {
                    if pass && s.start_time_unix_nano != 0 {
                        n += 1;
                    }
                }
                Intrinsic::NestedSetLeft
                | Intrinsic::NestedSetRight
                | Intrinsic::NestedSetParent => {
                    let idx = intr.nested_index();
                    if pass {
                        if let Raw::Int(v) = raw {
                            nested_fetched[idx] = v;
                        }
                        nested_any = true;
                        if plan.nested_explicit[idx] {
                            n += 1;
                        }
                    }
                }
                Intrinsic::SpanId => {
                    if pass {
                        n += 1;
                        if !s.span_id.is_empty() {
                            n += 1;
                        }
                    }
                }
                _ => {
                    if pass {
                        n += 1;
                    }
                }
            }
        }
        if nested_any && (nested_fetched[0] > 0 || nested_fetched[1] > 0 || nested_fetched[2] != 0)
        {
            n += 1;
        }
        for k in [Sub::Event, Sub::Link] {
            let lv = self.sub_level(k);
            let kind = if k == Sub::Event {
                LevelKind::Event
            } else {
                LevelKind::Link
            };
            for e in self.emitted(i, k) {
                n += self.level_count(lv, kind, self.sub_attrs(i, k, e)).0;
                for (intr, c) in &lv.intrinsics {
                    n += c.passing(self.sub_raw(i, k, e, *intr).0).min(1);
                }
            }
        }
        n
    }

    fn span_ok(&self, i: usize) -> bool {
        let plan = self.plan;

        if plan.event.has_conds && self.emitted(i, Sub::Event).is_empty() {
            return false;
        }
        if plan.link.has_conds && self.emitted(i, Sub::Link).is_empty() {
            return false;
        }
        if plan.all {
            for (intr, c) in &plan.span.intrinsics {
                if !c.all_pass(self.span_raw(i, *intr).0) {
                    return false;
                }
            }
            if !self.level_required_ok(&plan.span, LevelKind::Span, self.span_attrs(i)) {
                return false;
            }
            if plan.span.min > 0 && self.span_count(i) < plan.span.min {
                return false;
            }
        }
        true
    }

    fn scope_ok(&self, i: usize) -> bool {
        let lv = &self.plan.instr;
        if !self.plan.all || !lv.has_conds {
            return true;
        }
        let mut count = 0;
        for (intr, c) in &lv.intrinsics {
            let raw = Raw::Str(self.scope_intr(i, *intr));
            if !c.all_pass(raw) {
                return false;
            }
            count += c.passing(raw);
        }
        let attrs = self.scope_attrs(i);
        if !self.level_required_ok(lv, LevelKind::Instrumentation, attrs) {
            return false;
        }
        count += self.level_count(lv, LevelKind::Instrumentation, attrs).1;
        count >= lv.min
    }

    fn resource_ok(&self, i: usize) -> bool {
        let lv = &self.plan.resource;
        if !self.plan.all || !lv.has_conds {
            return true;
        }
        let attrs = self.res_attrs(i);
        if !self.level_required_ok(lv, LevelKind::Resource, attrs) {
            return false;
        }
        self.level_count(lv, LevelKind::Resource, attrs).1 >= lv.min
    }

    fn matched_overall(&self, i: usize) -> bool {
        if self.span_count(i) > 0 {
            return true;
        }
        if self
            .level_count(&self.plan.resource, LevelKind::Resource, self.res_attrs(i))
            .0
            > 0
        {
            return true;
        }
        let mut n = self
            .level_count(
                &self.plan.instr,
                LevelKind::Instrumentation,
                self.scope_attrs(i),
            )
            .0;
        for (intr, c) in &self.plan.instr.intrinsics {
            n += c.passing(Raw::Str(self.scope_intr(i, *intr))).min(1);
        }
        n > 0
    }

    /// The spans Tempo's fetch layer passes to the engine, in storage order.
    pub(crate) fn candidates(&self) -> Vec<u32> {
        let mut out = Vec::new();
        if !self.trace_ok() {
            return out;
        }
        for i in 0..self.d.spans.len() {
            if !self.span_ok(i) || !self.scope_ok(i) || !self.resource_ok(i) {
                continue;
            }
            if self.plan.require_one && !self.matched_overall(i) {
                continue;
            }
            out.push(i as u32);
        }
        out
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Sub {
    Event,
    Link,
}

/// An intrinsic's value when the plan reads its column and the column's
/// predicates keep it.
fn intr_entry<'t>(col: Option<&Column>, raw: impl FnOnce() -> Raw<'t>, val: impl FnOnce() -> Val<'t>) -> Fetched<'t> {
    match col {
        Some(c) if c.any_pass(raw()) => Fetched::Val(val()),
        _ => Fetched::Absent,
    }
}

pub(crate) fn find_kv<'a>(attrs: &'a [KeyValue], key: &str) -> Option<&'a KeyValue> {
    attrs.iter().find(|kv| kv.key == key)
}
