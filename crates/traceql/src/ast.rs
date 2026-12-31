//! The TraceQL syntax tree, its static values, type rules and string form.
//! Names and rules follow Tempo's `ast.go`, `enum_*.go`, `ast_stringer.go`
//! and `ast_validate.go`.

use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Scope {
    None,
    Resource,
    Span,
    Event,
    Link,
    Instrumentation,
}

impl Scope {
    fn as_str(self) -> &'static str {
        match self {
            Scope::None => "none",
            Scope::Resource => "resource",
            Scope::Span => "span",
            Scope::Event => "event",
            Scope::Link => "link",
            Scope::Instrumentation => "instrumentation",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Intrinsic {
    None,
    Duration,
    Name,
    Status,
    StatusMessage,
    Kind,
    ChildCount,
    TraceRootService,
    TraceRootSpan,
    TraceDuration,
    NestedSetLeft,
    NestedSetRight,
    NestedSetParent,
    EventName,
    EventTimeSinceStart,
    LinkSpanId,
    LinkTraceId,
    InstrumentationName,
    InstrumentationVersion,
    Parent,
    StructuralDescendant,
    StructuralSibling,
    StructuralChild,
    TraceId,
    SpanId,
    ParentId,
    SpanStartTime,
}

impl Intrinsic {
    /// The index of a nested-set intrinsic in per-span nested-set arrays:
    /// left, right, then parent.
    pub(crate) fn nested_index(self) -> usize {
        match self {
            Intrinsic::NestedSetLeft => 0,
            Intrinsic::NestedSetRight => 1,
            _ => 2,
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Intrinsic::None => "none",
            Intrinsic::Duration => "duration",
            Intrinsic::Name => "name",
            Intrinsic::Status => "status",
            Intrinsic::StatusMessage => "statusMessage",
            Intrinsic::Kind => "kind",
            Intrinsic::ChildCount => "childCount",
            Intrinsic::EventName => "event:name",
            Intrinsic::EventTimeSinceStart => "event:timeSinceStart",
            Intrinsic::LinkSpanId => "link:spanID",
            Intrinsic::LinkTraceId => "link:traceID",
            Intrinsic::Parent => "parent",
            Intrinsic::TraceRootService => "rootServiceName",
            Intrinsic::TraceRootSpan => "rootName",
            Intrinsic::TraceDuration => "traceDuration",
            Intrinsic::TraceId => "trace:id",
            Intrinsic::SpanId => "span:id",
            Intrinsic::ParentId => "span:parentID",
            Intrinsic::InstrumentationName => "instrumentation:name",
            Intrinsic::InstrumentationVersion => "instrumentation:version",
            Intrinsic::SpanStartTime => "spanStartTime",
            Intrinsic::NestedSetLeft => "nestedSetLeft",
            Intrinsic::NestedSetRight => "nestedSetRight",
            Intrinsic::NestedSetParent => "nestedSetParent",
            Intrinsic::StructuralDescendant => "intrinsic(20)",
            Intrinsic::StructuralSibling => "intrinsic(21)",
            Intrinsic::StructuralChild => "intrinsic(22)",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Attr {
    pub scope: Scope,
    pub parent: bool,
    pub name: String,
    pub intrinsic: Intrinsic,
}

impl Attr {
    pub(crate) fn scoped(scope: Scope, parent: bool, name: &str) -> Attr {
        Attr {
            scope,
            parent,
            name: name.to_string(),
            intrinsic: Intrinsic::None,
        }
    }

    pub(crate) fn intrinsic(i: Intrinsic) -> Attr {
        Attr {
            scope: Scope::None,
            parent: false,
            name: i.as_str().to_string(),
            intrinsic: i,
        }
    }

    pub(crate) fn implied_type(&self) -> SType {
        match self.intrinsic {
            Intrinsic::Duration => SType::Duration,
            Intrinsic::ChildCount => SType::Int,
            Intrinsic::Name => SType::String,
            Intrinsic::Status => SType::Status,
            Intrinsic::StatusMessage => SType::String,
            Intrinsic::Kind => SType::Kind,
            Intrinsic::EventName => SType::String,
            Intrinsic::EventTimeSinceStart => SType::Duration,
            Intrinsic::LinkTraceId | Intrinsic::LinkSpanId => SType::String,
            Intrinsic::Parent => SType::Nil,
            Intrinsic::TraceDuration => SType::Duration,
            Intrinsic::TraceRootService | Intrinsic::TraceRootSpan => SType::String,
            Intrinsic::NestedSetLeft | Intrinsic::NestedSetRight | Intrinsic::NestedSetParent => {
                SType::Int
            }
            Intrinsic::TraceId | Intrinsic::SpanId | Intrinsic::ParentId => SType::String,
            _ => SType::Attribute,
        }
    }
}

impl fmt::Display for Attr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // An intrinsic's name is its own string, so `name` serves both.
        if self.parent {
            write!(f, "parent.")?;
        }
        if self.scope != Scope::None {
            write!(f, "{}.", self.scope.as_str())?;
        } else if !self.parent && self.intrinsic == Intrinsic::None && !self.name.is_empty() {
            write!(f, ".")?;
        }
        write!(f, "{}", self.name)
    }
}

/// Tempo's `StaticType`. The order matters: `compare` falls back to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum SType {
    Nil = 0,
    Spanset,
    Attribute,
    Int,
    Float,
    String,
    Boolean,
    IntArray,
    FloatArray,
    StringArray,
    BooleanArray,
    Duration,
    Status,
    Kind,
}

impl SType {
    pub(crate) fn is_numeric(self) -> bool {
        matches!(self, SType::Int | SType::Float | SType::Duration)
    }

    pub(crate) fn is_matching_operand(self, o: SType) -> bool {
        if self == SType::Attribute || o == SType::Attribute {
            return true;
        }
        if self == o {
            return true;
        }
        if self.is_numeric() && o.is_numeric() {
            return true;
        }
        if self == SType::Nil || o == SType::Nil {
            return true;
        }
        self.is_matching_array_element(o)
    }

    pub(crate) fn is_matching_array_element(self, o: SType) -> bool {
        if let Some(e) = self.array_elem() {
            return e.is_matching_operand(o);
        }
        o.array_elem().is_some_and(|e| e.is_matching_operand(self))
    }

    fn array_elem(self) -> Option<SType> {
        match self {
            SType::IntArray => Some(SType::Int),
            SType::FloatArray => Some(SType::Float),
            SType::StringArray => Some(SType::String),
            SType::BooleanArray => Some(SType::Boolean),
            _ => None,
        }
    }
}

/// TraceQL status. The numbering is TraceQL's own, not OTLP's.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum TStatus {
    Error = 0,
    Ok = 1,
    Unset = 2,
}

/// TraceQL span kind. The numbering is TraceQL's own, not OTLP's.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum TKind {
    Unspecified = 0,
    Internal = 1,
    Client = 2,
    Server = 3,
    Producer = 4,
    Consumer = 5,
}

/// A literal value in the syntax tree.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Static {
    Nil,
    Int(i64),
    Float(f64),
    Str(String),
    Bool(bool),
    Duration(i64),
    /// TraceQL status number (Error = 0, Ok = 1, Unset = 2).
    Status(i64),
    /// TraceQL kind number.
    Kind(i64),
}

impl Static {
    pub(crate) fn stype(&self) -> SType {
        match self {
            Static::Nil => SType::Nil,
            Static::Int(_) => SType::Int,
            Static::Float(_) => SType::Float,
            Static::Str(_) => SType::String,
            Static::Bool(_) => SType::Boolean,
            Static::Duration(_) => SType::Duration,
            Static::Status(_) => SType::Status,
            Static::Kind(_) => SType::Kind,
        }
    }

    pub(crate) fn as_val(&self) -> crate::value::Val<'_> {
        use crate::value::Val;
        match self {
            Static::Nil => Val::Nil,
            Static::Int(i) => Val::Int(*i),
            Static::Float(f) => Val::Float(*f),
            Static::Str(s) => Val::Str(s),
            Static::Bool(b) => Val::Bool(*b),
            Static::Duration(d) => Val::Duration(*d),
            Static::Status(s) => Val::Status(*s),
            Static::Kind(k) => Val::Kind(*k),
        }
    }
}

impl fmt::Display for Static {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Static::Str(s) => write!(f, "`{s}`"),
            other => write!(f, "{}", other.as_val().encode()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Op {
    Add,
    Sub,
    Div,
    Mod,
    Mult,
    Equal,
    NotEqual,
    Regex,
    NotRegex,
    Greater,
    GreaterEqual,
    Less,
    LessEqual,
    Power,
    And,
    Or,
    Not,
    Exists,
}

impl Op {
    pub(crate) fn is_boolean(self) -> bool {
        matches!(
            self,
            Op::Or
                | Op::And
                | Op::Equal
                | Op::NotEqual
                | Op::Regex
                | Op::NotRegex
                | Op::Greater
                | Op::GreaterEqual
                | Op::Less
                | Op::LessEqual
                | Op::Not
                | Op::Exists
        )
    }

    pub(crate) fn binary_types_valid(self, l: SType, r: SType) -> bool {
        binary_type_valid(self, l) && binary_type_valid(self, r)
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Op::Add => "+",
            Op::Sub => "-",
            Op::Div => "/",
            Op::Mod => "%",
            Op::Mult => "*",
            Op::Equal => "=",
            Op::NotEqual => "!=",
            Op::Regex => "=~",
            Op::NotRegex => "!~",
            Op::Greater => ">",
            Op::GreaterEqual => ">=",
            Op::Less => "<",
            Op::LessEqual => "<=",
            Op::Power => "^",
            Op::And => "&&",
            Op::Or => "||",
            Op::Not => "!",
            Op::Exists => "exists",
        }
    }

    /// The operator to use when the operands are swapped.
    pub(crate) fn flipped(self) -> Op {
        match self {
            Op::Greater => Op::Less,
            Op::GreaterEqual => Op::LessEqual,
            Op::Less => Op::Greater,
            Op::LessEqual => Op::GreaterEqual,
            o => o,
        }
    }
}

fn binary_type_valid(op: Op, t: SType) -> bool {
    use SType::*;
    match t {
        Attribute => true,
        Boolean | BooleanArray => matches!(op, Op::And | Op::Or | Op::Equal | Op::NotEqual),
        Float | FloatArray | Int | IntArray | Duration => matches!(
            op,
            Op::Add
                | Op::Sub
                | Op::Mult
                | Op::Div
                | Op::Mod
                | Op::Power
                | Op::Equal
                | Op::NotEqual
                | Op::Greater
                | Op::GreaterEqual
                | Op::Less
                | Op::LessEqual
        ),
        String | StringArray => matches!(
            op,
            Op::Equal
                | Op::NotEqual
                | Op::Regex
                | Op::NotRegex
                | Op::Greater
                | Op::GreaterEqual
                | Op::Less
                | Op::LessEqual
        ),
        Nil | Status | Kind => matches!(op, Op::Equal | Op::NotEqual),
        Spanset => false,
    }
}

fn unary_types_valid(op: Op, t: SType) -> bool {
    if t == SType::Attribute {
        return true;
    }
    match op {
        Op::Sub => t.is_numeric(),
        Op::Not => t == SType::Boolean,
        Op::Exists => true,
        _ => false,
    }
}

/// An expression evaluated against one span.
#[derive(Debug, Clone)]
pub(crate) enum FieldExpr {
    Static(Static),
    Attr(Attr),
    Binary {
        op: Op,
        lhs: Box<FieldExpr>,
        rhs: Box<FieldExpr>,
        regex: Option<regex::Regex>,
    },
    Unary {
        op: Op,
        expr: Box<FieldExpr>,
    },
}

impl FieldExpr {
    pub(crate) fn references_span(&self) -> bool {
        match self {
            FieldExpr::Static(_) => false,
            FieldExpr::Attr(_) => true,
            FieldExpr::Binary { lhs, rhs, .. } => lhs.references_span() || rhs.references_span(),
            FieldExpr::Unary { expr, .. } => expr.references_span(),
        }
    }

    pub(crate) fn implied_type(&self) -> SType {
        match self {
            FieldExpr::Static(s) => s.stype(),
            FieldExpr::Attr(a) => a.implied_type(),
            FieldExpr::Binary { op, lhs, rhs, .. } => {
                if op.is_boolean() {
                    return SType::Boolean;
                }
                let t = lhs.implied_type();
                if t != SType::Attribute {
                    t
                } else {
                    rhs.implied_type()
                }
            }
            FieldExpr::Unary { op, expr } => {
                if *op == Op::Exists {
                    SType::Boolean
                } else {
                    expr.implied_type()
                }
            }
        }
    }

    pub(crate) fn validate(&self) -> Result<(), String> {
        match self {
            FieldExpr::Static(_) => Ok(()),
            FieldExpr::Attr(a) => {
                if a.parent {
                    return Err("parent not yet supported".into());
                }
                match a.intrinsic {
                    Intrinsic::Parent | Intrinsic::ChildCount => Err(format!(
                        "intrinsic ({}) not yet supported",
                        a.intrinsic.as_str()
                    )),
                    _ => Ok(()),
                }
            }
            FieldExpr::Binary { op, lhs, rhs, .. } => {
                lhs.validate()?;
                rhs.validate()?;
                let lt = lhs.implied_type();
                let rt = rhs.implied_type();
                if !lt.is_matching_operand(rt) {
                    return Err(format!(
                        "binary operations must operate on the same type: {self}"
                    ));
                }
                if rt == SType::Nil && *op == Op::Equal {
                    return Err("{.a = nil} not yet supported".into());
                }
                if !op.binary_types_valid(lt, rt) {
                    return Err(format!("illegal operation for the given types: {self}"));
                }
                if matches!(op, Op::Regex | Op::NotRegex) {
                    // Tempo compiles the backquoted string form of the right side here
                    let s = rhs.to_string();
                    if regex::Regex::new(&crate::value::go_regex(&s)).is_err() {
                        return Err(format!("invalid regex: {s}"));
                    }
                }
                Ok(())
            }
            FieldExpr::Unary { op, expr } => {
                expr.validate()?;
                let t = expr.implied_type();
                if !unary_types_valid(*op, t) {
                    return Err(format!("illegal operation for the given type: {self}"));
                }
                Ok(())
            }
        }
    }

    /// Collects every attribute referenced by the expression.
    pub(crate) fn attrs<'a>(&'a self, out: &mut Vec<&'a Attr>) {
        match self {
            FieldExpr::Static(_) => {}
            FieldExpr::Attr(a) => out.push(a),
            FieldExpr::Binary { lhs, rhs, .. } => {
                lhs.attrs(out);
                rhs.attrs(out);
            }
            FieldExpr::Unary { expr, .. } => expr.attrs(out),
        }
    }
}

fn wrap(f: &mut fmt::Formatter<'_>, e: &FieldExpr) -> fmt::Result {
    match e {
        FieldExpr::Static(s) => write!(f, "{s}"),
        FieldExpr::Attr(a) => write!(f, "{a}"),
        other => write!(f, "({other})"),
    }
}

impl fmt::Display for FieldExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FieldExpr::Static(s) => write!(f, "{s}"),
            FieldExpr::Attr(a) => write!(f, "{a}"),
            FieldExpr::Binary { op, lhs, rhs, .. } => {
                wrap(f, lhs)?;
                write!(f, " {} ", op.as_str())?;
                wrap(f, rhs)
            }
            FieldExpr::Unary { op, expr } => {
                if *op == Op::Exists {
                    wrap(f, expr)?;
                    write!(f, " != nil")
                } else {
                    write!(f, "{}", op.as_str())?;
                    wrap(f, expr)
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AggOp {
    Count,
    Max,
    Min,
    Sum,
    Avg,
}

impl AggOp {
    fn as_str(self) -> &'static str {
        match self {
            AggOp::Count => "count",
            AggOp::Max => "max",
            AggOp::Min => "min",
            AggOp::Sum => "sum",
            AggOp::Avg => "avg",
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Aggregate {
    pub op: AggOp,
    pub expr: Option<FieldExpr>,
}

impl Aggregate {
    pub(crate) fn implied_type(&self) -> SType {
        match (&self.op, &self.expr) {
            (AggOp::Count, _) | (_, None) => SType::Int,
            (_, Some(e)) => e.implied_type(),
        }
    }
}

impl fmt::Display for Aggregate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.expr {
            None => write!(f, "{}()", self.op.as_str()),
            Some(e) => write!(f, "{}({})", self.op.as_str(), e),
        }
    }
}

/// Scalar expressions appear only on the left side of a scalar filter such as
/// `count() > 2`. Tempo accepts arithmetic here in the grammar but rejects
/// everything other than `aggregate op static` during validation.
#[derive(Debug, Clone)]
pub(crate) enum ScalarExpr {
    Aggregate(Aggregate),
    Static(Static),
    Op {
        op: Op,
        lhs: Box<ScalarExpr>,
        rhs: Box<ScalarExpr>,
    },
    Pipeline(Vec<PipelineElem>),
}

impl ScalarExpr {
    pub(crate) fn implied_type(&self) -> SType {
        match self {
            ScalarExpr::Aggregate(a) => a.implied_type(),
            ScalarExpr::Static(s) => s.stype(),
            ScalarExpr::Op { lhs, rhs, .. } => {
                let t = lhs.implied_type();
                if t != SType::Attribute {
                    t
                } else {
                    rhs.implied_type()
                }
            }
            ScalarExpr::Pipeline(elems) => match elems.last() {
                Some(PipelineElem::Aggregate(a)) => a.implied_type(),
                _ => SType::Spanset,
            },
        }
    }
}

impl fmt::Display for ScalarExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ScalarExpr::Aggregate(a) => write!(f, "{a}"),
            ScalarExpr::Static(s) => write!(f, "{s}"),
            ScalarExpr::Op { op, lhs, rhs } => write!(f, "({lhs}) {} ({rhs})", op.as_str()),
            ScalarExpr::Pipeline(p) => write_pipeline(f, p),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SpansetOp {
    And,
    Union,
    Child,
    Parent,
    Descendant,
    Ancestor,
    Sibling,
    NotChild,
    NotParent,
    NotDescendant,
    NotAncestor,
    NotSibling,
    UnionChild,
    UnionParent,
    UnionDescendant,
    UnionAncestor,
    UnionSibling,
}

impl SpansetOp {
    fn as_str(self) -> &'static str {
        match self {
            SpansetOp::And => "&&",
            SpansetOp::Union => "||",
            SpansetOp::Child => ">",
            SpansetOp::Parent => "<",
            SpansetOp::Descendant => ">>",
            SpansetOp::Ancestor => "<<",
            SpansetOp::Sibling => "~",
            SpansetOp::NotChild => "!>",
            SpansetOp::NotParent => "!<",
            SpansetOp::NotDescendant => "!>>",
            SpansetOp::NotAncestor => "!<<",
            SpansetOp::NotSibling => "!~",
            SpansetOp::UnionChild => "&>",
            SpansetOp::UnionParent => "&<",
            SpansetOp::UnionDescendant => "&>>",
            SpansetOp::UnionAncestor => "&<<",
            SpansetOp::UnionSibling => "&~",
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) enum SpansetExpr {
    Filter(FieldExpr),
    Op {
        op: SpansetOp,
        lhs: Box<SpansetExpr>,
        rhs: Box<SpansetExpr>,
    },
    Pipeline(Vec<PipelineElem>),
}

impl fmt::Display for SpansetExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SpansetExpr::Filter(e) => write!(f, "{{ {e} }}"),
            SpansetExpr::Op { op, lhs, rhs } => write!(f, "({lhs}) {} ({rhs})", op.as_str()),
            SpansetExpr::Pipeline(p) => write_pipeline(f, p),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) enum PipelineElem {
    Spanset(SpansetExpr),
    /// An aggregate compared with a static value, the only scalar filter
    /// Tempo supports; `scalar_filter` checks it when it is parsed.
    ScalarFilter {
        op: Op,
        agg: Aggregate,
        value: Static,
    },
    GroupBy(FieldExpr),
    Coalesce,
    Select(Vec<Attr>),
    /// Only valid as the last element of a wrapped scalar pipeline.
    Aggregate(Aggregate),
}

impl fmt::Display for PipelineElem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PipelineElem::Spanset(s) => write!(f, "{s}"),
            PipelineElem::ScalarFilter { op, agg, value } => {
                write!(f, "({agg}) {} ({value})", op.as_str())
            }
            PipelineElem::GroupBy(e) => write!(f, "by({e})"),
            PipelineElem::Coalesce => write!(f, "coalesce()"),
            PipelineElem::Select(attrs) => {
                let s: Vec<String> = attrs.iter().map(|a| a.to_string()).collect();
                write!(f, "select({})", s.join(", "))
            }
            PipelineElem::Aggregate(a) => write!(f, "{a}"),
        }
    }
}

fn write_pipeline(f: &mut fmt::Formatter<'_>, p: &[PipelineElem]) -> fmt::Result {
    for (i, e) in p.iter().enumerate() {
        if i > 0 {
            write!(f, "|")?;
        }
        write!(f, "{e}")?;
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MetricsOp {
    Rate,
    CountOverTime,
    MinOverTime,
    MaxOverTime,
    AvgOverTime,
    SumOverTime,
    QuantileOverTime,
    HistogramOverTime,
}

impl MetricsOp {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            MetricsOp::Rate => "rate",
            MetricsOp::CountOverTime => "count_over_time",
            MetricsOp::MinOverTime => "min_over_time",
            MetricsOp::MaxOverTime => "max_over_time",
            MetricsOp::AvgOverTime => "avg_over_time",
            MetricsOp::SumOverTime => "sum_over_time",
            MetricsOp::QuantileOverTime => "quantile_over_time",
            MetricsOp::HistogramOverTime => "histogram_over_time",
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) enum FirstStage {
    Aggregate {
        op: MetricsOp,
        attr: Option<Attr>,
        quantiles: Vec<f64>,
        by: Vec<Attr>,
    },
    Compare {
        filter: FieldExpr,
        top_n: i64,
        start: i64,
        end: i64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SecondStage {
    TopK(i64),
    BottomK(i64),
}

#[derive(Debug, Clone)]
pub(crate) struct Hint {
    pub name: String,
    pub value: Static,
}

#[derive(Debug, Clone)]
pub(crate) struct RootExpr {
    pub pipeline: Vec<PipelineElem>,
    pub metrics: Option<FirstStage>,
    pub second_stage: Option<SecondStage>,
    pub hints: Vec<Hint>,
}

const MAX_GROUP_BYS: usize = 5;

impl RootExpr {
    pub(crate) fn validate(&self) -> Result<(), String> {
        validate_pipeline(&self.pipeline)?;
        if let Some(m) = &self.metrics {
            match m {
                FirstStage::Aggregate {
                    op, quantiles, by, ..
                } => {
                    // As in Tempo, the operations that add a label of their own
                    // allow one group fewer.
                    let own_label = matches!(
                        op,
                        MetricsOp::HistogramOverTime | MetricsOp::QuantileOverTime | MetricsOp::AvgOverTime
                    );
                    if by.len() + own_label as usize > MAX_GROUP_BYS {
                        return Err(format!(
                            "metrics group by {} values not yet supported",
                            by.len()
                        ));
                    }
                    for q in quantiles {
                        if *q < 0.0 || *q > 1.0 {
                            return Err(format!("quantile must be between 0 and 1: {q}"));
                        }
                    }
                }
                FirstStage::Compare {
                    filter,
                    top_n,
                    start,
                    end,
                } => {
                    validate_filter(filter)?;
                    if *top_n <= 0 {
                        return Err(
                            "compare() top number of values must be integer greater than 0".into(),
                        );
                    }
                    if !(*start == 0 && *end == 0) {
                        if *start <= 0 || *end <= 0 {
                            return Err(
                                "compare() timestamps must be positive integer unix nanoseconds"
                                    .into(),
                            );
                        }
                        if end <= start {
                            return Err(
                                "compare() end timestamp must be greater than start timestamp"
                                    .into(),
                            );
                        }
                    }
                }
            }
        }
        if let Some(SecondStage::TopK(n) | SecondStage::BottomK(n)) = &self.second_stage
            && *n <= 0
        {
            return Err("limit must be greater than 0".into());
        }
        if matches!(self.metrics, Some(FirstStage::Compare { .. })) && self.second_stage.is_some() {
            return Err("`compare()` cannot be used with second stage functions".into());
        }
        Ok(())
    }
}

fn validate_filter(e: &FieldExpr) -> Result<(), String> {
    e.validate()?;
    let t = e.implied_type();
    if t != SType::Attribute && t != SType::Boolean {
        return Err(format!(
            "span filter field expressions must resolve to a boolean: {{ {e} }}"
        ));
    }
    Ok(())
}

fn validate_aggregate(a: &Aggregate) -> Result<(), String> {
    let Some(e) = &a.expr else {
        return Ok(());
    };
    e.validate()?;
    let t = e.implied_type();
    if t != SType::Attribute && !t.is_numeric() {
        return Err(format!(
            "aggregate field expressions must resolve to a number type: {a}"
        ));
    }
    if !e.references_span() {
        return Err(format!(
            "aggregate field expressions must reference the span: {a}"
        ));
    }
    Ok(())
}

fn validate_scalar(s: &ScalarExpr) -> Result<(), String> {
    match s {
        ScalarExpr::Aggregate(a) => validate_aggregate(a),
        ScalarExpr::Static(_) => Ok(()),
        ScalarExpr::Op { op, lhs, rhs } => {
            validate_scalar(lhs)?;
            validate_scalar(rhs)?;
            let (lt, rt) = (lhs.implied_type(), rhs.implied_type());
            if !lt.is_matching_operand(rt) {
                return Err(format!(
                    "binary operations must operate on the same type: {s}"
                ));
            }
            if !op.binary_types_valid(lt, rt) {
                return Err(format!("illegal operation for the given types: {s}"));
            }
            Ok(())
        }
        ScalarExpr::Pipeline(p) => validate_pipeline(p),
    }
}

fn validate_spanset(s: &SpansetExpr) -> Result<(), String> {
    match s {
        SpansetExpr::Filter(e) => validate_filter(e),
        SpansetExpr::Op { lhs, rhs, .. } => {
            validate_spanset(lhs)?;
            validate_spanset(rhs)
        }
        SpansetExpr::Pipeline(p) => validate_pipeline(p),
    }
}

/// Checks a comparison that stands as a pipeline element and builds its
/// scalar filter.
pub(crate) fn scalar_filter(
    op: Op,
    lhs: ScalarExpr,
    rhs: ScalarExpr,
) -> Result<PipelineElem, String> {
    validate_scalar(&lhs)?;
    validate_scalar(&rhs)?;
    let (lt, rt) = (lhs.implied_type(), rhs.implied_type());
    if !lt.is_matching_operand(rt) {
        return Err("binary operations must operate on the same type".into());
    }
    if !op.binary_types_valid(lt, rt) {
        return Err("illegal operation for the given types".into());
    }
    // Tempo's messages carry an unformatted "(%v)"; these name the type.
    match (lhs, rhs) {
        (ScalarExpr::Aggregate(agg), ScalarExpr::Static(value)) => {
            Ok(PipelineElem::ScalarFilter { op, agg, value })
        }
        (ScalarExpr::Aggregate(_), _) => {
            Err(format!("scalar filter rhs of type ({rt:?}) not yet supported"))
        }
        _ => Err(format!("scalar filter lhs of type ({lt:?}) not yet supported")),
    }
}

fn validate_pipeline(p: &[PipelineElem]) -> Result<(), String> {
    for e in p {
        match e {
            PipelineElem::Spanset(s) => validate_spanset(s)?,
            // checked by `scalar_filter` when parsed
            PipelineElem::ScalarFilter { .. } => {}
            PipelineElem::GroupBy(e) => {
                if !e.references_span() {
                    return Err(format!(
                        "grouping field expressions must reference the span: by({e})"
                    ));
                }
                e.validate()?;
            }
            PipelineElem::Coalesce => {}
            PipelineElem::Select(attrs) => {
                for a in attrs {
                    FieldExpr::Attr(a.clone()).validate()?;
                }
            }
            PipelineElem::Aggregate(a) => validate_aggregate(a)?,
        }
    }
    Ok(())
}
