//! A recursive descent parser for the TraceQL grammar in Tempo's `expr.y`.
//! Operator precedence follows the yacc declarations: `|` binds loosest, then
//! `&&`/`||` (one level, left associative), then comparison and structural
//! operators, `+ -`, unary `!`, `* / %`, and `^` (right associative).

use crate::ParseError;
use crate::ast::*;
use crate::lexer::{Lexer, Tok};
use crate::value::{self, OwnedVal};

/// The most tokens a query may have. Evaluation recurses once per operator,
/// so this bounds its stack depth.
const MAX_TOKENS: usize = 2048;

/// The deepest nesting of parentheses, unary operators and right associative
/// operators the parser recurses into.
const MAX_DEPTH: u32 = 128;

pub(crate) fn parse_root(src: &str) -> Result<RootExpr, ParseError> {
    let mut lexer = Lexer::new(src);
    let mut toks = Vec::new();
    loop {
        let (t, off) = lexer.next_token()?;
        let eof = t == Tok::Eof;
        toks.push((t, off));
        if eof {
            break;
        }
        if toks.len() > MAX_TOKENS {
            return Err(ParseError {
                message: format!("query is too long: more than {MAX_TOKENS} tokens"),
                offset: off,
            });
        }
    }
    let mut p = Parser { toks, pos: 0, depth: 0 };
    let root = p.root()?;
    root.validate().map_err(|m| ParseError {
        message: m,
        offset: 0,
    })?;
    Ok(root)
}

struct Parser {
    toks: Vec<(Tok, usize)>,
    pos: usize,
    depth: u32,
}

enum Node {
    Spanset(SpansetExpr),
    Scalar(ScalarExpr),
    Compare(Op, ScalarExpr, ScalarExpr),
    Elem(PipelineElem),
}

impl Parser {
    fn peek(&self) -> &Tok {
        &self.toks[self.pos].0
    }

    fn peek2(&self) -> &Tok {
        &self.toks[(self.pos + 1).min(self.toks.len() - 1)].0
    }

    fn offset(&self) -> usize {
        self.toks[self.pos].1
    }

    fn advance(&mut self) -> Tok {
        let t = self.toks[self.pos].0.clone();
        if self.pos < self.toks.len() - 1 {
            self.pos += 1;
        }
        t
    }

    fn err<T>(&self, msg: impl Into<String>) -> Result<T, ParseError> {
        Err(ParseError {
            message: msg.into(),
            offset: self.offset(),
        })
    }

    fn unexpected<T>(&self) -> Result<T, ParseError> {
        self.err(format!(
            "syntax error: unexpected {}",
            tok_name(self.peek())
        ))
    }

    /// Consumes the next token if `f` accepts it and returns what `f` makes of
    /// it; otherwise reports that token, which may be the end of input.
    fn take<T>(&mut self, f: impl FnOnce(&Tok) -> Option<T>) -> Result<T, ParseError> {
        match f(self.peek()) {
            Some(v) => {
                self.advance();
                Ok(v)
            }
            None => self.unexpected(),
        }
    }

    fn expect(&mut self, t: Tok) -> Result<(), ParseError> {
        if *self.peek() == t {
            self.advance();
            Ok(())
        } else {
            self.err(format!(
                "syntax error: unexpected {}, expecting {}",
                tok_name(self.peek()),
                tok_name(&t)
            ))
        }
    }

    fn root(&mut self) -> Result<RootExpr, ParseError> {
        let (nodes, metrics, second_stage) = self.pipeline(true)?;
        let pipeline = classify(nodes)?;
        if pipeline
            .iter()
            .any(|e| matches!(e, PipelineElem::Aggregate(_)))
        {
            return Err(ParseError {
                message: "syntax error: unexpected aggregate".into(),
                offset: 0,
            });
        }
        let mut hints = Vec::new();
        while *self.peek() == Tok::With {
            hints = self.hints()?;
        }
        if *self.peek() != Tok::Eof {
            return self.unexpected();
        }
        Ok(RootExpr {
            pipeline,
            metrics,
            second_stage,
            hints,
        })
    }

    fn hints(&mut self) -> Result<Vec<Hint>, ParseError> {
        self.expect(Tok::With)?;
        self.expect(Tok::OpenParens)?;
        let mut out = Vec::new();
        loop {
            let name = self.take(|t| match t {
                Tok::Ident(n) => Some(n.clone()),
                _ => None,
            })?;
            self.expect(Tok::Eq)?;
            let Some(value) = self.static_value() else {
                return self.unexpected();
            };
            out.push(Hint { name, value });
            let more = self.take(|t| match t {
                Tok::Comma => Some(true),
                Tok::CloseParens => Some(false),
                _ => None,
            })?;
            if !more {
                break;
            }
        }
        Ok(out)
    }

    fn static_value(&mut self) -> Option<Static> {
        let s = match self.peek() {
            Tok::Str(s) => Static::Str(s.clone()),
            Tok::Int(i) => Static::Int(*i),
            Tok::Float(f) => Static::Float(*f),
            Tok::True => Static::Bool(true),
            Tok::False => Static::Bool(false),
            Tok::Duration(d) => Static::Duration(*d),
            Tok::StatusOk => Static::Status(TStatus::Ok as i64),
            Tok::StatusError => Static::Status(TStatus::Error as i64),
            Tok::StatusUnset => Static::Status(TStatus::Unset as i64),
            Tok::KindUnspecified => Static::Kind(TKind::Unspecified as i64),
            Tok::KindInternal => Static::Kind(TKind::Internal as i64),
            Tok::KindServer => Static::Kind(TKind::Server as i64),
            Tok::KindClient => Static::Kind(TKind::Client as i64),
            Tok::KindProducer => Static::Kind(TKind::Producer as i64),
            Tok::KindConsumer => Static::Kind(TKind::Consumer as i64),
            _ => return None,
        };
        self.advance();
        Some(s)
    }

    /// Parses `element (| element)*`. At the top level a metrics function may
    /// end the pipeline, optionally followed by a second stage.
    #[allow(clippy::type_complexity)]
    fn pipeline(
        &mut self,
        top: bool,
    ) -> Result<(Vec<Node>, Option<FirstStage>, Option<SecondStage>), ParseError> {
        if *self.peek() == Tok::Coalesce {
            return self.unexpected();
        }
        let mut nodes = vec![self.element()?];
        let mut metrics = None;
        let mut second = None;
        while *self.peek() == Tok::Pipe {
            self.advance();
            if top && is_metrics_fn(self.peek()) {
                metrics = Some(self.first_stage()?);
                if *self.peek() == Tok::Pipe && matches!(self.peek2(), Tok::TopK | Tok::BottomK) {
                    self.advance();
                    second = Some(self.second_stage()?);
                }
                break;
            }
            nodes.push(self.element()?);
        }
        Ok((nodes, metrics, second))
    }

    fn element(&mut self) -> Result<Node, ParseError> {
        match self.peek() {
            Tok::By => {
                self.advance();
                self.expect(Tok::OpenParens)?;
                let e = self.field(0)?;
                self.expect(Tok::CloseParens)?;
                Ok(Node::Elem(PipelineElem::GroupBy(e)))
            }
            Tok::Coalesce => {
                self.advance();
                self.expect(Tok::OpenParens)?;
                self.expect(Tok::CloseParens)?;
                Ok(Node::Elem(PipelineElem::Coalesce))
            }
            Tok::Select => {
                self.advance();
                self.expect(Tok::OpenParens)?;
                let attrs = self.attribute_list()?;
                self.expect(Tok::CloseParens)?;
                Ok(Node::Elem(PipelineElem::Select(attrs)))
            }
            _ => self.mixed(0),
        }
    }

    /// Runs `f` one nesting level deeper, failing past `MAX_DEPTH`.
    fn nested<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T, ParseError>) -> Result<T, ParseError> {
        if self.depth >= MAX_DEPTH {
            return self.err(format!("query is nested more than {MAX_DEPTH} levels deep"));
        }
        self.depth += 1;
        let r = f(self);
        self.depth -= 1;
        r
    }

    fn mixed(&mut self, min: u8) -> Result<Node, ParseError> {
        self.nested(|p| p.mixed_inner(min))
    }

    fn mixed_inner(&mut self, min: u8) -> Result<Node, ParseError> {
        let mut lhs = self.mixed_primary()?;
        while let Some((prec, right)) = mixed_prec(self.peek()) {
            if prec < min {
                break;
            }
            let off = self.offset();
            let tok = self.advance();
            let rhs = self.mixed(if right { prec } else { prec + 1 })?;
            lhs = combine(tok, lhs, rhs).map_err(|m| ParseError {
                message: m,
                offset: off,
            })?;
        }
        Ok(lhs)
    }

    fn mixed_primary(&mut self) -> Result<Node, ParseError> {
        match self.peek().clone() {
            Tok::OpenBrace => {
                self.advance();
                if *self.peek() == Tok::CloseBrace {
                    self.advance();
                    return Ok(Node::Spanset(SpansetExpr::Filter(FieldExpr::Static(
                        Static::Bool(true),
                    ))));
                }
                let e = self.field(0)?;
                self.expect(Tok::CloseBrace)?;
                Ok(Node::Spanset(SpansetExpr::Filter(e)))
            }
            Tok::OpenParens => {
                self.advance();
                let (mut nodes, _, _) = self.pipeline(false)?;
                self.expect(Tok::CloseParens)?;
                if nodes.len() == 1 {
                    return Ok(match nodes.pop().unwrap() {
                        Node::Elem(e) => Node::Spanset(SpansetExpr::Pipeline(vec![e])),
                        other => other,
                    });
                }
                if let Some(Node::Scalar(ScalarExpr::Aggregate(_))) = nodes.last() {
                    let elems = classify(nodes)?;
                    return Ok(Node::Scalar(ScalarExpr::Pipeline(elems)));
                }
                let elems = classify(nodes)?;
                Ok(Node::Spanset(SpansetExpr::Pipeline(elems)))
            }
            Tok::Count | Tok::Avg | Tok::Max | Tok::Min | Tok::Sum => {
                Ok(Node::Scalar(ScalarExpr::Aggregate(self.aggregate()?)))
            }
            Tok::Int(i) => {
                self.advance();
                Ok(Node::Scalar(ScalarExpr::Static(Static::Int(i))))
            }
            Tok::Float(f) => {
                self.advance();
                Ok(Node::Scalar(ScalarExpr::Static(Static::Float(f))))
            }
            Tok::Duration(d) => {
                self.advance();
                Ok(Node::Scalar(ScalarExpr::Static(Static::Duration(d))))
            }
            Tok::Sub => {
                self.advance();
                let s = self.take(|t| match t {
                    Tok::Int(i) => Some(Static::Int(-i)),
                    Tok::Float(f) => Some(Static::Float(-f)),
                    Tok::Duration(d) => Some(Static::Duration(-d)),
                    _ => None,
                })?;
                Ok(Node::Scalar(ScalarExpr::Static(s)))
            }
            _ => self.unexpected(),
        }
    }

    fn aggregate(&mut self) -> Result<Aggregate, ParseError> {
        let op = match self.advance() {
            Tok::Count => AggOp::Count,
            Tok::Avg => AggOp::Avg,
            Tok::Max => AggOp::Max,
            Tok::Min => AggOp::Min,
            Tok::Sum => AggOp::Sum,
            _ => unreachable!(),
        };
        self.expect(Tok::OpenParens)?;
        if op == AggOp::Count {
            self.expect(Tok::CloseParens)?;
            return Ok(Aggregate { op, expr: None });
        }
        let e = self.field(0)?;
        self.expect(Tok::CloseParens)?;
        Ok(Aggregate { op, expr: Some(e) })
    }

    fn first_stage(&mut self) -> Result<FirstStage, ParseError> {
        let tok = self.advance();
        self.expect(Tok::OpenParens)?;
        let op = match tok {
            Tok::Rate => MetricsOp::Rate,
            Tok::CountOverTime => MetricsOp::CountOverTime,
            Tok::MinOverTime => MetricsOp::MinOverTime,
            Tok::MaxOverTime => MetricsOp::MaxOverTime,
            Tok::AvgOverTime => MetricsOp::AvgOverTime,
            Tok::SumOverTime => MetricsOp::SumOverTime,
            Tok::QuantileOverTime => MetricsOp::QuantileOverTime,
            Tok::HistogramOverTime => MetricsOp::HistogramOverTime,
            Tok::Compare => {
                self.expect(Tok::OpenBrace)?;
                let filter = if *self.peek() == Tok::CloseBrace {
                    FieldExpr::Static(Static::Bool(true))
                } else {
                    self.field(0)?
                };
                self.expect(Tok::CloseBrace)?;
                let mut ints = Vec::new();
                while *self.peek() == Tok::Comma {
                    self.advance();
                    ints.push(self.take(|t| match t {
                        Tok::Int(i) => Some(*i),
                        _ => None,
                    })?);
                }
                self.expect(Tok::CloseParens)?;
                let (top_n, start, end) = match ints.as_slice() {
                    [] => (10, 0, 0),
                    [n] => (*n, 0, 0),
                    [n, s, e] => (*n, *s, *e),
                    _ => return self.err("syntax error: unexpected ,"),
                };
                return Ok(FirstStage::Compare {
                    filter,
                    top_n,
                    start,
                    end,
                });
            }
            _ => unreachable!(),
        };
        let mut attr = None;
        let mut quantiles = Vec::new();
        if !matches!(op, MetricsOp::Rate | MetricsOp::CountOverTime) {
            attr = Some(self.attribute()?);
        }
        if op == MetricsOp::QuantileOverTime {
            self.expect(Tok::Comma)?;
            loop {
                quantiles.push(self.take(|t| match t {
                    Tok::Int(i) => Some(*i as f64),
                    Tok::Float(f) => Some(*f),
                    _ => None,
                })?);
                if *self.peek() == Tok::Comma {
                    self.advance();
                } else {
                    break;
                }
            }
        }
        self.expect(Tok::CloseParens)?;
        let mut by = Vec::new();
        if *self.peek() == Tok::By {
            self.advance();
            self.expect(Tok::OpenParens)?;
            by = self.attribute_list()?;
            self.expect(Tok::CloseParens)?;
        }
        Ok(FirstStage::Aggregate {
            op,
            attr,
            quantiles,
            by,
        })
    }

    fn second_stage(&mut self) -> Result<SecondStage, ParseError> {
        let tok = self.advance();
        self.expect(Tok::OpenParens)?;
        let n = self.take(|t| match t {
            Tok::Int(i) => Some(*i),
            _ => None,
        })?;
        self.expect(Tok::CloseParens)?;
        Ok(match tok {
            Tok::TopK => SecondStage::TopK(n),
            _ => SecondStage::BottomK(n),
        })
    }

    fn attribute_list(&mut self) -> Result<Vec<Attr>, ParseError> {
        let mut out = vec![self.attribute()?];
        while *self.peek() == Tok::Comma {
            self.advance();
            out.push(self.attribute()?);
        }
        Ok(out)
    }

    fn attribute(&mut self) -> Result<Attr, ParseError> {
        match self.field_primary_attr()? {
            Some(a) => Ok(a),
            None => self.unexpected(),
        }
    }

    /// Parses an intrinsic, scoped intrinsic or attribute field if one starts here.
    fn field_primary_attr(&mut self) -> Result<Option<Attr>, ParseError> {
        let intr = match self.peek() {
            Tok::IDuration => Some(Intrinsic::Duration),
            Tok::ChildCount => Some(Intrinsic::ChildCount),
            Tok::Name => Some(Intrinsic::Name),
            Tok::Status => Some(Intrinsic::Status),
            Tok::StatusMessage => Some(Intrinsic::StatusMessage),
            Tok::Kind => Some(Intrinsic::Kind),
            Tok::Parent => Some(Intrinsic::Parent),
            Tok::RootName => Some(Intrinsic::TraceRootSpan),
            Tok::RootServiceName => Some(Intrinsic::TraceRootService),
            Tok::TraceDuration => Some(Intrinsic::TraceDuration),
            Tok::NestedSetLeft => Some(Intrinsic::NestedSetLeft),
            Tok::NestedSetRight => Some(Intrinsic::NestedSetRight),
            Tok::NestedSetParent => Some(Intrinsic::NestedSetParent),
            _ => None,
        };
        if let Some(i) = intr {
            self.advance();
            return Ok(Some(Attr::intrinsic(i)));
        }
        let scoped = matches!(
            self.peek(),
            Tok::TraceColon
                | Tok::SpanColon
                | Tok::EventColon
                | Tok::LinkColon
                | Tok::InstrumentationColon
        );
        if scoped {
            let scope = self.advance();
            let i = self.take(|field| {
                Some(match (&scope, field) {
                    (Tok::TraceColon, Tok::IDuration) => Intrinsic::TraceDuration,
                    (Tok::TraceColon, Tok::RootName) => Intrinsic::TraceRootSpan,
                    (Tok::TraceColon, Tok::RootService) => Intrinsic::TraceRootService,
                    (Tok::TraceColon, Tok::Id) => Intrinsic::TraceId,
                    (Tok::SpanColon, Tok::IDuration) => Intrinsic::Duration,
                    (Tok::SpanColon, Tok::Name) => Intrinsic::Name,
                    (Tok::SpanColon, Tok::Kind) => Intrinsic::Kind,
                    (Tok::SpanColon, Tok::Status) => Intrinsic::Status,
                    (Tok::SpanColon, Tok::StatusMessage) => Intrinsic::StatusMessage,
                    (Tok::SpanColon, Tok::Id) => Intrinsic::SpanId,
                    (Tok::SpanColon, Tok::ParentId) => Intrinsic::ParentId,
                    (Tok::EventColon, Tok::Name) => Intrinsic::EventName,
                    (Tok::EventColon, Tok::TimeSinceStart) => Intrinsic::EventTimeSinceStart,
                    (Tok::LinkColon, Tok::TraceId) => Intrinsic::LinkTraceId,
                    (Tok::LinkColon, Tok::SpanId) => Intrinsic::LinkSpanId,
                    (Tok::InstrumentationColon, Tok::Name) => Intrinsic::InstrumentationName,
                    (Tok::InstrumentationColon, Tok::Version) => Intrinsic::InstrumentationVersion,
                    _ => return None,
                })
            })?;
            return Ok(Some(Attr::intrinsic(i)));
        }
        let (mut scope, parent) = match self.peek() {
            Tok::Dot => (Scope::None, false),
            Tok::ResourceDot => (Scope::Resource, false),
            Tok::SpanDot => (Scope::Span, false),
            Tok::EventDot => (Scope::Event, false),
            Tok::LinkDot => (Scope::Link, false),
            Tok::InstrumentationDot => (Scope::Instrumentation, false),
            Tok::ParentDot => (Scope::None, true),
            _ => return Ok(None),
        };
        self.advance();
        if parent {
            match self.peek() {
                Tok::ResourceDot => {
                    self.advance();
                    scope = Scope::Resource;
                }
                Tok::SpanDot => {
                    self.advance();
                    scope = Scope::Span;
                }
                _ => {}
            }
        }
        let name = self.take(|t| match t {
            Tok::Ident(n) => Some(n.clone()),
            _ => None,
        })?;
        self.expect(Tok::EndAttribute)?;
        Ok(Some(Attr::scoped(scope, parent, &name)))
    }

    fn field(&mut self, min: u8) -> Result<FieldExpr, ParseError> {
        self.nested(|p| p.field_inner(min))
    }

    fn field_inner(&mut self, min: u8) -> Result<FieldExpr, ParseError> {
        let mut lhs = self.field_prefix()?;
        loop {
            if *self.peek() == Tok::Neq && *self.peek2() == Tok::Nil && min <= 2 {
                self.advance();
                self.advance();
                lhs = new_unary(Op::Exists, lhs);
                continue;
            }
            let Some((prec, right, op)) = field_prec(self.peek()) else {
                break;
            };
            if prec < min {
                break;
            }
            self.advance();
            let rhs = self.field(if right { prec } else { prec + 1 })?;
            lhs = new_binary(op, lhs, rhs);
        }
        Ok(lhs)
    }

    fn field_prefix(&mut self) -> Result<FieldExpr, ParseError> {
        match self.peek() {
            Tok::Sub => {
                self.advance();
                let e = self.field(4)?;
                Ok(new_unary(Op::Sub, e))
            }
            Tok::Not => {
                self.advance();
                let e = self.field(5)?;
                Ok(new_unary(Op::Not, e))
            }
            Tok::Nil => {
                self.advance();
                match (self.peek().clone(), self.peek2().clone()) {
                    (Tok::Neq, Tok::Nil) | (Tok::Eq, Tok::Nil) => {
                        self.advance();
                        self.advance();
                        Ok(FieldExpr::Static(Static::Bool(false)))
                    }
                    (Tok::Neq, _) => {
                        self.advance();
                        let e = self.field(3)?;
                        Ok(new_unary(Op::Exists, e))
                    }
                    _ => self.unexpected(),
                }
            }
            Tok::OpenParens => {
                self.advance();
                let e = self.field(0)?;
                self.expect(Tok::CloseParens)?;
                Ok(e)
            }
            _ => {
                if let Some(s) = self.static_value() {
                    return Ok(FieldExpr::Static(s));
                }
                match self.field_primary_attr()? {
                    Some(a) => Ok(FieldExpr::Attr(a)),
                    None => self.unexpected(),
                }
            }
        }
    }
}

fn is_metrics_fn(t: &Tok) -> bool {
    matches!(
        t,
        Tok::Rate
            | Tok::CountOverTime
            | Tok::MinOverTime
            | Tok::MaxOverTime
            | Tok::AvgOverTime
            | Tok::SumOverTime
            | Tok::QuantileOverTime
            | Tok::HistogramOverTime
            | Tok::Compare
    )
}

fn classify(nodes: Vec<Node>) -> Result<Vec<PipelineElem>, ParseError> {
    let n = nodes.len();
    let mut out = Vec::with_capacity(n);
    for (i, node) in nodes.into_iter().enumerate() {
        out.push(match node {
            Node::Spanset(s) => PipelineElem::Spanset(s),
            Node::Compare(op, lhs, rhs) => {
                scalar_filter(op, lhs, rhs).map_err(|m| ParseError {
                    message: m,
                    offset: 0,
                })?
            }
            Node::Elem(e) => e,
            Node::Scalar(ScalarExpr::Aggregate(a)) if i == n - 1 && n > 1 => {
                PipelineElem::Aggregate(a)
            }
            Node::Scalar(_) => {
                return Err(ParseError {
                    message: "syntax error: unexpected scalar expression".into(),
                    offset: 0,
                });
            }
        });
    }
    Ok(out)
}

fn mixed_prec(t: &Tok) -> Option<(u8, bool)> {
    Some(match t {
        Tok::And | Tok::Or => (1, false),
        Tok::Eq
        | Tok::Neq
        | Tok::Lt
        | Tok::Lte
        | Tok::Gt
        | Tok::Gte
        | Tok::Nre
        | Tok::Re
        | Tok::Desc
        | Tok::Ance
        | Tok::Sibl
        | Tok::NotChild
        | Tok::NotParent
        | Tok::NotDesc
        | Tok::NotAnce
        | Tok::UnionChild
        | Tok::UnionParent
        | Tok::UnionDesc
        | Tok::UnionAnce
        | Tok::UnionSibl => (2, false),
        Tok::Add | Tok::Sub => (3, false),
        Tok::Mul | Tok::Div | Tok::Mod => (4, false),
        Tok::Pow => (5, true),
        _ => return None,
    })
}

fn field_prec(t: &Tok) -> Option<(u8, bool, Op)> {
    Some(match t {
        Tok::Or => (1, false, Op::Or),
        Tok::And => (1, false, Op::And),
        Tok::Eq => (2, false, Op::Equal),
        Tok::Neq => (2, false, Op::NotEqual),
        Tok::Lt => (2, false, Op::Less),
        Tok::Lte => (2, false, Op::LessEqual),
        Tok::Gt => (2, false, Op::Greater),
        Tok::Gte => (2, false, Op::GreaterEqual),
        Tok::Re => (2, false, Op::Regex),
        Tok::Nre => (2, false, Op::NotRegex),
        Tok::Add => (3, false, Op::Add),
        Tok::Sub => (3, false, Op::Sub),
        Tok::Mul => (5, false, Op::Mult),
        Tok::Div => (5, false, Op::Div),
        Tok::Mod => (5, false, Op::Mod),
        Tok::Pow => (6, true, Op::Power),
        _ => return None,
    })
}

fn combine(tok: Tok, lhs: Node, rhs: Node) -> Result<Node, String> {
    use SpansetOp as S;
    match (lhs, rhs) {
        (Node::Spanset(l), Node::Spanset(r)) => {
            let op = match tok {
                Tok::And => S::And,
                Tok::Or => S::Union,
                Tok::Gt => S::Child,
                Tok::Lt => S::Parent,
                Tok::Desc => S::Descendant,
                Tok::Ance => S::Ancestor,
                Tok::Sibl => S::Sibling,
                Tok::NotChild => S::NotChild,
                Tok::NotParent => S::NotParent,
                Tok::NotDesc => S::NotDescendant,
                Tok::NotAnce => S::NotAncestor,
                Tok::Nre => S::NotSibling,
                Tok::UnionChild => S::UnionChild,
                Tok::UnionParent => S::UnionParent,
                Tok::UnionDesc => S::UnionDescendant,
                Tok::UnionAnce => S::UnionAncestor,
                Tok::UnionSibl => S::UnionSibling,
                t => return Err(format!("syntax error: unexpected {}", tok_name(&t))),
            };
            Ok(Node::Spanset(SpansetExpr::Op {
                op,
                lhs: Box::new(l),
                rhs: Box::new(r),
            }))
        }
        (Node::Scalar(l), Node::Scalar(r)) => {
            use Op::*;
            match field_prec(&tok).map(|(_, _, op)| op) {
                Some(op @ (Equal | NotEqual | Less | LessEqual | Greater | GreaterEqual)) => {
                    Ok(Node::Compare(op, l, r))
                }
                Some(op @ (Add | Sub | Mult | Div | Mod | Power)) => Ok(Node::Scalar(ScalarExpr::Op {
                    op,
                    lhs: Box::new(l),
                    rhs: Box::new(r),
                })),
                _ => Err(format!("syntax error: unexpected {}", tok_name(&tok))),
            }
        }
        _ => Err(format!("syntax error: unexpected {}", tok_name(&tok))),
    }
}

/// Builds a binary operation and folds it to a static when it does not
/// reference the span and validates, as Tempo's `newBinaryOperation` does.
fn new_binary(op: Op, lhs: FieldExpr, rhs: FieldExpr) -> FieldExpr {
    let regex = match (&op, &rhs) {
        (Op::Regex | Op::NotRegex, FieldExpr::Static(Static::Str(s))) => {
            value::compile_regex(s).ok()
        }
        _ => None,
    };
    fold(FieldExpr::Binary {
        op,
        lhs: Box::new(lhs),
        rhs: Box::new(rhs),
        regex,
    })
}

fn new_unary(op: Op, expr: FieldExpr) -> FieldExpr {
    fold(FieldExpr::Unary {
        op,
        expr: Box::new(expr),
    })
}

/// Replaces a valid expression that reads no span by its value.
fn fold(e: FieldExpr) -> FieldExpr {
    if e.references_span() || e.validate().is_err() {
        return e;
    }
    match crate::eval::eval_static(&e).map(|v| v.to_static()) {
        Ok(OwnedVal::Static(s)) => FieldExpr::Static(s),
        _ => e,
    }
}

fn tok_name(t: &Tok) -> String {
    match t {
        Tok::Ident(s) => format!("IDENTIFIER({s})"),
        Tok::Str(s) => format!("STRING({s:?})"),
        Tok::Int(i) => format!("INTEGER({i})"),
        Tok::Float(f) => format!("FLOAT({f})"),
        Tok::Duration(d) => format!("DURATION({})", value::go_duration_string(*d)),
        Tok::Eof => "$end".into(),
        Tok::EndAttribute => "END_ATTRIBUTE".into(),
        other => format!("{other:?}"),
    }
}
