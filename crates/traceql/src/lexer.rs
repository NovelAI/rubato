//! TraceQL lexer. It follows Tempo's lexer (`pkg/traceql/lexer.go`), which is
//! built on Go's `text/scanner`: identifiers, numbers, strings and single runes
//! are scanned first, then runes are glued together greedily while the joined
//! text is a known token. After a `.` or a scoped prefix such as `span.` the
//! lexer switches into attribute mode and reads an attribute name.

use crate::ParseError;

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Tok {
    Ident(String),
    Str(String),
    Int(i64),
    Float(f64),
    Duration(i64),
    EndAttribute,
    Eof,
    // punctuation
    Comma,
    Dot,
    OpenBrace,
    CloseBrace,
    OpenParens,
    CloseParens,
    Eq,
    Neq,
    Re,
    Nre,
    Gt,
    Gte,
    Lt,
    Lte,
    Add,
    Sub,
    Div,
    Mod,
    Mul,
    Pow,
    And,
    Or,
    Not,
    Pipe,
    Desc,
    Ance,
    Sibl,
    NotChild,
    NotParent,
    NotDesc,
    NotAnce,
    UnionSibl,
    UnionChild,
    UnionParent,
    UnionDesc,
    UnionAnce,
    // keywords
    True,
    False,
    Nil,
    StatusOk,
    StatusError,
    StatusUnset,
    KindUnspecified,
    KindInternal,
    KindServer,
    KindClient,
    KindProducer,
    KindConsumer,
    IDuration,
    ChildCount,
    Name,
    Status,
    StatusMessage,
    Kind,
    RootName,
    RootServiceName,
    RootService,
    TraceDuration,
    NestedSetLeft,
    NestedSetRight,
    NestedSetParent,
    Id,
    TraceId,
    SpanId,
    ParentId,
    TimeSinceStart,
    Version,
    Parent,
    ParentDot,
    ResourceDot,
    SpanDot,
    TraceColon,
    SpanColon,
    EventColon,
    LinkColon,
    InstrumentationColon,
    EventDot,
    LinkDot,
    InstrumentationDot,
    Count,
    Avg,
    Max,
    Min,
    Sum,
    By,
    Coalesce,
    Select,
    Rate,
    CountOverTime,
    MinOverTime,
    MaxOverTime,
    AvgOverTime,
    SumOverTime,
    QuantileOverTime,
    HistogramOverTime,
    Compare,
    TopK,
    BottomK,
    With,
}

fn lookup(s: &str) -> Option<Tok> {
    use Tok::*;
    Some(match s {
        "," => Comma,
        "." => Dot,
        "{" => OpenBrace,
        "}" => CloseBrace,
        "(" => OpenParens,
        ")" => CloseParens,
        "=" => Eq,
        "!=" => Neq,
        "=~" => Re,
        "!~" => Nre,
        ">" => Gt,
        ">=" => Gte,
        "<" => Lt,
        "<=" => Lte,
        "+" => Add,
        "-" => Sub,
        "/" => Div,
        "%" => Mod,
        "*" => Mul,
        "^" => Pow,
        "true" => True,
        "false" => False,
        "nil" => Nil,
        "ok" => StatusOk,
        "error" => StatusError,
        "unset" => StatusUnset,
        "unspecified" => KindUnspecified,
        "internal" => KindInternal,
        "server" => KindServer,
        "client" => KindClient,
        "producer" => KindProducer,
        "consumer" => KindConsumer,
        "&&" => And,
        "||" => Or,
        "!" => Not,
        "|" => Pipe,
        ">>" => Desc,
        "<<" => Ance,
        "~" => Sibl,
        "!>" => NotChild,
        "!<" => NotParent,
        "!>>" => NotDesc,
        "!<<" => NotAnce,
        "&~" => UnionSibl,
        "&>" => UnionChild,
        "&<" => UnionParent,
        "&>>" => UnionDesc,
        "&<<" => UnionAnce,
        "duration" => IDuration,
        "childCount" => ChildCount,
        "name" => Name,
        "status" => Status,
        "statusMessage" => StatusMessage,
        "kind" => Kind,
        "rootName" => RootName,
        "rootServiceName" => RootServiceName,
        "rootService" => RootService,
        "traceDuration" => TraceDuration,
        "nestedSetLeft" => NestedSetLeft,
        "nestedSetRight" => NestedSetRight,
        "nestedSetParent" => NestedSetParent,
        "id" => Id,
        "traceID" => TraceId,
        "spanID" => SpanId,
        "parentID" => ParentId,
        "timeSinceStart" => TimeSinceStart,
        "version" => Version,
        "parent" => Parent,
        "parent." => ParentDot,
        "resource." => ResourceDot,
        "span." => SpanDot,
        "trace:" => TraceColon,
        "span:" => SpanColon,
        "event:" => EventColon,
        "link:" => LinkColon,
        "instrumentation:" => InstrumentationColon,
        "event." => EventDot,
        "link." => LinkDot,
        "instrumentation." => InstrumentationDot,
        "count" => Count,
        "avg" => Avg,
        "max" => Max,
        "min" => Min,
        "sum" => Sum,
        "by" => By,
        "coalesce" => Coalesce,
        "select" => Select,
        "rate" => Rate,
        "count_over_time" => CountOverTime,
        "min_over_time" => MinOverTime,
        "max_over_time" => MaxOverTime,
        "avg_over_time" => AvgOverTime,
        "sum_over_time" => SumOverTime,
        "quantile_over_time" => QuantileOverTime,
        "histogram_over_time" => HistogramOverTime,
        "compare" => Compare,
        "topk" => TopK,
        "bottomk" => BottomK,
        "with" => With,
        _ => return None,
    })
}

fn starts_attribute(t: &Tok) -> bool {
    matches!(
        t,
        Tok::Dot
            | Tok::ResourceDot
            | Tok::SpanDot
            | Tok::ParentDot
            | Tok::EventDot
            | Tok::LinkDot
            | Tok::InstrumentationDot
    )
}

fn is_scope_token(t: &Tok) -> bool {
    matches!(
        t,
        Tok::ParentDot
            | Tok::SpanDot
            | Tok::ResourceDot
            | Tok::SpanColon
            | Tok::TraceColon
            | Tok::EventColon
            | Tok::LinkColon
            | Tok::InstrumentationColon
            | Tok::EventDot
            | Tok::LinkDot
            | Tok::InstrumentationDot
    )
}

fn is_attribute_rune(c: Option<char>) -> bool {
    match c {
        None => false,
        Some(c) if c.is_whitespace() => false,
        Some('{' | '}' | '(' | ')' | '=' | '~' | '!' | '<' | '>' | '&' | '|' | '^' | ',') => false,
        Some(_) => true,
    }
}

fn is_duration_rune(c: char) -> bool {
    matches!(c, 'n' | 's' | 'u' | 'm' | 'h' | 'µ' | 'd' | 'w' | 'y')
}

pub(crate) struct Lexer<'s> {
    src: &'s str,
    pos: usize,
    parsing_attribute: bool,
    current_scope_parent: bool,
}

impl<'s> Lexer<'s> {
    pub(crate) fn new(src: &'s str) -> Self {
        Lexer {
            src,
            pos: 0,
            parsing_attribute: false,
            current_scope_parent: false,
        }
    }

    fn peek(&self) -> Option<char> {
        self.src[self.pos..].chars().next()
    }

    fn peek_at(&self, pos: usize) -> Option<char> {
        self.src.get(pos..).and_then(|s| s.chars().next())
    }

    fn next_char(&mut self) -> Option<char> {
        let c = self.peek()?;
        self.pos += c.len_utf8();
        Some(c)
    }

    fn err(&self, msg: impl Into<String>, offset: usize) -> ParseError {
        ParseError {
            message: msg.into(),
            offset,
        }
    }

    /// Returns the next token and its byte offset.
    pub(crate) fn next_token(&mut self) -> Result<(Tok, usize), ParseError> {
        if self.parsing_attribute && !is_attribute_rune(self.peek()) {
            self.parsing_attribute = false;
            return Ok((Tok::EndAttribute, self.pos));
        }
        if self.parsing_attribute {
            let start = self.pos;
            if self.current_scope_parent
                && let Some(tok) = self.try_scope_attribute()
            {
                self.current_scope_parent = false;
                return Ok((tok, start));
            }
            let name = self.parse_attribute()?;
            return Ok((Tok::Ident(name), start));
        }

        self.skip_whitespace_and_comments()?;
        let start = self.pos;
        let Some(c) = self.peek() else {
            return Ok((Tok::Eof, start));
        };

        if c.is_alphabetic() || c == '_' {
            while let Some(c) = self.peek() {
                if c.is_alphanumeric() || c == '_' {
                    self.next_char();
                } else {
                    break;
                }
            }
        } else if c.is_ascii_digit()
            || (c == '.'
                && self
                    .peek_at(self.pos + 1)
                    .is_some_and(|d| d.is_ascii_digit()))
        {
            return self.scan_number(start);
        } else if c == '"' {
            let s = self.scan_string(start)?;
            return Ok((Tok::Str(s), start));
        } else if c == '`' {
            self.next_char();
            let body_start = self.pos;
            loop {
                match self.next_char() {
                    None => return Err(self.err("literal not terminated", start)),
                    Some('`') => break,
                    Some(_) => {}
                }
            }
            let s = self.src[body_start..self.pos - 1].replace('\r', "");
            return Ok((Tok::Str(s), start));
        } else {
            self.next_char();
        }

        // glue runes while the joined text is a known token
        let mut tok = lookup(&self.src[start..self.pos]);
        while let Some(p) = self.peek() {
            match lookup(&self.src[start..self.pos + p.len_utf8()]) {
                Some(t) => {
                    tok = Some(t);
                    self.next_char();
                }
                None => break,
            }
        }
        match tok {
            Some(t) => {
                if is_scope_token(&t) {
                    self.current_scope_parent = t == Tok::ParentDot;
                }
                self.parsing_attribute = starts_attribute(&t);
                Ok((t, start))
            }
            None => Ok((Tok::Ident(self.src[start..self.pos].to_string()), start)),
        }
    }

    fn skip_whitespace_and_comments(&mut self) -> Result<(), ParseError> {
        loop {
            match self.peek() {
                Some(' ' | '\t' | '\n' | '\r') => {
                    self.next_char();
                }
                Some('/') if self.peek_at(self.pos + 1) == Some('/') => {
                    while let Some(c) = self.next_char() {
                        if c == '\n' {
                            break;
                        }
                    }
                }
                Some('/') if self.peek_at(self.pos + 1) == Some('*') => {
                    let start = self.pos;
                    self.pos += 2;
                    loop {
                        match self.next_char() {
                            None => return Err(self.err("comment not terminated", start)),
                            Some('*') if self.peek() == Some('/') => {
                                self.next_char();
                                break;
                            }
                            Some(_) => {}
                        }
                    }
                }
                _ => return Ok(()),
            }
        }
    }

    /// Scans a number as Go's text/scanner does and converts it as Tempo
    /// does, with strconv.Atoi or strconv.ParseFloat: underscores and
    /// hexadecimal integers are refused, hexadecimal floats such as `0x1p2`
    /// are accepted, and a float out of range is refused.
    fn scan_number(&mut self, start: usize) -> Result<(Tok, usize), ParseError> {
        let bytes = self.src.as_bytes();
        if bytes[self.pos] == b'0' && matches!(bytes.get(self.pos + 1), Some(b'x' | b'X')) {
            self.pos += 2;
            let hex = |c: char| c.is_ascii_hexdigit() || c == '_';
            while self.peek().is_some_and(hex) {
                self.pos += 1;
            }
            if self.peek() == Some('.') {
                self.pos += 1;
                while self.peek().is_some_and(hex) {
                    self.pos += 1;
                }
            }
            if matches!(self.peek(), Some('p' | 'P')) {
                self.pos += 1;
                if matches!(self.peek(), Some('+' | '-')) {
                    self.pos += 1;
                }
                while self.peek().is_some_and(|c| c.is_ascii_digit()) {
                    self.pos += 1;
                }
            }
            let text = &self.src[start..self.pos];
            return match parse_hex_float(text) {
                Some(v) => Ok((Tok::Float(v), start)),
                None => Err(self.err(format!("invalid number {text}"), start)),
            };
        }
        let mut is_float = false;
        while self.peek().is_some_and(|c| c.is_ascii_digit() || c == '_') {
            self.pos += 1;
        }
        if self.peek() == Some('.') {
            is_float = true;
            self.pos += 1;
            while self.peek().is_some_and(|c| c.is_ascii_digit() || c == '_') {
                self.pos += 1;
            }
        }
        if matches!(self.peek(), Some('e' | 'E')) {
            let save = self.pos;
            self.pos += 1;
            if matches!(self.peek(), Some('+' | '-')) {
                self.pos += 1;
            }
            if self.peek().is_some_and(|c| c.is_ascii_digit()) {
                is_float = true;
                while self.peek().is_some_and(|c| c.is_ascii_digit()) {
                    self.pos += 1;
                }
            } else {
                self.pos = save;
            }
        }
        let src = self.src;
        let number = &src[start..self.pos];

        // try to scan a duration suffix
        let mut p = self.pos;
        while let Some(r) = self.peek_at(p) {
            if !r.is_numeric() && !is_duration_rune(r) && r != '.' {
                break;
            }
            p += r.len_utf8();
        }
        if p > self.pos
            && let Some(d) = parse_duration(&src[start..p])
        {
            self.pos = p;
            return Ok((Tok::Duration(d), start));
        }

        if is_float {
            let v: f64 = number
                .parse()
                .ok()
                .filter(|v: &f64| v.is_finite())
                .ok_or_else(|| self.err(format!("invalid float {number}"), start))?;
            Ok((Tok::Float(v), start))
        } else {
            let v: i64 = number
                .parse()
                .map_err(|e| self.err(format!("strconv.Atoi: parsing {number:?}: {e}"), start))?;
            Ok((Tok::Int(v), start))
        }
    }

    fn scan_string(&mut self, start: usize) -> Result<String, ParseError> {
        self.next_char(); // opening quote
        // Bytes, as Go's strconv.Unquote builds them: `\x` and octal escapes
        // are single bytes, so `"\xC3\xBF"` is the UTF-8 encoding of `ÿ`.
        let mut out: Vec<u8> = Vec::new();
        let push = |out: &mut Vec<u8>, c: char| out.extend_from_slice(c.encode_utf8(&mut [0; 4]).as_bytes());
        loop {
            let Some(c) = self.next_char() else {
                return Err(self.err("literal not terminated", start));
            };
            match c {
                '"' => return Ok(String::from_utf8_lossy(&out).into_owned()),
                '\n' => return Err(self.err("literal not terminated", start)),
                '\\' => {
                    let Some(e) = self.next_char() else {
                        return Err(self.err("literal not terminated", start));
                    };
                    match e {
                        'a' => out.push(0x07),
                        'b' => out.push(0x08),
                        'f' => out.push(0x0c),
                        'n' => out.push(b'\n'),
                        'r' => out.push(b'\r'),
                        't' => out.push(b'\t'),
                        'v' => out.push(0x0b),
                        '\\' => out.push(b'\\'),
                        '"' => out.push(b'"'),
                        '\'' => out.push(b'\''),
                        'x' | 'u' | 'U' => {
                            let n = match e {
                                'x' => 2,
                                'u' => 4,
                                _ => 8,
                            };
                            let mut v = 0u32;
                            for _ in 0..n {
                                let d = self.next_char().and_then(|c| c.to_digit(16));
                                let Some(d) = d else {
                                    return Err(self.err("invalid syntax", start));
                                };
                                v = v * 16 + d;
                            }
                            match (e, char::from_u32(v)) {
                                ('x', _) => out.push(v as u8),
                                (_, Some(c)) => push(&mut out, c),
                                (_, None) => return Err(self.err("invalid syntax", start)),
                            }
                        }
                        '0'..='7' => {
                            let mut v = e.to_digit(8).unwrap();
                            for _ in 0..2 {
                                let d = self.next_char().and_then(|c| c.to_digit(8));
                                let Some(d) = d else {
                                    return Err(self.err("invalid syntax", start));
                                };
                                v = v * 8 + d;
                            }
                            match u8::try_from(v) {
                                Ok(b) => out.push(b),
                                Err(_) => return Err(self.err("invalid syntax", start)),
                            }
                        }
                        _ => return Err(self.err("invalid char escape", start)),
                    }
                }
                c => push(&mut out, c),
            }
        }
    }

    fn try_scope_attribute(&mut self) -> Option<Tok> {
        let mut p = self.pos;
        let mut s = String::new();
        while let Some(r) = self.peek_at(p) {
            if r == '.' {
                s.push(r);
                p += 1;
                break;
            }
            if !is_attribute_rune(Some(r)) || s.len() > 9 {
                break;
            }
            s.push(r);
            p += r.len_utf8();
        }
        match lookup(&s) {
            Some(t @ (Tok::SpanDot | Tok::ResourceDot)) => {
                self.pos = p;
                Some(t)
            }
            _ => None,
        }
    }

    fn parse_attribute(&mut self) -> Result<String, ParseError> {
        let mut out = String::new();
        loop {
            let r = self.peek();
            if r == Some('"') {
                let start = self.pos;
                self.next_char();
                loop {
                    match self.peek() {
                        None => return Err(self.err("unexpected EOF, expecting \"", start)),
                        Some('"') => {
                            self.next_char();
                            break;
                        }
                        Some('\\') => {
                            self.next_char();
                            match self.peek() {
                                Some(c @ ('\\' | '"')) => {
                                    out.push(c);
                                    self.next_char();
                                }
                                _ => return Err(self.err("invalid escape sequence", start)),
                            }
                        }
                        Some(c) => {
                            out.push(c);
                            self.next_char();
                        }
                    }
                }
            } else if is_attribute_rune(r) {
                out.push(self.next_char().unwrap());
            } else {
                break;
            }
        }
        Ok(out)
    }
}

/// Parses a duration the way Tempo does: Prometheus syntax first, then Go's
/// `time.ParseDuration`. Returns nanoseconds.
fn parse_duration(s: &str) -> Option<i64> {
    parse_prom_duration(s).or_else(|| parse_go_duration(s))
}

fn parse_prom_duration(s: &str) -> Option<i64> {
    if s == "0" {
        return Some(0);
    }
    if s.is_empty() {
        return None;
    }
    // units in the required order
    const UNITS: [(&str, i64); 7] = [
        ("y", 365 * 24 * 3600 * 1_000_000_000),
        ("w", 7 * 24 * 3600 * 1_000_000_000),
        ("d", 24 * 3600 * 1_000_000_000),
        ("h", 3600 * 1_000_000_000),
        ("m", 60 * 1_000_000_000),
        ("s", 1_000_000_000),
        ("ms", 1_000_000),
    ];
    let b = s.as_bytes();
    let mut i = 0;
    let mut next_unit = 0;
    let mut total: i64 = 0;
    while i < b.len() {
        let ds = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        if ds == i {
            return None;
        }
        let n: i64 = s[ds..i].parse().ok()?;
        let us = i;
        while i < b.len() && b[i].is_ascii_alphabetic() {
            i += 1;
        }
        let unit = &s[us..i];
        let idx = UNITS.iter().position(|(u, _)| *u == unit)?;
        if idx < next_unit {
            return None;
        }
        next_unit = idx + 1;
        total = total.checked_add(n.checked_mul(UNITS[idx].1)?)?;
    }
    Some(total)
}

/// Go's `time.ParseDuration`. Returns nanoseconds.
pub fn parse_go_duration(s: &str) -> Option<i64> {
    let mut s = s;
    let mut neg = false;
    if let Some(r) = s.strip_prefix('-') {
        neg = true;
        s = r;
    } else if let Some(r) = s.strip_prefix('+') {
        s = r;
    }
    if s == "0" {
        return Some(0);
    }
    if s.is_empty() {
        return None;
    }
    // Go's time.ParseDuration: whole units in integer arithmetic, the
    // fraction added as float64(f) * (unit / scale) and truncated.
    let mut total: u64 = 0;
    let mut rest = s;
    while !rest.is_empty() {
        let int_end = rest.find(|c: char| !c.is_ascii_digit()).unwrap_or(rest.len());
        let int_digits = &rest[..int_end];
        rest = &rest[int_end..];
        let mut frac_digits = "";
        if let Some(r) = rest.strip_prefix('.') {
            let frac_end = r.find(|c: char| !c.is_ascii_digit()).unwrap_or(r.len());
            frac_digits = &r[..frac_end];
            rest = &r[frac_end..];
        }
        if int_digits.is_empty() && frac_digits.is_empty() {
            return None;
        }
        let v: u64 = if int_digits.is_empty() { 0 } else { int_digits.parse().ok()? };
        // Go stops taking fraction digits once they would overflow.
        let (mut f, mut scale) = (0u64, 1f64);
        for d in frac_digits.bytes() {
            match f.checked_mul(10).and_then(|x| x.checked_add(u64::from(d - b'0'))) {
                Some(x) => {
                    f = x;
                    scale *= 10.0;
                }
                None => break,
            }
        }
        let unit_end = rest
            .find(|c: char| c.is_ascii_digit() || c == '.')
            .unwrap_or(rest.len());
        let unit: u64 = match &rest[..unit_end] {
            "ns" => 1,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            _ => return None,
        };
        rest = &rest[unit_end..];
        let mut part = v.checked_mul(unit)?;
        if f > 0 {
            part = part.checked_add((f as f64 * (unit as f64 / scale)) as u64)?;
        }
        total = total.checked_add(part)?;
    }
    if total > i64::MAX as u64 {
        return None;
    }
    let v = total as i64;
    Some(if neg { -v } else { v })
}

/// Go's strconv.ParseFloat for a hexadecimal literal: the mantissa needs a
/// `p` exponent, underscores may separate digits, and the value is finite.
fn parse_hex_float(text: &str) -> Option<f64> {
    let body = text.get(2..)?.replace('_', "");
    let (mantissa, exp) = body.split_once(['p', 'P'])?;
    let exp: i32 = exp.parse().ok()?;
    let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if int.is_empty() && frac.is_empty() {
        return None;
    }
    let mut v = 0f64;
    for c in int.chars().chain(frac.chars()) {
        v = v * 16.0 + c.to_digit(16)? as f64;
    }
    let v = v * 2f64.powi(exp.checked_sub(4 * frac.len() as i32)?);
    v.is_finite().then_some(v)
}
