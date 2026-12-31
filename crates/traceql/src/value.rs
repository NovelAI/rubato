//! Runtime values and Tempo's operator semantics (`ast_execute.go`,
//! `Static.Equals`, `Static.compare`). Values borrow strings from the query or
//! the trace, so evaluation does not allocate.

use crate::ast::{Op, SType, Static};
use opentelemetry_proto::tonic::common::v1::AnyValue;
use opentelemetry_proto::tonic::common::v1::any_value::Value as AV;

/// A homogeneous OTLP array attribute.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Arr<'a> {
    pub elems: &'a [AnyValue],
    pub ty: SType,
}

impl<'a> Arr<'a> {
    pub(crate) fn iter(&self) -> impl Iterator<Item = Val<'a>> + '_ {
        self.elems.iter().map(|e| any_to_val(e).unwrap_or(Val::Nil))
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Val<'a> {
    Nil,
    Int(i64),
    Float(f64),
    Str(&'a str),
    Bool(bool),
    Duration(i64),
    Status(i64),
    Kind(i64),
    Array(Arr<'a>),
}

#[derive(Debug)]
pub(crate) struct EvalError(pub String);

/// Converts an OTLP value into a value TraceQL can compare. Returns `None` for
/// value types Tempo stores as unsupported (bytes, key-value lists, mixed or
/// empty arrays).
pub(crate) fn any_to_val(v: &AnyValue) -> Option<Val<'_>> {
    match v.value.as_ref()? {
        AV::StringValue(s) => Some(Val::Str(s)),
        AV::IntValue(i) => Some(Val::Int(*i)),
        AV::DoubleValue(f) => Some(Val::Float(*f)),
        AV::BoolValue(b) => Some(Val::Bool(*b)),
        AV::ArrayValue(a) => {
            let first = a.values.first()?;
            let ty = match first.value.as_ref()? {
                AV::StringValue(_) => SType::StringArray,
                AV::IntValue(_) => SType::IntArray,
                AV::DoubleValue(_) => SType::FloatArray,
                AV::BoolValue(_) => SType::BooleanArray,
                _ => return None,
            };
            let same = a.values.iter().all(|e| {
                matches!(
                    (ty, e.value.as_ref()),
                    (SType::StringArray, Some(AV::StringValue(_)))
                        | (SType::IntArray, Some(AV::IntValue(_)))
                        | (SType::FloatArray, Some(AV::DoubleValue(_)))
                        | (SType::BooleanArray, Some(AV::BoolValue(_)))
                )
            });
            if !same {
                return None;
            }
            Some(Val::Array(Arr {
                elems: &a.values,
                ty,
            }))
        }
        _ => None,
    }
}

impl<'a> Val<'a> {
    pub(crate) fn stype(&self) -> SType {
        match self {
            Val::Nil => SType::Nil,
            Val::Int(_) => SType::Int,
            Val::Float(_) => SType::Float,
            Val::Str(_) => SType::String,
            Val::Bool(_) => SType::Boolean,
            Val::Duration(_) => SType::Duration,
            Val::Status(_) => SType::Status,
            Val::Kind(_) => SType::Kind,
            Val::Array(a) => a.ty,
        }
    }

    pub(crate) fn is_nil(&self) -> bool {
        matches!(self, Val::Nil)
    }

    pub(crate) fn as_bool(&self) -> Option<bool> {
        match self {
            Val::Bool(b) => Some(*b),
            _ => None,
        }
    }

    /// Tempo's `Static.Float()`: numeric types convert, everything else is NaN.
    pub(crate) fn float(&self) -> f64 {
        match self {
            Val::Float(f) => *f,
            Val::Int(i) => *i as f64,
            Val::Duration(d) => *d as f64,
            _ => f64::NAN,
        }
    }

    /// The raw scalar Tempo stores for int-like types.
    fn scalar_bits(&self) -> u64 {
        match self {
            Val::Int(i) | Val::Duration(i) | Val::Status(i) | Val::Kind(i) => *i as u64,
            Val::Float(f) => f.to_bits(),
            Val::Bool(b) => *b as u64,
            _ => 0,
        }
    }

    pub(crate) fn equals(&self, o: &Val<'_>) -> bool {
        if self.is_nil() || o.is_nil() {
            return false;
        }
        match self {
            Val::Int(_) | Val::Duration(_) => match o {
                Val::Int(_) | Val::Duration(_) => self.scalar_bits() == o.scalar_bits(),
                Val::Status(_) => {
                    matches!(self, Val::Int(_)) && self.scalar_bits() == o.scalar_bits()
                }
                Val::Float(of) => self.float() == *of,
                _ => false,
            },
            Val::Status(_) => match o {
                Val::Int(_) | Val::Status(_) => self.scalar_bits() == o.scalar_bits(),
                _ => false,
            },
            Val::Float(f) => *f == o.float(),
            Val::Kind(a) => matches!(o, Val::Kind(b) if a == b),
            Val::Bool(a) => matches!(o, Val::Bool(b) if a == b),
            Val::Str(a) => matches!(o, Val::Str(b) if a == b),
            Val::Array(a) => match o {
                Val::Array(b) => a.ty == b.ty && a.elems == b.elems,
                _ => false,
            },
            Val::Nil => false,
        }
    }

    pub(crate) fn not_equals(&self, o: &Val<'_>) -> bool {
        if self.is_nil() || o.is_nil() {
            return false;
        }
        !self.equals(o)
    }

    /// Tempo's `Static.compare`, used by min() and max().
    pub(crate) fn compare(&self, o: &Val<'_>) -> std::cmp::Ordering {
        let (st, ot) = (self.stype(), o.stype());
        if st != ot {
            if st.is_numeric() && ot.is_numeric() {
                return self
                    .float()
                    .partial_cmp(&o.float())
                    .unwrap_or(std::cmp::Ordering::Equal);
            }
            return st.cmp(&ot);
        }
        match (self, o) {
            (Val::Str(a), Val::Str(b)) => a.as_bytes().cmp(b.as_bytes()),
            (Val::Nil | Val::Array(_), _) => std::cmp::Ordering::Equal,
            // Unlike Tempo, which orders two doubles by their bits as signed
            // integers (reversing negative ones), by value.
            (Val::Float(a), Val::Float(b)) => a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal),
            _ => (self.scalar_bits() as i64).cmp(&(o.scalar_bits() as i64)),
        }
    }

    /// Tempo's `EncodeToString(false)`.
    pub(crate) fn encode(&self) -> String {
        match self {
            Val::Nil => "nil".into(),
            Val::Int(i) => i.to_string(),
            Val::Float(f) => format_float(*f),
            Val::Str(s) => s.to_string(),
            Val::Bool(b) => b.to_string(),
            Val::Duration(d) => go_duration_string(*d),
            Val::Status(s) => match s {
                0 => "error".into(),
                1 => "ok".into(),
                2 => "unset".into(),
                n => format!("status({n})"),
            },
            Val::Kind(k) => kind_name(*k),
            Val::Array(a) => {
                let quoted = a.ty == SType::StringArray;
                let parts: Vec<String> = a
                    .iter()
                    .map(|v| {
                        if quoted {
                            format!("\"{}\"", v.encode())
                        } else {
                            v.encode()
                        }
                    })
                    .collect();
                format!("[{}]", parts.join(", "))
            }
        }
    }

    pub(crate) fn to_static(self) -> OwnedVal {
        match self {
            Val::Nil => OwnedVal::Static(Static::Nil),
            Val::Int(i) => OwnedVal::Static(Static::Int(i)),
            Val::Float(f) => OwnedVal::Static(Static::Float(f)),
            Val::Str(s) => OwnedVal::Static(Static::Str(s.to_string())),
            Val::Bool(b) => OwnedVal::Static(Static::Bool(b)),
            Val::Duration(d) => OwnedVal::Static(Static::Duration(d)),
            Val::Status(s) => OwnedVal::Static(Static::Status(s)),
            Val::Kind(k) => OwnedVal::Static(Static::Kind(k)),
            Val::Array(a) => OwnedVal::Array(a.elems.to_vec(), a.ty),
        }
    }
}

/// An owned value, used for spanset attributes, group keys and aggregates.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum OwnedVal {
    Static(Static),
    Array(Vec<AnyValue>, SType),
}

impl OwnedVal {
    pub(crate) fn as_val(&self) -> Val<'_> {
        match self {
            OwnedVal::Static(s) => s.as_val(),
            OwnedVal::Array(v, ty) => Val::Array(Arr { elems: v, ty: *ty }),
        }
    }
}

pub(crate) fn kind_name(k: i64) -> String {
    match k {
        0 => "unspecified".into(),
        1 => "internal".into(),
        2 => "client".into(),
        3 => "server".into(),
        4 => "producer".into(),
        5 => "consumer".into(),
        n => format!("kind({n})"),
    }
}

/// Go's `strconv.FormatFloat(f, 'g', -1, 64)` followed by Tempo's ".0" suffix rule.
pub(crate) fn format_float(f: f64) -> String {
    let s = go_format_g(f);
    if !s.contains(['e', '.']) && f.is_finite() {
        s + ".0"
    } else {
        s
    }
}

fn go_format_g(f: f64) -> String {
    if f.is_nan() {
        return "NaN".into();
    }
    if f.is_infinite() {
        return if f > 0.0 {
            "+Inf".into()
        } else {
            "-Inf".into()
        };
    }
    if f == 0.0 {
        return if f.is_sign_negative() {
            "-0".into()
        } else {
            "0".into()
        };
    }
    // shortest round-trip digits via Rust's exponent formatting
    let e = format!("{:e}", f);
    let (mant, exp) = e.split_once('e').unwrap();
    let exp: i32 = exp.parse().unwrap();
    let digits: String = mant.chars().filter(|c| c.is_ascii_digit()).collect();
    let sign = if mant.starts_with('-') { "-" } else { "" };
    // Go uses an exponent precision of 6 for the shortest 'g' format
    if !(-4..6).contains(&exp) {
        let mut m = digits[..1].to_string();
        if digits.len() > 1 {
            m.push('.');
            m.push_str(&digits[1..]);
        }
        let es = if exp < 0 { '-' } else { '+' };
        let ea = exp.abs();
        return format!("{sign}{m}e{es}{ea:02}");
    }
    if exp >= 0 {
        let exp = exp as usize;
        if digits.len() <= exp + 1 {
            format!("{sign}{}{}", digits, "0".repeat(exp + 1 - digits.len()))
        } else {
            format!("{sign}{}.{}", &digits[..exp + 1], &digits[exp + 1..])
        }
    } else {
        let zeros = (-exp - 1) as usize;
        format!("{sign}0.{}{}", "0".repeat(zeros), digits)
    }
}

/// Go's `time.Duration.String()`.
pub(crate) fn go_duration_string(d: i64) -> String {
    if d == 0 {
        return "0s".into();
    }
    let neg = d < 0;
    let u = d.unsigned_abs();
    let sign = if neg { "-" } else { "" };
    if u < 1_000 {
        return format!("{sign}{u}ns");
    }
    if u < 1_000_000 {
        return format!("{sign}{}µs", frac(u, 1_000));
    }
    if u < 1_000_000_000 {
        return format!("{sign}{}ms", frac(u, 1_000_000));
    }
    let mut out = String::new();
    let h = u / 3_600_000_000_000;
    let rem = u % 3_600_000_000_000;
    let m = rem / 60_000_000_000;
    let s_ns = rem % 60_000_000_000;
    if h > 0 {
        out.push_str(&format!("{h}h"));
    }
    if h > 0 || m > 0 {
        out.push_str(&format!("{m}m"));
    }
    out.push_str(&frac(s_ns, 1_000_000_000));
    out.push('s');
    format!("{sign}{out}")
}

fn frac(v: u64, scale: u64) -> String {
    let int = v / scale;
    let mut f = v % scale;
    if f == 0 {
        return int.to_string();
    }
    let mut width = scale.ilog10() as usize;
    while f.is_multiple_of(10) {
        f /= 10;
        width -= 1;
    }
    format!("{int}.{f:0width$}")
}

/// Compiles a regex the way Prometheus' `FastRegexMatcher` does: fully anchored, dot matches newline.
pub(crate) fn compile_regex(s: &str) -> Result<regex::Regex, EvalError> {
    regex::Regex::new(&format!("^(?s:{})$", go_regex(s))).map_err(|e| EvalError(e.to_string()))
}

/// Translates Go RE2 syntax that the regex crate reads differently: quoting,
/// `\Q...\E` (literal text up to `\E` or the end), which it does not support,
/// into escaped text, and the Perl classes and word boundaries, which are
/// ASCII-only in Go and Unicode-aware in the regex crate, into ASCII forms.
/// Each class form is a nested class, valid inside a bracketed class too.
pub(crate) fn go_regex(s: &str) -> std::borrow::Cow<'_, str> {
    if !s.contains('\\') {
        return s.into();
    }
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(i) = rest.find('\\') {
        out.push_str(&rest[..i]);
        let after = &rest[i + 1..];
        match after.chars().next() {
            Some('Q') => {
                let quoted = &after[1..];
                let end = quoted.find("\\E").unwrap_or(quoted.len());
                out.push_str(&regex::escape(&quoted[..end]));
                rest = quoted.get(end + 2..).unwrap_or("");
            }
            Some(c @ ('d' | 'D' | 'w' | 'W' | 's' | 'S' | 'b' | 'B')) => {
                out.push_str(match c {
                    'd' => "[[:digit:]]",
                    'D' => "[[:^digit:]]",
                    'w' => "[[:word:]]",
                    'W' => "[[:^word:]]",
                    's' => "[\\t\\n\\f\\r ]",
                    'S' => "[^\\t\\n\\f\\r ]",
                    'b' => "(?-u:\\b)",
                    _ => "(?-u:\\B)",
                });
                rest = &after[1..];
            }
            // Another escape: copied whole, so an escaped backslash does not
            // start a quote.
            Some(c) => {
                out.push('\\');
                out.push(c);
                rest = &after[c.len_utf8()..];
            }
            None => {
                out.push('\\');
                rest = "";
            }
        }
    }
    out.push_str(rest);
    out.into()
}

/// Tempo's `intPow`: `m` multiplied `n` times with wrapping, 1 for `n <= 0`.
/// Squaring gives the same result in O(log n) steps; Tempo's loop runs once
/// per unit of `n`.
fn int_pow(mut m: i64, n: i64) -> i64 {
    let mut n = n.max(0) as u64;
    let mut r: i64 = 1;
    while n > 0 {
        if n & 1 == 1 {
            r = r.wrapping_mul(m);
        }
        m = m.wrapping_mul(m);
        n >>= 1;
    }
    r
}

/// Executes a binary operation on two resolved values (`BinaryOperation.execute`
/// after both operands were evaluated). `re` is the precompiled regex when the
/// right side is a static string.
pub(crate) fn binary<'a>(
    op: Op,
    l: Val<'a>,
    r: Val<'a>,
    re: Option<&regex::Regex>,
) -> Result<Val<'a>, EvalError> {
    let (lt, rt) = (l.stype(), r.stype());
    if !lt.is_matching_operand(rt) || !op.binary_types_valid(lt, rt) {
        return Ok(Val::Bool(false));
    }
    if let (Val::Str(a), Val::Str(b)) = (l, r) {
        match op {
            Op::Greater => return Ok(Val::Bool(a > b)),
            Op::GreaterEqual => return Ok(Val::Bool(a >= b)),
            Op::Less => return Ok(Val::Bool(a < b)),
            Op::LessEqual => return Ok(Val::Bool(a <= b)),
            Op::Regex | Op::NotRegex => {
                let m = match re {
                    Some(re) => re.is_match(a),
                    None => compile_regex(b)?.is_match(a),
                };
                return Ok(Val::Bool(if op == Op::Regex { m } else { !m }));
            }
            _ => {}
        }
    }
    if let (Val::Int(a), Val::Int(b)) = (l, r) {
        match op {
            Op::Add => return Ok(Val::Int(a.wrapping_add(b))),
            Op::Sub => return Ok(Val::Int(a.wrapping_sub(b))),
            Op::Div => {
                if b == 0 {
                    return Err(EvalError("runtime error: integer divide by zero".into()));
                }
                return Ok(Val::Int(a.wrapping_div(b)));
            }
            Op::Mod => {
                if b == 0 {
                    return Err(EvalError("runtime error: integer divide by zero".into()));
                }
                return Ok(Val::Int(a.wrapping_rem(b)));
            }
            Op::Mult => return Ok(Val::Int(a.wrapping_mul(b))),
            Op::Greater => return Ok(Val::Bool(a > b)),
            Op::GreaterEqual => return Ok(Val::Bool(a >= b)),
            Op::Less => return Ok(Val::Bool(a < b)),
            Op::LessEqual => return Ok(Val::Bool(a <= b)),
            // Tempo computes intPow(rhs, lhs), that is rhs^lhs
            Op::Power => return Ok(Val::Int(int_pow(b, a))),
            _ => {}
        }
    }
    if let (Val::Bool(a), Val::Bool(b)) = (l, r) {
        match op {
            Op::And => return Ok(Val::Bool(a && b)),
            Op::Or => return Ok(Val::Bool(a || b)),
            _ => {}
        }
    }
    if lt.is_matching_array_element(rt) {
        if !op.is_boolean() {
            return Err(EvalError("unsupported operation".into()));
        }
        let (arr, other, eop) = match r {
            Val::Array(a) => (a, l, op.flipped()),
            _ => match l {
                Val::Array(a) => (a, r, op),
                _ => unreachable!(),
            },
        };
        let mut res = Val::Nil;
        for elem in arr.iter() {
            res = binary(eop, elem, other, re)?;
            if res.as_bool() == Some(true) {
                break;
            }
        }
        return Ok(res);
    }
    let (a, b) = (l.float(), r.float());
    Ok(match op {
        Op::Add => Val::Float(a + b),
        Op::Sub => Val::Float(a - b),
        Op::Div => Val::Float(a / b),
        // Go's math.Mod: the result has the sign of a, as with Rust's %.
        Op::Mod => Val::Float(a % b),
        Op::Mult => Val::Float(a * b),
        Op::Greater => Val::Bool(a > b),
        Op::GreaterEqual => Val::Bool(a >= b),
        Op::Less => Val::Bool(a < b),
        Op::LessEqual => Val::Bool(a <= b),
        Op::Power => Val::Float(a.powf(b)),
        Op::Equal => Val::Bool(l.equals(&r)),
        Op::NotEqual => Val::Bool(l.not_equals(&r)),
        _ => return Err(EvalError(format!("unexpected operator {}", op.as_str()))),
    })
}

pub(crate) fn unary<'a>(op: Op, v: Val<'a>) -> Result<Val<'a>, EvalError> {
    match op {
        Op::Not => match v {
            Val::Bool(b) => Ok(Val::Bool(!b)),
            _ => Err(EvalError("expression expected a boolean".into())),
        },
        Op::Sub => match v {
            Val::Int(i) => Ok(Val::Int(i.wrapping_neg())),
            Val::Float(f) => Ok(Val::Float(-f)),
            Val::Duration(d) => Ok(Val::Duration(d.wrapping_neg())),
            _ => Err(EvalError("expression expected a numeric".into())),
        },
        Op::Exists => Ok(Val::Bool(!v.is_nil())),
        _ => Err(EvalError("UnaryOperation has invalid operator".into())),
    }
}

/// Tempo's `binOp`, used by scalar filters such as `count() > 2`.
pub(crate) fn scalar_bin_op(op: Op, l: &Val<'_>, r: &Val<'_>) -> bool {
    let (lt, rt) = (l.stype(), r.stype());
    if !lt.is_matching_operand(rt) || !op.binary_types_valid(lt, rt) {
        return false;
    }
    match op {
        Op::Greater => l.float() > r.float(),
        Op::GreaterEqual => l.float() >= r.float(),
        Op::Less => l.float() < r.float(),
        Op::LessEqual => l.float() <= r.float(),
        Op::Equal => l.equals(r),
        Op::NotEqual => l.not_equals(r),
        _ => false,
    }
}

/// Builds an OTLP value the way Tempo's `Static.AsAnyValue` does.
pub(crate) fn as_any_value(v: &Val<'_>) -> AnyValue {
    let value = match v {
        Val::Int(i) => AV::IntValue(*i),
        Val::Float(f) => AV::DoubleValue(*f),
        Val::Bool(b) => AV::BoolValue(*b),
        Val::Duration(d) => AV::StringValue(go_duration_string(*d)),
        Val::Array(a) => AV::ArrayValue(opentelemetry_proto::tonic::common::v1::ArrayValue {
            values: a.elems.to_vec(),
        }),
        other => AV::StringValue(other.encode()),
    };
    AnyValue { value: Some(value) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn go_formatting_matches_go() {
        let cases: &[(i64, &str)] = &[
            (0, "0s"),
            (1, "1ns"),
            (1_500, "1.5µs"),
            (150_000_000, "150ms"),
            (1_234_000, "1.234ms"),
            (2_000_000_000, "2s"),
            (60_000_000_000, "1m0s"),
            (3_723_500_000_000, "1h2m3.5s"),
            (-2_000_000_000, "-2s"),
        ];
        for (d, want) in cases {
            assert_eq!(go_duration_string(*d), *want, "{d}");
        }
        let floats: &[(f64, &str)] = &[
            (0.9, "0.9"),
            (1.0, "1"),
            (123456.0, "123456"),
            (1e21, "1e+21"),
            (1234567.0, "1.234567e+06"),
            (0.00001, "1e-05"),
            (0.5, "0.5"),
            (2.5e-7, "2.5e-07"),
        ];
        for (f, want) in floats {
            assert_eq!(go_format_g(*f), *want, "{f}");
        }
    }
}
