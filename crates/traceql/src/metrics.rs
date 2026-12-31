//! TraceQL metrics: the first stage observes spans into per-step series
//! (`engine_metrics.go`, `engine_metrics_average.go`,
//! `engine_metrics_compare.go`), partial states merge exactly, and `finish`
//! produces the series of Tempo's query-frontend, including second-stage
//! `topk`/`bottomk`.

use std::collections::BTreeMap;

use opentelemetry_proto::tonic::common::v1::KeyValue;

use crate::ast::*;
use crate::eval::eval_with;
use crate::fetch::Fetch;
use crate::trace::resource_attrs;
use crate::value::{Val, any_to_val};
use crate::{Literal, ParseError, Query, Series, TraceView};

/// A label value after Tempo's proto round trip: durations, statuses, kinds
/// and nils become strings.
fn label_of(v: &Val<'_>) -> Literal {
    match v {
        Val::Int(i) => Literal::Int(*i),
        Val::Float(f) => Literal::Float(*f),
        Val::Bool(b) => Literal::Bool(*b),
        Val::Array(_) => Literal::Str("nil".into()),
        other => Literal::Str(other.encode()),
    }
}

fn prom(v: &Literal) -> String {
    match v {
        Literal::Str(s) if s == "nil" => "<nil>".into(),
        Literal::Str(s) if s.is_empty() => "<empty>".into(),
        Literal::Str(s) => s.clone(),
        Literal::Int(i) => i.to_string(),
        Literal::Float(f) => crate::value::format_float(*f),
        Literal::Bool(b) => b.to_string(),
    }
}

pub(crate) type Labels = Vec<(String, Literal)>;

/// The Prometheus text form of a label set, which Tempo uses as series identity and sort key.
pub(crate) fn prom_key(ls: &Labels) -> String {
    let mut sorted: Vec<(&String, String)> = ls.iter().map(|(k, v)| (k, prom(v))).collect();
    sorted.sort_by(|a, b| a.0.cmp(b.0));
    sorted.dedup_by(|a, b| a.0 == b.0);
    let parts: Vec<String> = sorted
        .iter()
        .map(|(k, v)| format!("{k}={}", go_quote(v)))
        .collect();
    format!("{{{}}}", parts.join(", "))
}

fn go_quote(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\x{:02x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Range {
    pub start: u64,
    pub end: u64,
    pub step: u64,
}

impl Range {
    /// Tempo's `AlignRequest`.
    pub(crate) fn aligned(start: u64, end: u64, step: u64) -> Range {
        if end - start == step {
            return Range { start, end, step };
        }
        let s = start - start % step;
        let m = end % step;
        let e = if m == 0 { end } else { end.saturating_add(step - m) };
        Range {
            start: s,
            end: e,
            step,
        }
    }

    fn instant(&self) -> bool {
        self.end - self.start == self.step
    }

    pub(crate) fn intervals(&self) -> usize {
        if self.instant() {
            return 1;
        }
        ((self.end - self.start) / self.step + 1) as usize
    }

    /// The interval holding `ts`, or None outside `[start, end)`.
    fn interval_of(&self, ts: u64) -> Option<usize> {
        if ts < self.start || ts >= self.end {
            None
        } else if self.instant() {
            Some(0)
        } else {
            Some(((ts - self.start) / self.step) as usize)
        }
    }

    fn timestamp_of(&self, i: usize) -> u64 {
        self.start + i as u64 * self.step
    }
}

fn kahan_inc(inc: f64, sum: f64, c: f64) -> (f64, f64) {
    let t = sum + inc;
    let c = if t.is_infinite() {
        0.0
    } else if sum.abs() >= inc.abs() {
        c + ((sum - t) + inc)
    } else {
        c + ((inc - t) + sum)
    };
    (t, c)
}

#[derive(Debug, Clone)]
pub(crate) struct SeriesData {
    pub labels: Labels,
    /// counts, sums, minimums or maximums per interval
    pub a: Vec<f64>,
    /// Kahan compensation for sums, counts for averages
    pub b: Vec<f64>,
}

#[derive(Debug, Clone)]
pub(crate) enum Data {
    /// count_over_time, rate, histogram_over_time, quantile_over_time (bucket counts)
    Count(BTreeMap<String, SeriesData>),
    Min(BTreeMap<String, SeriesData>),
    Max(BTreeMap<String, SeriesData>),
    Sum(BTreeMap<String, SeriesData>),
    Avg(BTreeMap<String, SeriesData>),
    /// compare(): key is (meta type, attribute name, value label)
    Compare(BTreeMap<String, (u8, String, Literal, Vec<f64>)>),
}

#[derive(Debug, Clone)]
pub(crate) struct PartialState {
    pub range: Range,
    pub data: Data,
    /// Series keys by group values, so that a span of a known group finds
    /// its series without building and formatting its label set.
    keys: std::collections::HashMap<GroupKey, String>,
}

/// The `by(...)` values of a span, with its histogram bucket.
#[derive(Clone, Debug)]
struct GroupKey {
    vals: Vec<Option<Literal>>,
    bucket: Option<u64>,
}

impl PartialEq for GroupKey {
    fn eq(&self, o: &Self) -> bool {
        let lit = |a: &Option<Literal>, b: &Option<Literal>| match (a, b) {
            (Some(Literal::Float(x)), Some(Literal::Float(y))) => x.to_bits() == y.to_bits(),
            _ => a == b,
        };
        self.bucket == o.bucket && self.vals.len() == o.vals.len() && self.vals.iter().zip(&o.vals).all(|(a, b)| lit(a, b))
    }
}

impl Eq for GroupKey {}

impl std::hash::Hash for GroupKey {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) {
        self.bucket.hash(h);
        for v in &self.vals {
            match v {
                None => 0u8.hash(h),
                Some(Literal::Str(s)) => (1u8, s).hash(h),
                Some(Literal::Int(i)) => (2u8, i).hash(h),
                Some(Literal::Float(f)) => (3u8, f.to_bits()).hash(h),
                Some(Literal::Bool(b)) => (4u8, b).hash(h),
            }
        }
    }
}

const NAN: f64 = f64::NAN;

impl PartialState {
    pub(crate) fn new(root: &RootExpr, range: Range) -> PartialState {
        let data = match &root.metrics {
            Some(FirstStage::Aggregate { op, .. }) => match op {
                MetricsOp::MinOverTime => Data::Min(BTreeMap::new()),
                MetricsOp::MaxOverTime => Data::Max(BTreeMap::new()),
                MetricsOp::SumOverTime => Data::Sum(BTreeMap::new()),
                MetricsOp::AvgOverTime => Data::Avg(BTreeMap::new()),
                _ => Data::Count(BTreeMap::new()),
            },
            Some(FirstStage::Compare { .. }) => Data::Compare(BTreeMap::new()),
            None => Data::Count(BTreeMap::new()),
        };
        PartialState { range, data, keys: Default::default() }
    }

    /// The series of a group, created with `labels()` when it is new.
    fn series<'m>(
        map: &'m mut BTreeMap<String, SeriesData>,
        keys: &mut std::collections::HashMap<GroupKey, String>,
        group: GroupKey,
        labels: impl FnOnce(&GroupKey) -> Labels,
        n: usize,
        init: f64,
    ) -> &'m mut SeriesData {
        if let Some(k) = keys.get(&group) {
            return map.get_mut(k).expect("series key was inserted with its map entry");
        }
        let ls = labels(&group);
        let k = prom_key(&ls);
        keys.insert(group, k.clone());
        map.entry(k).or_insert_with(|| SeriesData {
            labels: ls,
            a: vec![init; n],
            b: vec![0.0; n],
        })
    }

    pub(crate) fn observe(&mut self, q: &Query, tv: &TraceView<'_>) {
        let first = tv.fetch(&q.metrics_first);
        let second = tv.fetch(&q.metrics_second);
        let spans: Vec<u32> = if q.metrics_engine {
            first.run(&q.root.pipeline).into_iter().flat_map(|ss| ss.spans).collect()
        } else {
            first.candidates()
        };
        let range = self.range;
        let n = range.intervals();
        let get = |i: u32, a: &Attr| {
            let i = i as usize;
            first.lookup(i, a).or_else(|| second.lookup(i, a)).val()
        };
        for sp in spans {
            let s = tv.d.spans[sp as usize].span;
            let st = s.start_time_unix_nano;
            let Some(iv) = range.interval_of(st) else {
                continue;
            };
            let dur = s.end_time_unix_nano.wrapping_sub(st);
            match (&q.root.metrics, &mut self.data) {
                (Some(FirstStage::Aggregate { op, attr, by, .. }), data) => {
                    let group = |bucket: Option<f64>| -> GroupKey {
                        let vals = by
                            .iter()
                            .map(|b| {
                                let v = if b.intrinsic == Intrinsic::None && b.scope == Scope::None {
                                    let v = get(sp, &Attr::scoped(Scope::Span, false, &b.name));
                                    if v.is_nil() {
                                        get(sp, &Attr::scoped(Scope::Resource, false, &b.name))
                                    } else {
                                        v
                                    }
                                } else {
                                    get(sp, b)
                                };
                                (!v.is_nil()).then(|| label_of(&v))
                            })
                            .collect();
                        GroupKey { vals, bucket: bucket.map(f64::to_bits) }
                    };
                    let value = || -> f64 {
                        match attr {
                            Some(a) if *a == Attr::intrinsic(Intrinsic::Duration) => {
                                dur as f64 / 1e9
                            }
                            Some(a) => get(sp, a).float(),
                            None => NAN,
                        }
                    };
                    let labels = |g: &GroupKey| -> Labels {
                        let mut ls: Labels = by
                            .iter()
                            .zip(&g.vals)
                            .filter_map(|(b, v)| v.clone().map(|v| (b.to_string(), v)))
                            .collect();
                        if let Some(b) = g.bucket.map(f64::from_bits) {
                            ls.push(("__bucket".into(), Literal::Float(b)));
                        } else if by.is_empty() {
                            ls = vec![("__name__".into(), Literal::Str(op.as_str().into()))];
                        } else if ls.is_empty() {
                            ls = vec![(by[0].to_string(), Literal::Str("nil".into()))];
                        }
                        ls
                    };
                    let keys = &mut self.keys;
                    match (op, data) {
                        (MetricsOp::Rate | MetricsOp::CountOverTime, Data::Count(m)) => {
                            Self::series(m, keys, group(None), labels, n, 0.0).a[iv] += 1.0;
                        }
                        (
                            MetricsOp::HistogramOverTime | MetricsOp::QuantileOverTime,
                            Data::Count(m),
                        ) => {
                            let bucket = match attr {
                                Some(a) if *a == Attr::intrinsic(Intrinsic::Duration) => {
                                    if dur < 2 {
                                        None
                                    } else {
                                        Some(log2_bucketize(dur) / 1e9)
                                    }
                                }
                                Some(a) => match get(sp, a) {
                                    Val::Int(i) if (i as f64) >= 2.0 => {
                                        Some(log2_bucketize(i as u64))
                                    }
                                    Val::Duration(d) if (d as f64) >= 2.0 => {
                                        Some(log2_bucketize(d as u64) / 1e9)
                                    }
                                    _ => None,
                                },
                                None => None,
                            };
                            let Some(bucket) = bucket else {
                                continue;
                            };
                            Self::series(m, keys, group(Some(bucket)), labels, n, 0.0).a[iv] += 1.0;
                        }
                        (MetricsOp::MinOverTime, Data::Min(m)) => {
                            let v = value();
                            let sd = Self::series(m, keys, group(None), labels, n, NAN);
                            if sd.a[iv].is_nan() || v < sd.a[iv] {
                                sd.a[iv] = v;
                            }
                        }
                        (MetricsOp::MaxOverTime, Data::Max(m)) => {
                            let v = value();
                            let sd = Self::series(m, keys, group(None), labels, n, NAN);
                            if sd.a[iv].is_nan() || v > sd.a[iv] {
                                sd.a[iv] = v;
                            }
                        }
                        (MetricsOp::SumOverTime, Data::Sum(m)) => {
                            let v = value();
                            let sd = Self::series(m, keys, group(None), labels, n, NAN);
                            if sd.a[iv].is_nan() {
                                sd.a[iv] = v;
                                sd.b[iv] = 0.0;
                            } else {
                                let (t, c) = kahan_inc(v, sd.a[iv], sd.b[iv]);
                                sd.a[iv] = t;
                                sd.b[iv] = c;
                            }
                        }
                        (MetricsOp::AvgOverTime, Data::Avg(m)) => {
                            let v = value();
                            if v.is_nan() {
                                continue;
                            }
                            let sd = Self::series(m, keys, group(None), labels, n, 0.0);
                            sd.a[iv] += v;
                            sd.b[iv] += 1.0;
                        }
                        _ => {}
                    }
                }
                (
                    Some(FirstStage::Compare {
                        filter, start, end, ..
                    }),
                    Data::Compare(m),
                ) => {
                    let selected = {
                        let in_window =
                            *start <= 0 && *end <= 0 || (st >= *start as u64 && st < *end as u64);
                        in_window
                            && matches!(
                                eval_with(filter, &|a: &Attr| get(sp, a)),
                                Ok(Val::Bool(true))
                            )
                    };
                    for (name, v) in compare_attrs(&first, sp as usize) {
                        // durations are never grouped
                        if matches!(v, Val::Duration(_)) {
                            continue;
                        }
                        let t = if selected { 1u8 } else { 0u8 };
                        // arrays count towards the totals, but Tempo emits no value series for them
                        if !matches!(v, Val::Array(_)) {
                            let lv = label_of(&v);
                            let key = format!("{t}\u{0}{name}\u{0}{}", prom(&lv));
                            m.entry(key)
                                .or_insert_with(|| (t, name.clone(), lv, vec![0.0; n]))
                                .3[iv] += 1.0;
                        }
                        let tkey = format!("{}\u{0}{name}", t + 2);
                        m.entry(tkey)
                            .or_insert_with(|| {
                                (t + 2, name, Literal::Str("nil".into()), vec![0.0; n])
                            })
                            .3[iv] += 1.0;
                    }
                }
                _ => {}
            }
        }
    }

    pub(crate) fn merge(&mut self, other: PartialState) -> Result<(), String> {
        if self.range != other.range {
            return Err(format!("metrics partials of different ranges: {:?} and {:?}", self.range, other.range));
        }
        fn merge_map(
            a: &mut BTreeMap<String, SeriesData>,
            b: BTreeMap<String, SeriesData>,
            f: fn(&mut SeriesData, &SeriesData, usize),
        ) {
            for (k, v) in b {
                match a.get_mut(&k) {
                    None => {
                        a.insert(k, v);
                    }
                    Some(cur) => {
                        for i in 0..cur.a.len().min(v.a.len()) {
                            f(cur, &v, i);
                        }
                    }
                }
            }
        }
        match (&mut self.data, other.data) {
            (Data::Count(a), Data::Count(b)) => merge_map(a, b, |c, v, i| c.a[i] += v.a[i]),
            (Data::Min(a), Data::Min(b)) => merge_map(a, b, |c, v, i| {
                if c.a[i].is_nan() || v.a[i] < c.a[i] {
                    c.a[i] = v.a[i];
                }
            }),
            (Data::Max(a), Data::Max(b)) => merge_map(a, b, |c, v, i| {
                if c.a[i].is_nan() || v.a[i] > c.a[i] {
                    c.a[i] = v.a[i];
                }
            }),
            (Data::Sum(a), Data::Sum(b)) => merge_map(a, b, |c, v, i| {
                // Tempo drops NaN samples before merging, so a step that
                // became NaN counts as unobserved.
                if v.a[i].is_nan() {
                    return;
                }
                if c.a[i].is_nan() {
                    c.a[i] = v.a[i];
                    c.b[i] = v.b[i];
                } else {
                    let (t, comp) = kahan_inc(v.a[i], c.a[i], c.b[i] + v.b[i]);
                    c.a[i] = t;
                    c.b[i] = comp;
                }
            }),
            (Data::Avg(a), Data::Avg(b)) => merge_map(a, b, |c, v, i| {
                c.a[i] += v.a[i];
                c.b[i] += v.b[i];
            }),
            (Data::Compare(a), Data::Compare(b)) => {
                for (k, v) in b {
                    match a.get_mut(&k) {
                        None => {
                            a.insert(k, v);
                        }
                        Some(cur) => {
                            for i in 0..cur.3.len().min(v.3.len()) {
                                cur.3[i] += v.3[i];
                            }
                        }
                    }
                }
            }
            _ => return Err("metrics partials of different kinds".into()),
        }
        Ok(())
    }

    pub(crate) fn finish(self, root: &RootExpr) -> Vec<Series> {
        let range = self.range;
        let n = range.intervals();
        let mut out: Vec<(Labels, Vec<f64>)> = Vec::new();
        match (&root.metrics, self.data) {
            (Some(FirstStage::Aggregate { op, quantiles, .. }), data) => match (op, data) {
                (MetricsOp::Rate, Data::Count(m)) => {
                    let mult = 1.0 / (range.step as f64 / 1e9);
                    for (_, s) in m {
                        out.push((s.labels, s.a.iter().map(|c| c * mult).collect()));
                    }
                }
                (MetricsOp::CountOverTime | MetricsOp::HistogramOverTime, Data::Count(m)) => {
                    for (_, s) in m {
                        out.push((s.labels, s.a));
                    }
                }
                (MetricsOp::QuantileOverTime, Data::Count(m)) => {
                    // labels without the bucket -> (labels, per step: (bucket, count))
                    type Hist = Vec<Vec<(f64, f64)>>;
                    let mut groups: BTreeMap<String, (Labels, Hist)> = BTreeMap::new();
                    for (_, s) in m {
                        let mut bucket = None;
                        let mut ls = Labels::new();
                        for (k, v) in s.labels {
                            if k == "__bucket" {
                                if let Literal::Float(f) = v {
                                    bucket = Some(f);
                                }
                            } else {
                                ls.push((k, v));
                            }
                        }
                        let Some(b) = bucket else { continue };
                        let g = groups
                            .entry(prom_key(&ls))
                            .or_insert_with(|| (ls, vec![Vec::new(); n]));
                        for (i, c) in s.a.iter().enumerate() {
                            if *c != 0.0 && i < n {
                                match g.1[i].iter_mut().find(|(m, _)| *m == b) {
                                    Some(e) => e.1 += c.trunc(),
                                    None => g.1[i].push((b, c.trunc())),
                                }
                            }
                        }
                    }
                    for (_, (ls, mut hist)) in groups {
                        for b in &mut hist {
                            b.sort_by(|x, y| x.0.total_cmp(&y.0));
                        }
                        for q in quantiles {
                            let mut labels = ls.clone();
                            labels.push(("p".into(), Literal::Float(*q)));
                            let vals = hist.iter().map(|b| log2_quantile(*q, b)).collect();
                            out.push((labels, vals));
                        }
                    }
                }
                (_, Data::Min(m) | Data::Max(m)) => {
                    for (_, s) in m {
                        out.push((s.labels, s.a));
                    }
                }
                (_, Data::Sum(m)) => {
                    for (_, s) in m {
                        let v = s.a.iter().zip(&s.b).map(|(a, b)| a + b).collect();
                        out.push((s.labels, v));
                    }
                }
                (_, Data::Avg(m)) => {
                    for (_, s) in m {
                        let v =
                            s.a.iter()
                                .zip(&s.b)
                                .map(|(sum, c)| if *c > 0.0 { sum / c } else { NAN })
                                .collect();
                        out.push((s.labels, v));
                    }
                }
                _ => {}
            },
            (Some(FirstStage::Compare { top_n, .. }), Data::Compare(m)) => {
                let names = ["baseline", "selection", "baseline_total", "selection_total"];
                // per (meta type, attribute): values with their sums
                type Values = Vec<(Literal, Vec<f64>)>;
                let mut by_attr: BTreeMap<(u8, String), Values> = BTreeMap::new();
                for (_, (t, name, v, counts)) in m {
                    by_attr.entry((t, name)).or_default().push((v, counts));
                }
                for ((t, name), mut values) in by_attr {
                    if values.len() > *top_n as usize {
                        values.sort_by(|a, b| {
                            let (sa, sb): (f64, f64) = (a.1.iter().sum(), b.1.iter().sum());
                            sb.total_cmp(&sa)
                        });
                        values.truncate(*top_n as usize);
                    }
                    for (v, counts) in values {
                        let labels = vec![
                            (
                                "__meta_type".to_string(),
                                Literal::Str(names[t as usize].into()),
                            ),
                            (name.clone(), v),
                        ];
                        out.push((labels, counts));
                    }
                }
            }
            _ => {}
        }

        let mut series: Vec<(String, Labels, Vec<f64>)> = out
            .into_iter()
            .map(|(ls, vals)| (prom_key(&ls), ls, vals))
            .collect();
        match root.second_stage {
            Some(SecondStage::TopK(k)) => series = top_k(series, n, k as usize, true),
            Some(SecondStage::BottomK(k)) => series = top_k(series, n, k as usize, false),
            None => {}
        }
        series.sort_by(|a, b| a.0.cmp(&b.0));
        let mut result = Vec::new();
        for (_, labels, vals) in series {
            let mut samples = Vec::new();
            for (i, v) in vals.iter().enumerate() {
                let ts = range.timestamp_of(i);
                if v.is_nan() {
                    continue;
                }
                samples.push(((ts / 1_000_000) as i64, *v));
            }
            if samples.is_empty() {
                continue;
            }
            result.push(Series { labels, samples });
        }
        result
    }
}

fn top_k(
    input: Vec<(String, Labels, Vec<f64>)>,
    n: usize,
    k: usize,
    top: bool,
) -> Vec<(String, Labels, Vec<f64>)> {
    if input.len() <= k {
        return input;
    }
    let mut result: BTreeMap<usize, Vec<f64>> = BTreeMap::new();
    for i in 0..n {
        let mut vals: Vec<(usize, f64)> = input
            .iter()
            .enumerate()
            .filter_map(|(si, s)| s.2.get(i).filter(|v| !v.is_nan()).map(|v| (si, *v)))
            .collect();
        vals.sort_by(|a, b| {
            if top {
                b.1.total_cmp(&a.1)
            } else {
                a.1.total_cmp(&b.1)
            }
        });
        for (si, v) in vals.into_iter().take(k) {
            result.entry(si).or_insert_with(|| vec![NAN; n])[i] = v;
        }
    }
    result
        .into_iter()
        .map(|(si, vals)| (input[si].0.clone(), input[si].1.clone(), vals))
        .collect()
}

/// Tempo's `Log2Bucketize`.
pub(crate) fn log2_bucketize(v: u64) -> f64 {
    if v < 2 {
        return -1.0;
    }
    2f64.powf((v as f64).log2().ceil())
}

/// Tempo's `Log2Quantile` over sorted (bucket max, count) pairs.
pub(crate) fn log2_quantile(p: f64, buckets: &[(f64, f64)]) -> f64 {
    if p.is_nan() || !(0.0..=1.0).contains(&p) || buckets.is_empty() {
        return 0.0;
    }
    let total: i64 = buckets.iter().map(|b| b.1 as i64).sum();
    if total == 0 {
        return 0.0;
    }
    let mut max_samples = (p * total as f64).ceil() as i64;
    if max_samples == 0 {
        max_samples = 1;
    }
    let mut acc = 0i64;
    let mut bucket = 0usize;
    for (i, b) in buckets.iter().enumerate() {
        bucket = i;
        if acc + b.1 as i64 > max_samples {
            break;
        }
        acc += b.1 as i64;
        if acc == max_samples {
            return b.0;
        }
    }
    let interp = (max_samples - acc) as f64 / buckets[bucket].1;
    let max = buckets[bucket].0.log2();
    let min = if bucket > 0 {
        buckets[bucket - 1].0.log2()
    } else {
        max - 1.0
    };
    2f64.powf(min + (max - min) * interp)
}

/// The attributes compare() groups by, in Tempo's `AllAttributesFunc` order:
/// trace, resource, instrumentation scope, span. First-pass entries come
/// before the select-all entries, as in Tempo.
fn compare_attrs<'t>(first: &Fetch<'t, '_>, i: usize) -> Vec<(String, Val<'t>)> {
    use Intrinsic as I;
    fn attrs<'t>(out: &mut Vec<(String, Val<'t>)>, prefix: &str, kvs: &'t [KeyValue]) {
        for kv in kvs {
            let v = kv.value.as_ref().and_then(any_to_val).unwrap_or(Val::Nil);
            out.push((format!("{prefix}.{}", kv.key), v));
        }
    }
    let rec = &first.d.spans[i];
    let rs = &first.rs[rec.rs as usize];
    let mut out = Vec::new();
    for intr in [I::TraceRootService, I::TraceRootSpan] {
        out.push((intr.as_str().to_string(), first.trace_raw(intr).1));
    }
    attrs(&mut out, "resource", resource_attrs(rs));
    let scope = rs.scope_spans[rec.ss as usize].scope.as_ref();
    attrs(&mut out, "instrumentation", scope.map(|s| &s.attributes[..]).unwrap_or(&[]));
    for intr in [I::InstrumentationName, I::InstrumentationVersion] {
        out.push((intr.as_str().to_string(), Val::Str(first.scope_intr(i, intr))));
    }
    attrs(&mut out, "span", &rec.span.attributes);
    for intr in [I::Name, I::Status, I::StatusMessage, I::Kind] {
        out.push((intr.as_str().to_string(), first.span_raw(i, intr).1));
    }
    out
}

// ---- serialization of partial states ----

struct W(Vec<u8>);

impl W {
    fn u8(&mut self, v: u8) {
        self.0.push(v);
    }
    fn u64(&mut self, v: u64) {
        self.0.extend_from_slice(&v.to_le_bytes());
    }
    fn f64(&mut self, v: f64) {
        self.u64(v.to_bits());
    }
    fn str(&mut self, s: &str) {
        self.u64(s.len() as u64);
        self.0.extend_from_slice(s.as_bytes());
    }
    fn lval(&mut self, v: &Literal) {
        match v {
            Literal::Str(s) => {
                self.u8(0);
                self.str(s);
            }
            Literal::Int(i) => {
                self.u8(1);
                self.u64(*i as u64);
            }
            Literal::Float(f) => {
                self.u8(2);
                self.f64(*f);
            }
            Literal::Bool(b) => {
                self.u8(3);
                self.u8(*b as u8);
            }
        }
    }
    fn floats(&mut self, v: &[f64]) {
        self.u64(v.len() as u64);
        for f in v {
            self.f64(*f);
        }
    }
}

struct R<'b> {
    b: &'b [u8],
    pos: usize,
}

fn bad() -> ParseError {
    ParseError {
        message: "invalid metrics partial".into(),
        offset: 0,
    }
}

impl R<'_> {
    fn take(&mut self, n: usize) -> Result<&[u8], ParseError> {
        let end = self.pos.checked_add(n).ok_or_else(bad)?;
        let s = self.b.get(self.pos..end).ok_or_else(bad)?;
        self.pos = end;
        Ok(s)
    }
    fn u8(&mut self) -> Result<u8, ParseError> {
        Ok(self.take(1)?[0])
    }
    fn u64(&mut self) -> Result<u64, ParseError> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn f64(&mut self) -> Result<f64, ParseError> {
        Ok(f64::from_bits(self.u64()?))
    }
    fn str(&mut self) -> Result<String, ParseError> {
        let n = self.u64()? as usize;
        String::from_utf8(self.take(n)?.to_vec()).map_err(|_| bad())
    }
    fn lval(&mut self) -> Result<Literal, ParseError> {
        Ok(match self.u8()? {
            0 => Literal::Str(self.str()?),
            1 => Literal::Int(self.u64()? as i64),
            2 => Literal::Float(self.f64()?),
            3 => Literal::Bool(self.u8()? != 0),
            _ => return Err(bad()),
        })
    }
    fn floats(&mut self) -> Result<Vec<f64>, ParseError> {
        let n = self.u64()? as usize;
        if n > self.b.len() {
            return Err(bad());
        }
        (0..n).map(|_| self.f64()).collect()
    }
}

impl PartialState {
    pub(crate) fn to_bytes(&self) -> Vec<u8> {
        let mut w = W(Vec::new());
        w.0.extend_from_slice(b"RTQM1");
        w.u64(self.range.start);
        w.u64(self.range.end);
        w.u64(self.range.step);
        let (tag, map) = match &self.data {
            Data::Count(m) => (0, Some(m)),
            Data::Min(m) => (1, Some(m)),
            Data::Max(m) => (2, Some(m)),
            Data::Sum(m) => (3, Some(m)),
            Data::Avg(m) => (4, Some(m)),
            Data::Compare(_) => (5, None),
        };
        w.u8(tag);
        if let Some(m) = map {
            w.u64(m.len() as u64);
            for s in m.values() {
                w.u64(s.labels.len() as u64);
                for (k, v) in &s.labels {
                    w.str(k);
                    w.lval(v);
                }
                w.floats(&s.a);
                w.floats(&s.b);
            }
        }
        if let Data::Compare(m) = &self.data {
            w.u64(m.len() as u64);
            for (k, (t, name, v, counts)) in m {
                w.str(k);
                w.u8(*t);
                w.str(name);
                w.lval(v);
                w.floats(counts);
            }
        }
        w.0
    }

    pub(crate) fn from_bytes(b: &[u8]) -> Result<PartialState, ParseError> {
        let mut r = R { b, pos: 0 };
        if r.take(5)? != b"RTQM1" {
            return Err(bad());
        }
        let range = Range {
            start: r.u64()?,
            end: r.u64()?,
            step: r.u64()?,
        };
        // A peer's range must give a finite number of intervals, and every
        // series one value per interval.
        let span = range.end.checked_sub(range.start).ok_or_else(bad)?;
        if range.step == 0 || span / range.step >= 1 << 24 {
            return Err(bad());
        }
        let intervals = range.intervals();
        let tag = r.u8()?;
        let data = if tag == 5 {
            let n = r.u64()? as usize;
            let mut m = BTreeMap::new();
            for _ in 0..n {
                let k = r.str()?;
                // The index of a `__meta_type` name: baseline, selection,
                // and their totals.
                let t = r.u8()?;
                let name = r.str()?;
                let v = r.lval()?;
                let counts = r.floats()?;
                if t > 3 || counts.len() != intervals {
                    return Err(bad());
                }
                m.insert(k, (t, name, v, counts));
            }
            Data::Compare(m)
        } else {
            let n = r.u64()? as usize;
            let mut m = BTreeMap::new();
            for _ in 0..n {
                let nl = r.u64()? as usize;
                let mut labels = Labels::new();
                for _ in 0..nl {
                    let k = r.str()?;
                    labels.push((k, r.lval()?));
                }
                let a = r.floats()?;
                let bb = r.floats()?;
                if a.len() != intervals || bb.len() != intervals {
                    return Err(bad());
                }
                m.insert(prom_key(&labels), SeriesData { labels, a, b: bb });
            }
            match tag {
                0 => Data::Count(m),
                1 => Data::Min(m),
                2 => Data::Max(m),
                3 => Data::Sum(m),
                4 => Data::Avg(m),
                _ => return Err(bad()),
            }
        };
        Ok(PartialState { range, data, keys: Default::default() })
    }
}
