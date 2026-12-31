//! Splitting, merging, and encoding OTLP trace data.

use std::collections::{HashMap, HashSet};

use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span, TracesData};
use prost::Message;

pub type TraceId = [u8; 16];

/// One trace's spans from one or more OTLP requests, grouped by resource and scope.
pub type Fragment = Vec<ResourceSpans>;

/// The identity of a span within its trace. Tempo's combiner keys spans by ID
/// and kind: a Zipkin-style shared span reports the client and server halves
/// under one span ID. OTLP span IDs are 8 bytes, which fit without allocating.
#[derive(Hash, PartialEq, Eq)]
pub enum SpanKey {
    Id(u64, i32),
    Other(Vec<u8>, i32),
}

pub fn span_key(s: &Span) -> SpanKey {
    match <[u8; 8]>::try_from(s.span_id.as_slice()) {
        Ok(b) => SpanKey::Id(u64::from_le_bytes(b), s.kind),
        Err(_) => SpanKey::Other(s.span_id.clone(), s.kind),
    }
}

/// Concatenates fragments of one trace and removes spans whose span ID was
/// already seen, which happens when an exporter retries a push or a WAL replay
/// rewrites a trace.
pub fn merge(fragments: impl IntoIterator<Item = Fragment>) -> Fragment {
    let mut out = Vec::new();
    append(&mut out, &mut HashSet::new(), fragments);
    out
}

/// Appends fragments to `out`, skipping spans whose key is in `seen` and
/// adding the keys of the appended spans to it.
pub fn append(out: &mut Fragment, seen: &mut HashSet<SpanKey>, fragments: impl IntoIterator<Item = Fragment>) {
    for frag in fragments {
        for mut rs in frag {
            for ss in &mut rs.scope_spans {
                ss.spans.retain(|s| seen.insert(span_key(s)));
            }
            rs.scope_spans.retain(|ss| !ss.spans.is_empty());
            if !rs.scope_spans.is_empty() {
                out.push(rs);
            }
        }
    }
}

pub fn encode(frag: &[ResourceSpans]) -> Vec<u8> {
    let mut buf = Vec::new();
    encode_into(frag, &mut buf);
    buf
}

/// Encodes without cloning by writing the repeated field directly. The bytes
/// are identical to `TracesData { resource_spans }.encode_to_vec()`.
pub fn encode_into(frag: &[ResourceSpans], buf: &mut Vec<u8>) {
    for rs in frag {
        prost::encoding::message::encode(1, rs, buf);
    }
}

/// The length of `encode(frag)`, without encoding.
pub fn encoded_len(frag: &[ResourceSpans]) -> usize {
    frag.iter().map(|rs| prost::encoding::message::encoded_len(1, rs)).sum()
}

pub fn decode(bytes: &[u8]) -> Result<Fragment, prost::DecodeError> {
    Ok(TracesData::decode(bytes)?.resource_spans)
}

/// Summary values of one trace, computed when it is written.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TraceSummary {
    pub start_ns: u64,
    pub end_ns: u64,
    pub spans: u32,
    pub root_service: String,
    pub root_name: String,
}

/// Time range, span count and root of a trace fragment. The root is the last
/// span without a parent, and its name and service are set only when its
/// resource is present, as in Tempo's vparquet4 conversion.
pub fn summarize(frag: &[ResourceSpans]) -> TraceSummary {
    let mut s = TraceSummary { start_ns: u64::MAX, ..Default::default() };
    let mut root: Option<(&ResourceSpans, &Span)> = None;
    for rs in frag {
        for ss in &rs.scope_spans {
            for span in &ss.spans {
                s.spans += 1;
                s.start_ns = s.start_ns.min(span.start_time_unix_nano);
                s.end_ns = s.end_ns.max(span.end_time_unix_nano);
                if span.parent_span_id.is_empty() {
                    root = Some((rs, span));
                }
            }
        }
    }
    if let Some((rs, span)) = root
        && rs.resource.is_some()
    {
        s.root_name = span.name.clone();
        s.root_service = service_name(rs).unwrap_or_default().to_string();
    }
    if s.start_ns == u64::MAX {
        s.start_ns = 0;
    }
    s
}

pub fn service_name(rs: &ResourceSpans) -> Option<&str> {
    rs.resource.as_ref()?.attributes.iter().find(|kv| kv.key == "service.name").and_then(|kv| {
        match kv.value.as_ref()?.value.as_ref()? {
            Value::StringValue(s) => Some(s.as_str()),
            _ => None,
        }
    })
}

pub fn span_count(frag: &[ResourceSpans]) -> usize {
    frag.iter().flat_map(|rs| &rs.scope_spans).map(|ss| ss.spans.len()).sum()
}

/// One trace of a split export: its fragment and the encoding of that
/// fragment as a `TracesData`, as the WAL stores it.
pub struct SplitTrace {
    pub trace_id: TraceId,
    pub fragment: Fragment,
    pub encoded: Vec<u8>,
}

impl SplitTrace {
    /// Builds the encoding from a decoded fragment.
    pub fn from_fragment(trace_id: TraceId, fragment: Fragment) -> SplitTrace {
        let encoded = encode(&fragment);
        SplitTrace { trace_id, fragment, encoded }
    }
}

/// The least expanded size of a split export that `decode_split` refuses.
const MAX_SPLIT_BYTES: usize = 256 << 20;

/// The deepest nesting of array and key-value list values that ingest accepts.
/// prost refuses messages nested more than 100 levels deep, and each level of
/// value nesting is three messages, so a stored trace with this many levels
/// decodes again wherever it sits.
pub(crate) const MAX_VALUE_DEPTH: usize = 16;

fn value_depth(v: &AnyValue) -> usize {
    match &v.value {
        Some(Value::ArrayValue(a)) => 1 + a.values.iter().map(value_depth).max().unwrap_or(0),
        Some(Value::KvlistValue(l)) => 1 + l.values.iter().filter_map(|kv| kv.value.as_ref()).map(value_depth).max().unwrap_or(0),
        _ => 0,
    }
}

fn too_deep(kvs: &[KeyValue]) -> bool {
    kvs.iter().filter_map(|kv| kv.value.as_ref()).any(|v| value_depth(v) > MAX_VALUE_DEPTH)
}

fn span_too_deep(s: &Span) -> bool {
    too_deep(&s.attributes) || s.events.iter().any(|e| too_deep(&e.attributes)) || s.links.iter().any(|l| too_deep(&l.attributes))
}

/// Decodes an `ExportTraceServiceRequest` (or a `TracesData`, which shares
/// field 1) and splits it by trace, as the test oracle
/// `split_by_trace(decode(bytes))` does.
/// Each trace's encoding is assembled from the request's own bytes instead of
/// encoding the decoded spans again. Decoding the spans in parallel was
/// slower for a push of 300 spans, on the laptop and on the cluster nodes.
/// Returns the traces in first-span order and the number of spans dropped
/// for a trace ID that is not 16 bytes or attribute values nested too deeply.
pub fn decode_split(bytes: &[u8]) -> anyhow::Result<(Vec<SplitTrace>, usize)> {
    // Resource and scope headers: every field but the repeated child, kept
    // as raw bytes and decoded once.
    struct Rs<'a> {
        header: Vec<u8>,
        decoded: ResourceSpans,
        scopes: Vec<Ss<'a>>,
    }
    // The spans stay in `body` and are decoded one at a time below, so
    // bookkeeping does not grow with the number of spans.
    struct Ss<'a> {
        header: Vec<u8>,
        decoded: ScopeSpans,
        body: &'a [u8],
    }
    let mut rss = Vec::new();
    for field in fields(bytes) {
        let (field, _) = field?;
        if field.0 != 1 {
            continue;
        }
        let FieldValue::Len(rs_bytes) = field.1 else { anyhow::bail!("resource_spans is not length-delimited") };
        let mut header = Vec::new();
        let mut scopes = Vec::new();
        for f in fields(rs_bytes) {
            let ((num, val), raw_rs_field) = f?;
            match (num, val) {
                (2, FieldValue::Len(ss_bytes)) => {
                    let mut ss_header = Vec::new();
                    for f in fields(ss_bytes) {
                        let ((n, _), raw_ss_field) = f?;
                        if n != 2 {
                            ss_header.extend_from_slice(raw_ss_field);
                        }
                    }
                    let decoded = ScopeSpans::decode(ss_header.as_slice())?;
                    scopes.push(Ss { header: ss_header, decoded, body: ss_bytes });
                }
                _ => header.extend_from_slice(raw_rs_field),
            }
        }
        let decoded = ResourceSpans::decode(header.as_slice())?;
        let scope_attrs = scopes.iter().filter_map(|s| s.decoded.scope.as_ref()).map(|s| &s.attributes);
        let resource_attrs = decoded.resource.as_ref().map(|r| &r.attributes);
        if resource_attrs.into_iter().chain(scope_attrs).any(|a| too_deep(a)) {
            anyhow::bail!("attribute values nested more than {MAX_VALUE_DEPTH} levels deep");
        }
        rss.push(Rs { header, decoded, scopes });
    }

    // Group by trace like split_by_trace: one resource entry per run of one
    // resource, one scope entry per run of one scope.
    struct Building {
        fragment: Fragment,
        encoded: Vec<u8>,
        // The raw parts of the open resource entry: its header, and its
        // scopes with their header and span bytes.
        open: Option<(usize, Vec<ScopeRaw>)>,
    }
    let mut order: Vec<TraceId> = Vec::new();
    let mut out: HashMap<TraceId, Building> = HashMap::new();
    let mut dropped = 0;
    // Each trace gets its own copy of its resource and scope headers, so a
    // request with large headers and many traces expands; the expansion is
    // bounded before the copies are made.
    let limit = bytes.len().saturating_mul(16).max(MAX_SPLIT_BYTES);
    let mut expanded = 0usize;
    // Spans in request order, with their resource and scope.
    let spans = rss.iter().enumerate().flat_map(|(ri, rs)| {
        rs.scopes.iter().enumerate().flat_map(move |(si, ss)| {
            fields(ss.body).filter_map(move |f| match f {
                Ok(((2, FieldValue::Len(raw)), _)) => Some(Ok((ri, si, raw))),
                Ok(_) => None,
                Err(e) => Some(Err(e)),
            })
        })
    });
    let mut scratch = Vec::new();
    for item in spans {
        let (ri, si, raw) = item?;
        // A span that decodes alone but not where the WAL stores it nests
        // too deeply, like one whose attribute values do: it is dropped.
        let span = match decode_span(raw, &mut scratch) {
            Ok(span) => span,
            Err(_) if Span::decode(raw).is_ok() => {
                dropped += 1;
                continue;
            }
            Err(e) => return Err(e),
        };
        let Ok(tid) = <TraceId>::try_from(span.trace_id.as_slice()) else {
            dropped += 1;
            continue;
        };
        if span_too_deep(&span) {
            dropped += 1;
            continue;
        }
        let b = out.entry(tid).or_insert_with(|| {
            order.push(tid);
            Building { fragment: Vec::new(), encoded: Vec::new(), open: None }
        });
        let rs = &rss[ri];
        let new_rs = b.open.as_ref().is_none_or(|(open_ri, _)| *open_ri != ri);
        let new_ss = new_rs || b.open.as_ref().is_some_and(|(_, scopes)| scopes.last().is_none_or(|(open_si, _)| *open_si != si));
        expanded += raw.len() + if new_rs { rs.header.len() } else { 0 } + if new_ss { rs.scopes[si].header.len() } else { 0 };
        if expanded > limit {
            anyhow::bail!("the export expands to more than {limit} bytes when split by trace");
        }
        if new_rs {
            if let Some(open) = b.open.take() {
                put_resource(&mut b.encoded, &rss[open.0].header, &open.1, |si| &rss[open.0].scopes[si].header);
            }
            b.fragment.push(ResourceSpans { scope_spans: Vec::new(), ..rs.decoded.clone() });
            b.open = Some((ri, Vec::new()));
        }
        let r = b.fragment.last_mut().expect("resource pushed above");
        let open = b.open.as_mut().expect("resource opened above");
        if new_ss {
            r.scope_spans.push(ScopeSpans { spans: Vec::new(), ..rs.scopes[si].decoded.clone() });
            open.1.push((si, Vec::new()));
        }
        r.scope_spans.last_mut().expect("scope pushed above").spans.push(span);
        let spans_raw = &mut open.1.last_mut().expect("scope opened above").1;
        prost::encoding::encode_key(2, prost::encoding::WireType::LengthDelimited, spans_raw);
        prost::encoding::encode_varint(raw.len() as u64, spans_raw);
        spans_raw.extend_from_slice(raw);
    }
    let traces = order
        .into_iter()
        .map(|tid| {
            let mut b = out.remove(&tid).expect("every ordered trace is built");
            if let Some(open) = b.open.take() {
                put_resource(&mut b.encoded, &rss[open.0].header, &open.1, |si| &rss[open.0].scopes[si].header);
            }
            SplitTrace { trace_id: tid, fragment: b.fragment, encoded: b.encoded }
        })
        .collect();
    Ok((traces, dropped))
}

/// Writes field 1 (`ResourceSpans`) from a raw resource header and its scopes,
/// each a raw scope header and the already keyed span fields.
fn put_resource<'h>(buf: &mut Vec<u8>, header: &[u8], scopes: &[ScopeRaw], scope_header: impl Fn(usize) -> &'h [u8]) {
    use prost::encoding::{WireType, encode_key, encode_varint, encoded_len_varint};
    let scope_len = |si: usize, spans: &[u8]| scope_header(si).len() + spans.len();
    let body: usize = header.len()
        + scopes.iter().map(|(si, sp)| {
            let l = scope_len(*si, sp);
            1 + encoded_len_varint(l as u64) + l
        }).sum::<usize>();
    encode_key(1, WireType::LengthDelimited, buf);
    encode_varint(body as u64, buf);
    buf.extend_from_slice(header);
    for (si, spans) in scopes {
        encode_key(2, WireType::LengthDelimited, buf);
        encode_varint(scope_len(*si, spans) as u64, buf);
        buf.extend_from_slice(scope_header(*si));
        buf.extend_from_slice(spans);
    }
}

/// A scope of an assembled resource entry: its index and its keyed span fields.
type ScopeRaw = (usize, Vec<u8>);

/// A field of a message: its number and value, and its raw bytes (key and value).
type Field<'a> = ((u32, FieldValue<'a>), &'a [u8]);

enum FieldValue<'a> {
    Len(&'a [u8]),
    Other,
}

/// The fields of a protobuf message: field number and value, with the raw
/// bytes of the whole field (key and value). Iterates without collecting, so
/// a message with millions of fields costs no memory per field.
fn fields(buf: &[u8]) -> impl Iterator<Item = anyhow::Result<Field<'_>>> {
    use prost::encoding::{WireType, decode_key, decode_varint};
    let mut buf = buf;
    std::iter::from_fn(move || {
        if buf.is_empty() {
            return None;
        }
        let start = buf;
        let next = (|| {
            let (num, wt) = decode_key(&mut buf)?;
            let val = match wt {
                WireType::Varint => {
                    decode_varint(&mut buf)?;
                    FieldValue::Other
                }
                WireType::SixtyFourBit => {
                    buf = buf.get(8..).ok_or_else(|| anyhow::anyhow!("buffer underflow"))?;
                    FieldValue::Other
                }
                WireType::ThirtyTwoBit => {
                    buf = buf.get(4..).ok_or_else(|| anyhow::anyhow!("buffer underflow"))?;
                    FieldValue::Other
                }
                WireType::LengthDelimited => {
                    let len = decode_varint(&mut buf)? as usize;
                    let v = buf.get(..len).ok_or_else(|| anyhow::anyhow!("buffer underflow"))?;
                    buf = &buf[len..];
                    FieldValue::Len(v)
                }
                WireType::StartGroup | WireType::EndGroup => anyhow::bail!("groups are not supported"),
            };
            Ok(((num, val), &start[..start.len() - buf.len()]))
        })();
        // A malformed field ends the iteration after its error.
        if next.is_err() {
            buf = &[];
        }
        Some(next)
    })
}

/// Decodes a span as it sits in a `TracesData`, three messages deep, so the
/// recursion limit is the one the WAL replay and segment reads apply to the
/// stored encoding: a span that decodes alone but nests too deeply there
/// would be acknowledged and then lost.
/// `scratch` holds the wrapped span; prost decodes a contiguous buffer
/// faster than a chained one.
fn decode_span(raw: &[u8], scratch: &mut Vec<u8>) -> anyhow::Result<Span> {
    use prost::encoding::{WireType, encode_key, encode_varint, encoded_len_varint};
    scratch.clear();
    let wrapped = |len: usize| 1 + encoded_len_varint(len as u64) + len;
    let (l1, l2) = (raw.len(), wrapped(raw.len()));
    // TracesData.resource_spans, ResourceSpans.scope_spans, ScopeSpans.spans.
    for (tag, len) in [(1, wrapped(l2)), (2, l2), (2, l1)] {
        encode_key(tag, WireType::LengthDelimited, scratch);
        encode_varint(len as u64, scratch);
    }
    scratch.extend_from_slice(raw);
    // The field paths of TracesData, ResourceSpans and ScopeSpans to the span,
    // as optional fields: the same nesting without allocating their vectors.
    #[derive(Clone, PartialEq, prost::Message)]
    struct Td {
        #[prost(message, optional, tag = "1")]
        rs: Option<Rs>,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    struct Rs {
        #[prost(message, optional, tag = "2")]
        ss: Option<Ss>,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    struct Ss {
        #[prost(message, optional, tag = "2")]
        span: Option<Span>,
    }
    Td::decode(scratch.as_slice())?
        .rs
        .and_then(|rs| rs.ss)
        .and_then(|ss| ss.span)
        .ok_or_else(|| anyhow::anyhow!("a span field decoded to no span"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, KeyValue, any_value::Value};
    use opentelemetry_proto::tonic::resource::v1::Resource;
    use opentelemetry_proto::tonic::trace::v1::{Span, span::Event};

    /// Splits OTLP resource spans into one fragment per trace ID. Spans with a
    /// trace ID that is not 16 bytes long are dropped and counted.
    fn split_by_trace(batches: Vec<ResourceSpans>) -> (HashMap<TraceId, Fragment>, usize) {
        let mut out: HashMap<TraceId, (Fragment, usize, usize)> = HashMap::new();
        let mut dropped = 0;
        for (ri, rs) in batches.into_iter().enumerate() {
            for (si, ss) in rs.scope_spans.into_iter().enumerate() {
                for span in ss.spans {
                    let Ok(tid) = <TraceId>::try_from(span.trace_id.as_slice()) else {
                        dropped += 1;
                        continue;
                    };
                    let entry = out.entry(tid).or_insert_with(|| (Vec::new(), usize::MAX, usize::MAX));
                    if entry.1 != ri {
                        entry.0.push(ResourceSpans {
                            resource: rs.resource.clone(),
                            scope_spans: Vec::new(),
                            schema_url: rs.schema_url.clone(),
                        });
                        entry.1 = ri;
                        entry.2 = usize::MAX;
                    }
                    let r = entry.0.last_mut().expect("resource pushed above");
                    if entry.2 != si {
                        r.scope_spans.push(ScopeSpans {
                            scope: ss.scope.clone(),
                            spans: Vec::new(),
                            schema_url: ss.schema_url.clone(),
                        });
                        entry.2 = si;
                    }
                    r.scope_spans.last_mut().expect("scope pushed above").spans.push(span);
                }
            }
        }
        (out.into_iter().map(|(k, v)| (k, v.0)).collect(), dropped)
    }

    fn kv(k: &str, v: &str) -> KeyValue {
        KeyValue { key: k.into(), value: Some(AnyValue { value: Some(Value::StringValue(v.into())) }), ..Default::default() }
    }

    fn span(t: u8, id: u8) -> Span {
        Span {
            trace_id: if t == 0 { vec![1, 2, 3] } else { vec![t; 16] },
            span_id: vec![id; 8],
            name: format!("op{id}"),
            attributes: vec![kv("k", &"v".repeat(id as usize))],
            events: vec![Event { name: "e".into(), attributes: vec![kv("x", "y")], ..Default::default() }],
            ..Default::default()
        }
    }

    /// Appends an unknown field 99 to an encoded message.
    fn with_unknown(mut b: Vec<u8>) -> Vec<u8> {
        prost::encoding::encode_key(99, prost::encoding::WireType::LengthDelimited, &mut b);
        prost::encoding::encode_varint(2, &mut b);
        b.extend_from_slice(b"zz");
        b
    }

    /// decode_split agrees with split_by_trace over a full decode, and each
    /// trace's bytes decode to its fragment.
    #[test]
    fn decode_split_matches_split_by_trace() {
        let rs = |svc: &str, scopes: Vec<ScopeSpans>| ResourceSpans {
            resource: Some(Resource { attributes: vec![kv("service.name", svc)], ..Default::default() }),
            scope_spans: scopes,
            schema_url: "s".into(),
        };
        let ss = |name: &str, spans: Vec<Span>| ScopeSpans { scope: Some(InstrumentationScope { name: name.into(), ..Default::default() }), spans, schema_url: String::new() };
        // Traces interleave across resources and scopes; trace 0 has an
        // invalid ID.
        let mut big = Vec::new();
        for i in 0..100u8 {
            big.push(span(i % 7, i));
        }
        let req = [
            rs("a", vec![ss("x", big), ss("y", vec![span(1, 200), span(2, 201)])]),
            rs("b", vec![ss("x", vec![span(2, 202), span(3, 203)])]),
            rs("a", vec![ss("x", vec![span(1, 204)])]),
        ];
        // Encode by hand, with unknown fields at every level and the second
        // resource's `resource` field split in two, which prost merges.
        let mut bytes = Vec::new();
        for (i, r) in req.iter().enumerate() {
            let mut body = Vec::new();
            if i == 1 {
                let res = r.resource.clone().unwrap();
                prost::encoding::message::encode(1, &Resource { attributes: res.attributes[..1].to_vec(), ..Default::default() }, &mut body);
                prost::encoding::message::encode(1, &Resource { attributes: vec![kv("extra", "1")], ..Default::default() }, &mut body);
            } else {
                prost::encoding::message::encode(1, r.resource.as_ref().unwrap(), &mut body);
            }
            for s in &r.scope_spans {
                let mut sb = Vec::new();
                prost::encoding::message::encode(1, s.scope.as_ref().unwrap(), &mut sb);
                for sp in &s.spans {
                    let enc = with_unknown(sp.encode_to_vec());
                    prost::encoding::encode_key(2, prost::encoding::WireType::LengthDelimited, &mut sb);
                    prost::encoding::encode_varint(enc.len() as u64, &mut sb);
                    sb.extend_from_slice(&enc);
                }
                let sb = with_unknown(sb);
                prost::encoding::encode_key(2, prost::encoding::WireType::LengthDelimited, &mut body);
                prost::encoding::encode_varint(sb.len() as u64, &mut body);
                body.extend_from_slice(&sb);
            }
            prost::encoding::string::encode(3, &r.schema_url, &mut body);
            let body = with_unknown(body);
            prost::encoding::encode_key(1, prost::encoding::WireType::LengthDelimited, &mut bytes);
            prost::encoding::encode_varint(body.len() as u64, &mut bytes);
            bytes.extend_from_slice(&body);
        }
        let bytes = with_unknown(bytes);

        let (want, want_dropped) = split_by_trace(decode(&bytes).unwrap());
        let (got, got_dropped) = decode_split(&bytes).unwrap();
        assert_eq!(got_dropped, want_dropped);
        assert_eq!(got_dropped, 15, "trace 0 has an invalid ID");
        assert_eq!(got.len(), want.len());
        for t in &got {
            assert_eq!(&t.fragment, &want[&t.trace_id], "trace {:?}", t.trace_id[0]);
            assert_eq!(decode(&t.encoded).unwrap(), t.fragment, "encoding of trace {:?}", t.trace_id[0]);
        }
        assert!(decode_split(&bytes[..bytes.len() - 3]).is_err(), "a truncated request fails");
    }
}
