//! Derived per-trace data: the flat span table, trace-level intrinsics and the
//! nested set model that structural operators use. The nested set numbering
//! follows Tempo's `vparquet4/nested_set_model.go`.

use std::sync::OnceLock;

use opentelemetry_proto::tonic::common::v1::KeyValue;
use opentelemetry_proto::tonic::common::v1::any_value::Value as AV;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, Span};

pub(crate) struct SpanRec<'a> {
    pub span: &'a Span,
    pub rs: u32,
    pub ss: u32,
    pub idx: u32,
}

#[derive(Clone, Copy, Default, Debug)]
pub(crate) struct Nested {
    pub left: i32,
    pub right: i32,
    pub parent: i32,
}

pub(crate) struct Derived<'a> {
    pub spans: Vec<SpanRec<'a>>,
    pub trace_id_padded: [u8; 16],
    pub start: u64,
    pub end: u64,
    pub root_name: &'a str,
    pub root_service: &'a str,
    pub nested: OnceLock<Vec<Nested>>,
    pub ids: OnceLock<Ids>,
}

/// Hex strings for IDs, computed on first use.
pub(crate) struct Ids {
    pub trace_id: String,
    pub span_ids: Vec<String>,
    pub parent_ids: Vec<String>,
    /// Per span, per link: (trace id hex, span id hex).
    pub links: Vec<Vec<(String, String)>>,
}

pub(crate) fn trace_id_hex(id: &[u8]) -> String {
    let h = hex(id);
    h.trim_start_matches('0').to_string()
}

pub(crate) fn span_id_hex(id: &[u8]) -> String {
    let h = hex(id);
    let t = h.trim_start_matches('0');
    format!("{t:0>16}")
}

pub(crate) fn hex(b: &[u8]) -> String {
    const D: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(b.len() * 2);
    for x in b {
        s.push(D[(x >> 4) as usize] as char);
        s.push(D[(x & 15) as usize] as char);
    }
    s
}

pub(crate) fn resource_attrs(rs: &ResourceSpans) -> &[KeyValue] {
    rs.resource
        .as_ref()
        .map(|r| &r.attributes[..])
        .unwrap_or(&[])
}

impl<'a> Derived<'a> {
    pub(crate) fn new(resource_spans: &'a [ResourceSpans]) -> Self {
        let mut spans = Vec::new();
        let mut start = u64::MAX;
        let mut end = 0u64;
        let mut root: Option<(&'a Span, usize)> = None;
        let mut trace_id: &'a [u8] = &[];
        for (ri, rs) in resource_spans.iter().enumerate() {
            for (si, ss) in rs.scope_spans.iter().enumerate() {
                for (i, s) in ss.spans.iter().enumerate() {
                    if trace_id.is_empty() {
                        trace_id = &s.trace_id;
                    }
                    start = start.min(s.start_time_unix_nano);
                    if s.end_time_unix_nano > end {
                        end = s.end_time_unix_nano;
                    }
                    if s.parent_span_id.is_empty() {
                        root = Some((s, ri));
                    }
                    spans.push(SpanRec {
                        span: s,
                        rs: ri as u32,
                        ss: si as u32,
                        idx: i as u32,
                    });
                }
            }
        }
        let (mut root_name, mut root_service) = ("", "");
        // The root name does not depend on the resource, which OTLP makes
        // optional; without one there are no resource attributes.
        if let Some((s, ri)) = root {
            root_name = &s.name;
            for kv in resource_attrs(&resource_spans[ri]) {
                if kv.key == "service.name" {
                    if let Some(AV::StringValue(v)) =
                        kv.value.as_ref().and_then(|v| v.value.as_ref())
                    {
                        root_service = v;
                    }
                    break;
                }
            }
        }
        Derived {
            spans,
            trace_id_padded: pad_trace_id(trace_id),
            start: if start == u64::MAX { 0 } else { start },
            end,
            root_name,
            root_service,
            nested: OnceLock::new(),
            ids: OnceLock::new(),
        }
    }

    pub(crate) fn duration(&self) -> u64 {
        self.end.wrapping_sub(self.start)
    }

    pub(crate) fn nested(&self) -> &[Nested] {
        self.nested.get_or_init(|| compute_nested(&self.spans))
    }

    pub(crate) fn ids(&self) -> &Ids {
        self.ids.get_or_init(|| Ids {
            trace_id: trace_id_hex(&self.trace_id_padded),
            span_ids: self
                .spans
                .iter()
                .map(|s| span_id_hex(&s.span.span_id))
                .collect(),
            parent_ids: self
                .spans
                .iter()
                .map(|s| span_id_hex(&s.span.parent_span_id))
                .collect(),
            links: self
                .spans
                .iter()
                .map(|s| {
                    s.span
                        .links
                        .iter()
                        .map(|l| (trace_id_hex(&l.trace_id), span_id_hex(&l.span_id)))
                        .collect()
                })
                .collect(),
        })
    }
}

pub(crate) fn pad_trace_id(id: &[u8]) -> [u8; 16] {
    let mut v = [0u8; 16];
    if id.len() >= 16 {
        v.copy_from_slice(&id[id.len() - 16..]);
    } else {
        v[16 - id.len()..].copy_from_slice(id);
    }
    v
}

fn span_id_key(id: &[u8]) -> u64 {
    let mut a = [0u8; 8];
    let n = id.len().min(8);
    a[..n].copy_from_slice(&id[..n]);
    u64::from_le_bytes(a)
}

const KIND_SERVER: i32 = 2;
const KIND_CLIENT: i32 = 3;

fn compute_nested(spans: &[SpanRec<'_>]) -> Vec<Nested> {
    let n = spans.len();
    let mut out = vec![Nested::default(); n];
    // span ID -> span index, sorted for binary search; cheaper than a hash map
    // for the few dozen spans of a typical trace
    let mut by_id: Vec<(u64, u32)> = spans
        .iter()
        .enumerate()
        .map(|(i, s)| (span_id_key(&s.span.span_id), i as u32))
        .collect();
    by_id.sort_unstable();
    let roots: Vec<usize> = (0..n)
        .filter(|&i| spans[i].span.parent_span_id.is_empty())
        .collect();
    // more than two spans sharing an ID makes the tree invalid
    if roots.is_empty() || by_id.windows(3).any(|w| w[0].0 == w[2].0) {
        return out;
    }
    let find = |key: u64| -> &[(u64, u32)] {
        let lo = by_id.partition_point(|e| e.0 < key);
        let hi = by_id[lo..].partition_point(|e| e.0 == key) + lo;
        &by_id[lo..hi]
    };
    let mut children: Vec<Vec<usize>> = vec![Vec::new(); n];
    let mut parent_of: Vec<Option<usize>> = vec![None; n];
    for (i, s) in spans.iter().enumerate() {
        if s.span.parent_span_id.is_empty() {
            continue;
        }
        let nodes = find(span_id_key(&s.span.parent_span_id));
        let p = match nodes.len() {
            1 => Some(nodes[0].1 as usize),
            2 => {
                // zipkin client and server spans can share an ID; Tempo keeps them in input order
                let (a, b) = if nodes[0].1 < nodes[1].1 {
                    (nodes[0].1, nodes[1].1)
                } else {
                    (nodes[1].1, nodes[0].1)
                };
                let want = if s.span.kind == KIND_SERVER {
                    KIND_CLIENT
                } else {
                    KIND_SERVER
                };
                if spans[a as usize].span.kind == want {
                    Some(a as usize)
                } else if spans[b as usize].span.kind == want {
                    Some(b as usize)
                } else {
                    None
                }
            }
            _ => None,
        };
        if let Some(p) = p {
            parent_of[i] = Some(p);
            children[p].push(i);
        }
    }
    let mut next_child = vec![0usize; n];
    let mut bound: i32 = 1;
    for &root in &roots {
        let mut node = Some(root);
        out[root].left = bound;
        out[root].parent = -1;
        bound += 1;
        while let Some(cur) = node {
            if next_child[cur] < children[cur].len() {
                let next = children[cur][next_child[cur]];
                next_child[cur] += 1;
                out[next].left = bound;
                out[next].parent = out[cur].left;
                bound += 1;
                node = Some(next);
            } else {
                out[cur].right = bound;
                bound += 1;
                // A root has no parent, so its walk ends there.
                node = parent_of[cur];
            }
        }
    }
    out
}
