//! JSON in the form Tempo's HTTP API returns it.
//!
//! Tempo marshals OTLP with protobuf's JSON mapping: camelCase field names,
//! 64-bit integers as strings, enums by name, bytes (trace and span IDs) in
//! base64, and default values omitted.

use std::collections::BTreeMap;

use base64::Engine;
use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, KeyValue, any_value::Value};
use opentelemetry_proto::tonic::trace::v1::span::{Event, Link, SpanKind};
use opentelemetry_proto::tonic::trace::v1::status::StatusCode;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, Span, Status};
use serde_json::{Map, Value as J, json};

use crate::otlp::TraceId;
use crate::store::{Hit, SpanOut, SpanSetOut};

fn b64(b: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(b)
}

/// A double in the protobuf JSON mapping, which writes non-finite values as
/// strings.
pub fn double(d: f64) -> J {
    if d.is_nan() {
        json!("NaN")
    } else if d.is_infinite() {
        json!(if d > 0.0 { "Infinity" } else { "-Infinity" })
    } else {
        json!(d)
    }
}

pub fn any_value(v: &AnyValue) -> J {
    match &v.value {
        Some(Value::StringValue(s)) => json!({ "stringValue": s }),
        Some(Value::BoolValue(b)) => json!({ "boolValue": b }),
        Some(Value::IntValue(i)) => json!({ "intValue": i.to_string() }),
        Some(Value::DoubleValue(d)) => json!({ "doubleValue": double(*d) }),
        Some(Value::BytesValue(b)) => json!({ "bytesValue": b64(b) }),
        Some(Value::ArrayValue(a)) => json!({ "arrayValue": { "values": a.values.iter().map(any_value).collect::<Vec<_>>() } }),
        Some(Value::KvlistValue(kv)) => json!({ "kvlistValue": { "values": attributes(&kv.values) } }),
        Some(Value::StringValueStrindex(i)) => json!({ "stringValueStrindex": i }),
        None => json!({}),
    }
}

pub fn attributes(kvs: &[KeyValue]) -> J {
    J::Array(
        kvs.iter()
            .map(|kv| json!({ "key": kv.key, "value": kv.value.as_ref().map(any_value).unwrap_or_else(|| json!({})) }))
            .collect(),
    )
}

fn put_nonempty(m: &mut Map<String, J>, k: &str, v: J) {
    let empty = match &v {
        J::Array(a) => a.is_empty(),
        J::String(s) => s.is_empty(),
        J::Object(o) => o.is_empty(),
        J::Number(n) => n.as_f64() == Some(0.0),
        J::Null => true,
        J::Bool(b) => !b,
    };
    if !empty {
        m.insert(k.to_string(), v);
    }
}

fn scope(s: &InstrumentationScope) -> J {
    let mut m = Map::new();
    put_nonempty(&mut m, "name", J::String(s.name.clone()));
    put_nonempty(&mut m, "version", J::String(s.version.clone()));
    put_nonempty(&mut m, "attributes", attributes(&s.attributes));
    put_nonempty(&mut m, "droppedAttributesCount", json!(s.dropped_attributes_count));
    J::Object(m)
}

fn status(s: Option<&Status>) -> J {
    let mut m = Map::new();
    if let Some(s) = s {
        put_nonempty(&mut m, "message", J::String(s.message.clone()));
        if s.code != 0 {
            m.insert("code".into(), J::String(StatusCode::try_from(s.code).map_or("STATUS_CODE_UNSET", |c| c.as_str_name()).to_string()));
        }
    }
    J::Object(m)
}

fn event(e: &Event) -> J {
    let mut m = Map::new();
    put_nonempty(&mut m, "timeUnixNano", J::String(if e.time_unix_nano == 0 { String::new() } else { e.time_unix_nano.to_string() }));
    put_nonempty(&mut m, "name", J::String(e.name.clone()));
    put_nonempty(&mut m, "attributes", attributes(&e.attributes));
    put_nonempty(&mut m, "droppedAttributesCount", json!(e.dropped_attributes_count));
    J::Object(m)
}

fn link(l: &Link) -> J {
    let mut m = Map::new();
    put_nonempty(&mut m, "traceId", J::String(b64(&l.trace_id)));
    put_nonempty(&mut m, "spanId", J::String(b64(&l.span_id)));
    put_nonempty(&mut m, "traceState", J::String(l.trace_state.clone()));
    put_nonempty(&mut m, "attributes", attributes(&l.attributes));
    put_nonempty(&mut m, "droppedAttributesCount", json!(l.dropped_attributes_count));
    J::Object(m)
}

pub fn span(s: &Span) -> J {
    let mut m = Map::new();
    put_nonempty(&mut m, "traceId", J::String(b64(&s.trace_id)));
    put_nonempty(&mut m, "spanId", J::String(b64(&s.span_id)));
    put_nonempty(&mut m, "traceState", J::String(s.trace_state.clone()));
    put_nonempty(&mut m, "parentSpanId", J::String(b64(&s.parent_span_id)));
    put_nonempty(&mut m, "flags", json!(s.flags));
    put_nonempty(&mut m, "name", J::String(s.name.clone()));
    if s.kind != 0 {
        m.insert("kind".into(), J::String(SpanKind::try_from(s.kind).map_or("SPAN_KIND_UNSPECIFIED", |k| k.as_str_name()).to_string()));
    }
    m.insert("startTimeUnixNano".into(), J::String(s.start_time_unix_nano.to_string()));
    m.insert("endTimeUnixNano".into(), J::String(s.end_time_unix_nano.to_string()));
    put_nonempty(&mut m, "attributes", attributes(&s.attributes));
    put_nonempty(&mut m, "droppedAttributesCount", json!(s.dropped_attributes_count));
    put_nonempty(&mut m, "events", J::Array(s.events.iter().map(event).collect()));
    put_nonempty(&mut m, "droppedEventsCount", json!(s.dropped_events_count));
    put_nonempty(&mut m, "links", J::Array(s.links.iter().map(link).collect()));
    put_nonempty(&mut m, "droppedLinksCount", json!(s.dropped_links_count));
    m.insert("status".into(), status(s.status.as_ref()));
    J::Object(m)
}

pub fn resource_spans(rs: &ResourceSpans) -> J {
    let mut m = Map::new();
    let mut res = Map::new();
    if let Some(r) = &rs.resource {
        put_nonempty(&mut res, "attributes", attributes(&r.attributes));
        put_nonempty(&mut res, "droppedAttributesCount", json!(r.dropped_attributes_count));
    }
    m.insert("resource".into(), J::Object(res));
    let scopes: Vec<J> = rs
        .scope_spans
        .iter()
        .map(|ss| {
            let mut o = Map::new();
            o.insert("scope".into(), ss.scope.as_ref().map(scope).unwrap_or_else(|| json!({})));
            o.insert("spans".into(), J::Array(ss.spans.iter().map(span).collect()));
            put_nonempty(&mut o, "schemaUrl", J::String(ss.schema_url.clone()));
            J::Object(o)
        })
        .collect();
    m.insert("scopeSpans".into(), J::Array(scopes));
    put_nonempty(&mut m, "schemaUrl", J::String(rs.schema_url.clone()));
    J::Object(m)
}

/// The body of `GET /api/traces/{id}`.
pub fn trace_v1(frag: &[ResourceSpans]) -> J {
    json!({ "batches": frag.iter().map(resource_spans).collect::<Vec<_>>() })
}

/// The body of `GET /api/v2/traces/{id}`.
pub fn trace_v2(frag: &[ResourceSpans]) -> J {
    json!({ "trace": { "resourceSpans": frag.iter().map(resource_spans).collect::<Vec<_>>() }, "metrics": {} })
}

/// Tempo prints trace IDs in search results as hex without leading zeros.
pub fn trace_id_hex(t: &TraceId) -> String {
    let h = hex::encode(t);
    let trimmed = h.trim_start_matches('0');
    if trimmed.is_empty() { "0".into() } else { trimmed.to_string() }
}

fn span_out(s: &SpanOut) -> J {
    let mut m = Map::new();
    m.insert("spanID".into(), J::String(hex::encode(&s.span_id)));
    put_nonempty(&mut m, "name", J::String(s.name.clone()));
    m.insert("startTimeUnixNano".into(), J::String(s.start_ns.to_string()));
    m.insert("durationNanos".into(), J::String(s.duration_ns.to_string()));
    put_nonempty(&mut m, "attributes", attributes(&s.attributes));
    J::Object(m)
}

fn span_set(s: &SpanSetOut) -> J {
    let mut m = Map::new();
    m.insert("spans".into(), J::Array(s.spans.iter().map(span_out).collect()));
    m.insert("matched".into(), json!(s.matched));
    put_nonempty(&mut m, "attributes", attributes(&s.attributes));
    J::Object(m)
}

/// The root service name of a search result, with Tempo's placeholder for a
/// trace whose root span has not arrived. Applied to results after the
/// cluster merges them, as Tempo does, so that a part without the root does
/// not hide another part's root.
pub fn root_service(h: &Hit) -> String {
    if h.root_service.is_empty() { "<root span not yet received>".into() } else { h.root_service.clone() }
}

pub fn hit(h: &Hit) -> J {
    let mut m = Map::new();
    m.insert("traceID".into(), J::String(trace_id_hex(&h.trace_id)));
    put_nonempty(&mut m, "rootServiceName", J::String(root_service(h)));
    put_nonempty(&mut m, "rootTraceName", J::String(h.root_name.clone()));
    m.insert("startTimeUnixNano".into(), J::String(h.start_ns.to_string()));
    let dur_ms = h.end_ns.saturating_sub(h.start_ns) / 1_000_000;
    put_nonempty(&mut m, "durationMs", json!(dur_ms));
    let stats: BTreeMap<&str, J> = h
        .service_stats
        .iter()
        .map(|(svc, (spans, errors))| {
            let mut o = Map::new();
            o.insert("spanCount".into(), json!(spans));
            put_nonempty(&mut o, "errorCount", json!(errors));
            (svc.as_str(), J::Object(o))
        })
        .collect();
    m.insert("serviceStats".into(), json!(stats));
    let sets: Vec<J> = h.span_sets.iter().map(span_set).collect();
    if let Some(first) = sets.first() {
        m.insert("spanSet".into(), first.clone());
    }
    m.insert("spanSets".into(), J::Array(sets));
    J::Object(m)
}
