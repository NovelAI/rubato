//! Tempo's gRPC streaming query service (`tempopb.StreamingQuerier`), served
//! on the HTTP port as Tempo does with `stream_over_http_enabled`.
//!
//! Each call answers with one message holding the complete result. Tempo
//! sends partial results as its jobs finish; Grafana accepts either.

use std::pin::Pin;
use std::sync::Arc;

use tokio_stream::Stream;
use tonic::{Request, Response, Status};

use crate::node::{Node, QueryError, SearchRequest as NodeSearch};
use crate::store::now_ns;
use crate::tempopb::streaming_querier_server::{StreamingQuerier, StreamingQuerierServer};
use crate::tempopb::*;

type Out<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

fn once<T: Send + 'static>(v: T) -> Response<Out<T>> {
    Response::new(Box::pin(tokio_stream::once(Ok(v))))
}

impl From<QueryError> for Status {
    fn from(e: QueryError) -> Status {
        match e {
            QueryError::BadQuery(m) => Status::invalid_argument(m),
            QueryError::Internal(e) => Status::internal(format!("{e:#}")),
        }
    }
}

/// The status and message of a metrics answer that misses `failed` parts.
fn partial(failed: u32) -> (i32, String) {
    if failed > 0 { (PartialStatus::Partial as i32, crate::api::partial_message(failed)) } else { (PartialStatus::Complete as i32, String::new()) }
}

/// Converts Tempo's `start`/`end` in seconds, where 0 means unset.
fn range(start: u64, end: u64) -> (u64, u64) {
    let end_ns = if end == 0 { now_ns() } else { end * 1_000_000_000 };
    let start_ns = if start == 0 { end_ns.saturating_sub(crate::api::DEFAULT_WINDOW_NS) } else { start * 1_000_000_000 };
    (start_ns, end_ns)
}

pub struct Querier(pub Arc<Node>);

pub fn service(node: Arc<Node>) -> StreamingQuerierServer<Querier> {
    StreamingQuerierServer::new(Querier(node)).max_encoding_message_size(crate::api::MAX_BODY_BYTES)
}

fn hit_to_proto(h: &crate::store::Hit) -> TraceSearchMetadata {
    let sets: Vec<SpanSet> = h
        .span_sets
        .iter()
        .map(|s| SpanSet {
            matched: s.matched,
            attributes: s.attributes.clone(),
            spans: s
                .spans
                .iter()
                .map(|sp| Span {
                    span_id: hex::encode(&sp.span_id),
                    name: sp.name.clone(),
                    start_time_unix_nano: sp.start_ns,
                    duration_nanos: sp.duration_ns,
                    attributes: sp.attributes.clone(),
                })
                .collect(),
        })
        .collect();
    TraceSearchMetadata {
        trace_id: crate::tempo_json::trace_id_hex(&h.trace_id),
        root_service_name: crate::tempo_json::root_service(h),
        root_trace_name: h.root_name.clone(),
        start_time_unix_nano: h.start_ns,
        duration_ms: (h.end_ns.saturating_sub(h.start_ns) / 1_000_000) as u32,
        span_set: sets.first().cloned(),
        span_sets: sets,
        service_stats: h.service_stats.iter().map(|(k, (s, e))| (k.clone(), ServiceStats { span_count: *s, error_count: *e })).collect(),
    }
}

fn literal_kv(k: &str, v: &traceql::Literal) -> opentelemetry_proto::tonic::common::v1::KeyValue {
    use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};
    let value = match v {
        traceql::Literal::Str(s) => Value::StringValue(s.clone()),
        traceql::Literal::Int(i) => Value::IntValue(*i),
        traceql::Literal::Float(f) => Value::DoubleValue(*f),
        traceql::Literal::Bool(b) => Value::BoolValue(*b),
    };
    KeyValue { key: k.into(), value: Some(AnyValue { value: Some(value) }), ..Default::default() }
}

#[tonic::async_trait]
impl StreamingQuerier for Querier {
    type SearchStream = Out<SearchResponse>;
    type SearchTagsStream = Out<SearchTagsResponse>;
    type SearchTagsV2Stream = Out<SearchTagsV2Response>;
    type SearchTagValuesStream = Out<SearchTagValuesResponse>;
    type SearchTagValuesV2Stream = Out<SearchTagValuesV2Response>;
    type MetricsQueryRangeStream = Out<QueryRangeResponse>;
    type MetricsQueryInstantStream = Out<QueryInstantResponse>;

    async fn search(&self, req: Request<SearchRequest>) -> Result<Response<Self::SearchStream>, Status> {
        let r = req.into_inner();
        let (start_ns, end_ns) = range(r.start as u64, r.end as u64);
        let mut tags: Vec<(String, String)> = r.tags.into_iter().collect();
        tags.sort();
        let ms = |v: u32| (v > 0).then_some(v as u64 * 1_000_000);
        let query = crate::api::build_query(Some(&r.query), &tags, ms(r.min_duration_ms), ms(r.max_duration_ms));
        let limit = if r.limit == 0 { 20 } else { r.limit as usize };
        let spss = if r.spans_per_span_set == 0 { 3 } else { r.spans_per_span_set as usize };
        if spss > crate::api::MAX_SPANS_PER_SPANSET {
            return Err(Status::invalid_argument(format!("spans per span set exceeds {}. received {spss}", crate::api::MAX_SPANS_PER_SPANSET)));
        }
        let res = self.0.search(NodeSearch { query, start_ns, end_ns, limit, spss }).await?;
        Ok(once(SearchResponse {
            traces: res.hits.iter().map(hit_to_proto).collect(),
            metrics: Some(SearchMetrics {
                inspected_traces: res.inspected_traces as u32,
                inspected_bytes: res.inspected_bytes,
                total_blocks: res.segments as u32,
                completed_jobs: res.nodes,
                total_jobs: res.nodes + res.failed_nodes,
                ..Default::default()
            }),
        }))
    }

    async fn search_tags(&self, req: Request<SearchTagsRequest>) -> Result<Response<Self::SearchTagsStream>, Status> {
        let r = req.into_inner();
        let names = crate::api::tag_names_v1(&self.0, crate::api::grpc_tags_window(r.start, r.end)).await.map_err(QueryError::from)?;
        Ok(once(SearchTagsResponse { tag_names: names, metrics: Some(MetadataMetrics::default()) }))
    }

    async fn search_tags_v2(&self, req: Request<SearchTagsRequest>) -> Result<Response<Self::SearchTagsV2Stream>, Status> {
        let r = req.into_inner();
        let scopes = crate::api::tag_names_v2(&self.0, crate::api::grpc_tags_window(r.start, r.end), Some(&r.scope)).await.map_err(QueryError::from)?;
        Ok(once(SearchTagsV2Response {
            scopes: scopes.into_iter().map(|(name, tags)| SearchTagsV2Scope { name, tags }).collect(),
            metrics: Some(MetadataMetrics::default()),
        }))
    }

    async fn search_tag_values(&self, req: Request<SearchTagValuesRequest>) -> Result<Response<Self::SearchTagValuesStream>, Status> {
        let r = req.into_inner();
        let limit = (r.max_tag_values > 0).then_some(r.max_tag_values as usize);
        let vals = crate::api::tag_values_v1_list(&self.0, &r.tag_name, crate::api::grpc_tags_window(r.start, r.end), limit).await.map_err(QueryError::from)?;
        Ok(once(SearchTagValuesResponse { tag_values: vals, metrics: Some(MetadataMetrics::default()) }))
    }

    async fn search_tag_values_v2(&self, req: Request<SearchTagValuesRequest>) -> Result<Response<Self::SearchTagValuesV2Stream>, Status> {
        let r = req.into_inner();
        let limit = (r.max_tag_values > 0).then_some(r.max_tag_values as usize);
        let vals = crate::api::tag_values_v2_list(&self.0, &r.tag_name, crate::api::grpc_tags_window(r.start, r.end), limit).await.map_err(QueryError::from)?;
        Ok(once(SearchTagValuesV2Response {
            tag_values: vals.into_iter().map(|(r#type, value)| TagValue { r#type, value }).collect(),
            metrics: Some(MetadataMetrics::default()),
        }))
    }

    async fn metrics_query_range(&self, req: Request<QueryRangeRequest>) -> Result<Response<Self::MetricsQueryRangeStream>, Status> {
        let r = req.into_inner();
        let end = if r.end == 0 { now_ns() } else { r.end };
        if r.start > end {
            return Err(Status::invalid_argument("start is after end"));
        }
        let step = if r.step == 0 { crate::api::default_step(end - r.start) } else { r.step };
        let (series, failed) = self.0.metrics(r.query, r.start, end, step).await?;
        let (status, message) = partial(failed);
        Ok(once(QueryRangeResponse {
            series: series
                .iter()
                .map(|s| TimeSeries {
                    labels: s.labels.iter().map(|(k, v)| literal_kv(k, v)).collect(),
                    samples: s.samples.iter().map(|(t, v)| Sample { timestamp_ms: *t, value: *v }).collect(),
                    prom_labels: s.prom_labels(),
                    exemplars: vec![],
                })
                .collect(),
            metrics: Some(SearchMetrics::default()),
            status,
            message,
        }))
    }

    async fn metrics_query_instant(&self, req: Request<QueryInstantRequest>) -> Result<Response<Self::MetricsQueryInstantStream>, Status> {
        let r = req.into_inner();
        let end = if r.end == 0 { now_ns() } else { r.end };
        if r.start > end {
            return Err(Status::invalid_argument("start is after end"));
        }
        let (series, failed) = self.0.metrics(r.query, r.start, end, (end - r.start).max(1)).await?;
        let (status, message) = partial(failed);
        Ok(once(QueryInstantResponse {
            series: series
                .iter()
                .map(|s| InstantSeries {
                    labels: s.labels.iter().map(|(k, v)| literal_kv(k, v)).collect(),
                    value: s.samples.iter().map(|x| x.1).sum(),
                    prom_labels: s.prom_labels(),
                })
                .collect(),
            metrics: Some(SearchMetrics::default()),
            status,
            message,
        }))
    }
}
