//! OTLP/gRPC ingest.

use std::sync::Arc;

use bytes::{Buf, Bytes};
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceResponse;
use prost::Message;
use tonic::codec::{CompressionEncoding, EnabledCompressionEncodings};
use tonic::codegen::{BoxFuture, StdError, http};
use tonic::{Request, Response, Status};

use crate::node::Node;

/// The OTLP trace service, receiving each export as bytes: `Node::ingest_encoded`
/// decodes it and keeps the encoding of each trace for the WAL, instead of
/// tonic decoding it and the WAL encoding it again.
#[derive(Clone)]
pub struct Otlp(pub Arc<Node>);

const EXPORT_PATH: &str = "/opentelemetry.proto.collector.trace.v1.TraceService/Export";

impl tonic::server::NamedService for Otlp {
    const NAME: &'static str = "opentelemetry.proto.collector.trace.v1.TraceService";
}

struct Export(Arc<Node>);

impl tonic::server::UnaryService<Bytes> for Export {
    type Response = ExportTraceServiceResponse;
    type Future = BoxFuture<Response<ExportTraceServiceResponse>, Status>;

    fn call(&mut self, req: Request<Bytes>) -> Self::Future {
        let node = self.0.clone();
        Box::pin(async move {
            let rejected = node.ingest_encoded(req.get_ref()).await.map_err(|e| match e.downcast_ref::<crate::node::InvalidExport>() {
                Some(_) => Status::invalid_argument(format!("{e:#}")),
                None => Status::unavailable(format!("{e:#}")),
            })?;
            Ok(Response::new(ExportTraceServiceResponse { partial_success: partial_success(rejected) }))
        })
    }
}

impl<B> tower::Service<http::Request<B>> for Otlp
where
    B: tonic::codegen::Body + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
{
    type Response = http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut std::task::Context<'_>) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<B>) -> Self::Future {
        if req.uri().path() != EXPORT_PATH {
            return Box::pin(async { Ok(Status::unimplemented("").into_http()) });
        }
        let node = self.0.clone();
        // The whole call is timed, from the request headers to the response,
        // which includes receiving and decoding the request body.
        let started = crate::rt::now();
        Box::pin(async move {
            let mut accept = EnabledCompressionEncodings::default();
            accept.enable(CompressionEncoding::Gzip);
            accept.enable(CompressionEncoding::Zstd);
            let mut grpc = tonic::server::Grpc::new(RawCodec)
                .apply_compression_config(accept, EnabledCompressionEncodings::default())
                .apply_max_message_size_config(Some(crate::api::MAX_BODY_BYTES), None);
            let r = grpc.unary(Export(node), req).await;
            crate::latency::GRPC_EXPORT.observe(crate::rt::elapsed(started));
            Ok(r)
        })
    }
}

/// Decodes a request to its bytes and encodes the protobuf response.
#[derive(Default)]
struct RawCodec;

impl tonic::codec::Codec for RawCodec {
    type Encode = ExportTraceServiceResponse;
    type Decode = Bytes;
    type Encoder = RawCodec;
    type Decoder = RawCodec;

    fn encoder(&mut self) -> Self::Encoder {
        RawCodec
    }

    fn decoder(&mut self) -> Self::Decoder {
        RawCodec
    }
}

impl tonic::codec::Encoder for RawCodec {
    type Item = ExportTraceServiceResponse;
    type Error = Status;

    fn encode(&mut self, item: ExportTraceServiceResponse, dst: &mut tonic::codec::EncodeBuf<'_>) -> Result<(), Status> {
        item.encode(dst).map_err(|e| Status::internal(e.to_string()))
    }
}

impl tonic::codec::Decoder for RawCodec {
    type Item = Bytes;
    type Error = Status;

    fn decode(&mut self, src: &mut tonic::codec::DecodeBuf<'_>) -> Result<Option<Bytes>, Status> {
        Ok(Some(src.copy_to_bytes(src.remaining())))
    }
}

/// OTLP partial success for spans that `otlp::decode_split` rejected.
pub fn partial_success(rejected: usize) -> Option<opentelemetry_proto::tonic::collector::trace::v1::ExportTracePartialSuccess> {
    (rejected > 0).then(|| opentelemetry_proto::tonic::collector::trace::v1::ExportTracePartialSuccess {
        rejected_spans: rejected as i64,
        error_message: format!("trace IDs must be 16 bytes, and attribute values nested at most {} levels deep", crate::otlp::MAX_VALUE_DEPTH),
    })
}
