// SPDX-License-Identifier: Apache-2.0
//! The trace id on every error a client gets (OB4): for a request with a valid `traceparent`, a
//! failed call carries `x-krishiv-trace-id` next to its `grpc-status` (response headers or
//! trailers), and a Spark Connect error's `ErrorInfo` metadata also carries `traceId`. Outermost
//! layer of the listener, so Flight SQL and authentication refusals are covered. A request without
//! a `traceparent` belongs to no trace and its errors are unchanged.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;
use http_body::{Frame, SizeHint};
use tonic::body::Body;
use tonic::codegen::http::{HeaderMap, HeaderValue, Request, Response};
use tonic::{Code, Status};
use tower::Service;

use crate::status::details_with_trace_id;

/// The header (or trailer) holding the trace id of a failed call.
const TRACE_ID_KEY: &str = "x-krishiv-trace-id";

/// gRPC's header (or trailer) holding a status's detail messages.
const DETAILS_KEY: &str = "grpc-status-details-bin";

/// Adds [`TraceErrors`] around a service.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TraceErrorLayer;

impl<S> tower::Layer<S> for TraceErrorLayer {
    type Service = TraceErrors<S>;

    fn layer(&self, inner: S) -> TraceErrors<S> {
        TraceErrors { inner }
    }
}

/// The service [`TraceErrorLayer`] builds.
#[derive(Debug, Clone)]
pub(crate) struct TraceErrors<S> {
    inner: S,
}

impl<S, ReqBody> Service<Request<ReqBody>> for TraceErrors<S>
where
    S: Service<Request<ReqBody>, Response = Response<Body>>,
    S::Future: Send + 'static,
    S::Error: 'static,
{
    type Response = Response<Body>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Response<Body>, S::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: Request<ReqBody>) -> Self::Future {
        let trace_id = request
            .headers()
            .get("traceparent")
            .and_then(|v| v.to_str().ok())
            .and_then(krishiv_session::trace_id_of);
        let response = self.inner.call(request);
        Box::pin(async move {
            let mut response = response.await?;
            let Some(trace_id) = trace_id else {
                return Ok(response);
            };
            // A call refused before its first message has its status in the headers.
            stamp(response.headers_mut(), &trace_id);
            Ok(response.map(|inner| Body::new(Stamped { inner, trace_id })))
        })
    }
}

/// A response body whose trailers name the trace when they report an error.
struct Stamped {
    inner: Body,
    trace_id: String,
}

impl http_body::Body for Stamped {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        let mut frame = Pin::new(&mut self.inner).poll_frame(cx);
        if let Poll::Ready(Some(Ok(frame))) = &mut frame
            && let Some(trailers) = frame.trailers_mut()
        {
            stamp(trailers, &self.trace_id);
        }
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

/// Names the trace in `map` when it holds a non-OK gRPC status.
fn stamp(map: &mut HeaderMap, trace_id: &str) {
    let Some(status) = Status::from_header_map(map) else {
        return;
    };
    if status.code() == Code::Ok {
        return;
    }
    if let Ok(value) = HeaderValue::from_str(trace_id) {
        map.insert(TRACE_ID_KEY, value);
    }
    if let Some(details) = details_with_trace_id(status.details(), trace_id) {
        // tonic base64-encodes the detail bytes: let it write the header, then copy it over.
        let mut written = HeaderMap::new();
        let rewritten = Status::with_details(status.code(), status.message(), details.into());
        if rewritten.add_header(&mut written).is_ok()
            && let Some(value) = written.remove(DETAILS_KEY)
        {
            map.insert(DETAILS_KEY, value);
        }
    }
}

#[cfg(test)]
#[path = "trace_errors_tests.rs"]
mod tests;
