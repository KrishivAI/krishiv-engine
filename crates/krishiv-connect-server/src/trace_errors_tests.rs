// SPDX-License-Identifier: Apache-2.0
//! OB4: a traced request's errors name its trace.

#![expect(
    clippy::disallowed_methods,
    reason = "#[tokio::test] blocks on its runtime; the tests decode the server's own status details"
)]

use std::collections::BTreeMap;
use std::convert::Infallible;

use krishiv_common::error::{KrishivError, KrishivSessionLimit};
use tonic::codegen::http::{HeaderMap, Request, Response};
use tonic::{Code, Status};
use tower::{Layer as _, ServiceExt as _};

use super::{TRACE_ID_KEY, TraceErrorLayer};
use crate::status::status_of;

const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";

fn traceparent() -> String {
    format!("00-{TRACE}-00f067aa0ba902b7-01")
}

fn refusal() -> Status {
    status_of(&KrishivError::from(KrishivSessionLimit {
        limit_name: "krishiv.connect.maxSessions".to_owned(),
        limit: "1".to_owned(),
    }))
}

/// The response of a service that answers with `status`, in the headers (`trailers` false) or in
/// the body's trailers, after the layer; the status map the client reads.
async fn answered(traceparent: Option<String>, status: Status, trailers: bool) -> HeaderMap {
    let service = tower::service_fn(move |_: Request<()>| {
        let status = status.clone();
        async move {
            let response: Response<tonic::body::Body> = if trailers {
                let mut map = HeaderMap::new();
                status.add_header(&mut map).unwrap();
                let body =
                    http_body_util::StreamBody::new(futures::stream::iter([Ok::<_, Status>(
                        http_body::Frame::trailers(map),
                    )]));
                Response::new(tonic::body::Body::new(body))
            } else {
                status.into_http()
            };
            Ok::<_, Infallible>(response)
        }
    });
    let mut request = Request::builder();
    if let Some(t) = traceparent {
        request = request.header("traceparent", t);
    }
    let response = TraceErrorLayer
        .layer(service)
        .oneshot(request.body(()).unwrap())
        .await
        .unwrap();
    if !trailers {
        return response.headers().clone();
    }
    let body = http_body_util::BodyExt::collect(response.into_body())
        .await
        .unwrap();
    body.trailers().unwrap().clone()
}

/// The decoded `google.rpc.ErrorInfo` metadata of the status in `map`.
fn error_metadata(map: &HeaderMap) -> BTreeMap<String, String> {
    let status = Status::from_header_map(map).unwrap();
    crate::status::error_info_metadata(status.details()).unwrap()
}

#[tokio::test]
async fn a_traced_error_names_the_trace_in_headers_and_trailers() {
    for trailers in [false, true] {
        let map = answered(Some(traceparent()), refusal(), trailers).await;
        assert_eq!(map[TRACE_ID_KEY], TRACE, "trailers: {trailers}");
        let status = Status::from_header_map(&map).unwrap();
        assert_eq!(status.code(), Code::ResourceExhausted);
        assert_eq!(status.message(), refusal().message());
        let mut expected = crate::status::error_info_metadata(refusal().details()).unwrap();
        assert!(expected.contains_key("errorClass"), "{expected:?}");
        expected.insert("traceId".to_owned(), TRACE.to_owned());
        assert_eq!(error_metadata(&map), expected, "trailers: {trailers}");
    }
}

#[tokio::test]
async fn an_error_without_details_gets_the_header_only() {
    let map = answered(Some(traceparent()), Status::not_found("gone"), false).await;
    assert_eq!(map[TRACE_ID_KEY], TRACE);
    assert!(Status::from_header_map(&map).unwrap().details().is_empty());
}

#[tokio::test]
async fn success_and_untraced_errors_are_unchanged() {
    let ok = answered(Some(traceparent()), Status::new(Code::Ok, ""), true).await;
    assert!(!ok.contains_key(TRACE_ID_KEY));
    for traceparent in [None, Some("not-a-traceparent".to_owned())] {
        let map = answered(traceparent, refusal(), false).await;
        assert!(!map.contains_key(TRACE_ID_KEY));
        assert!(!error_metadata(&map).contains_key("traceId"));
    }
}
