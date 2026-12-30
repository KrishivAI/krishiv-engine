// SPDX-License-Identifier: Apache-2.0
//! Tests of the statement API's cross-origin layer (review edb10bd04 finding 1's list).

#![expect(
    clippy::disallowed_methods,
    reason = "the tests write and remove their own small origins files"
)]

use std::convert::Infallible;
use std::future::{Ready, ready};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};

use tonic::codegen::http::header::{
    ACCESS_CONTROL_ALLOW_CREDENTIALS, ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS,
    ACCESS_CONTROL_ALLOW_ORIGIN, ACCESS_CONTROL_EXPOSE_HEADERS, ACCESS_CONTROL_MAX_AGE, VARY,
};
use tonic::codegen::http::{Method, Request, Response, StatusCode};
use tower::{Layer, Service};

use super::{AllowedOrigins, CorsLayer, STATEMENT_PREFIX, parse_origins_file};

/// A route that answers 200 (or 401 without a token) and counts its calls.
#[derive(Clone, Default)]
struct Route {
    calls: Arc<AtomicUsize>,
}

impl Service<Request<String>> for Route {
    type Response = Response<String>;
    type Error = Infallible;
    type Future = Ready<Result<Response<String>, Infallible>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<String>) -> Self::Future {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let mut response = Response::new("route".to_owned());
        if !request.headers().contains_key("authorization") {
            *response.status_mut() = StatusCode::UNAUTHORIZED;
        }
        ready(Ok(response))
    }
}

const CONSOLE: &str = "https://console.example.com";

fn origins(text: &str) -> AllowedOrigins {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("origins");
    std::fs::write(&path, text).unwrap();
    AllowedOrigins::from_file(&path).unwrap()
}

async fn send(
    allowed: &AllowedOrigins,
    method: Method,
    path: &str,
    headers: &[(&str, &str)],
) -> (Response<String>, usize) {
    let route = Route::default();
    let mut service = CorsLayer::new(allowed.clone(), STATEMENT_PREFIX).layer(route.clone());
    let mut request = Request::builder().method(method).uri(path);
    for (k, v) in headers {
        request = request.header(*k, *v);
    }
    let response = service
        .call(request.body(String::new()).unwrap())
        .await
        .unwrap();
    (response, route.calls.load(Ordering::SeqCst))
}

fn preflight_headers(origin: &str) -> Vec<(&str, &str)> {
    vec![
        ("origin", origin),
        ("access-control-request-method", "POST"),
        (
            "access-control-request-headers",
            "authorization, content-type",
        ),
    ]
}

fn header(
    response: &Response<String>,
    name: impl tonic::codegen::http::header::AsHeaderName,
) -> Option<&str> {
    response.headers().get(name).map(|v| v.to_str().unwrap())
}

#[tokio::test]
async fn a_listed_origins_preflight_is_answered_without_a_token() {
    let allowed = origins(&format!("# console\n\n{CONSOLE}\n"));
    let (r, calls) = send(
        &allowed,
        Method::OPTIONS,
        "/api/sql/v1/statements",
        &preflight_headers(CONSOLE),
    )
    .await;
    assert_eq!(r.status(), StatusCode::NO_CONTENT);
    assert_eq!(calls, 0, "the preflight never reaches the routes");
    assert_eq!(header(&r, ACCESS_CONTROL_ALLOW_ORIGIN), Some(CONSOLE));
    assert_eq!(
        header(&r, ACCESS_CONTROL_ALLOW_METHODS),
        Some("GET, POST, DELETE")
    );
    assert_eq!(
        header(&r, ACCESS_CONTROL_ALLOW_HEADERS),
        Some("authorization, content-type")
    );
    assert_eq!(header(&r, ACCESS_CONTROL_MAX_AGE), Some("600"));
    assert_eq!(header(&r, VARY), Some("origin"));
    assert_eq!(header(&r, ACCESS_CONTROL_ALLOW_CREDENTIALS), None);
}

#[tokio::test]
async fn an_unlisted_origins_preflight_gets_no_cors_header() {
    let allowed = origins(CONSOLE);
    let (r, calls) = send(
        &allowed,
        Method::OPTIONS,
        "/api/sql/v1/statements",
        &preflight_headers("https://evil.example"),
    )
    .await;
    assert_eq!(calls, 1, "the routes answer it as any request");
    assert_eq!(header(&r, ACCESS_CONTROL_ALLOW_ORIGIN), None);
    assert_eq!(header(&r, ACCESS_CONTROL_ALLOW_METHODS), None);
    assert_eq!(header(&r, VARY), Some("origin"));
}

#[tokio::test]
async fn a_preflight_outside_the_prefix_gets_no_cors_header() {
    let allowed = origins(CONSOLE);
    for path in [
        "/spark.connect.SparkConnectService/ExecutePlan",
        "/arrow.flight.protocol.FlightService/DoGet",
        "/api/sql/v2/statements",
        "/api/internal/sql",
    ] {
        let (r, calls) = send(&allowed, Method::OPTIONS, path, &preflight_headers(CONSOLE)).await;
        assert_eq!(calls, 1, "{path}");
        assert_eq!(header(&r, ACCESS_CONTROL_ALLOW_ORIGIN), None, "{path}");
        assert_eq!(header(&r, VARY), None, "{path}");
    }
}

#[tokio::test]
async fn an_actual_response_names_the_origin_only_with_a_token() {
    let allowed = origins(CONSOLE);
    let path = "/api/sql/v1/statements/abc";
    let (r, _) = send(
        &allowed,
        Method::GET,
        path,
        &[("origin", CONSOLE), ("authorization", "Bearer t")],
    )
    .await;
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(header(&r, ACCESS_CONTROL_ALLOW_ORIGIN), Some(CONSOLE));
    assert_eq!(
        header(&r, ACCESS_CONTROL_EXPOSE_HEADERS),
        Some("krishiv-statement-id, krishiv-server-side-session-id, idempotent-replayed")
    );
    assert_eq!(header(&r, ACCESS_CONTROL_ALLOW_CREDENTIALS), None);
    assert_eq!(header(&r, VARY), Some("origin"));

    let (r, _) = send(&allowed, Method::GET, path, &[("origin", CONSOLE)]).await;
    assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(header(&r, ACCESS_CONTROL_ALLOW_ORIGIN), None);
    assert_eq!(header(&r, VARY), Some("origin"));

    let (r, _) = send(
        &allowed,
        Method::GET,
        path,
        &[
            ("origin", "https://evil.example"),
            ("authorization", "Bearer t"),
        ],
    )
    .await;
    assert_eq!(header(&r, ACCESS_CONTROL_ALLOW_ORIGIN), None);

    // Two Origin headers are no origin.
    let (r, _) = send(
        &allowed,
        Method::GET,
        path,
        &[
            ("origin", CONSOLE),
            ("origin", CONSOLE),
            ("authorization", "Bearer t"),
        ],
    )
    .await;
    assert_eq!(header(&r, ACCESS_CONTROL_ALLOW_ORIGIN), None);
}

#[tokio::test]
async fn an_options_without_a_request_method_is_not_a_preflight() {
    let allowed = origins(CONSOLE);
    let (r, calls) = send(
        &allowed,
        Method::OPTIONS,
        "/api/sql/v1/statements",
        &[("origin", CONSOLE)],
    )
    .await;
    assert_eq!(calls, 1);
    assert_eq!(header(&r, ACCESS_CONTROL_ALLOW_METHODS), None);
}

#[test]
fn the_file_takes_one_origin_per_line() {
    assert_eq!(
        parse_origins_file("# a comment\n\n  HTTPS://Console.Example.com:443  \nhttp://localhost:8080\nhttps://console.example.com\n")
            .unwrap(),
        vec!["https://console.example.com", "http://localhost:8080"]
    );
    assert_eq!(parse_origins_file("").unwrap(), Vec::<String>::new());
    for bad in [
        "https://a.example/path",
        "*",
        "https://*.example",
        "a.example",
        "null",
    ] {
        let e = parse_origins_file(&format!("{CONSOLE}\n{bad}\n")).unwrap_err();
        assert!(e.starts_with("line 2:"), "{bad}: {e}");
    }
    assert!(
        parse_origins_file(&format!("{CONSOLE},https://b.example")).is_err(),
        "a comma list is one bad line"
    );
}

#[test]
fn a_listed_origin_matches_as_the_browser_sends_it() {
    let allowed = origins("https://Console.Example.com:443\n");
    assert!(allowed.allows(CONSOLE));
    assert!(allowed.allows("https://console.example.com:443"));
    assert!(!allowed.allows("http://console.example.com"));
    assert!(!allowed.allows("https://console.example.com:8443"));
    assert!(!AllowedOrigins::none().allows(CONSOLE));
}

#[test]
fn a_reload_swaps_the_list_and_a_bad_file_keeps_the_last_good_one() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("origins");
    std::fs::write(&path, format!("{CONSOLE}\n")).unwrap();
    let allowed = AllowedOrigins::from_file(&path).unwrap();
    let held = allowed.clone();

    std::fs::write(&path, "https://b.example\nhttps://c.example\n").unwrap();
    assert_eq!(allowed.reload(&path).unwrap(), 2);
    assert!(
        held.allows("https://b.example"),
        "every clone sees the new list"
    );
    assert!(!held.allows(CONSOLE));

    std::fs::write(&path, "https://d.example/x\n").unwrap();
    let e = allowed.reload(&path).unwrap_err().to_string();
    assert!(e.contains("krishiv.statement.allowedOriginsFile"), "{e}");
    assert_eq!(
        held.origins(),
        vec!["https://b.example", "https://c.example"]
    );

    std::fs::remove_file(&path).unwrap();
    assert!(allowed.reload(&path).is_err());
    assert_eq!(held.origins().len(), 2);

    let e = AllowedOrigins::from_file(&path).unwrap_err().to_string();
    assert!(e.contains("cannot read the file"), "{e}");
}
