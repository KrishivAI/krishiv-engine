// SPDX-License-Identifier: Apache-2.0
//! The view calls of [`RestClient`] against the fake server: wire forms, which endpoints a server has, what a 404
//! means, and that a drop is not sent twice.

use std::sync::Arc;

use krishiv_common::error::{ErrorClass, KrishivError};

use super::test_server::{Reply, Seen, Server, serve};
use super::{RestCaller, RestClient, RestConfig};
use crate::location::RemoteLocationPolicy;

const VIEWS: &str = r#"{"defaults": {}, "overrides": {}, "endpoints": [
    "GET /v1/{prefix}/namespaces/{namespace}/views",
    "GET /v1/{prefix}/namespaces/{namespace}/views/{view}",
    "DELETE /v1/{prefix}/namespaces/{namespace}/views/{view}"]}"#;

fn client(server: &Server) -> RestClient {
    let mut c = RestConfig::new(&server.base).unwrap();
    c.allow_http = true;
    RestClient::new("rest", c, Arc::new(RemoteLocationPolicy::default())).unwrap()
}

fn path(seen: &Seen) -> &str {
    seen.target.split('?').next().unwrap_or("")
}

fn db() -> Vec<String> {
    vec!["db".to_owned()]
}

fn view(location: &str) -> String {
    format!(
        r#"{{"metadata-location": "{location}/metadata/v1.json", "config": {{"token": "secret"}},
            "metadata": {{"format-version": 1, "location": "{location}"}}}}"#
    )
}

fn missing(kind: &str) -> Reply {
    Reply::Json(
        404,
        format!(r#"{{"error": {{"message": "no", "type": "{kind}", "code": 404}}}}"#),
    )
}

/// How many `method` calls to a view path the server saw.
fn calls(server: &Server, method: &str) -> usize {
    server
        .seen()
        .iter()
        .filter(|r| r.method == method && path(r).contains("/views"))
        .count()
}

#[test]
fn views_are_listed_loaded_and_dropped() {
    let server = serve(|r| match (r.method.as_str(), path(r)) {
        (_, "/v1/config") => Reply::Json(200, VIEWS.into()),
        ("GET", "/v1/namespaces/db/views") => Reply::Json(
            200,
            r#"{"identifiers": [{"namespace": ["db"], "name": "v w"}]}"#.into(),
        ),
        ("GET", "/v1/namespaces/db/views/v%20w") => Reply::Json(200, view("s3://bucket/wh/v")),
        ("DELETE", "/v1/namespaces/db/views/v%20w") => Reply::Json(204, String::new()),
        ("GET", "/v1/namespaces/nope/views") => missing("NoSuchNamespaceException"),
        _ => missing("NoSuchViewException"),
    });
    let c = client(&server);
    let who = RestCaller::server();
    let listed = c.list_views_as(&who, &db()).unwrap().unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].name, "v w");
    assert_eq!(c.list_views_as(&who, &["nope".to_owned()]).unwrap(), None);

    let loaded = c.load_view_as(&who, &db(), "v w").unwrap().unwrap();
    assert_eq!(loaded.location, "s3://bucket/wh/v");
    assert_eq!(
        loaded.metadata_location.as_deref(),
        Some("s3://bucket/wh/v/metadata/v1.json")
    );
    assert!(!format!("{loaded:?}").contains("secret"));
    assert!(c.load_view_as(&who, &db(), "gone").unwrap().is_none());

    assert!(c.drop_view_as(&who, &db(), "v w").unwrap());
    assert!(!c.drop_view_as(&who, &db(), "gone").unwrap());
}

#[test]
fn a_server_without_view_endpoints_has_no_views() {
    let server = serve(|r| match path(r) {
        "/v1/config" => Reply::Json(200, r#"{"defaults": {}, "overrides": {}}"#.into()),
        _ => Reply::Json(500, String::new()),
    });
    let c = client(&server);
    let who = RestCaller::server();
    assert_eq!(c.list_views_as(&who, &db()).unwrap(), Some(Vec::new()));
    assert!(c.load_view_as(&who, &db(), "v").unwrap().is_none());
    let e: KrishivError = c.drop_view_as(&who, &db(), "v").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    assert_eq!(calls(&server, "GET") + calls(&server, "DELETE"), 0);
}

#[test]
fn a_server_without_a_list_can_say_that_it_has_views() {
    let server = serve(|r| match path(r) {
        "/v1/config" => Reply::Json(
            200,
            r#"{"defaults": {"view-endpoints-supported": "TRUE"}, "overrides": {}}"#.into(),
        ),
        "/v1/namespaces/db/views/v" => Reply::Json(200, view("s3://bucket/wh/v")),
        _ => missing("NoSuchViewException"),
    });
    let loaded = client(&server).load_view_as(&RestCaller::server(), &db(), "v");
    assert!(loaded.unwrap().is_some());
}

#[test]
fn a_404_that_names_no_view_and_a_refused_location_are_failures() {
    let server = serve(|r| match path(r) {
        "/v1/config" => Reply::Json(200, VIEWS.into()),
        "/v1/namespaces/db/views/local" => Reply::Json(200, view("file:///etc")),
        _ => Reply::Json(404, "<html>".into()),
    });
    let c = client(&server);
    let who = RestCaller::server();
    let e = c.load_view_as(&who, &db(), "v").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure);
    let e = c.drop_view_as(&who, &db(), "v").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure);
    let e = c.load_view_as(&who, &db(), "local").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogLocationRefused);
}

#[test]
fn a_failed_drop_is_sent_once() {
    let server = serve(|r| match path(r) {
        "/v1/config" => Reply::Json(200, VIEWS.into()),
        _ => Reply::Json(503, String::new()),
    });
    let e = client(&server)
        .drop_view_as(&RestCaller::server(), &db(), "v")
        .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure);
    assert_eq!(calls(&server, "DELETE"), 1);
}
