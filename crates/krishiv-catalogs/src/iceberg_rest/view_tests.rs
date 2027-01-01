// SPDX-License-Identifier: Apache-2.0
//! The view calls of [`RestClient`] against the fake server: wire forms, which endpoints a server has, what a 404
//! means, and that a drop is not sent twice.

use std::sync::Arc;

use krishiv_common::error::{ErrorClass, KrishivError};

use super::test_server::{Reply, Seen, Server, serve};
use super::{RestCaller, RestClient, RestConfig, ViewWrite};
use crate::location::RemoteLocationPolicy;

const VIEWS: &str = r#"{"defaults": {}, "overrides": {}, "endpoints": [
    "GET /v1/{prefix}/namespaces/{namespace}/views",
    "GET /v1/{prefix}/namespaces/{namespace}/views/{view}",
    "POST /v1/{prefix}/namespaces/{namespace}/views",
    "POST /v1/{prefix}/namespaces/{namespace}/views/{view}",
    "POST /v1/{prefix}/views/rename",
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

/// A server with every view endpoint that answers each `POST` with `reply`.
fn writes(reply: impl Fn() -> Reply + Send + 'static) -> Server {
    serve(move |r| match (r.method.as_str(), path(r)) {
        (_, "/v1/config") => Reply::Json(200, VIEWS.to_owned()),
        ("POST", _) => reply(),
        _ => missing("NoSuchViewException"),
    })
}

fn failed(status: u16) -> Reply {
    Reply::Json(
        status,
        format!(r#"{{"error": {{"message": "no", "type": "X", "code": {status}}}}}"#),
    )
}

#[test]
fn a_view_write_answers_what_became_of_it() {
    let who = RestCaller::server();
    let body = serde_json::json!({"name": "v"});
    let outcome = |reply: fn() -> Reply| {
        let server = writes(reply);
        let c = client(&server);
        let done = [
            c.create_view_as(&who, &db(), "v", &body).unwrap(),
            c.commit_view_as(&who, &db(), "v", &body).unwrap(),
            c.rename_view_as(&who, (&db(), "v"), (&db(), "w")).unwrap(),
        ];
        // An unknown outcome is the caller's to settle: nothing is sent twice here.
        assert_eq!(calls(&server, "POST"), 3);
        done
    };
    assert!(
        outcome(|| Reply::Json(200, view("s3://b/v")))
            .iter()
            .all(|o| matches!(o, ViewWrite::Done))
    );
    assert!(
        outcome(|| failed(409))
            .iter()
            .all(|o| matches!(o, ViewWrite::Conflict))
    );
    for status in [500, 502, 504] {
        let server = writes(move || failed(status));
        let got = client(&server).commit_view_as(&who, &db(), "v", &body);
        assert!(matches!(got, Ok(ViewWrite::Unknown(_))), "{status}");
        assert_eq!(calls(&server, "POST"), 1, "{status}");
    }
}

#[test]
fn a_view_write_names_the_view_and_a_missing_one_is_told() {
    let who = RestCaller::server();
    let server = writes(|| missing("NoSuchViewException"));
    let c = client(&server);
    let body = serde_json::json!({"updates": []});
    assert!(matches!(
        c.commit_view_as(&who, &db(), "v", &body),
        Ok(ViewWrite::Missing)
    ));
    assert!(matches!(
        c.rename_view_as(&who, (&db(), "v"), (&db(), "w")),
        Ok(ViewWrite::Missing)
    ));
    let posts: Vec<_> = server
        .seen()
        .into_iter()
        .filter(|r| r.method == "POST")
        .collect();
    assert_eq!(path(&posts[0]), "/v1/namespaces/db/views/v");
    assert_eq!(path(&posts[1]), "/v1/views/rename");
    let sent: serde_json::Value = serde_json::from_slice(posts[1].body.as_ref()).unwrap();
    assert_eq!(
        sent,
        serde_json::json!({
            "source": {"namespace": ["db"], "name": "v"},
            "destination": {"namespace": ["db"], "name": "w"},
        })
    );
}

#[test]
fn a_server_without_the_write_endpoints_is_not_asked() {
    let server = serve(|r| match path(r) {
        "/v1/config" => Reply::Json(
            200,
            r#"{"endpoints": ["GET /v1/{prefix}/namespaces/{namespace}/views"]}"#.to_owned(),
        ),
        _ => failed(500),
    });
    let c = client(&server);
    let who = RestCaller::server();
    let body = serde_json::json!({});
    for got in [
        c.create_view_as(&who, &db(), "v", &body),
        c.commit_view_as(&who, &db(), "v", &body),
        c.rename_view_as(&who, (&db(), "v"), (&db(), "w")),
    ] {
        let Err(e) = got else {
            panic!("the write was sent");
        };
        assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    }
    assert_eq!(calls(&server, "POST"), 0);
}
