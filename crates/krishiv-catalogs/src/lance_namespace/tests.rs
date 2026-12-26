// SPDX-License-Identifier: Apache-2.0
//! The client against a scripted server: paths, headers, paging, absence and refusals.

use std::collections::BTreeMap;

use krishiv_common::secret::SecretString;
use serde_json::{Value, json};

use super::*;
use crate::http_test_server::{Reply, Seen, Server, serve};

fn config(server: &Server) -> NamespaceConfig {
    let mut config = NamespaceConfig::new(&server.base).unwrap();
    config.allow_http = true;
    config
}

fn client(server: &Server) -> NamespaceClient {
    NamespaceClient::new("lake", config(server)).unwrap()
}

fn ok(body: &Value) -> Reply {
    Reply::Json(200, body.to_string())
}

fn refused(status: u16, code: i64) -> Reply {
    Reply::Json(
        status,
        json!({"error": "secret detail", "code": code}).to_string(),
    )
}

fn me() -> RestCaller {
    RestCaller::server()
}

fn body(seen: &Seen) -> Value {
    serde_json::from_str(&seen.body).unwrap()
}

#[test]
fn the_root_namespace_is_the_delimiter_and_pages_are_followed() {
    let mut page = 0;
    let server = serve(move |_| {
        page += 1;
        if page == 1 {
            ok(&json!({"namespaces": ["a", "b c"], "page_token": "n&x"}))
        } else {
            ok(&json!({"namespaces": ["d"], "page_token": ""}))
        }
    });
    let names = client(&server).list_namespaces(&me(), &[]).unwrap();
    assert_eq!(names.unwrap(), ["a", "b c", "d"]);
    let seen = server.seen();
    assert_eq!(seen[0].target, "/v1/namespace/$/list?delimiter=%24");
    assert_eq!(
        seen[1].target,
        "/v1/namespace/$/list?delimiter=%24&page_token=n%26x"
    );
    assert_eq!(seen[0].header("authorization"), None);
}

#[test]
fn a_declared_namespace_prefixes_every_path_and_full_identifiers_are_shortened() {
    let server = serve(|_| ok(&json!({"tables": ["prod$sales$t1", "t2"]})));
    let mut config = config(&server);
    config.root = vec!["prod".to_owned()];
    let client = NamespaceClient::new("lake", config).unwrap();
    let names = client.list_tables(&me(), &["sales"]).unwrap().unwrap();
    assert_eq!(names, ["t1", "t2"]);
    assert_eq!(
        server.seen()[0].target,
        "/v1/namespace/prod$sales/table/list?delimiter=%24&include_declared=true"
    );
}

#[test]
fn a_listing_is_refused_for_a_bad_entry_a_repeated_token_and_its_limits() {
    for reply in [
        json!({"tables": ["a$b"]}),
        json!({"tables": [".."]}),
        json!({"tables": [7]}),
        json!({}),
        json!({"tables": ["a"], "page_token": "same"}),
        json!({"tables": ["a"], "page_token": 3}),
    ] {
        let shown = reply.to_string();
        let server = serve(move |_| ok(&reply));
        let error = client(&server).list_tables(&me(), &["n"]).unwrap_err();
        assert_eq!(
            error.error_class().name(),
            "KRISHIV_CATALOG_FAILURE",
            "{shown}"
        );
    }
    let server = serve(|_| ok(&json!({"tables": ["a", "b"]})));
    let mut config = config(&server);
    config.limits.max_list_entries = 1;
    let error = NamespaceClient::new("lake", config)
        .unwrap()
        .list_tables(&me(), &[])
        .unwrap_err();
    assert_eq!(error.error_class().name(), "KRISHIV_CATALOG_LIMIT_EXCEEDED");
}

#[test]
fn describe_asks_for_no_credentials_and_reads_the_location() {
    let server = serve(|_| {
        ok(&json!({
            "location": "s3://b/t.lance", "is_only_declared": true, "managed_versioning": null,
            "properties": {"k": "v"}, "schema": {"fields": []}
        }))
    });
    let table = client(&server)
        .describe_table(&me(), &["n", "t"])
        .unwrap()
        .unwrap();
    assert_eq!(table.location, "s3://b/t.lance");
    assert_eq!(table.only_declared, Some(true));
    assert!(!table.managed_versioning);
    assert_eq!(table.properties["k"], "v");
    let seen = server.seen();
    assert_eq!(seen[0].method, "POST");
    assert_eq!(
        seen[0].target,
        "/v1/table/n$t/describe?delimiter=%24&check_declared=true"
    );
    assert_eq!(body(&seen[0]), json!({"vend_credentials": false}));
}

#[test]
fn only_the_protocols_own_not_found_is_absence() {
    for code in [1, 4] {
        let server = serve(move |_| refused(404, code));
        assert_eq!(
            client(&server).describe_table(&me(), &["n", "t"]).unwrap(),
            None
        );
    }
    for (status, code) in [(404, 0), (500, 4), (404, 18)] {
        let server = serve(move |_| refused(status, code));
        let error = client(&server)
            .describe_table(&me(), &["n", "t"])
            .unwrap_err();
        assert_eq!(error.error_class().name(), "KRISHIV_CATALOG_FAILURE");
        assert!(!error.to_string().contains("secret detail"));
    }
    let server = serve(|_| Reply::Json(404, "not json".to_owned()));
    assert!(client(&server).list_tables(&me(), &[]).is_err());
}

#[test]
fn a_name_that_addresses_another_object_is_never_sent() {
    let server = serve(|_| ok(&json!({"location": "s3://b/t"})));
    let client = client(&server);
    for name in ["", ".", "..", "a$b", "a/b", "a\\b", "a\nb"] {
        assert_eq!(client.describe_table(&me(), &["n", name]).unwrap(), None);
        assert!(matches!(
            client.drop_table(&me(), &["n", name]),
            Err(NamespaceWriteError::Failed(_))
        ));
    }
    assert_eq!(client.describe_table(&me(), &[]).unwrap(), None);
    assert!(client.drop_namespace(&me(), &[], true).is_err());
    assert!(server.seen().is_empty());
}

#[test]
fn an_api_key_goes_in_its_own_header() {
    let server = serve(|_| ok(&json!({"tables": []})));
    let mut config = config(&server);
    config.auth = NamespaceAuth::ApiKey(RestAuth::Token(SecretString::new("k-1".to_owned())));
    assert!(!format!("{config:?}").contains("k-1"));
    let client = NamespaceClient::new("lake", config).unwrap();
    client.list_tables(&me(), &[]).unwrap();
    let seen = server.seen();
    assert_eq!(seen[0].header("x-api-key"), Some("k-1"));
    assert_eq!(seen[0].header("authorization"), None);
}

#[test]
fn client_credentials_use_the_servers_token_endpoint_and_send_no_scope() {
    let server = serve(|seen| {
        if seen.target == "/oauth/token" {
            ok(&json!({"access_token": "t-1", "token_type": "Bearer", "expires_in": 3600}))
        } else {
            ok(&json!({"tables": []}))
        }
    });
    let mut config = config(&server);
    config.auth = NamespaceAuth::Bearer(RestAuth::ClientCredentials {
        client_id: Some("id".to_owned()),
        client_secret: SecretString::new("s".to_owned()),
        token_endpoint: None,
        scope: None,
        extra: Vec::new(),
    });
    let client = NamespaceClient::new("lake", config).unwrap();
    client.list_tables(&me(), &[]).unwrap();
    let seen = server.seen();
    let form = seen[0].body.clone();
    assert_eq!(seen[0].target, "/oauth/token");
    assert!(form.contains("grant_type=client_credentials"));
    assert!(!form.contains("scope"), "{form}");
    assert_eq!(seen[1].header("authorization"), Some("Bearer t-1"));
}

#[test]
fn writes_are_sent_once_and_name_their_outcome() {
    let server = serve(|_| Reply::Json(200, String::new()));
    let client_ok = client(&server);
    let none = BTreeMap::new();
    client_ok.create_namespace(&me(), &["n"], &none).unwrap();
    client_ok.drop_namespace(&me(), &["n"], false).unwrap();
    client_ok
        .register_table(&me(), &["n", "t"], "s3://b/t", &none)
        .unwrap();
    client_ok
        .declare_table(&me(), &["n", "t"], None, &none)
        .unwrap();
    client_ok.deregister_table(&me(), &["n", "t"]).unwrap();
    client_ok.drop_table(&me(), &["n", "t"]).unwrap();
    let seen = server.seen();
    let targets: Vec<&str> = seen.iter().map(|s| s.target.as_str()).collect();
    assert_eq!(
        targets,
        [
            "/v1/namespace/n/create?delimiter=%24",
            "/v1/namespace/n/drop?delimiter=%24",
            "/v1/table/n$t/register?delimiter=%24",
            "/v1/table/n$t/declare?delimiter=%24",
            "/v1/table/n$t/deregister?delimiter=%24",
            "/v1/table/n$t/drop?delimiter=%24",
        ]
    );
    assert_eq!(body(&seen[1])["behavior"], "Restrict");
    assert_eq!(body(&seen[2])["location"], "s3://b/t");
    assert_eq!(body(&seen[3]).get("location"), None);
    assert!(seen[5].body.is_empty());

    for (status, code, expected) in [
        (409, 5, "AlreadyExists"),
        (409, 2, "AlreadyExists"),
        (404, 1, "NotFound"),
        (409, 3, "NotEmpty"),
        (500, 18, "Failed"),
    ] {
        let server = serve(move |_| refused(status, code));
        let error = client(&server).drop_table(&me(), &["n", "t"]).unwrap_err();
        assert!(format!("{error:?}").starts_with(expected), "{code}");
        assert_eq!(server.seen().len(), 1);
    }
}

#[test]
fn a_declaration_is_checked_before_anything_connects() {
    let base = |uri: &str| NamespaceConfig::new(uri).unwrap();
    assert!(base("https://h/p").validate().is_ok());
    for uri in [
        "http://h",
        "ftp://h",
        "https://u:p@h",
        "https://h?q=1",
        "https://h#f",
    ] {
        assert!(base(uri).validate().is_err(), "{uri}");
    }
    let mut config = base("https://h");
    config.root = vec!["a$b".to_owned()];
    assert!(config.validate().is_err());
    let mut config = base("https://h");
    config.limits.max_pages = 0;
    assert!(config.validate().is_err());
}
