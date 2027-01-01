// SPDX-License-Identifier: Apache-2.0
//! [`RestClient`]'s metric view calls against the fake server: the token, the error bodies and the load answer.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use krishiv_common::error::KrishivError;
use krishiv_common::secret::SecretString;
use serde_json::{Value, json};
use url::Url;

use super::metric_views::{self, CreateAnswer, LoadAnswer};
use super::test_server::{Reply, Server, serve};
use super::{RestAuth, RestCaller, RestClient, RestConfig};
use crate::location::RemoteLocationPolicy;

fn client(server: &Server, auth: Option<RestAuth>) -> RestClient {
    let mut config = RestConfig::new(&server.base).unwrap();
    config.allow_http = true;
    config.metric_views = Some(Url::parse(&format!("{}/views", server.base)).unwrap());
    if let Some(auth) = auth {
        config.auth = auth;
    }
    RestClient::new("rest", config, Arc::new(RemoteLocationPolicy::default())).unwrap()
}

fn always(status: u16, body: String) -> Server {
    serve(move |_| Reply::Json(status, body.clone()))
}

fn load(server: &Server) -> Result<LoadAnswer, KrishivError> {
    client(server, None).load_metric_view(&RestCaller::server(), ("lake", &["db".to_owned()], "v"))
}

fn create(server: &Server) -> Result<CreateAnswer, KrishivError> {
    client(server, None).put_metric_view(
        &RestCaller::server(),
        ("lake", &["db".to_owned()], "v"),
        &json!({"yaml": "y"}),
    )
}

fn stored() -> Value {
    json!({
        "version": "v7",
        "yaml": "y",
        "resolved_in": {"catalog": "lake", "namespace": ["db"], "path": [["lake", "other"]]},
        "parse_options": {"spark.sql.ansi.enabled": "true"},
        "schema_json": {"type": "struct", "fields": []},
    })
}

#[test]
fn a_load_keeps_every_part_of_the_answer() {
    let LoadAnswer::Found { version, view } = load(&always(200, stored().to_string())).unwrap()
    else {
        panic!("not found");
    };
    assert_eq!(version, "v7");
    assert_eq!(view.yaml, "y");
    assert_eq!(view.catalog, "lake");
    assert_eq!(view.namespace, ["db"]);
    assert_eq!(view.path, [["lake", "other"]]);
    assert_eq!(
        view.options,
        [("spark.sql.ansi.enabled".to_owned(), "true".to_owned())]
    );
    assert_eq!(view.schema["type"], "struct");
}

#[test]
fn a_load_without_a_valid_field_names_it() {
    for (field, bad) in [
        ("version", json!(true)),
        ("yaml", json!(1)),
        (
            "resolved_in",
            json!({"catalog": "lake", "namespace": ["db"]}),
        ),
        (
            "resolved_in",
            json!({"catalog": "lake", "namespace": "db", "path": []}),
        ),
        ("resolved_in", json!({"namespace": ["db"], "path": []})),
        (
            "resolved_in",
            json!({"catalog": "lake", "namespace": ["db"], "path": [[1]]}),
        ),
        ("parse_options", json!({"a": 1})),
        ("schema_json", json!("struct")),
    ] {
        let mut wrong = stored();
        wrong[field] = bad;
        let mut absent = stored();
        absent.as_object_mut().unwrap().remove(field);
        for body in [wrong, absent] {
            let detail = metric_views::stored(&body).unwrap_err().detail();
            assert!(detail.contains(&format!("`{field}`")), "{body}: {detail}");
        }
    }
    let error = load(&always(200, "{}".to_owned())).unwrap_err();
    assert!(error.to_string().contains("`db`.`v`"), "{error}");
    assert!(load(&always(200, "not json".to_owned())).is_err());
}

#[test]
fn a_refused_token_is_renewed_once() {
    let issued = Arc::new(AtomicUsize::new(0));
    let n = Arc::clone(&issued);
    let server = serve(move |r| {
        if r.target == "/v1/oauth/tokens" {
            let i = n.fetch_add(1, Ordering::SeqCst);
            return Reply::Json(
                200,
                format!(
                    r#"{{"access_token": "tok{i}", "token_type": "bearer", "expires_in": 3600}}"#
                ),
            );
        }
        match r.header("authorization") {
            Some("Bearer tok1") => Reply::Json(200, "{}".into()),
            _ => Reply::Json(401, "{}".into()),
        }
    });
    let auth = RestAuth::ClientCredentials {
        client_id: Some("app".into()),
        client_secret: SecretString::new("s"),
        token_endpoint: None,
        scope: None,
        extra: Vec::new(),
    };
    let client = client(&server, Some(auth));
    let answer = client.put_metric_view(
        &RestCaller::server(),
        ("lake", &["db".to_owned()], "v"),
        &json!({"yaml": "y"}),
    );
    assert_eq!(answer.unwrap(), CreateAnswer::Done);
    let sent: Vec<_> = server
        .seen()
        .into_iter()
        .filter(|s| s.method == "PUT")
        .map(|s| s.body)
        .collect();
    assert_eq!(sent, [r#"{"yaml":"y"}"#, r#"{"yaml":"y"}"#]);
}

#[test]
fn a_token_that_cannot_be_renewed_is_refused_at_once() {
    let server = always(401, "{}".to_owned());
    load(&server).unwrap_err();
    assert_eq!(server.seen().len(), 1);
}

#[test]
fn too_many_columns_is_read_from_the_class_and_its_details() {
    let class = "KRISHIV_METRIC_VIEW_TOO_LARGE";
    let body = |details: Value| {
        json!({"error": {
            "message": "the metric view is past the limit on its dimensions and measures",
            "type": "BadRequestException",
            "code": 400,
            "krishiv_error_class": class,
            "details": details,
        }})
    };
    for (details, limit) in [
        (json!({"limit": "dimensions and measures"}), 500),
        (json!({"limit": "9"}), 9),
        (json!({"limit": 9}), 9),
        (json!({}), 500),
    ] {
        assert_eq!(
            create(&always(400, body(details.clone()).to_string())).unwrap(),
            CreateAnswer::TooLarge { limit },
            "{details}"
        );
    }
    // Another limit, and a message that only mentions the class, are ordinary refusals.
    for body in [
        body(json!({"limit": "stored size"})),
        json!({"error": {"message": class, "type": "BadRequestException", "code": 400}}),
    ] {
        create(&always(400, body.to_string())).unwrap_err();
    }
}

#[test]
fn only_a_schema_of_one_level_is_asked_for() {
    let server = always(200, stored().to_string());
    let client = client(&server, None);
    for namespace in [vec![], vec!["a".to_owned(), "b".to_owned()]] {
        client
            .load_metric_view(&RestCaller::server(), ("lake", &namespace, "v"))
            .unwrap_err();
    }
    assert!(server.seen().is_empty());
}
