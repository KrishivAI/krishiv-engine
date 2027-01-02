// SPDX-License-Identifier: Apache-2.0
//! The write calls of [`GlueClient`] (IF-2 PR 4): the bodies they send (catalog id, database input), and what
//! an absent or existing entity answers.

use std::collections::BTreeMap;

use krishiv_common::secret::SecretString;
use serde_json::{Value, json};
use url::Url;

use super::{Created, Dropped, GlueClient, GlueConfig, GlueError};
use crate::http_test_server::{Reply, Seen, Server, serve};

fn client(server: &Server, catalog_id: Option<&str>) -> GlueClient {
    let mut c = GlueConfig::new("eu-west-1", "AKIDEXAMPLE", SecretString::new("secret")).unwrap();
    c.endpoint = Url::parse(&server.base).unwrap();
    c.allow_http = true;
    c.catalog_id = catalog_id.map(str::to_owned);
    GlueClient::new("glue", c).unwrap()
}

fn error(status: u16, code: &str) -> Reply {
    Reply::Json(
        status,
        format!(r#"{{"__type": "com.amazonaws.glue#{code}", "Message": "no"}}"#),
    )
}

fn body(s: &Seen) -> Value {
    serde_json::from_str(&s.body).unwrap()
}

fn action(s: &Seen) -> String {
    s.header("x-amz-target").unwrap_or("").to_owned()
}

/// Each call once answered 200, then once with the error the call reads as an answer.
#[test]
fn creates_and_deletes_answer_what_they_found() {
    let mut n = 0;
    let server = serve(move |r| {
        n += 1;
        match (n % 2, action(r).as_str()) {
            (1, _) => Reply::Json(200, "{}".to_owned()),
            (_, "AWSGlue.CreateTable" | "AWSGlue.CreateDatabase") => {
                error(400, "AlreadyExistsException")
            }
            _ => error(400, "EntityNotFoundException"),
        }
    });
    let c = client(&server, Some("123456789012"));
    let input = json!({"Name": "t"});
    assert_eq!(c.create_table("db", &input).unwrap(), Created::Created);
    assert_eq!(
        c.create_table("db", &input).unwrap(),
        Created::AlreadyExists
    );
    assert_eq!(c.delete_table("db", "t").unwrap(), Dropped::Dropped);
    assert_eq!(c.delete_table("db", "t").unwrap(), Dropped::Missing);
    let props = BTreeMap::from([
        ("comment".to_owned(), "a db".to_owned()),
        ("location".to_owned(), "s3://b/db".to_owned()),
        ("owner".to_owned(), "me".to_owned()),
    ]);
    assert_eq!(c.create_database("db", &props).unwrap(), Created::Created);
    assert_eq!(
        c.create_database("db", &props).unwrap(),
        Created::AlreadyExists
    );
    assert_eq!(c.delete_database("db").unwrap(), Dropped::Dropped);
    assert_eq!(c.delete_database("db").unwrap(), Dropped::Missing);
    let seen = server.seen();
    assert_eq!(
        body(&seen[0]),
        json!({"CatalogId": "123456789012", "DatabaseName": "db", "TableInput": {"Name": "t"}})
    );
    assert_eq!(
        body(&seen[2]),
        json!({"CatalogId": "123456789012", "DatabaseName": "db", "Name": "t"})
    );
    assert_eq!(
        body(&seen[4]),
        json!({"CatalogId": "123456789012", "DatabaseInput": {
            "Name": "db", "Description": "a db", "LocationUri": "s3://b/db",
            "Parameters": {"owner": "me"}}})
    );
    assert_eq!(
        body(&seen[6]),
        json!({"CatalogId": "123456789012", "Name": "db"})
    );
}

#[test]
fn other_errors_stay_errors_and_say_whether_they_were_sent() {
    let server = serve(|r| match action(r).as_str() {
        "AWSGlue.GetTable" => Reply::Json(200, "[]".to_owned()),
        "AWSGlue.UpdateTable" => error(400, "ConcurrentModificationException"),
        _ => error(500, "InternalServiceException"),
    });
    let c = client(&server, None);
    assert!(matches!(
        c.get_table_value("db", "t"),
        Err(GlueError::Protocol(_))
    ));
    let e = c
        .update_table("db", &json!({"Name": "t"}), Some("3"), true)
        .unwrap_err();
    assert_eq!(e.code(), Some("ConcurrentModificationException"));
    assert!(e.is_refusal() && e.was_sent());
    let e = c.create_table("db", &json!({})).unwrap_err();
    assert!(!e.is_refusal() && e.was_sent());
    assert!(c.delete_table("db", "t").is_err());
    assert!(c.create_database("db", &BTreeMap::new()).is_err());
    assert!(c.delete_database("db").is_err());
    // An unusable name is refused before anything is sent.
    let before = server.seen().len();
    assert!(c.delete_database("a\nb").is_err());
    assert!(c.get_table_value("db", "").is_err());
    assert_eq!(server.seen().len(), before);
    let seen = server.seen();
    assert_eq!(
        body(&seen[1]),
        json!({"DatabaseName": "db", "SkipArchive": true, "TableInput": {"Name": "t"}, "VersionId": "3"})
    );
    let e = GlueError::Client {
        detail: String::new(),
        no_tls_roots: false,
    };
    assert!(!e.was_sent() && e.code().is_none() && !e.is_refusal());
    assert!(!GlueError::Credentials(String::new()).was_sent());
}

/// An empty 200 answers a mutation that Glue applied (AWS documents it for `UpdateTable`): it is a
/// success, not a protocol error that would have the caller retry or undo a change that landed. A
/// non-empty body that is not JSON is still refused.
#[test]
fn an_empty_success_body_is_a_success_for_a_mutation() {
    let server = serve(|r| match action(r).as_str() {
        "AWSGlue.UpdateTable" | "AWSGlue.DeleteTable" => Reply::Json(200, String::new()),
        _ => Reply::Json(200, "not json".to_owned()),
    });
    let c = client(&server, None);
    c.update_table("db", &json!({"Name": "t"}), Some("3"), true)
        .unwrap();
    assert!(c.delete_table("db", "t").is_ok());
    assert!(matches!(
        c.create_table("db", &json!({"Name": "t"})),
        Err(GlueError::Protocol(_))
    ));
}
