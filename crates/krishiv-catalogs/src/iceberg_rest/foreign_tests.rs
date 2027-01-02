// SPDX-License-Identifier: Apache-2.0
//! The calls of a `postgres` catalog against a fake platform: the request, the answer's checks, the statuses, the
//! pages, and that no error holds the password or the server's text.

#![expect(clippy::unwrap_used, clippy::panic, reason = "test helpers")]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use super::error::{RestError, RestLimit};
use super::foreign::{ForeignError, Grant, Outcome, new_read_id};
use super::test_server::{Reply, Server, serve};
use super::{RestCaller, RestClient, RestConfig};
use crate::location::RemoteLocationPolicy;

const ID: &str = "0b8f2a52-0c0e-4c4e-9d53-2a4f1f0c9a11";
const PASSWORD: &str = "marker-password";

fn client(server: &Server) -> RestClient {
    let mut config =
        RestConfig::new(&format!("{}/internal/compute/v1/foreign/", server.base)).unwrap();
    config.allow_http = true;
    config.warehouse = Some("main ws/C#1".to_owned());
    config.limits.max_pages = 3;
    config.limits.max_list_entries = 5;
    RestClient::new("crm", config, Arc::new(RemoteLocationPolicy::default())).unwrap()
}

fn answer() -> Value {
    json!({
        "read_id": ID, "schema": "public", "table": "Orders",
        "target": {"host": "db.example", "port": 5432, "database": "crm", "user": "krishiv_ro",
                   "password": PASSWORD, "tls": "verify-full"},
        "limits": {"statement_timeout_seconds": 300, "max_estimated_rows": 1000},
        "expires_in_seconds": 330,
        "a_later_field": true,
    })
}

fn read(server: &Server) -> Result<Grant, ForeignError> {
    client(server)
        .foreign_read(&RestCaller::server(), ID, "public", "orders")
        .map_err(|refused| refused.error)
}

fn always(status: u16, body: String) -> Server {
    serve(move |_| Reply::Json(status, body.clone()))
}

/// Whether the platform may hold a grant after it answered `answers`, one a request.
fn may_be_held(answers: &'static [u16]) -> bool {
    let calls = std::sync::atomic::AtomicUsize::new(0);
    let server = serve(move |_| {
        let call = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Reply::Json(answers[call], "{}".to_owned())
    });
    let answer = client(&server).foreign_read(&RestCaller::server(), ID, "public", "orders");
    assert_eq!(server.seen().len(), answers.len());
    answer.err().unwrap().may_be_held
}

#[test]
fn a_lost_answer_may_have_left_a_grant_whatever_came_after_it() {
    for answers in [
        &[504, 500],
        &[502, 403],
        &[503, 429],
        &[504, 504],
        &[504, 200],
    ] {
        assert!(may_be_held(answers), "{answers:?}");
    }
    for answers in [&[500], &[403], &[409], &[429]] {
        assert!(!may_be_held(answers), "{answers:?}");
    }
}

/// The error of `result`; a grant has no `Debug`.
fn refused<T>(result: Result<T, ForeignError>) -> ForeignError {
    match result {
        Ok(_) => panic!("not refused"),
        Err(error) => error,
    }
}

#[test]
fn a_grant_is_asked_with_the_names_and_read_in_full() {
    let server = always(200, answer().to_string());
    let before = Instant::now();
    let grant = read(&server).unwrap_or_else(|e| panic!("{e:?}"));
    assert_eq!(
        (grant.schema.as_str(), grant.table.as_str()),
        ("public", "Orders")
    );
    assert_eq!((grant.host.as_str(), grant.port), ("db.example", 5432));
    assert_eq!(
        (grant.database.as_str(), grant.user.as_str()),
        ("crm", "krishiv_ro")
    );
    assert_eq!(grant.password.expose_secret(), PASSWORD);
    assert!(grant.verify_host);
    assert_eq!(grant.statement_timeout, Duration::from_secs(300));
    assert_eq!(grant.max_estimated_rows, 1000);
    assert!(grant.until >= before + Duration::from_secs(330));
    assert!(grant.until <= Instant::now() + Duration::from_secs(330));

    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].method, "POST");
    assert_eq!(
        seen[0].target,
        "/internal/compute/v1/foreign/main%20ws/C%231/reads"
    );
    let body: Value = serde_json::from_str(&seen[0].body).unwrap();
    assert_eq!(
        body,
        json!({"read_id": ID, "schema": "public", "table": "orders"})
    );
}

/// The repeat gives the grant of the first request, whose time already runs.
#[test]
fn the_time_of_a_grant_counts_from_the_first_request() {
    let calls = AtomicUsize::new(0);
    let server = serve(move |_| match calls.fetch_add(1, Ordering::SeqCst) {
        0 => {
            std::thread::sleep(Duration::from_millis(500));
            Reply::Json(503, "{}".to_owned())
        }
        _ => Reply::Json(200, answer().to_string()),
    });
    let grant = read(&server).unwrap_or_else(|e| panic!("{e:?}"));
    assert_eq!(server.seen().len(), 2);
    assert!(grant.until + Duration::from_millis(500) <= Instant::now() + Duration::from_secs(330));
}

#[test]
fn a_lost_answer_is_asked_for_once_more_with_the_same_identifier() {
    for lost in [
        || Reply::Json(503, "{}".to_owned()),
        || Reply::Raw(Vec::new()),
    ] {
        let calls = AtomicUsize::new(0);
        let server = serve(move |_| match calls.fetch_add(1, Ordering::SeqCst) {
            0 => lost(),
            _ => Reply::Json(200, answer().to_string()),
        });
        assert!(read(&server).is_ok());
        let seen = server.seen();
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0].body, seen[1].body);
    }
    let server = always(503, "{}".to_owned());
    assert!(matches!(
        refused(read(&server)),
        ForeignError::Rest(RestError::Status { status: 503, .. })
    ));
    assert_eq!(server.seen().len(), 2);
}

#[test]
fn an_answer_with_a_missing_or_wrong_field_is_refused_without_its_text() {
    let cases = [
        ("/read_id", json!("another")),
        ("/schema", Value::Null),
        ("/table", json!("")),
        ("/target/host", Value::Null),
        ("/target/port", json!(0)),
        ("/target/port", json!(70_000)),
        ("/target/database", Value::Null),
        ("/target/user", json!(7)),
        ("/target/password", Value::Null),
        ("/target/password", json!([PASSWORD])),
        ("/target/tls", json!("prefer")),
        ("/target/tls", Value::Null),
        ("/limits/statement_timeout_seconds", json!(0)),
        ("/limits/statement_timeout_seconds", json!(u64::MAX)),
        ("/limits/max_estimated_rows", Value::Null),
        ("/expires_in_seconds", json!(0)),
        ("/expires_in_seconds", json!(u64::MAX)),
    ];
    for (field, wrong) in cases {
        let mut body = answer();
        *body.pointer_mut(field).unwrap() = wrong;
        let error = refused(read(&always(200, body.to_string())));
        assert!(
            matches!(&error, ForeignError::Rest(RestError::Protocol(_))),
            "{field}: {error:?}"
        );
        let text = format!("{error:?}");
        assert!(
            !text.contains(PASSWORD) && !text.contains("krishiv_ro"),
            "{text}"
        );
    }
}

#[test]
fn a_refusal_is_known_by_its_status_and_code_and_drops_the_text() {
    let refuse = |status: u16, body: &str| refused(read(&always(status, body.to_owned())));
    let coded =
        |code: &str| json!({"code": code, "message": "server-text", "details": {}}).to_string();
    assert!(matches!(
        refuse(404, &coded("not_found")),
        ForeignError::NotFound
    ));
    // Another server at the address answers so.
    assert!(matches!(
        refuse(404, "<html>"),
        ForeignError::Rest(RestError::Status { status: 404, .. })
    ));
    assert!(matches!(
        refuse(403, &coded("permission_denied")),
        ForeignError::Denied
    ));
    // The server's own credential was refused, not the person.
    assert!(matches!(
        refuse(403, &coded("not_a_compute")),
        ForeignError::Rest(RestError::Status { status: 403, .. })
    ));
    assert!(matches!(
        refuse(409, &coded("conflict")),
        ForeignError::Conflict
    ));
    assert!(matches!(
        refuse(429, &coded("cap_busy")),
        ForeignError::Busy(_)
    ));
    let names =
        json!({"code": "invalid", "details": {"names": ["Orders", "orders\n"]}}).to_string();
    assert!(matches!(refuse(400, &names), ForeignError::Ambiguous(n) if n == ["Orders", "orders"]));
    for status in [400, 401, 403, 500] {
        let text = format!("{:?}", refuse(status, &coded("other")));
        assert!(!text.contains("server-text"), "{text}");
    }
}

#[test]
fn a_listing_follows_its_pages_within_the_limits() {
    let server = serve(|r| {
        Reply::Json(
            200,
            if r.target.contains("page_token=a%26b") {
                json!({"items": [{"name": "t3", "kind": "VIEW"}], "truncated": true})
            } else {
                json!({"items": [{"name": "t1"}, {"name": "T 2"}], "next_page_token": "a&b"})
            }
            .to_string(),
        )
    });
    let names = client(&server)
        .foreign_tables(&RestCaller::server(), "sales/eu")
        .unwrap();
    assert_eq!(names, ["t1", "T 2", "t3"]);
    assert_eq!(
        server.seen()[0].target,
        "/internal/compute/v1/foreign/main%20ws/C%231/schemas/sales%2Feu/tables"
    );

    let schemas = |body: fn(usize) -> Value| {
        let calls = AtomicUsize::new(0);
        let server = serve(move |_| {
            Reply::Json(200, body(calls.fetch_add(1, Ordering::SeqCst)).to_string())
        });
        client(&server).foreign_schemas(&RestCaller::server())
    };
    let one = |_| json!({"items": [{"name": "s"}], "next_page_token": "same"});
    assert!(matches!(
        refused(schemas(one)),
        ForeignError::Rest(RestError::Protocol(_))
    ));
    let endless = |n| json!({"items": [{"name": "s"}], "next_page_token": format!("p{n}")});
    assert!(matches!(
        refused(schemas(endless)),
        ForeignError::Rest(RestError::Limit(RestLimit::Pages))
    ));
    let many = |_| json!({"items": vec![json!({"name": "s"}); 6]});
    assert!(matches!(
        refused(schemas(many)),
        ForeignError::Rest(RestError::Limit(RestLimit::Entries))
    ));
}

#[test]
fn the_end_of_a_session_is_told_with_its_reason() {
    let server = serve(|_| Reply::Json(204, String::new()));
    let client = client(&server);
    let caller = RestCaller::server();
    client.foreign_finish(&caller, ID, &Outcome::Done).unwrap();
    let failed = Outcome::Failed {
        reason: "auth_failed",
        sqlstate: Some("28P01".to_owned()),
    };
    client.foreign_finish(&caller, ID, &failed).unwrap();
    let bodies: Vec<Value> = server
        .seen()
        .iter()
        .map(|r| {
            assert!(
                r.target.ends_with(&format!("/reads/{ID}:finish")),
                "{}",
                r.target
            );
            serde_json::from_str(&r.body).unwrap()
        })
        .collect();
    assert_eq!(
        bodies,
        [
            json!({"outcome": "done"}),
            json!({"outcome": "failed", "reason": "auth_failed", "sqlstate": "28P01"})
        ]
    );
}

#[test]
fn a_read_identifier_is_a_random_uuid() {
    let (a, b) = (new_read_id().unwrap(), new_read_id().unwrap());
    assert_ne!(a, b);
    for id in [a, b] {
        assert_eq!(id.len(), 36);
        let parts: Vec<&str> = id.split('-').collect();
        assert_eq!(
            parts.iter().map(|p| p.len()).collect::<Vec<_>>(),
            [8, 4, 4, 4, 12]
        );
        assert!(parts[2].starts_with('4'), "{id}");
        assert!(parts[3].starts_with(['8', '9', 'a', 'b']), "{id}");
    }
}
