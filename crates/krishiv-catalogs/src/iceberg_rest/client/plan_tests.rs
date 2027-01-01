// SPDX-License-Identifier: Apache-2.0
//! Tests of the scan planning calls, against a catalog in this process.

use std::collections::VecDeque;
use std::sync::Arc;

use krishiv_common::error::ErrorClass;
use serde_json::json;

use super::{CANCEL, PLAN, PLAN_STATUS, TASKS};
use crate::iceberg_rest::test_server::{Reply, Seen, Server, serve};
use crate::iceberg_rest::{RestCaller, RestClient, RestConfig};
use crate::location::RemoteLocationPolicy;

const CREDENTIALS: &str = "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials";

/// A catalog that offers `endpoints` and answers every other request from `replies`, in order.
fn catalog(endpoints: &[&str], keys: bool, replies: Vec<Reply>) -> Server {
    let mut config = json!({"defaults": {}, "overrides": {}, "endpoints": endpoints});
    if keys {
        config["idempotency-key-lifetime"] = json!("PT30M");
    }
    let config = config.to_string();
    let mut replies = VecDeque::from(replies);
    serve(move |r| {
        if r.target.starts_with("/v1/config") {
            Reply::Json(200, config.clone())
        } else {
            replies.pop_front().expect("one request too many")
        }
    })
}

fn client(server: &Server) -> RestClient {
    let mut c = RestConfig::new(&server.base).unwrap();
    c.allow_http = true;
    RestClient::new("rest", c, Arc::new(RemoteLocationPolicy::default())).unwrap()
}

fn sent(server: &Server) -> Vec<Seen> {
    let mut seen = server.seen();
    seen.retain(|s| !s.target.starts_with("/v1/config"));
    seen
}

fn ok(body: &str) -> Reply {
    Reply::Json(200, body.to_owned())
}

fn failed(status: u16, kind: &str) -> Reply {
    let error = json!({"error": {"message": "secret text", "type": kind, "code": status}});
    Reply::Json(status, error.to_string())
}

const ALL: [&str; 4] = [PLAN, PLAN_STATUS, TASKS, CANCEL];

#[test]
fn each_call_is_one_request_on_its_path() {
    let server = catalog(&ALL, false, vec![ok("1"), ok("2"), ok("3"), ok("{}")]);
    let (c, who, ns) = (client(&server), RestCaller::server(), ["db".to_owned()]);
    assert_eq!(c.plan_scan_as(&who, &ns, "t", b"{\"a\":1}").unwrap(), b"1");
    let status = c.plan_status_as(&who, &ns, "t", "p/1 x").unwrap();
    assert_eq!(status.as_deref(), Some(&b"2"[..]));
    assert_eq!(c.scan_tasks_as(&who, &ns, "t", b"{\"b\":2}").unwrap(), b"3");
    c.cancel_plan_as(&who, &ns, "t", "p1").unwrap();
    let sent = sent(&server);
    let lines: Vec<_> = sent
        .iter()
        .map(|s| (s.method.as_str(), s.target.as_str(), s.body.as_str()))
        .collect();
    let table = "/v1/namespaces/db/tables/t";
    assert_eq!(
        lines,
        [
            ("POST", format!("{table}/plan").as_str(), "{\"a\":1}"),
            ("GET", format!("{table}/plan/p%2F1%20x").as_str(), ""),
            ("POST", format!("{table}/tasks").as_str(), "{\"b\":2}"),
            ("DELETE", format!("{table}/plan/p1").as_str(), ""),
        ]
    );
    // Not advertised, so never sent.
    assert!(sent.iter().all(|s| s.header("idempotency-key").is_none()));
}

#[test]
fn an_advertised_idempotency_key_allows_one_resend_with_the_same_key() {
    let replies = vec![failed(503, "X"), ok("1"), ok("2"), ok("3")];
    let server = catalog(&ALL, true, replies);
    let (c, who, ns) = (client(&server), RestCaller::server(), ["db".to_owned()]);
    assert_eq!(c.plan_scan_as(&who, &ns, "t", b"{}").unwrap(), b"1");
    assert_eq!(c.scan_tasks_as(&who, &ns, "t", b"{}").unwrap(), b"2");
    c.plan_status_as(&who, &ns, "t", "p").unwrap();
    let keys: Vec<_> = sent(&server)
        .iter()
        .map(|s| s.header("idempotency-key").map(str::to_owned))
        .collect();
    assert_eq!(keys.len(), 4);
    assert_eq!(keys[0], keys[1]);
    let parsed = uuid::Uuid::parse_str(keys[0].as_deref().unwrap()).unwrap();
    assert_eq!(parsed.get_version_num(), 7);
    assert!(keys[2].is_some() && keys[2] != keys[0], "another operation");
    assert_eq!(keys[3], None, "a GET has none");
}

#[test]
fn a_failure_is_sent_once_without_a_key_and_a_4xx_once_with_one() {
    for (keys, status) in [(false, 503), (true, 400)] {
        let server = catalog(&ALL, keys, vec![failed(status, "X"), ok("late")]);
        let (c, who, ns) = (client(&server), RestCaller::server(), ["db".to_owned()]);
        let e = c.plan_scan_as(&who, &ns, "t", b"{}").unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure);
        assert!(!e.to_string().contains("secret text"), "{e}");
        assert_eq!(sent(&server).len(), 1);
    }
}

#[test]
fn only_an_unknown_plan_is_none() {
    let replies = vec![
        failed(404, "NoSuchPlanIdException"),
        failed(404, "NoSuchTableException"),
    ];
    let server = catalog(&ALL, false, replies);
    let (c, who, ns) = (client(&server), RestCaller::server(), ["db".to_owned()]);
    assert_eq!(c.plan_status_as(&who, &ns, "t", "p").unwrap(), None);
    assert!(c.plan_status_as(&who, &ns, "t", "p").is_err());
}

#[test]
fn an_endpoint_the_catalog_does_not_offer_is_not_asked() {
    let server = catalog(&[PLAN], false, vec![]);
    let (c, who, ns) = (client(&server), RestCaller::server(), ["db".to_owned()]);
    let e = c.scan_tasks_as(&who, &ns, "t", b"{}").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    assert!(e.to_string().contains("`rest`"), "{e}");
    // Cancelling is best effort.
    c.cancel_plan_as(&who, &ns, "t", "p").unwrap();
    assert!(sent(&server).is_empty());
}

#[test]
fn a_server_planned_table_loads_only_where_scans_are_planned() {
    let table = json!({
        "metadata-location": "s3://b/t/metadata/1.json",
        "metadata": {"format-version": 2, "location": "s3://b/t"},
        "config": {"scan-planning-mode": "SERVER"},
    })
    .to_string();
    let load = "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}";
    let ns = ["db".to_owned()];
    let server = catalog(&[load, PLAN], false, vec![ok(&table)]);
    assert!(
        client(&server)
            .load_table(&ns, "t")
            .unwrap()
            .unwrap()
            .planned_by_server()
    );
    let server = catalog(&[load], false, vec![ok(&table)]);
    let e = client(&server).load_table(&ns, "t").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogTableUnsupported);
}

#[test]
fn credentials_of_a_plan_are_asked_for_by_its_id() {
    let body = r#"{"storage-credentials": []}"#;
    let server = catalog(&[CREDENTIALS], false, vec![ok(body)]);
    let (c, who, ns) = (client(&server), RestCaller::server(), ["db".to_owned()]);
    let found = c.load_plan_credentials(&who, &ns, "t", "p&1").unwrap();
    assert_eq!(found.map(|f| f.len()), Some(0));
    assert_eq!(
        sent(&server)[0].target,
        "/v1/namespaces/db/tables/t/credentials?planId=p%261"
    );
}

#[test]
fn an_entry_that_is_no_credential_is_a_fault() {
    let server = catalog(&[], false, vec![]);
    let c = client(&server);
    let e = c
        .plan_credentials(&["db".to_owned()], "t", &[json!({"prefix": 1})])
        .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure);
}
