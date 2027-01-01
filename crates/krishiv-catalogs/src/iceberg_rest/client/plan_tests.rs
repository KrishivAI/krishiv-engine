// SPDX-License-Identifier: Apache-2.0
//! Tests of the scan planning calls, against a catalog in this process.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use krishiv_common::error::ErrorClass;
use krishiv_common::secret::SecretString;
use serde_json::{Value, json};

use super::{CANCEL, Key, PLAN, PLAN_STATUS, TASKS, key_lifetime};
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
    serve_config(&config, replies)
}

fn serve_config(config: &Value, replies: Vec<Reply>) -> Server {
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
    assert_eq!(
        c.plan_scan_as(&who, &mut None, &ns, "t", b"{\"a\":1}")
            .unwrap(),
        b"1"
    );
    let status = c
        .plan_status_as(&who, &mut None, &ns, "t", "p/1 x")
        .unwrap();
    assert_eq!(status.as_deref(), Some(&b"2"[..]));
    assert_eq!(
        c.scan_tasks_as(&who, &mut None, &ns, "t", b"{\"b\":2}")
            .unwrap(),
        b"3"
    );
    c.cancel_plan_as(&who, &mut None, &ns, "t", "p1").unwrap();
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
    assert_eq!(
        c.plan_scan_as(&who, &mut None, &ns, "t", b"{}").unwrap(),
        b"1"
    );
    assert_eq!(
        c.scan_tasks_as(&who, &mut None, &ns, "t", b"{}").unwrap(),
        b"2"
    );
    c.plan_status_as(&who, &mut None, &ns, "t", "p").unwrap();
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
        let e = c
            .plan_scan_as(&who, &mut None, &ns, "t", b"{}")
            .unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivCatalogFailure);
        assert!(!e.to_string().contains("secret text"), "{e}");
        assert_eq!(sent(&server).len(), 1);
    }
}

#[test]
fn a_key_past_its_lifetime_is_not_sent_again() {
    let config = json!({
        "defaults": {}, "overrides": {}, "endpoints": ALL, "idempotency-key-lifetime": "PT0S",
    });
    let server = serve_config(&config, vec![failed(503, "X"), ok("late")]);
    let (c, who, ns) = (client(&server), RestCaller::server(), ["db".to_owned()]);
    assert!(c.plan_scan_as(&who, &mut None, &ns, "t", b"{}").is_err());
    let seen = sent(&server);
    assert_eq!(seen.len(), 1);
    assert!(seen[0].header("idempotency-key").is_some());
}

#[test]
fn a_key_is_replaced_only_after_its_lifetime() {
    let mut key = Key::new(Duration::from_secs(3600));
    let first = key.header();
    assert_eq!(first, key.header());
    let mut key = Key::new(Duration::ZERO);
    assert!(key.lives(), "not sent yet");
    let first = key.header();
    assert!(!key.lives());
    assert_ne!(first, key.header());
    key.unsure = true;
    assert_eq!(key.header(), None, "the operation may have been done");
}

/// The first request may have been done, so the resend never goes out under another key: here the key runs out while
/// the catalog refuses the table's token.
#[test]
fn a_resend_makes_no_new_key() {
    let config = json!({
        "defaults": {}, "overrides": {}, "endpoints": ALL, "idempotency-key-lifetime": "PT1S",
    });
    let config = config.to_string();
    let mut calls = 0;
    let server = serve(move |r| {
        if r.target.starts_with("/v1/config") {
            return Reply::Json(200, config.clone());
        }
        calls += 1;
        match calls {
            1 => failed(503, "X"),
            2 => {
                std::thread::sleep(Duration::from_millis(1100));
                failed(419, "X")
            }
            _ => ok("late"),
        }
    });
    let (c, who, ns) = (client(&server), RestCaller::server(), ["db".to_owned()]);
    let own = SecretString::new("table-token");
    let e = c
        .plan_scan_as(&who, &mut Some(&own), &ns, "t", b"{}")
        .unwrap_err();
    assert!(e.to_string().contains("503"), "{e}");
    let seen = sent(&server);
    // One on a machine so slow that the key ran out before the resend.
    assert!(seen.len() <= 2, "{}", seen.len());
    let keys: Vec<_> = seen.iter().map(|s| s.header("idempotency-key")).collect();
    assert!(keys.iter().all(|k| k.is_some() && *k == keys[0]));
}

#[test]
fn a_key_lifetime_is_an_iso_duration() {
    for (text, seconds) in [
        ("PT30M", Some(1_800)),
        ("P1DT2H3M4.9S", Some(93_784)),
        ("pt5s", Some(5)),
        ("P2D", Some(172_800)),
        ("PT0S", Some(0)),
        ("P", None),
        ("PT", None),
        ("P1DT", None),
        ("P1M", None),
        ("PT1.5H", None),
        ("PT1S2M", None),
        ("PT-5S", None),
        ("PT.S", None),
        ("PT99999999999999999999S", None),
        ("P999999999999999999D", None),
        ("30 minutes", None),
        ("", None),
    ] {
        let config = json!({ "idempotency-key-lifetime": text });
        assert_eq!(
            key_lifetime(&config),
            seconds.map(Duration::from_secs),
            "{text}"
        );
    }
    assert_eq!(key_lifetime(&json!({})), None);
    assert_eq!(
        key_lifetime(&json!({ "idempotency-key-lifetime": null })),
        None
    );
}

/// The table's own token is the bearer until the catalog refuses it; then it is forgotten.
#[test]
fn a_tables_own_token_is_sent_until_it_is_refused() {
    let own = SecretString::new("table-token");
    for status in [401, 419] {
        let replies = vec![ok("1"), failed(status, "X"), ok("2")];
        let server = catalog(&ALL, false, replies);
        let (c, who, ns) = (client(&server), RestCaller::server(), ["db".to_owned()]);
        let mut token = Some(&own);
        c.plan_scan_as(&who, &mut token, &ns, "t", b"{}").unwrap();
        assert!(token.is_some());
        c.scan_tasks_as(&who, &mut token, &ns, "t", b"{}").unwrap();
        assert!(token.is_none());
        let bearers: Vec<_> = sent(&server)
            .iter()
            .map(|s| s.header("authorization").map(str::to_owned))
            .collect();
        let table = Some("Bearer table-token".to_owned());
        assert_eq!(bearers, [table.clone(), table, None]);
    }
}

#[test]
fn an_answer_nested_too_deep_is_refused() {
    let deep = format!("{}{}", "[".repeat(5_000), "]".repeat(5_000));
    let server = catalog(&ALL, false, vec![ok(&deep)]);
    let (c, who, ns) = (client(&server), RestCaller::server(), ["db".to_owned()]);
    let e = c
        .plan_scan_as(&who, &mut None, &ns, "t", b"{}")
        .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogLimitExceeded);
}

#[test]
fn only_an_unknown_plan_is_none() {
    let replies = vec![
        failed(404, "NoSuchPlanIdException"),
        failed(404, "NoSuchTableException"),
    ];
    let server = catalog(&ALL, false, replies);
    let (c, who, ns) = (client(&server), RestCaller::server(), ["db".to_owned()]);
    assert_eq!(
        c.plan_status_as(&who, &mut None, &ns, "t", "p").unwrap(),
        None
    );
    assert!(c.plan_status_as(&who, &mut None, &ns, "t", "p").is_err());
}

#[test]
fn an_endpoint_the_catalog_does_not_offer_is_not_asked() {
    let server = catalog(&[PLAN], false, vec![]);
    let (c, who, ns) = (client(&server), RestCaller::server(), ["db".to_owned()]);
    let e = c
        .scan_tasks_as(&who, &mut None, &ns, "t", b"{}")
        .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    assert!(e.to_string().contains("`rest`"), "{e}");
    // Cancelling is best effort.
    c.cancel_plan_as(&who, &mut None, &ns, "t", "p").unwrap();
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
    let found = c
        .load_plan_credentials(&who, &mut None, &ns, "t", "p&1")
        .unwrap();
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
