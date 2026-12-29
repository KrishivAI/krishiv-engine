// SPDX-License-Identifier: Apache-2.0
//! `GetLoad` of `krishiv.admin.v1`: who may read it, what is unset on a server that does not have
//! the number, and when the server counts as idle.
#![recursion_limit = "256"]
#![cfg(all(feature = "admin-api", feature = "session"))]
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use futures::future::BoxFuture;
use krishiv_server::admin_v1::{AdminConfig, SessionAdmin, router};
use krishiv_server::guard::{Caller, Guard, GuardRequest, Refusal};
use krishiv_session::auth::{Authenticated, Method, Role};
use krishiv_session::{
    DeliveryGuarantee, EngineRuntime, Principal, PrincipalKind, Session, StreamInfo, StreamState,
};
use serde_json::Value;
use tower::ServiceExt;

/// `Authorization: Bearer <role>` is a caller with that role.
struct Roles;

impl Guard for Roles {
    fn check<'a>(&'a self, _: GuardRequest<'a>) -> BoxFuture<'a, Result<(), Refusal>> {
        Box::pin(async { Ok(()) })
    }

    fn authenticate<'a>(&'a self, r: GuardRequest<'a>) -> BoxFuture<'a, Result<Caller, Refusal>> {
        Box::pin(async move {
            let role = match r.token {
                Some("viewer") => Role::Viewer,
                Some("operator") => Role::Operator,
                other => panic!("no such caller: {other:?}"),
            };
            let mut caller = Caller::anonymous();
            role.as_str().clone_into(&mut caller.principal);
            caller.role = Some(role.as_str().to_owned());
            caller.method = "token".to_owned();
            caller.identity = Some(Arc::new(Authenticated::new(
                Principal::new(role.as_str(), PrincipalKind::User),
                Some(role),
                Method::Token,
            )));
            Ok(caller)
        })
    }
}

/// One query at a time.
const ONE_SLOT: &str = r#"{
  "rootGroups": [{"name": "root", "hardConcurrencyLimit": 1, "maxQueued": 10}],
  "defaultGroup": "root"
}"#;

struct Fixture {
    app: Router,
    rt: Arc<EngineRuntime>,
    _dir: tempfile::TempDir,
}

fn fixture(with_groups: bool) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    // Queue waits are recorded only while metrics are enabled (off by default).
    let mut builder = EngineRuntime::builder().config("krishiv.metrics.enabled", "true");
    if with_groups {
        let path = dir.path().join("resource-groups.json");
        std::fs::write(&path, ONE_SLOT).unwrap();
        builder = builder.config(
            "krishiv.workload.resourceGroups.file",
            path.to_str().unwrap(),
        );
    }
    let rt = builder.build().unwrap();
    let app = router(
        Arc::new(SessionAdmin::new(Arc::clone(&rt))),
        Arc::new(Roles),
        AdminConfig {
            loopback: true,
            allowed_hosts: Vec::new(),
            idempotency_ttl: Duration::from_secs(60),
        },
    );
    Fixture { app, rt, _dir: dir }
}

impl Fixture {
    async fn get(&self, role: &str) -> (StatusCode, Value) {
        let req = Request::builder()
            .uri("/api/admin/v1/load")
            .header(header::HOST, "localhost:7700")
            .header(header::AUTHORIZATION, format!("Bearer {role}"))
            .body(Body::empty())
            .unwrap();
        let response = self.app.clone().oneshot(req).await.unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    async fn load(&self) -> Value {
        let (status, body) = self.get("operator").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body
    }

    fn session(&self) -> Session {
        Session::builder()
            .runtime(Arc::clone(&self.rt))
            .build()
            .unwrap()
    }

    /// The load once `done` holds for it.
    async fn load_when(&self, what: &str, done: impl Fn(&Value) -> bool) -> Value {
        let start = Instant::now();
        loop {
            let body = self.load().await;
            if done(&body) {
                return body;
            }
            assert!(
                start.elapsed() < Duration::from_secs(30),
                "never {what}: {body}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

/// A 64-bit number: a JSON string, left out when it is 0.
fn number(v: &Value) -> i64 {
    match v {
        Value::Null => 0,
        Value::String(s) => s.parse().unwrap(),
        other => other.as_i64().unwrap(),
    }
}

fn class<'a>(load: &'a Value, name: &str) -> &'a Value {
    load["classes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["workloadClass"] == name)
        .unwrap_or_else(|| panic!("no class {name}: {load}"))
}

fn idle(load: &Value) -> bool {
    load["idleSince"].is_string()
}

#[tokio::test]
async fn the_load_needs_monitor() {
    let f = fixture(false);
    let (status, body) = f.get("viewer").await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(body.get("classes").is_none(), "{body}");
    let (status, body) = f.get("operator").await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn numbers_the_server_does_not_have_are_unset_and_not_zero() {
    let load = fixture(false).load().await;
    assert_eq!(load["classes"].as_array().unwrap().len(), 4, "{load}");
    for name in ["interactive", "batch", "background", "agent"] {
        let c = class(&load, name);
        assert!(c["queued"].is_null(), "no resource groups: {load}");
        assert!(c["memoryReservedBytes"].is_null(), "{load}");
    }
    assert!(load["held"].is_null(), "this server cannot drain: {load}");

    let load = fixture(true).load().await;
    for name in ["interactive", "batch", "background", "agent"] {
        let c = class(&load, name);
        assert_eq!(c["queued"], "0", "{load}");
        assert_eq!(c["memoryReservedBytes"], "0", "{load}");
    }
}

#[tokio::test]
async fn a_query_between_two_calls_moves_idle_since() {
    let f = fixture(false);
    let before = f.rt.idle_since_ms().unwrap();
    assert!(idle(&f.load().await));
    // An open session without work is not work.
    let s = f.session();
    assert_eq!(f.rt.idle_since_ms(), Some(before));

    tokio::time::sleep(Duration::from_millis(5)).await;
    s.sql("SELECT 1").await.unwrap().collect().await.unwrap();
    f.load_when("idle again", idle).await;
    let after = f.rt.idle_since_ms().unwrap();
    assert!(after > before, "{after} is not after {before}");
    // Asking is not work.
    f.load().await;
    assert_eq!(f.rt.idle_since_ms(), Some(after));
}

#[tokio::test]
async fn work_that_is_no_query_keeps_the_server_busy_until_it_ends() {
    let f = fixture(false);
    // What a Flight ticket nobody fetched yet holds.
    let ticket = f.rt.begin_work();
    assert!(!idle(&f.load().await));
    drop(ticket);
    assert!(idle(&f.load().await));
}

#[tokio::test]
async fn a_live_stream_keeps_the_server_busy_until_it_stops() {
    let f = fixture(false);
    let mut info = StreamInfo::new(
        "st-1",
        &Principal::new("ann", PrincipalKind::User),
        1,
        DeliveryGuarantee::ExactlyOnce,
    );
    f.rt.streams().upsert(info.clone());
    let load = f.load().await;
    assert_eq!(number(&load["liveStreams"]), 1, "{load}");
    assert!(!idle(&load), "{load}");
    info.state = StreamState::Running;
    f.rt.streams().upsert(info.clone());
    let load = f.load().await;
    assert_eq!(number(&load["liveStreams"]), 1, "{load}");
    assert!(!idle(&load), "{load}");
    info.state = StreamState::Stopped;
    f.rt.streams().upsert(info);
    let load = f.load().await;
    assert_eq!(number(&load["liveStreams"]), 0, "{load}");
    assert!(idle(&load), "{load}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_queued_query_is_counted_while_it_waits_and_its_wait_afterwards() {
    let f = fixture(true);
    let first = f.session();
    let running = first
        .sql("SELECT id FROM range(100000000)")
        .await
        .unwrap()
        .execute_stream()
        .await
        .unwrap();
    f.load_when("running", |l| {
        l["classes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| number(&c["running"]) == 1)
    })
    .await;

    let second = f.session();
    let waiting =
        tokio::spawn(async move { second.sql("SELECT 1").await.unwrap().collect().await });
    let load = f.load_when("queued", |l| number(&l["queued"]) == 1).await;
    assert!(!idle(&load), "{load}");
    let queued: i64 = load["classes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| number(&c["queued"]))
        .sum();
    assert_eq!(queued, 1, "each query is in one class: {load}");

    drop(running);
    waiting.await.unwrap().unwrap();
    let load = f.load_when("idle", idle).await;
    assert_eq!(number(&load["queued"]), 0, "{load}");
    let waits = load["classes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| &c["queueWait"])
        .find(|w| number(&w["count"]) > 0)
        .unwrap_or_else(|| panic!("no wait recorded: {load}"));
    assert_eq!(number(&waits["count"]), 2, "both were admitted: {load}");
    assert!(waits["sum"].as_f64().unwrap() > 0.0, "{load}");
    assert_eq!(
        waits["upperBounds"].as_array().unwrap().len(),
        waits["cumulativeCounts"].as_array().unwrap().len(),
        "{load}"
    );
}
