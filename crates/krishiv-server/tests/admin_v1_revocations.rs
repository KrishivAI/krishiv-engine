// SPDX-License-Identifier: Apache-2.0
//! The revocation RPCs of `krishiv.admin.v1` (design `0.4-revocation-and-load.md`): who may call them, what they
//! refuse, the paged listing, and `end_live_work` over queries held in the admission queue.
#![cfg(all(feature = "admin-api", feature = "session"))]
#![recursion_limit = "256"]
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_server::admin_v1::{AdminConfig, SessionAdmin, router};
use krishiv_server::guard::{Access, Caller, Guard, GuardRequest, Refusal};
use krishiv_session::auth::{AuthConfig, Authenticated, Method, Role, ServerAuth};
use krishiv_session::{
    AdmissionController, EngineRuntime, Permit, Principal, PrincipalKind, QueryOptions,
    QueryRequest, Session,
};
use serde_json::Value;
use tower::ServiceExt;

/// Never admits: every query waits queued, so it is listed and can be cancelled.
#[derive(Debug, Default)]
struct Never {
    seen: Mutex<usize>,
    arrived: tokio::sync::Notify,
}

impl Never {
    async fn queued(&self, n: usize) {
        let arrivals = async {
            loop {
                let arrived = self.arrived.notified();
                if *self.seen.lock().unwrap() >= n {
                    return;
                }
                arrived.await;
            }
        };
        tokio::time::timeout(Duration::from_secs(120), arrivals)
            .await
            .unwrap_or_else(|_| panic!("{n} queries did not reach admission"));
    }
}

impl AdmissionController for Never {
    fn admit<'a>(&'a self, _: &'a QueryRequest) -> BoxFuture<'a, Result<Permit, KrishivError>> {
        *self.seen.lock().unwrap() += 1;
        self.arrived.notify_waiters();
        Box::pin(std::future::pending())
    }
}

/// `Authorization: Bearer <name>:<role>` is the caller `name` with that role.
struct Roles;

impl Guard for Roles {
    fn check<'a>(&'a self, r: GuardRequest<'a>) -> BoxFuture<'a, Result<(), Refusal>> {
        Box::pin(async move { Self::who(&r).map(|_| ()) })
    }

    fn authenticate<'a>(&'a self, r: GuardRequest<'a>) -> BoxFuture<'a, Result<Caller, Refusal>> {
        Box::pin(async move {
            let (name, role) = Self::who(&r)?;
            let mut caller = Caller::anonymous();
            name.clone_into(&mut caller.principal);
            caller.role = Some(role.as_str().to_owned());
            caller.method = "token".to_owned();
            caller.identity = Some(Arc::new(Authenticated::new(
                Principal::new(name, PrincipalKind::User),
                Some(role),
                Method::Token,
            )));
            Ok(caller)
        })
    }
}

impl Roles {
    fn who(r: &GuardRequest<'_>) -> Result<(String, Role), Refusal> {
        let _ = Access::Authenticated;
        let token = r.token.ok_or_else(|| panic!("no token"))?;
        let (name, role) = token.split_once(':').unwrap();
        let role = match role {
            "viewer" => Role::Viewer,
            "operator" => Role::Operator,
            _ => Role::Admin,
        };
        Ok((name.to_owned(), role))
    }
}

struct Fixture {
    app: Router,
    gate: Arc<Never>,
    rt: Arc<EngineRuntime>,
}

/// A server with authentication configured (no method of it is used: `Roles` is the guard).
fn fixture() -> Fixture {
    let none: [(&str, &str); 0] = [];
    let auth = ServerAuth::new(&AuthConfig::from_settings(none).unwrap()).unwrap();
    fixture_of(Some(Arc::new(auth)))
}

fn fixture_of(auth: Option<Arc<ServerAuth>>) -> Fixture {
    let rt = EngineRuntime::builder().build().unwrap();
    let gate = Arc::new(Never::default());
    let mut admin = SessionAdmin::new(Arc::clone(&rt));
    if let Some(auth) = auth {
        admin = admin.with_auth(auth);
    }
    let app = router(
        Arc::new(admin),
        Arc::new(Roles),
        AdminConfig {
            loopback: true,
            allowed_hosts: Vec::new(),
            idempotency_ttl: Duration::from_secs(60),
        },
    );
    Fixture { app, gate, rt }
}

impl Fixture {
    fn session(&self, who: &str) -> Session {
        Session::builder()
            .runtime(Arc::clone(&self.rt))
            .admission_controller(Arc::clone(&self.gate) as Arc<dyn AdmissionController>)
            .principal(Principal::new(who, PrincipalKind::User))
            .build()
            .unwrap()
    }

    /// Starts a query of `s` that waits in the admission queue.
    fn start(
        &self,
        s: &Session,
        id: u8,
        tags: &[&str],
    ) -> tokio::task::JoinHandle<Result<(), KrishivError>> {
        let s = s.clone();
        let tags: Vec<String> = tags.iter().map(|t| (*t).to_owned()).collect();
        tokio::spawn(async move {
            s.sql_with(
                "select 1",
                QueryOptions::new()
                    .operation_id(qid(id))
                    .tags(tags.iter().map(String::as_str)),
            )
            .await?
            .collect()
            .await
            .map(|_| ())
        })
    }

    async fn call(
        &self,
        who: &str,
        method: &str,
        path: &str,
        body: Option<&str>,
    ) -> (StatusCode, Value) {
        let req = Request::builder()
            .method(method)
            .uri(format!("/api/admin/v1{path}"))
            .header(header::HOST, "localhost:7700")
            .header(header::AUTHORIZATION, format!("Bearer {who}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.unwrap_or_default().to_owned()))
            .unwrap();
        let response = self.app.clone().oneshot(req).await.unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        let json = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, json)
    }
}

fn qid(n: u8) -> String {
    format!("00000000-0000-4000-8000-0000000000{n:02}")
}

const ROOT: &str = "root:admin";

async fn revoke(f: &Fixture, body: &str) -> (StatusCode, Value) {
    f.call(ROOT, "POST", "/revocations", Some(body)).await
}

/// `kind:name` of every entry of a listing, in its order.
fn names(body: &Value) -> Vec<String> {
    let entries = body["revocations"].as_array().cloned().unwrap_or_default();
    let text = |v: &Value| v.as_str().unwrap_or_default().to_owned();
    entries
        .iter()
        .map(|e| format!("{}:{}", text(&e["kind"]), text(&e["name"])))
        .collect()
}

#[tokio::test]
async fn an_entry_is_listed_until_it_is_lifted() {
    let f = fixture();
    let (status, body) = revoke(
        &f,
        r#"{"tokenIds":["t-1"],"principals":["alice"],"until":"2100-01-01T00:00:00Z"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["revokedCount"], 2, "{body}");

    let (status, body) = f.call(ROOT, "GET", "/revocations", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(names(&body), ["token_id:t-1", "principal:alice"]);
    assert_eq!(
        body["revocations"][1]["until"], "2100-01-01T00:00:00Z",
        "{body}"
    );
    assert!(body["revocations"][1]["revoked"].is_string(), "{body}");

    let lift = r#"{"principals":["alice","nobody"]}"#;
    let (status, body) = f.call(ROOT, "POST", "/revocations:lift", Some(lift)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["liftedCount"], 1, "{body}");
    let (_, body) = f.call(ROOT, "GET", "/revocations", None).await;
    assert_eq!(names(&body), ["token_id:t-1"]);
}

#[tokio::test]
async fn the_listing_is_paged_token_ids_first() {
    let f = fixture();
    let (status, body) = revoke(
        &f,
        r#"{"tokenIds":["b","a"],"principals":["zoe","amy","a"]}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let mut seen = Vec::new();
    let mut path = "/revocations?pageSize=2".to_owned();
    for _ in 0..3 {
        let (status, body) = f.call(ROOT, "GET", &path, None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let page = names(&body);
        assert!(page.len() <= 2, "{body}");
        seen.extend(page);
        match body["nextPageToken"].as_str() {
            Some(token) if !token.is_empty() => {
                path = format!("/revocations?pageSize=2&pageToken={token}");
            }
            _ => break,
        }
    }
    assert_eq!(
        seen,
        [
            "token_id:a",
            "token_id:b",
            "principal:a",
            "principal:amy",
            "principal:zoe"
        ]
    );
}

#[tokio::test]
async fn a_caller_without_the_right_is_refused_and_changes_nothing() {
    let f = fixture();
    let body = r#"{"principals":["alice"]}"#;
    for who in ["alice:viewer", "carol:operator"] {
        for path in ["/revocations", "/revocations:lift"] {
            let (status, answer) = f.call(who, "POST", path, Some(body)).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{who} {path}: {answer}");
        }
    }
    let (status, answer) = f.call("alice:viewer", "GET", "/revocations", None).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{answer}");

    let (status, answer) = f.call("carol:operator", "GET", "/revocations", None).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert!(names(&answer).is_empty(), "{answer}");
}

#[tokio::test]
async fn a_request_that_cannot_be_meant_is_refused_whole() {
    let f = fixture();
    let many: Vec<String> = (0..1001).map(|n| format!("\"t{n}\"")).collect();
    let many = format!(r#"{{"tokenIds":[{}]}}"#, many.join(","));
    for (request, says) in [
        ("{}", "at least one entry"),
        (many.as_str(), "at most 1000"),
        (r#"{"principals":["bob","root"]}"#, "its own principal"),
        (
            r#"{"principals":["bob"],"until":"2020-01-01T00:00:00Z"}"#,
            "in the future",
        ),
        (r#"{"tokenIds":["t"],"endLiveWork":true}"#, "end_live_work"),
        (r#"{"principals":["bob",""]}"#, ""),
    ] {
        let (status, answer) = revoke(&f, request).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{says}: {answer}");
        assert!(answer.to_string().contains(says), "{says}: {answer}");
    }
    let (_, answer) = f.call(ROOT, "GET", "/revocations", None).await;
    assert!(names(&answer).is_empty(), "{answer}");
}

#[tokio::test]
async fn without_authentication_there_is_nothing_to_revoke() {
    let f = fixture_of(None);
    let body = r#"{"principals":["alice"]}"#;
    for (method, path, body) in [
        ("POST", "/revocations", Some(body)),
        ("POST", "/revocations:lift", Some(body)),
        ("GET", "/revocations", None),
    ] {
        let (status, answer) = f.call(ROOT, method, path, body).await;
        assert!(!status.is_success(), "{method} {path}: {answer}");
        assert!(
            answer.to_string().contains("no authentication configured"),
            "{method} {path}: {answer}"
        );
    }
}

#[tokio::test]
async fn live_work_ends_only_when_the_call_asks_for_it() {
    let f = fixture();
    let (alice, bob) = (f.session("alice"), f.session("bob"));
    let hers = f.start(&alice, 1, &[]);
    let his = f.start(&bob, 2, &[]);
    f.gate.queued(2).await;

    let (status, body) = revoke(&f, r#"{"principals":["alice"]}"#).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (_, body) = f.call(ROOT, "GET", "/queries", None).await;
    assert_eq!(body["queries"].as_array().map(Vec::len), Some(2), "{body}");

    let (status, body) = revoke(&f, r#"{"principals":["alice"],"endLiveWork":true}"#).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["sessionsEnded"], "1", "{body}");
    assert_eq!(body["queriesCancelled"], "1", "{body}");
    let ended = tokio::time::timeout(Duration::from_secs(60), hers).await;
    assert!(ended.unwrap().unwrap().is_err());

    let (_, body) = f.call(ROOT, "GET", "/queries?states=queued", None).await;
    let left = body["queries"].as_array().cloned().unwrap_or_default();
    assert_eq!(left.len(), 1, "{body}");
    assert_eq!(left[0]["queryId"], qid(2), "{body}");
    assert!(!his.is_finished());
    his.abort();
}
