// SPDX-License-Identifier: Apache-2.0
//! `CheckStatement` (ADR 0077) over REST and gRPC: who may call it, the answer's form, and that neither a
//! refusal nor the audit record says anything about the statement.
#![cfg(all(feature = "admin-api", feature = "session"))]
#![recursion_limit = "256"]
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::fmt::Write as _;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use futures::future::BoxFuture;
use krishiv_server::admin_v1::{
    AdminConfig, CheckStatementRequest, CheckStatementResponse, SessionAdmin, router,
};
use krishiv_server::guard::{Caller, Guard, GuardRequest, Refusal};
use krishiv_session::auth::{AuthConfig, Authenticated, Method, Role, ServerAuth};
use krishiv_session::{EngineRuntime, Principal, PrincipalKind, Session};
use serde_json::{Value, json};
use tower::ServiceExt;

/// `Authorization: Bearer <name>:<role>:<kind>` is that caller; the kind `agent` is a service that `proxy` acts as.
struct Callers;

impl Guard for Callers {
    fn check<'a>(&'a self, _: GuardRequest<'a>) -> BoxFuture<'a, Result<(), Refusal>> {
        Box::pin(async { Ok(()) })
    }

    fn authenticate<'a>(&'a self, r: GuardRequest<'a>) -> BoxFuture<'a, Result<Caller, Refusal>> {
        let parts: Vec<String> = r.token.unwrap().split(':').map(str::to_owned).collect();
        Box::pin(async move {
            let role = match parts[1].as_str() {
                "viewer" => Role::Viewer,
                "operator" => Role::Operator,
                _ => Role::Admin,
            };
            let principal = match parts[2].as_str() {
                "user" => Principal::new(&parts[0], PrincipalKind::User),
                "agent" => {
                    Principal::new(&parts[0], PrincipalKind::Service).with_delegator("proxy")
                }
                _ => Principal::new(&parts[0], PrincipalKind::Service),
            };
            let mut caller = Caller::anonymous();
            parts[0].clone_into(&mut caller.principal);
            caller.role = Some(role.as_str().to_owned());
            caller.method = "token".to_owned();
            caller.identity = Some(Arc::new(Authenticated::new(
                principal,
                Some(role),
                Method::Token,
            )));
            Ok(caller)
        })
    }
}

async fn app(checks: bool) -> Router {
    records();
    let runtime = EngineRuntime::builder().build().unwrap();
    let base = Session::builder()
        .runtime(Arc::clone(&runtime))
        .build()
        .unwrap();
    for sql in ["CREATE TABLE t (a INT)", "CREATE VIEW v AS SELECT a FROM t"] {
        base.sql(sql).await.unwrap();
    }
    let auth = ServerAuth::new(
        &AuthConfig::from_settings([
            (
                "krishiv.auth.principals.checker.privileges",
                "check-statement",
            ),
            (
                "krishiv.auth.principals.auditor.privileges",
                "check-statement",
            ),
            ("krishiv.auth.principals.late.privileges", "check-statement"),
            ("krishiv.auth.principals.late.expires", "2020-01-01"),
            ("krishiv.auth.principals.proxy.privileges", "impersonate"),
        ])
        .unwrap(),
    )
    .unwrap();
    let mut admin = SessionAdmin::new(runtime);
    if checks {
        admin = admin.with_statement_checks(base, Arc::new(auth));
    }
    router(
        Arc::new(admin),
        Arc::new(Callers),
        AdminConfig {
            loopback: true,
            allowed_hosts: Vec::new(),
            idempotency_ttl: Duration::from_secs(60),
        },
    )
}

async fn check(app: &Router, who: &str, sql: &str) -> (StatusCode, Value) {
    let body = json!({"sql": sql, "catalog": "spark_catalog", "namespace": "default"});
    let request = Request::builder()
        .method("POST")
        .uri("/api/admin/v1/statements:check")
        .header(header::HOST, "localhost:7700")
        .header(header::AUTHORIZATION, format!("Bearer {who}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap();
    let body = serde_json::from_slice(&bytes)
        .unwrap_or_else(|e| panic!("{status}: not JSON ({e}): {bytes:?}"));
    (status, body)
}

#[tokio::test]
async fn the_answer_over_rest() {
    let app = app(true).await;
    let (status, body) = check(&app, "checker:viewer:service", "SELECT a FROM v").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["complete"], true, "{body}");
    assert_eq!(body["statementSha256"].as_str().unwrap().len(), 64);
    assert_eq!(body["context"]["catalog"], "spark_catalog");
    assert_eq!(body["context"]["namespace"], "default");
    assert!(body["context"]["sparkProfile"].is_string(), "{body}");
    let objects = body["objects"].as_array().unwrap();
    assert_eq!(objects.len(), 2, "{body}");
    let table = objects.iter().find(|o| o["kind"] == "table").unwrap();
    assert_eq!(table["name"], json!(["spark_catalog", "default", "t"]));
    assert_eq!(table["privilege"], "SELECT");
    assert_eq!(table["access"], "read");
    assert_eq!(
        table["via"],
        json!([{"parts": ["spark_catalog", "default", "v"]}])
    );
}

/// Only the principal privilege opens the call. A refused caller gets one answer whatever it sent, so a
/// parse error tells it nothing.
#[tokio::test]
async fn a_role_does_not_open_it() {
    let app = app(true).await;
    for who in [
        "vera:viewer:user",
        "olga:operator:user",
        "root:admin:user",
        "root:admin:service",
        // The right name on a person's token, and the right service with somebody else acting as it.
        "checker:admin:user",
        "checker:admin:agent",
        "late:admin:service",
        "proxy:admin:service",
    ] {
        let mut answers = Vec::new();
        for sql in ["SELECT a FROM t", "SELECT * FROM not_there", "SELEC", ""] {
            let (status, mut body) = check(&app, who, sql).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{who}: {sql}: {body}");
            let text = body.to_string();
            assert!(
                !text.contains("not_there") && !text.contains("SELEC"),
                "{text}"
            );
            strip_request_id(&mut body);
            answers.push(body);
        }
        answers.dedup();
        assert_eq!(answers.len(), 1, "{who}: {answers:?}");
    }
}

fn strip_request_id(v: &mut Value) {
    match v {
        Value::Object(m) => {
            m.retain(|k, _| !k.to_lowercase().contains("requestid"));
            m.values_mut().for_each(strip_request_id);
        }
        Value::Array(a) => a.iter_mut().for_each(strip_request_id),
        _ => {}
    }
}

#[tokio::test]
async fn a_server_without_authentication_refuses_it() {
    let app = app(false).await;
    let (status, body) = check(&app, "checker:admin:service", "SELECT 1").await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
}

#[tokio::test]
async fn a_statement_that_cannot_run_answers_the_error_of_its_run() {
    let app = app(true).await;
    for (sql, class) in [
        ("SELEC", "PARSE_SYNTAX_ERROR"),
        ("SELECT * FROM not_there", "TABLE_OR_VIEW_NOT_FOUND"),
    ] {
        let (status, body) = check(&app, "checker:viewer:service", sql).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(body.to_string().contains(class), "{sql}: {body}");
    }
    let (status, body) = check(&app, "checker:viewer:service", " ").await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
}

#[tokio::test]
async fn the_answer_over_grpc() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = app(true).await;
    let server = tokio::spawn(async move { axum::serve(listener, app).await });
    let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut grpc = tonic::client::Grpc::new(channel);
    let mut answers = Vec::new();
    for who in ["checker:viewer:service", "root:admin:user"] {
        let mut request = tonic::Request::new(CheckStatementRequest {
            sql: "INSERT INTO t VALUES (1)".to_owned(),
            catalog: "spark_catalog".to_owned(),
            namespace: "default".to_owned(),
            ..CheckStatementRequest::default()
        });
        request
            .metadata_mut()
            .insert("authorization", format!("Bearer {who}").parse().unwrap());
        grpc.ready().await.unwrap();
        let answer: Result<tonic::Response<CheckStatementResponse>, tonic::Status> = grpc
            .unary(
                request,
                "/krishiv.admin.v1.AdminService/CheckStatement"
                    .parse()
                    .unwrap(),
                tonic_prost::ProstCodec::default(),
            )
            .await;
        answers.push(answer);
    }
    server.abort();
    let refused = answers.pop().unwrap().unwrap_err();
    assert_eq!(refused.code(), tonic::Code::PermissionDenied);
    let answer = answers.pop().unwrap().unwrap().into_inner();
    assert!(answer.complete, "{answer:?}");
    assert_eq!(answer.objects.len(), 1, "{answer:?}");
    assert_eq!(answer.objects[0].privilege, "MODIFY");
    assert_eq!(answer.objects[0].access, "write");
}

/// Every event and span of the process as `field=value` text, one entry each.
#[derive(Clone, Default)]
struct Records(Arc<Mutex<Vec<String>>>);

struct Fields(String);

impl tracing::field::Visit for Fields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        let _ = write!(self.0, "{}={value:?} ", field.name());
    }
}

impl tracing::Subscriber for Records {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, a: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        let mut f = Fields(String::new());
        a.record(&mut f);
        self.0.lock().unwrap().push(f.0);
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, r: &tracing::span::Record<'_>) {
        let mut f = Fields(String::new());
        r.record(&mut f);
        self.0.lock().unwrap().push(f.0);
    }
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, e: &tracing::Event<'_>) {
        let mut f = Fields(String::new());
        e.record(&mut f);
        self.0.lock().unwrap().push(f.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// One global subscriber, so a callsite first hit by a parallel test is never cached as off.
fn records() -> &'static Records {
    static RECORDS: OnceLock<Records> = OnceLock::new();
    RECORDS.get_or_init(|| {
        let r = Records::default();
        let _ = tracing::subscriber::set_global_default(r.clone());
        r
    })
}

/// A call is on record by the hash of its statement; the text, which may hold a secret, is not.
#[tokio::test]
async fn the_record_has_the_hash_and_not_the_statement() {
    let records = records();
    let app = app(true).await;
    for sql in [
        "SELECT a, 'hunter2' FROM t",
        "SELEC 'hunter2'",
        "SELECT * FROM t WHERE nope = 'hunter2'",
    ] {
        check(&app, "auditor:viewer:service", sql).await;
    }
    check(&app, "outsider:admin:user", "SELECT 'hunter2'").await;
    let all = records.0.lock().unwrap().clone();
    let with = |who: &str, message: &str| -> Vec<&String> {
        all.iter()
            .filter(|r| r.contains(who) && r.contains(message))
            .collect()
    };
    assert!(!all.iter().any(|r| r.contains("hunter2")), "{all:#?}");
    let checked = with("principal=auditor", "statement checked");
    assert_eq!(checked.len(), 3, "{checked:#?}");
    assert!(checked[0].contains("objects=1") && checked[0].contains("result=\"ok\""));
    assert!(checked[1].contains("PARSE_SYNTAX_ERROR"), "{checked:#?}");
    for r in checked {
        assert!(r.contains("statement_sha256="), "{r}");
    }
    assert_eq!(with("principal=outsider", "access denied").len(), 1);
    assert!(with("principal=outsider", "statement checked").is_empty());
}
