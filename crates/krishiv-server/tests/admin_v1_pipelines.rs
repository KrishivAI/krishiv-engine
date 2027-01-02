// SPDX-License-Identifier: Apache-2.0
//! The pipeline calls of `krishiv.admin.v1` over REST: who sees a pipeline, what the lifecycle
//! calls change, and what a run records.
#![cfg(all(feature = "admin-api", feature = "session"))]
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
use krishiv_common::error::{KrishivComputeAccessCheckUnavailable, KrishivComputeRunRequired};
use krishiv_server::admin_v1::{AdminConfig, SessionAdmin, router};
use krishiv_server::guard::{Caller, Guard, GuardRequest, Refusal};
use krishiv_session::auth::{Authenticated, Method, Role};
use krishiv_session::events::{AuditEventKind, EngineEvent, EventSink};
use krishiv_session::pipelines::{
    Definition, DeployRequest, MemberKind, MemberSpec, PipelineGraph, PipelineKey, RunRequest,
    RunTrigger, RunWriter, Surface,
};
use krishiv_session::{EngineRuntime, Principal, PrincipalKind, Session};
use serde_json::Value;
use tower::ServiceExt;

/// A guard whose token is `<name>:<role>`; `anonymous` is a caller without an identity.
struct Roles;

impl Guard for Roles {
    fn check<'a>(&'a self, request: GuardRequest<'a>) -> BoxFuture<'a, Result<(), Refusal>> {
        Box::pin(async move { self.authenticate(request).await.map(|_| ()) })
    }

    fn authenticate<'a>(
        &'a self,
        request: GuardRequest<'a>,
    ) -> BoxFuture<'a, Result<Caller, Refusal>> {
        let token = request.token.unwrap_or("anonymous").to_owned();
        Box::pin(async move {
            let mut caller = Caller::anonymous();
            let Some((name, role)) = token.split_once(':') else {
                return Ok(caller);
            };
            let role = match role {
                "viewer" => Role::Viewer,
                "operator" => Role::Operator,
                _ => Role::Admin,
            };
            name.clone_into(&mut caller.principal);
            caller.role = Some(role.as_str().to_owned());
            "token".clone_into(&mut caller.method);
            caller.identity = Some(Arc::new(Authenticated::new(
                Principal::new(name, PrincipalKind::User),
                Some(role),
                Method::Token,
            )));
            Ok(caller)
        })
    }
}

/// Deploys a pipeline with the one dataset `dataset` and returns its id.
async fn deploy(owner: &Session, storage: &str, dataset: &str) -> String {
    let name = ["spark_catalog", "default", dataset].map(str::to_owned);
    let mut member = MemberSpec::new(name.to_vec(), MemberKind::MaterializedView);
    member.source = Some(Definition::Sql("SELECT k FROM src".to_owned()));
    let mut graph = PipelineGraph::default();
    graph.members.push(member);
    let key = PipelineKey::Storage(storage.to_owned());
    let plan = owner
        .pipelines()
        .deploy(DeployRequest::new(key, Surface::Sdp, graph))
        .await
        .unwrap();
    plan.pipeline_id.unwrap()
}

/// A server over a runtime in which `owner` deployed one pipeline.
struct Server {
    app: Router,
    id: String,
    owner: Session,
    dir: tempfile::TempDir,
}

impl Server {
    async fn new() -> Self {
        Self::with(|admin, _| admin).await
    }

    async fn with(
        configure: impl FnOnce(SessionAdmin, Arc<EngineRuntime>) -> SessionAdmin,
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap().to_owned();
        let runtime = EngineRuntime::builder().build().unwrap();
        let owner = Session::builder()
            .runtime(Arc::clone(&runtime))
            .config("spark.sql.warehouse.dir", format!("{path}/warehouse"))
            .principal(Principal::new("owner", PrincipalKind::User))
            .build()
            .unwrap();
        for sql in [
            "CREATE TABLE src (k INT, v STRING) USING parquet",
            "INSERT INTO src VALUES (1, 'a'), (2, 'b')",
        ] {
            owner.sql(sql).await.unwrap().collect().await.unwrap();
        }
        let id = deploy(&owner, &format!("file://{path}/pipeline"), "totals").await;
        let config = AdminConfig {
            loopback: true,
            allowed_hosts: Vec::new(),
            idempotency_ttl: Duration::from_secs(60),
        };
        let admin = configure(SessionAdmin::new(Arc::clone(&runtime)), runtime);
        Self {
            app: router(Arc::new(admin), Arc::new(Roles), config),
            id,
            owner,
            dir,
        }
    }

    async fn call(&self, who: &str, method: &str, path: &str, body: &str) -> (StatusCode, Value) {
        let request = Request::builder()
            .method(method)
            .uri(format!("/api/admin/v1{path}"))
            .header(header::HOST, "localhost:7700")
            .header(header::AUTHORIZATION, format!("Bearer {who}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_owned()))
            .unwrap();
        let response = self.app.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    async fn get(&self, who: &str, path: &str) -> (StatusCode, Value) {
        self.call(who, "GET", path, "").await
    }

    /// `POST /pipelines/{id}:{verb}`.
    async fn post(&self, who: &str, verb: &str, body: &str) -> (StatusCode, Value) {
        let path = format!("/pipelines/{}:{verb}", self.id);
        self.call(who, "POST", &path, body).await
    }

    /// The pipeline `id` is as `owner` deployed it.
    async fn is_unchanged(&self, id: &str) {
        let (status, body) = self.get(OWNER, &format!("/pipelines/{id}")).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["pipeline"]["owner"], "owner", "{body}");
        assert_eq!(body["pipeline"]["state"], "active", "{body}");
        assert_ne!(body["pipeline"]["awaitingOwner"], true, "{body}");
    }

    /// The run `run_id` once it has ended.
    async fn ended(&self, who: &str, run_id: &str) -> Value {
        let path = format!("/pipelines/{}/runs/{run_id}", self.id);
        for _ in 0..3000 {
            let (status, body) = self.get(who, &path).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            if !body["run"]["ended"].is_null() {
                return body["run"].clone();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the run did not end")
    }
}

const OWNER: &str = "owner:viewer";
const ADMIN: &str = "root:admin";
const OTHER: &str = "other:viewer";
const HEIR: &str = "heir:viewer";
const TO_HEIR: &str = r#"{"ownerKind": "user", "ownerName": "heir"}"#;

#[tokio::test]
async fn the_owner_and_an_admin_see_a_pipeline() {
    let server = Server::new().await;
    for who in [OWNER, ADMIN] {
        let (status, body) = server.get(who, "/pipelines").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let listed = body["pipelines"].as_array().unwrap();
        assert_eq!(listed.len(), 1, "{who}: {body}");
        assert_eq!(listed[0]["pipelineId"], server.id.as_str());

        let (status, body) = server.get(who, &format!("/pipelines/{}", server.id)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["pipeline"]["owner"], "owner");
        assert_eq!(body["pipeline"]["state"], "active");
        assert_eq!(body["pipeline"]["memberCount"], 1);
    }
}

/// A caller who may not see the pipeline is told what they are told of one that does not exist.
#[tokio::test]
async fn a_hidden_pipeline_is_not_found() {
    let server = Server::new().await;
    let (status, body) = server.get(OTHER, "/pipelines").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body["pipelines"].as_array().is_none_or(Vec::is_empty));

    let missing = "00000000-0000-0000-0000-000000000000";
    for (method, suffix) in [
        ("GET", ""),
        ("GET", "/runs"),
        ("GET", "/runs/r-1"),
        ("GET", "/runs/-?writerRequestId=req-1"),
        ("GET", "/roots"),
        ("POST", ":run"),
        ("POST", ":stop"),
        ("POST", ":pause"),
        ("POST", ":resume"),
        ("POST", ":refresh"),
        ("POST", ":transfer"),
    ] {
        let body = match (method, suffix) {
            ("GET", _) => "",
            (_, ":transfer") => TO_HEIR,
            _ => "{}",
        };
        let mut answers = Vec::new();
        for id in [server.id.as_str(), missing] {
            let path = format!("/pipelines/{id}{suffix}");
            let (status, mut answer) = server.call(OTHER, method, &path, body).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{method} {suffix}: {answer}");
            // Every call has its own request id; everything else must be the same.
            let request_id = answer["error"]["requestId"].take();
            assert!(request_id.is_string(), "{method} {suffix}: {answer}");
            let answer = answer.to_string();
            assert!(answer.contains("KRISHIV_PIPELINE_NOT_FOUND"), "{answer}");
            answers.push(answer.replace(id, "<id>"));
        }
        assert_eq!(answers[0], answers[1], "{method} {suffix}");
    }
    // Nothing the refused calls asked for happened.
    let (_, body) = server
        .get(OWNER, &format!("/pipelines/{}", server.id))
        .await;
    assert_eq!(body["pipeline"]["state"], "active");
}

#[tokio::test]
async fn a_pipeline_without_streaming_flows_has_no_checkpoint_roots() {
    let server = Server::new().await;
    for who in [OWNER, ADMIN] {
        let (status, body) = server
            .get(who, &format!("/pipelines/{}/roots", server.id))
            .await;
        assert_eq!(status, StatusCode::OK, "{who}: {body}");
        assert!(body["roots"].as_array().is_none_or(Vec::is_empty), "{body}");
    }
}

/// The lifecycle calls share one path, told apart by their verb; any other verb is no route.
#[tokio::test]
async fn an_unknown_verb_is_no_route_and_changes_nothing() {
    let server = Server::new().await;
    for verb in ["", ":", ":start", ":run:"] {
        let path = format!("/pipelines/{}{verb}", server.id);
        let (status, body) = server.call(OWNER, "POST", &path, "{}").await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{verb}: {body}");
        assert!(body.to_string().contains("no such route"), "{verb}: {body}");
    }
    let (_, body) = server
        .get(OWNER, &format!("/pipelines/{}", server.id))
        .await;
    assert_eq!(body["pipeline"]["state"], "active");
    let (_, runs) = server
        .get(OWNER, &format!("/pipelines/{}/runs", server.id))
        .await;
    assert!(runs["runs"].as_array().is_none_or(Vec::is_empty), "{runs}");
}

#[tokio::test]
async fn a_run_is_recorded_with_who_started_it() {
    let server = Server::new().await;
    for (who, trigger, by) in [(OWNER, "manual", "owner"), (ADMIN, "admin", "root")] {
        let (status, body) = server.post(who, "run", "{}").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let run_id = body["runId"].as_str().unwrap().to_owned();
        let run = server.ended(who, &run_id).await;
        assert_eq!(run["trigger"], trigger, "{run}");
        assert_eq!(run["triggeredBy"], by, "{run}");
        assert_eq!(run["runAs"], "owner", "{run}");

        let path = format!("/pipelines/{}/runs", server.id);
        let (status, body) = server.get(who, &path).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["runs"][0]["runId"], run_id.as_str(), "{body}");
    }
    let (status, body) = server
        .get(OWNER, &format!("/pipelines/{}/runs/none", server.id))
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
}

/// A run started for a writer is found by its id and by the writer's request id, with the same answer; a caller learns
/// "not known" as an error, never as an empty run.
#[tokio::test]
async fn a_run_is_found_by_its_writers_request() {
    let server = Server::new().await;
    let mut request = RunRequest::new(PipelineKey::Id(server.id.clone()), RunTrigger::Manual);
    let (scope, by) = (Some(server.id.clone()), Some("req-1".to_owned()));
    request.writer = RunWriter::from_parts(Some(7), scope, by).unwrap();
    // The dataset is no table of a declared catalog, so the run fails; its record is what this test reads.
    let pipelines = server.owner.pipelines();
    let error = pipelines.run(request, &mut |_| {}).await.unwrap_err();
    assert_eq!(error.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");

    let runs = format!("/pipelines/{}/runs", server.id);
    let (_, listed) = server.get(OWNER, &runs).await;
    assert_eq!(listed["runs"].as_array().unwrap().len(), 1, "{listed}");
    let run_id = listed["runs"][0]["runId"].as_str().unwrap().to_owned();
    let mut answers = Vec::new();
    for path in [
        format!("{runs}/{run_id}"),
        format!("{runs}/-?writerRequestId=req-1"),
        format!("{runs}/-?writer_request_id=req-1"),
    ] {
        let (status, body) = server.get(OWNER, &path).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
        answers.push(body);
    }
    let body = &answers[0];
    assert_eq!(body["run"]["runId"], run_id.as_str(), "{body}");
    assert_eq!(body["writer"]["scope"], server.id.as_str(), "{body}");
    assert_eq!(body["writer"]["requestId"], "req-1", "{body}");
    assert!(
        ["7", "\"7\""].contains(&body["writer"]["token"].to_string().as_str()),
        "{body}"
    );
    assert!(!body["instance"].as_str().unwrap().is_empty(), "{body}");
    // No streaming flow recorded its start, so nothing vouches for the token.
    assert_ne!(body["enforced"], true, "{body}");
    // It ended by itself, after the last of its work had stopped.
    assert_eq!(body["endedBy"], "run", "{body}");
    assert_eq!(body["atWork"], "no", "{body}");
    assert_eq!(answers[1], answers[0]);
    assert_eq!(answers[2], answers[0]);

    for (path, status) in [
        (
            format!("{runs}/-?writerRequestId=req-2"),
            StatusCode::NOT_FOUND,
        ),
        (format!("{runs}/-"), StatusCode::BAD_REQUEST),
        (
            format!("{runs}/{run_id}?writerRequestId=req-1"),
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let (got, body) = server.get(OWNER, &path).await;
        assert_eq!(got, status, "{path}: {body}");
        assert!(body["run"].is_null(), "{path}: {body}");
    }
    let (status, body) = server.post(OWNER, "run", "{}").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let run_id = body["runId"].as_str().unwrap();
    server.ended(OWNER, run_id).await;
    let (_, body) = server.get(OWNER, &format!("{runs}/{run_id}")).await;
    assert!(body["writer"].is_null(), "started for no writer: {body}");
}

#[tokio::test]
async fn a_selection_that_names_nothing_is_refused() {
    let server = Server::new().await;
    let (status, body) = server
        .post(OWNER, "run", r#"{"refresh": ["nothing"]}"#)
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let body = body.to_string();
    assert!(
        body.contains("KRISHIV_PIPELINE_SELECTION_INVALID"),
        "{body}"
    );
}

#[tokio::test]
async fn a_stopped_or_paused_pipeline_runs_again_after_resume() {
    let server = Server::new().await;
    for (verb, state) in [("stop", "stopped"), ("pause", "paused")] {
        let (status, body) = server.post(OWNER, verb, "{}").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["pipeline"]["state"], state, "{body}");

        let (status, body) = server.post(OWNER, "run", "{}").await;
        assert!(status.is_client_error(), "{status}: {body}");
        let refused = body.to_string();
        assert!(refused.contains("KRISHIV_PIPELINE_PAUSED"), "{refused}");

        let (status, body) = server.post(ADMIN, "resume", "{}").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["pipeline"]["state"], "active", "{body}");
        let (status, body) = server.post(OWNER, "run", "{}").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        server.ended(OWNER, body["runId"].as_str().unwrap()).await;
    }
}

/// A repeated call with the same `requestId` answers the first call's run and starts none.
#[tokio::test]
async fn a_repeated_run_call_starts_one_run() {
    let server = Server::new().await;
    let body = r#"{"requestId": "3f0c2a52-6a0e-4b0e-9a53-0d6d3c1f7a10"}"#;
    let (status, first) = server.post(OWNER, "run", body).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let (status, again) = server.post(OWNER, "run", body).await;
    assert_eq!(status, StatusCode::OK, "{again}");
    assert_eq!(first["runId"], again["runId"]);
    server.ended(OWNER, first["runId"].as_str().unwrap()).await;
    let (_, runs) = server
        .get(OWNER, &format!("/pipelines/{}/runs", server.id))
        .await;
    assert_eq!(runs["runs"].as_array().unwrap().len(), 1, "{runs}");
}

/// With the platform's session check set, a caller it refuses gets its error and changes nothing, and a caller
/// without an identity never gets a session.
#[tokio::test]
async fn a_caller_the_session_check_refuses_changes_nothing() {
    let server = Server::with(|admin, runtime| {
        admin
            .with_sessions(Arc::new(move |who: &Authenticated| {
                Session::builder()
                    .runtime(Arc::clone(&runtime))
                    .principal(who.principal.clone())
                    .build()
            }))
            .with_session_admission(Arc::new(|who, _| {
                let refusal = match who.principal.name.as_str() {
                    "root" => Some(
                        KrishivComputeRunRequired {
                            compute_id: "cmp-1".to_owned(),
                        }
                        .into(),
                    ),
                    "other" => Some(
                        KrishivComputeAccessCheckUnavailable {
                            compute_id: "cmp-1".to_owned(),
                        }
                        .into(),
                    ),
                    _ => None,
                };
                Box::pin(async move { refusal.map_or(Ok(None), Err) })
            }))
    })
    .await;
    for (who, status, class) in [
        (ADMIN, StatusCode::FORBIDDEN, "KRISHIV_COMPUTE_RUN_REQUIRED"),
        (
            "other:admin",
            StatusCode::SERVICE_UNAVAILABLE,
            "KRISHIV_COMPUTE_ACCESS_CHECK_UNAVAILABLE",
        ),
        (
            "anonymous",
            StatusCode::FORBIDDEN,
            "INSUFFICIENT_PERMISSIONS",
        ),
    ] {
        let (got, body) = server.post(who, "stop", "{}").await;
        assert_eq!(got, status, "{who}: {body}");
        assert!(body.to_string().contains(class), "{who}: {body}");
    }
    let path = format!("/pipelines/{}", server.id);
    let (status, body) = server.get(OWNER, &path).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["pipeline"]["state"], "active", "{body}");
}

/// The new owner decides whether the pipeline runs again: until they resume or run it nobody else can, not even
/// who gave it away or who owned it.
#[tokio::test]
async fn a_transferred_pipeline_waits_for_its_new_owner() {
    let server = Server::new().await;
    let (status, body) = server.post(ADMIN, "transfer", TO_HEIR).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["pipeline"]["pipelineId"], server.id.as_str(), "{body}");
    assert_eq!(body["pipeline"]["owner"], "heir", "{body}");
    assert_eq!(body["pipeline"]["awaitingOwner"], true, "{body}");
    assert_eq!(body["pipeline"]["state"], "stopped", "{body}");

    for verb in ["resume", "run"] {
        let (status, body) = server.post(ADMIN, verb, "{}").await;
        assert!(status.is_client_error(), "{verb} {status}: {body}");
        let refused = body.to_string();
        assert!(
            refused.contains("KRISHIV_PIPELINE_AWAITING_OWNER"),
            "{verb}: {refused}"
        );
        // It is no longer the former owner's to see.
        let (status, body) = server.post(OWNER, verb, "{}").await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{verb}: {body}");
    }

    let (status, body) = server.post(HEIR, "resume", "{}").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["pipeline"]["state"], "active", "{body}");
    assert_ne!(body["pipeline"]["awaitingOwner"], true, "{body}");
}

/// A first `run` by the new owner accepts the pipeline as `resume` does, and the run is theirs: it is recorded as
/// theirs and has their rights. A viewer may not write the pipeline's storage, so this one ends there.
#[tokio::test]
async fn a_run_by_the_new_owner_accepts_the_pipeline() {
    let server = Server::new().await;
    let (status, body) = server.post(ADMIN, "transfer", TO_HEIR).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = server.post(HEIR, "run", "{}").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let run = server.ended(HEIR, body["runId"].as_str().unwrap()).await;
    assert_eq!(run["trigger"], "manual", "{run}");
    assert_eq!(run["triggeredBy"], "heir", "{run}");
    assert_eq!(run["runAs"], "heir", "{run}");
    assert_eq!(run["status"], "failed", "{run}");
    assert_eq!(
        run["errorClass"], "KRISHIV_PIPELINE_STORAGE_ACCESS_DENIED",
        "{run}"
    );
    let (status, body) = server.get(HEIR, &format!("/pipelines/{}", server.id)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["pipeline"]["state"], "active", "{body}");
    assert_ne!(body["pipeline"]["awaitingOwner"], true, "{body}");
}

/// The owner sees the pipeline, so they are told which right is missing; nothing changes.
#[tokio::test]
async fn an_owner_without_manage_cannot_transfer() {
    let server = Server::new().await;
    let (status, body) = server.post(OWNER, "transfer", TO_HEIR).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let refused = body.to_string();
    assert!(
        refused.contains("KRISHIV_INSUFFICIENT_PERMISSIONS"),
        "{refused}"
    );
    server.is_unchanged(&server.id).await;
}

/// The administrator is told that an id is unknown, and a transfer that does not say to whom is refused.
#[tokio::test]
async fn a_transfer_names_a_pipeline_and_a_principal() {
    let server = Server::new().await;
    let missing = "/pipelines/00000000-0000-0000-0000-000000000000:transfer";
    let (status, body) = server.call(ADMIN, "POST", missing, TO_HEIR).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let text = body.to_string();
    assert!(text.contains("KRISHIV_PIPELINE_NOT_FOUND"), "{text}");

    for bad in [
        "{}",
        r#"{"ownerName": "heir"}"#,
        r#"{"ownerKind": "group", "ownerName": "heir"}"#,
        r#"{"ownerKind": "user"}"#,
        r#"{"ownerKind": "user", "ownerName": " heir"}"#,
        r#"{"ownerKind": "user", "ownerName": "he\u0007ir"}"#,
        // The name a caller without an identity runs under.
        r#"{"ownerKind": "user", "ownerName": "\u0000anonymous"}"#,
    ] {
        let (status, body) = server.post(ADMIN, "transfer", bad).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}: {body}");
    }
    server.is_unchanged(&server.id).await;
}

/// Two storages with the same last folder give two pipelines of one display name. The id says which one moves.
#[tokio::test]
async fn a_transfer_moves_only_the_pipeline_of_its_id() {
    let server = Server::new().await;
    let path = server.dir.path().to_str().unwrap();
    let storage = format!("file://{path}/other/pipeline");
    let second = deploy(&server.owner, &storage, "other_totals").await;
    assert_ne!(second, server.id);

    let to_second = format!("/pipelines/{second}:transfer");
    let (status, body) = server.call(ADMIN, "POST", &to_second, TO_HEIR).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["pipeline"]["pipelineId"], second.as_str(), "{body}");
    server.is_unchanged(&server.id).await;

    // The other way round too, so that neither the first nor the last deployed one is what a name would find.
    let (status, body) = server.post(ADMIN, "transfer", TO_HEIR).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["pipeline"]["pipelineId"], server.id.as_str(), "{body}");
}

/// A transfer to the owner a pipeline has stops nothing, and a retry with the same `requestId` does not take back
/// the new owner's `resume`.
#[tokio::test]
async fn a_repeated_transfer_changes_nothing() {
    let server = Server::new().await;
    let same = r#"{"ownerKind": "user", "ownerName": "owner"}"#;
    let (status, body) = server.post(ADMIN, "transfer", same).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    server.is_unchanged(&server.id).await;

    let body = r#"{"ownerKind": "user", "ownerName": "heir",
                   "requestId": "8a4b7a0e-54a5-4a83-9a0e-1f0d6f3f9b11"}"#;
    let (status, first) = server.post(ADMIN, "transfer", body).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let (status, resumed) = server.post(HEIR, "resume", "{}").await;
    assert_eq!(status, StatusCode::OK, "{resumed}");
    let (status, again) = server.post(ADMIN, "transfer", body).await;
    assert_eq!(status, StatusCode::OK, "{again}");
    // The first answer, stopped and waiting. A second transfer would answer with the resumed pipeline.
    assert_eq!(first["pipeline"]["state"], "stopped", "{first}");
    assert_eq!(first["pipeline"]["awaitingOwner"], true, "{first}");
    assert_eq!(again["pipeline"], first["pipeline"]);
    let (_, now) = server.get(HEIR, &format!("/pipelines/{}", server.id)).await;
    assert_eq!(now["pipeline"]["state"], "active", "{now}");
}

/// Keeps the admin operations of the runtime's audit events: who, what, on what and how it ended.
#[derive(Default)]
struct Operations(Mutex<Vec<[String; 4]>>);

impl EventSink for Operations {
    fn name(&self) -> &str {
        "operations"
    }

    fn deliver(&self, batch: &[Arc<EngineEvent>]) {
        for event in batch {
            if let EngineEvent::Audit(audit) = &**event
                && let AuditEventKind::AdminOperation {
                    principal,
                    operation,
                    target,
                    outcome,
                } = &audit.kind
            {
                let target = target.clone().unwrap_or_default();
                self.0.lock().unwrap().push([
                    principal.clone(),
                    operation.clone(),
                    target,
                    outcome.clone(),
                ]);
            }
        }
    }
}

/// A transfer refused before it reaches the pipeline, for its owner name or by the session check, leaves an audit
/// event as one that went through does.
#[tokio::test]
async fn every_transfer_is_an_audit_event() {
    let operations = Arc::new(Operations::default());
    let sink = Arc::clone(&operations) as Arc<dyn EventSink>;
    let server = Server::with(|admin, runtime| {
        runtime.events().register(sink);
        admin
            .with_sessions(Arc::new(move |who: &Authenticated| {
                Session::builder()
                    .runtime(Arc::clone(&runtime))
                    .principal(who.principal.clone())
                    .build()
            }))
            .with_session_admission(Arc::new(|who, _| {
                let refusal = (who.principal.name == "other").then(|| {
                    KrishivComputeRunRequired {
                        compute_id: "cmp-1".to_owned(),
                    }
                    .into()
                });
                Box::pin(async move { refusal.map_or(Ok(None), Err) })
            }))
    })
    .await;
    let nobody = r#"{"ownerKind": "user", "ownerName": "\u0000anonymous"}"#;
    for (who, body, expected) in [
        (ADMIN, nobody, StatusCode::BAD_REQUEST),
        ("other:admin", TO_HEIR, StatusCode::FORBIDDEN),
        (ADMIN, TO_HEIR, StatusCode::OK),
    ] {
        let (status, body) = server.post(who, "transfer", body).await;
        assert_eq!(status, expected, "{who}: {body}");
    }

    let seen = || operations.0.lock().unwrap().clone();
    let until = std::time::Instant::now() + Duration::from_secs(20);
    while seen().len() < 3 && std::time::Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let id = server.id.as_str();
    let moved = format!("{id} to user heir");
    let expected = [
        ["root", "TransferPipeline", id, "failed"],
        ["other", "TransferPipeline", id, "failed"],
        ["root", "TransferPipeline", moved.as_str(), "allowed"],
    ];
    assert_eq!(seen(), expected.map(|event| event.map(str::to_owned)));
}
