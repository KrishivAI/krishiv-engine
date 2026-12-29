// SPDX-License-Identifier: Apache-2.0
//! `ListStreams` of `krishiv.admin.v1`: whose streams a caller sees, the filters, the pages, and
//! that a number the stream did not report is left out.
#![cfg(all(feature = "admin-api", feature = "session"))]
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use futures::future::BoxFuture;
use krishiv_server::admin_v1::{AdminConfig, SessionAdmin, router};
use krishiv_server::guard::{Caller, Guard, GuardRequest, Refusal};
use krishiv_session::auth::{Authenticated, Method, Role};
use krishiv_session::{
    DeliveryGuarantee, EngineRuntime, Principal, PrincipalKind, StreamInfo, StreamState,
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

struct Fixture {
    app: Router,
    rt: Arc<EngineRuntime>,
}

fn stream(id: &str, owner: &str, started_ms: i64, state: StreamState) -> StreamInfo {
    let owner = Principal::new(owner, PrincipalKind::User);
    let mut info = StreamInfo::new(id, &owner, started_ms, DeliveryGuarantee::ExactlyOnce);
    info.state = state;
    info
}

/// `st-1` of the viewer runs, `st-2` of ann failed, `st-3` of ann is starting.
fn fixture() -> Fixture {
    let rt = EngineRuntime::builder().build().unwrap();
    let app = router(
        Arc::new(SessionAdmin::new(Arc::clone(&rt))),
        Arc::new(Roles),
        AdminConfig {
            loopback: true,
            allowed_hosts: Vec::new(),
            idempotency_ttl: Duration::from_secs(60),
        },
    );
    let mut failed = stream("st-2", "ann", 2_000, StreamState::Failed);
    failed.error = Some("the source is gone".to_owned());
    rt.streams()
        .upsert(stream("st-3", "ann", 3_000, StreamState::Starting));
    rt.streams().upsert(failed);
    rt.streams()
        .upsert(stream("st-1", "viewer", 1_000, StreamState::Running));
    Fixture { app, rt }
}

impl Fixture {
    async fn get(&self, role: &str, query: &str) -> (StatusCode, Value) {
        let req = Request::builder()
            .uri(format!("/api/admin/v1/streams{query}"))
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

    async fn list(&self, role: &str, query: &str) -> Value {
        let (status, body) = self.get(role, query).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body
    }

    async fn ids(&self, role: &str, query: &str) -> Vec<String> {
        ids(&self.list(role, query).await)
    }
}

/// The ids of an answer; an empty list may be left out of the JSON.
fn ids(body: &Value) -> Vec<String> {
    body["streams"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|s| s["streamId"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn a_caller_sees_its_own_streams_and_monitor_sees_all_oldest_first() {
    let f = fixture();
    assert_eq!(f.ids("viewer", "").await, ["st-1"]);
    assert_eq!(f.ids("operator", "").await, ["st-1", "st-2", "st-3"]);
}

#[tokio::test]
async fn a_stream_of_someone_else_looks_like_one_that_does_not_exist() {
    let f = fixture();
    assert_eq!(f.ids("operator", "?streamId=st-2").await, ["st-2"]);
    let hidden = f.list("viewer", "?streamId=st-2").await;
    let unknown = f.list("viewer", "?streamId=st-9").await;
    assert!(ids(&unknown).is_empty(), "{unknown}");
    assert_eq!(hidden, unknown);
}

#[tokio::test]
async fn live_only_keeps_the_starting_and_running_streams() {
    let f = fixture();
    assert_eq!(f.ids("operator", "?liveOnly=true").await, ["st-1", "st-3"]);
    let body = f.list("operator", "").await;
    let failed = &body["streams"][1];
    assert_ne!(failed["live"], true, "{body}");
    assert_eq!(failed["state"], "failed", "{body}");
    assert_eq!(failed["error"], "the source is gone", "{body}");
    assert_eq!(body["streams"][0]["live"], true, "{body}");
}

#[tokio::test]
async fn a_number_the_stream_did_not_report_is_left_out_and_a_zero_is_kept() {
    let f = fixture();
    let fields = [
        "sourceLag",
        "watermarkLagMs",
        "inputRowsPerSec",
        "epochLatencyMs",
        "checkpointDurationMs",
        "checkpointSizeBytes",
        "checkpointAlignmentMs",
        "backpressureRatio",
        "stateSizeBytes",
        "lastProgress",
        "lastCheckpoint",
    ];
    let body = f.list("viewer", "").await;
    for field in fields {
        assert!(body["streams"][0][field].is_null(), "{field}: {body}");
    }
    let mut info = stream("st-1", "viewer", 1_000, StreamState::Running);
    info.source_lag = Some(0);
    info.backpressure_ratio = Some(0.5);
    info.last_checkpoint_ms = Some(4_000);
    f.rt.streams().upsert(info);
    let body = f.list("viewer", "").await;
    let s = &body["streams"][0];
    assert_eq!(s["sourceLag"], "0", "{body}");
    assert_eq!(s["backpressureRatio"], 0.5, "{body}");
    assert_eq!(s["lastCheckpoint"], "1970-01-01T00:00:04Z", "{body}");
    assert_eq!(s["deliveryGuarantee"], "exactly_once", "{body}");
}

#[tokio::test]
async fn pages_walk_the_streams_once_and_a_token_is_bound_to_its_filter() {
    let f = fixture();
    let first = f.list("operator", "?pageSize=2").await;
    assert_eq!(ids(&first), ["st-1", "st-2"]);
    let token = first["nextPageToken"].as_str().unwrap();
    let next = f
        .ids("operator", &format!("?pageSize=2&pageToken={token}"))
        .await;
    assert_eq!(next, ["st-3"]);
    let (status, body) = f
        .get("operator", &format!("?liveOnly=true&pageToken={token}"))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
}
