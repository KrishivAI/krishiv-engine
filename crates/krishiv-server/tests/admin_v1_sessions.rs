// SPDX-License-Identifier: Apache-2.0
//! The session and query RPCs of `krishiv.admin.v1` over a real engine runtime (design P3-T066
//! section 4): a role-aware guard, queries held in the admission queue, and the REST transport.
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
use axum::extract::ConnectInfo;
use axum::http::{Request, StatusCode, header};
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_server::admin_v1::{AdminConfig, SessionAdmin, router};
use krishiv_server::guard::{Access, Caller, Guard, GuardRequest, PeerAddr, Refusal};
use krishiv_server::session_guard::SessionGuard;
use krishiv_session::auth::{AuthFailure, Authenticated, Authenticator, Credentials, Method, Role};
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

/// The same tokens, as the authenticator behind a real [`SessionGuard`].
impl Authenticator for Roles {
    fn authenticate<'a>(
        &'a self,
        c: &'a Credentials<'a>,
    ) -> BoxFuture<'a, Result<Authenticated, AuthFailure>> {
        let (name, role) = c.bearer.unwrap().split_once(':').unwrap();
        let role = Role::parse(role).unwrap();
        Box::pin(std::future::ready(Ok(Authenticated::new(
            Principal::new(name, PrincipalKind::User),
            Some(role),
            Method::Token,
        ))))
    }
}

struct Fixture {
    app: Router,
    gate: Arc<Never>,
    rt: Arc<EngineRuntime>,
}

fn fixture() -> Fixture {
    fixture_with(Arc::new(Roles))
}

fn fixture_on(rt: Arc<EngineRuntime>) -> Fixture {
    fixture_full(rt, Arc::new(Roles))
}

fn fixture_with(guard: Arc<dyn Guard>) -> Fixture {
    fixture_full(EngineRuntime::builder().build().unwrap(), guard)
}

fn fixture_full(rt: Arc<EngineRuntime>, guard: Arc<dyn Guard>) -> Fixture {
    let gate = Arc::new(Never::default());
    let app = router(
        Arc::new(SessionAdmin::new(Arc::clone(&rt))),
        guard,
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

    /// `system.queries.cancel_reason` of query `id`, read by a session of its own.
    async fn cancel_reason(&self, id: u8) -> String {
        use arrow_array::cast::AsArray;
        let s = Session::builder()
            .runtime(Arc::clone(&self.rt))
            .build()
            .unwrap();
        let batches = s
            .sql(&format!(
                "select cancel_reason from system.queries where query_id = '{}'",
                qid(id)
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        batches[0].column(0).as_string::<i32>().value(0).to_owned()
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
            .extension(ConnectInfo(PeerAddr::new(([127, 0, 0, 1], 9).into())))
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

fn ids(v: &Value, field: &str, key: &str) -> Vec<String> {
    let mut out: Vec<String> = v[field]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|r| r[key].as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    out.sort();
    out
}

#[tokio::test]
async fn a_viewer_lists_only_its_own_queries_and_an_operator_lists_all() {
    let f = fixture();
    let (a, b) = (f.session("alice"), f.session("bob"));
    let _ta = f.start(&a, 1, &[]);
    let _tb = f.start(&b, 2, &[]);
    f.gate.queued(2).await;

    let (status, body) = f.call("alice:viewer", "GET", "/queries", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(ids(&body, "queries", "queryId"), [qid(1)]);

    let (_, body) = f.call("carol:operator", "GET", "/queries", None).await;
    assert_eq!(ids(&body, "queries", "queryId"), [qid(1), qid(2)]);

    // The `states` query parameter filters; a finished-only filter finds nothing running.
    let (status, body) = f
        .call("carol:operator", "GET", "/queries?states=finished", None)
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(ids(&body, "queries", "queryId").is_empty());

    let (_, body) = f.call("alice:viewer", "GET", "/sessions", None).await;
    assert_eq!(ids(&body, "sessions", "principal"), ["alice"]);
    let (_, body) = f.call("carol:admin", "GET", "/sessions", None).await;
    assert_eq!(ids(&body, "sessions", "principal"), ["alice", "bob"]);
}

/// On a compute the platform runs, an operator or admin of the install who may not run on this
/// compute sees and ends its own work only.
#[tokio::test]
async fn an_operator_without_the_compute_sees_and_ends_only_its_own_queries() {
    let guard = SessionGuard::new(Arc::new(Roles)).with_compute_check(Arc::new(|caller| {
        let member = caller.principal.name == "carol";
        Box::pin(std::future::ready(if member {
            Ok(())
        } else {
            Err(Refusal::Denied)
        }))
    }));
    let f = fixture_with(Arc::new(guard));
    let (a, b) = (f.session("alice"), f.session("bob"));
    let _ta = f.start(&a, 1, &[]);
    let tb = f.start(&b, 2, &[]);
    f.gate.queued(2).await;

    for who in ["alice:operator", "alice:admin"] {
        let (status, body) = f.call(who, "GET", "/queries", None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(ids(&body, "queries", "queryId"), [qid(1)], "{who}");
        let (_, body) = f.call(who, "GET", "/sessions", None).await;
        assert_eq!(ids(&body, "sessions", "principal"), ["alice"], "{who}");
        let cancel = format!("/queries/{}:cancel", qid(2));
        let (status, _) = f.call(who, "POST", &cancel, Some("{}")).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{who}");
    }
    assert!(!tb.is_finished(), "bob's query is still queued");

    // The same role with the compute sees every query.
    let (_, body) = f.call("carol:operator", "GET", "/queries", None).await;
    assert_eq!(ids(&body, "queries", "queryId"), [qid(1), qid(2)]);
}

#[tokio::test]
async fn a_viewer_cannot_cancel_another_principals_query_and_cannot_tell_it_exists() {
    let f = fixture();
    let (a, b) = (f.session("alice"), f.session("bob"));
    let _ta = f.start(&a, 1, &[]);
    let tb = f.start(&b, 2, &[]);
    f.gate.queued(2).await;

    let (status, other) = f
        .call(
            "alice:viewer",
            "POST",
            &format!("/queries/{}:cancel", qid(2)),
            Some("{}"),
        )
        .await;
    let (status_missing, missing) = f
        .call(
            "alice:viewer",
            "POST",
            &format!("/queries/{}:cancel", qid(99)),
            Some("{}"),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(status, status_missing);
    assert_eq!(other["error"]["errorClass"], missing["error"]["errorClass"]);
    assert_eq!(
        other["error"]["errorClass"],
        "INVALID_HANDLE.OPERATION_NOT_FOUND"
    );
    assert!(!tb.is_finished(), "bob's query is still queued");

    // An operator ends it, and the reason says someone else acted.
    let (status, body) = f
        .call(
            "carol:operator",
            "POST",
            &format!("/queries/{}:cancel", qid(2)),
            Some("{}"),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(tb.await.unwrap().is_err());
    assert_eq!(f.cancel_reason(2).await, "admin");
}

#[tokio::test]
async fn an_own_cancel_records_user() {
    let f = fixture();
    let a = f.session("alice");
    let ta = f.start(&a, 1, &[]);
    f.gate.queued(1).await;
    let (status, body) = f
        .call(
            "alice:viewer",
            "POST",
            &format!("/queries/{}:cancel", qid(1)),
            Some("{}"),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(ta.await.unwrap().is_err());
    assert_eq!(f.cancel_reason(1).await, "user");
}

/// Two sessions may use one operation id: a cancel ends the query of the row the caller was
/// checked against, never the other owner's.
#[tokio::test]
async fn a_cancel_leaves_the_same_operation_id_of_another_session_running() {
    let f = fixture();
    let (a, b) = (f.session("alice"), f.session("bob"));
    let ta = f.start(&a, 1, &[]);
    let tb = f.start(&b, 1, &[]);
    f.gate.queued(2).await;
    let (status, body) = f
        .call(
            "alice:viewer",
            "POST",
            &format!("/queries/{}:cancel", qid(1)),
            Some("{}"),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(ta.await.unwrap().is_err());
    assert!(
        !tb.is_finished(),
        "bob's query with the same id must keep running"
    );
    tb.abort();
}

/// D-3: the answer names its scope and the server process, and `ended` covers only that scope.
#[tokio::test]
async fn cancel_by_tag_says_its_scope_and_whether_the_statements_ended() {
    let f = fixture();
    let (a, b) = (f.session("alice"), f.session("bob"));
    let ta = f.start(&a, 1, &["etl"]);
    let _tb = f.start(&b, 2, &["etl"]);
    f.gate.queued(2).await;
    let cancel = |who: &'static str, body: &'static str| {
        f.call(who, "POST", "/queries:cancelByTag", Some(body))
    };

    let (status, _) = cancel("alice:viewer", r#"{"selector":"etl","waitMs":60001}"#).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(!ta.is_finished(), "a refused request cancels nothing");

    let (status, own) = cancel("alice:viewer", r#"{"selector":"etl","waitMs":60000}"#).await;
    assert_eq!(status, StatusCode::OK, "{own}");
    assert_eq!(own["scope"], "own");
    assert_eq!(own["queryIds"], serde_json::json!([qid(1)]), "{own}");
    assert_eq!(own["ended"], true, "bob's query still waits: {own}");
    assert!(
        own["runningIds"].as_array().is_none_or(Vec::is_empty),
        "{own}"
    );
    assert_eq!(own["queryIds"], serde_json::json!([qid(1)]), "{own}");
    let ended = ta.await.unwrap().unwrap_err();
    assert_eq!(ended.error_class().name(), "OPERATION_CANCELED", "{ended}");

    let (status, all) = cancel("carol:operator", r#"{"selector":"etl","waitMs":60000}"#).await;
    assert_eq!(status, StatusCode::OK, "{all}");
    assert_eq!(all["scope"], "all");
    assert_eq!(all["queryIds"], serde_json::json!([qid(2)]), "{all}");
    assert_eq!(all["ended"], true, "{all}");
    let instance = own["serverInstance"].as_str().unwrap_or_default();
    assert!(!instance.is_empty(), "{own}");
    assert_eq!(all["serverInstance"], instance);
}

#[tokio::test]
async fn cancel_by_tag_answers_the_same_whether_or_not_others_queries_match() {
    let f = fixture();
    let (a, b) = (f.session("alice"), f.session("bob"));
    let _ta = f.start(&a, 1, &["etl"]);
    let _tb = f.start(&b, 2, &["etl"]);
    f.gate.queued(2).await;

    let (status, body) = f
        .call(
            "alice:viewer",
            "POST",
            "/queries:cancelByTag",
            // Waits for its end, so the calls below do not see it still stopping.
            Some(r#"{"selector":"etl","waitMs":60000}"#),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["queryIds"],
        serde_json::json!([qid(1)]),
        "only its own"
    );

    // Bob's tag matches only Bob's query; Alice's call answers as for a tag nothing carries.
    let (_, none) = f
        .call(
            "alice:viewer",
            "POST",
            "/queries:cancelByTag",
            Some(r#"{"selector":"etl"}"#),
        )
        .await;
    let (_, unknown) = f
        .call(
            "alice:viewer",
            "POST",
            "/queries:cancelByTag",
            Some(r#"{"selector":"nothing-has-this"}"#),
        )
        .await;
    assert_eq!(none, unknown);

    let (status, _) = f
        .call(
            "alice:viewer",
            "POST",
            "/queries:cancelByTag",
            Some(r#"{"selector":""}"#),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn kill_session_follows_the_same_ownership_rules() {
    let f = fixture();
    let (a, b) = (f.session("alice"), f.session("bob"));
    let _ta = f.start(&a, 1, &[]);
    let tb = f.start(&b, 2, &[]);
    f.gate.queued(2).await;
    let bob_session =
        f.rt.session_infos()
            .into_iter()
            .find(|s| s.principal == "bob")
            .unwrap()
            .session_id;

    let (status, body) = f
        .call(
            "alice:viewer",
            "POST",
            &format!("/sessions/{bob_session}:kill"),
            Some("{}"),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(
        body["error"]["errorClass"],
        "INVALID_HANDLE.SESSION_NOT_FOUND"
    );
    assert!(!tb.is_finished());

    let (status, body) = f
        .call(
            "carol:operator",
            "POST",
            &format!("/sessions/{bob_session}:kill"),
            Some("{}"),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["queriesCancelled"], "1", "int64 is a JSON string");
    assert!(tb.await.unwrap().is_err());

    // A wrong suffix is not a route.
    let (status, _) = f
        .call(
            "carol:admin",
            "POST",
            &format!("/sessions/{bob_session}:explode"),
            Some("{}"),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn a_repeated_request_id_replays_and_a_reused_one_is_refused() {
    let f = fixture();
    let a = f.session("alice");
    let ta = f.start(&a, 1, &[]);
    let _tb = f.start(&a, 2, &[]);
    f.gate.queued(2).await;

    let path = format!("/queries/{}:cancel", qid(1));
    let body = r#"{"requestId":"req-1"}"#;
    let (first, _) = f.call("alice:viewer", "POST", &path, Some(body)).await;
    assert_eq!(first, StatusCode::OK);
    assert!(ta.await.unwrap().is_err());
    // The query is gone now, yet the same request id replays the first answer.
    let (second, _) = f.call("alice:viewer", "POST", &path, Some(body)).await;
    assert_eq!(second, StatusCode::OK);
    // The same id for a different request is not a replay.
    let other = format!("/queries/{}:cancel", qid(2));
    let (third, body) = f.call("alice:viewer", "POST", &other, Some(body)).await;
    assert_eq!(third, StatusCode::CONFLICT, "{body}");
    assert!(
        body.to_string().contains("KRISHIV_IDEMPOTENCY_KEY_REUSED"),
        "{body}"
    );
}

/// Collects the `krishiv::admin_action` records of the current thread as `field=value` strings.
#[derive(Clone, Default)]
struct Records(Arc<Mutex<Vec<String>>>);

struct Fields(String);

impl tracing::field::Visit for Fields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write as _;
        let _ = write!(self.0, "{}={value:?} ", field.name());
    }
}

impl tracing::Subscriber for Records {
    fn enabled(&self, m: &tracing::Metadata<'_>) -> bool {
        m.target() == "krishiv::admin_action"
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, e: &tracing::Event<'_>) {
        let mut f = Fields(String::new());
        e.record(&mut f);
        self.0.lock().unwrap().push(f.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// One global subscriber, so a callsite first hit by a parallel test is never cached as off;
/// each test reads only the records of its own principals.
fn records() -> &'static Records {
    static RECORDS: std::sync::OnceLock<Records> = std::sync::OnceLock::new();
    RECORDS.get_or_init(|| {
        let r = Records::default();
        let _ = tracing::subscriber::set_global_default(r.clone());
        r
    })
}

/// Design 5.6 over the other mutating rows: KillSession (allowed, refused, unknown),
/// CancelQueriesByTag, and an operator acting on another principal's work (`own=false`).
#[tokio::test]
async fn kill_by_tag_and_operator_actions_write_their_records() {
    let records = records();
    let f = fixture();
    let (a, b, c) = (f.session("kay"), f.session("kit"), f.session("kai"));
    let _ta = f.start(&a, 1, &["rpt"]);
    let _tb = f.start(&b, 2, &["rpt"]);
    let _tc = f.start(&c, 3, &[]);
    f.gate.queued(3).await;
    let session_of = |who: &str| {
        f.rt.session_infos()
            .into_iter()
            .find(|s| s.principal == who)
            .unwrap()
            .session_id
    };

    // Refused (another's session), unknown, by tag (own), operator on another's session.
    let kit = session_of("kit");
    f.call(
        "kay:viewer",
        "POST",
        &format!("/sessions/{kit}:kill"),
        Some("{}"),
    )
    .await;
    f.call("kay:viewer", "POST", "/sessions/no-such:kill", Some("{}"))
        .await;
    f.call(
        "kay:viewer",
        "POST",
        "/queries:cancelByTag",
        Some(r#"{"selector":"rpt"}"#),
    )
    .await;
    let kai = session_of("kai");
    f.call(
        "kay:operator",
        "POST",
        &format!("/sessions/{kai}:kill"),
        Some("{}"),
    )
    .await;

    let log: Vec<String> = records
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|l| l.contains("principal=\"kay\""))
        .cloned()
        .collect();
    assert_eq!(log.len(), 4, "{log:#?}");
    for l in &log[..2] {
        assert!(
            l.contains("rpc=\"KillSession\"") && l.contains("result=\"denied\""),
            "{l}"
        );
    }
    assert!(
        log[2].contains("rpc=\"CancelQueriesByTag\"") && log[2].contains("result=\"ok\""),
        "{}",
        log[2]
    );
    assert!(
        log[3].contains("rpc=\"KillSession\"") && log[3].contains("own=false"),
        "{}",
        log[3]
    );
    assert!(log[3].contains("result=\"ok\""), "{}", log[3]);
    assert!(log.iter().all(|l| !l.contains("kay:viewer")));
}

#[tokio::test]
async fn every_mutating_call_writes_one_action_record_and_a_replay_says_so() {
    let records = records();
    let f = fixture();
    let (a, b) = (f.session("zed"), f.session("yan"));
    let _ta = f.start(&a, 1, &[]);
    let _tb = f.start(&b, 2, &[]);
    f.gate.queued(2).await;

    // Allowed (own), refused (another's), replayed.
    let own = format!("/queries/{}:cancel", qid(1));
    let body = r#"{"requestId":"r-1"}"#;
    f.call("zed:viewer", "POST", &own, Some(body)).await;
    f.call("zed:viewer", "POST", &own, Some(body)).await;
    f.call(
        "zed:viewer",
        "POST",
        &format!("/queries/{}:cancel", qid(2)),
        Some("{}"),
    )
    .await;
    // Reads write nothing.
    f.call("zed:viewer", "GET", "/queries", None).await;

    let log: Vec<String> = records
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|l| l.contains("principal=\"zed\""))
        .cloned()
        .collect();
    assert_eq!(log.len(), 3, "{log:#?}");
    assert!(
        log[0].contains("result=\"ok\"") && log[0].contains("replay=false"),
        "{}",
        log[0]
    );
    assert!(log[0].contains("rpc=\"CancelQuery\"") && log[0].contains("own=true"));
    assert!(log[0].contains("request_id=\"r-1\"") && log[0].contains("transport=\"rest\""));
    assert!(log[1].contains("replay=true"), "{}", log[1]);
    assert!(log[2].contains("result=\"denied\""), "{}", log[2]);
    assert!(log[2].contains("INVALID_HANDLE.OPERATION_NOT_FOUND"));
    assert!(
        log.iter().all(|l| !l.contains("zed:viewer")),
        "a record never holds the token"
    );
}

/// The same rules over gRPC on a real socket: the caller comes from the `authorization` metadata.
#[tokio::test]
async fn grpc_applies_the_same_ownership_rules_as_rest() {
    use krishiv_server::admin_v1::{
        CancelQueryRequest, CancelQueryResponse, ListQueriesRequest, ListQueriesResponse,
    };

    let f = fixture();
    let (a, b) = (f.session("gail"), f.session("gus"));
    let _ta = f.start(&a, 1, &[]);
    let tb = f.start(&b, 2, &[]);
    f.gate.queued(2).await;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = f.app.clone();
    let server = tokio::spawn(async move { axum::serve(listener, app).await });
    let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();

    fn request<T>(message: T, who: &str) -> tonic::Request<T> {
        let mut r = tonic::Request::new(message);
        r.metadata_mut()
            .insert("authorization", format!("Bearer {who}").parse().unwrap());
        r
    }

    let mut grpc = tonic::client::Grpc::new(channel);
    grpc.ready().await.unwrap();
    let listed: tonic::Response<ListQueriesResponse> = grpc
        .unary(
            request(ListQueriesRequest::default(), "gail:viewer"),
            "/krishiv.admin.v1.AdminService/ListQueries"
                .parse()
                .unwrap(),
            tonic_prost::ProstCodec::default(),
        )
        .await
        .unwrap();
    let seen: Vec<String> = listed
        .get_ref()
        .queries
        .iter()
        .map(|q| q.query_id.clone())
        .collect();
    assert_eq!(seen, [qid(1)], "a viewer sees only its own");

    let cancel = |id: u8, who: &'static str| {
        let mut grpc = grpc.clone();
        async move {
            grpc.ready().await.unwrap();
            grpc.unary::<_, CancelQueryResponse, _>(
                request(
                    CancelQueryRequest {
                        query_id: qid(id),
                        request_id: String::new(),
                    },
                    who,
                ),
                "/krishiv.admin.v1.AdminService/CancelQuery"
                    .parse()
                    .unwrap(),
                tonic_prost::ProstCodec::default(),
            )
            .await
        }
    };
    let refused = cancel(2, "gail:viewer").await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::NotFound);
    let missing = cancel(99, "gail:viewer").await.unwrap_err();
    assert_eq!(refused.code(), missing.code());
    assert_eq!(refused.message().is_empty(), missing.message().is_empty());
    assert!(!tb.is_finished());
    cancel(2, "olga:operator").await.unwrap();
    assert!(tb.await.unwrap().is_err());
    server.abort();
}

#[tokio::test]
async fn a_diagnostic_bundle_holds_no_literal_and_is_its_owners_or_a_monitors() {
    let f = fixture();
    let alice = Session::builder()
        .runtime(Arc::clone(&f.rt))
        .principal(Principal::new("alice", PrincipalKind::User))
        .build()
        .unwrap();
    let options = QueryOptions::new().operation_id(qid(1));
    alice
        .sql_with("select 'sup3r-s3cret' as c", options)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let path = format!("/queries/{}/diagnostics", qid(1));
    let bundle =
        |body: &Value| -> Value { serde_json::from_str(body["bundle"].as_str().unwrap()).unwrap() };

    let (status, body) = f.call("alice:viewer", "GET", &path, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(!body.to_string().contains("sup3r"), "{body}");
    let own = bundle(&body);
    assert_eq!(own["format"], "krishiv.query-diagnostics");
    assert_eq!(own["query"]["query_id"], qid(1));
    assert_eq!(own["server_configuration"], Value::Null);
    assert_eq!(own["profile_absent"], "krishiv.history.path is not set");

    let (status, body) = f.call("bob:viewer", "GET", &path, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(
        body["error"]["errorClass"], "INVALID_HANDLE.OPERATION_NOT_FOUND",
        "{body}"
    );
    assert!(body.get("bundle").is_none(), "{body}");
    let unused = format!("/queries/{}/diagnostics", qid(99));
    let (status, missing) = f.call("bob:viewer", "GET", &unused, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{missing}");
    assert_eq!(missing["error"]["errorClass"], body["error"]["errorClass"]);

    let (status, body) = f.call("carol:operator", "GET", &path, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(!body.to_string().contains("sup3r"), "{body}");
    assert!(bundle(&body)["server_configuration"].is_array());
}

/// Keeps the audit events of the runtime's bus.
#[derive(Default)]
struct AuditSink(Mutex<Vec<krishiv_session::events::AuditEventKind>>);

impl krishiv_session::events::EventSink for AuditSink {
    fn name(&self) -> &str {
        "audit"
    }

    fn deliver(&self, batch: &[Arc<krishiv_session::events::EngineEvent>]) {
        for e in batch {
            if let krishiv_session::events::EngineEvent::Audit(a) = &**e {
                self.0.lock().unwrap().push(a.kind.clone());
            }
        }
    }
}

#[tokio::test]
async fn a_mutating_call_is_an_admin_operation_audit_event() {
    use krishiv_session::events::{AuditEventKind, EventSink};
    let sink = Arc::new(AuditSink::default());
    let rt = EngineRuntime::builder()
        .event_sink(Arc::clone(&sink) as Arc<dyn EventSink>)
        .build()
        .unwrap();
    let f = fixture_on(rt);
    let b = f.session("bob");
    let tb = f.start(&b, 3, &[]);
    f.gate.queued(1).await;
    let bob_session =
        f.rt.session_infos()
            .into_iter()
            .find(|s| s.principal == "bob")
            .unwrap()
            .session_id;
    let path = format!("/sessions/{bob_session}:kill");
    let (status, _) = f.call("alice:viewer", "POST", &path, Some("{}")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = f.call("carol:operator", "POST", &path, Some("{}")).await;
    assert_eq!(status, StatusCode::OK);
    assert!(tb.await.unwrap().is_err());
    let ops = || -> Vec<(String, String, String)> {
        sink.0
            .lock()
            .unwrap()
            .iter()
            .filter_map(|k| match k {
                AuditEventKind::AdminOperation {
                    principal,
                    operation,
                    outcome,
                    ..
                } => Some((principal.clone(), operation.clone(), outcome.clone())),
                _ => None,
            })
            .collect()
    };
    let until = std::time::Instant::now() + Duration::from_secs(20);
    while ops().len() < 2 && std::time::Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let to = |p: &str, o: &str| (p.to_owned(), "KillSession".to_owned(), o.to_owned());
    assert_eq!(ops(), [to("alice", "denied"), to("carol", "allowed")]);
}
