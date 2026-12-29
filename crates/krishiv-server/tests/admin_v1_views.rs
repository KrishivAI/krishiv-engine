// SPDX-License-Identifier: Apache-2.0
//! What a console in front of the server reads through `krishiv.admin.v1`: the build in
//! `GetVersion`, one query in `GetQuery`, the partition advice, and the `console` rows of
//! `system.capabilities`, over a real engine runtime and the REST transport.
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
use krishiv_server::guard::{Access, Caller, Guard, GuardRequest, Refusal};
use krishiv_session::auth::{Authenticated, Method, Role};
use krishiv_session::{EngineRuntime, Principal, PrincipalKind, QueryOptions, Session};
use serde_json::Value;
use tower::ServiceExt;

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
    rt: Arc<EngineRuntime>,
}

fn fixture(history: Option<&std::path::Path>) -> Fixture {
    let mut rt = EngineRuntime::builder();
    if let Some(dir) = history {
        rt = rt.config("krishiv.history.path", dir.to_str().unwrap());
    }
    let rt = rt.build().unwrap();
    let app = router(
        Arc::new(SessionAdmin::new(Arc::clone(&rt))),
        Arc::new(Roles),
        AdminConfig {
            loopback: true,
            allowed_hosts: Vec::new(),
            idempotency_ttl: Duration::from_secs(60),
        },
    );
    Fixture { app, rt }
}

impl Fixture {
    fn session(&self, who: &str) -> Session {
        Session::builder()
            .runtime(Arc::clone(&self.rt))
            .principal(Principal::new(who, PrincipalKind::User))
            .build()
            .unwrap()
    }

    /// Runs `sql` to its end in `s` under the query id `id`.
    async fn run(&self, s: &Session, id: u8, sql: &str) {
        s.sql_with(sql, QueryOptions::new().operation_id(qid(id)))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
    }

    /// `GetQuery` of `id` once its plan is no longer pending.
    async fn settled(&self, who: &str, id: u8) -> Value {
        for _ in 0..200 {
            let (status, v) = self.get(who, &format!("/queries/{}", qid(id))).await;
            assert_eq!(status, StatusCode::OK, "{v}");
            if v["planPending"] != true {
                return v;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("the plan of query {id} stayed pending");
    }

    async fn get(&self, who: &str, path: &str) -> (StatusCode, Value) {
        let req = Request::builder()
            .method("GET")
            .uri(format!("/api/admin/v1{path}"))
            .header(header::HOST, "localhost:7700")
            .header(header::AUTHORIZATION, format!("Bearer {who}"))
            .body(Body::empty())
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

fn len(v: &Value) -> usize {
    v.as_array().map_or(0, Vec::len)
}

const SUM: &str = "SELECT sum(id) FROM range(1000) WHERE id <> 424242";

#[tokio::test(flavor = "multi_thread")]
async fn the_version_names_the_build() {
    let f = fixture(None);
    let (status, v) = f.get("ann:viewer", "/version").await;
    assert_eq!(status, StatusCode::OK, "{v}");
    let build = krishiv_session::build_info();
    assert_eq!(
        v["commit"].as_str().unwrap_or_default(),
        build.commit.unwrap_or_default()
    );
    assert_eq!(
        v["developmentBuild"].as_bool().unwrap_or(false),
        build.development
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_shows_its_operators_and_no_literal() {
    let dir = tempfile::tempdir().unwrap();
    let f = fixture(Some(dir.path()));
    f.run(&f.session("ann"), 1, SUM).await;
    let v = f.settled("ann:viewer", 1).await;
    assert_eq!(v["query"]["queryId"], qid(1));
    assert_eq!(v["query"]["principal"], "ann");
    assert!(len(&v["operators"]) > 0, "{v}");
    assert!(!v["hotOperatorId"].is_null(), "{v}");
    assert!(len(&v["plan"]) > 0, "the kept history has the plan: {v}");
    for node in v["plan"].as_array().unwrap() {
        for key in node.as_object().unwrap().keys() {
            assert!(
                ["nodeId", "name", "children"].contains(&key.as_str()),
                "{key}"
            );
        }
    }
    let text = v["query"]["text"].as_str().unwrap();
    assert!(text.contains("sum(id)"), "{text}");
    assert!(!v.to_string().contains("424242"), "a literal is shown: {v}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_of_someone_else_is_as_missing_as_an_unknown_one() {
    let f = fixture(None);
    f.run(&f.session("ann"), 1, SUM).await;
    let (theirs, mut a) = f.get("bob:viewer", &format!("/queries/{}", qid(1))).await;
    let (unknown, mut b) = f.get("bob:viewer", &format!("/queries/{}", qid(2))).await;
    assert_eq!(theirs, StatusCode::NOT_FOUND, "{a}");
    assert_eq!(theirs, unknown);
    // Each answer names its own request. Apart from that, they differ by the query id alone.
    for body in [&mut a, &mut b] {
        assert!(body["error"]["requestId"].take().is_string(), "{body}");
    }
    a = serde_json::from_str(&a.to_string().replace(&qid(1), "ID")).unwrap();
    b = serde_json::from_str(&b.to_string().replace(&qid(2), "ID")).unwrap();
    assert_eq!(a, b);
    let (status, v) = f
        .get("olga:operator", &format!("/queries/{}", qid(1)))
        .await;
    assert_eq!(status, StatusCode::OK, "Monitor sees every query: {v}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reused_id_withholds_the_plan_and_the_session_picks_the_run() {
    let dir = tempfile::tempdir().unwrap();
    let f = fixture(Some(dir.path()));
    let (ann, bob) = (f.session("ann"), f.session("bob"));
    f.run(&ann, 1, SUM).await;
    f.run(&bob, 1, "SELECT max(id) FROM range(10)").await;
    let session_of = |who: &str| {
        let infos = f.rt.session_infos();
        infos
            .iter()
            .find(|i| i.principal == who)
            .unwrap()
            .session_id
            .clone()
    };
    for who in ["ann", "bob"] {
        let path = format!("/queries/{}?sessionId={}", qid(1), session_of(who));
        let (status, v) = f.get("olga:operator", &path).await;
        assert_eq!(status, StatusCode::OK, "{v}");
        assert_eq!(v["query"]["principal"], who);
        assert_eq!(v["planWithheld"], true, "{v}");
        assert_eq!(len(&v["plan"]), 0, "{v}");
    }
    // Each owner gets the own run, no plan, and no word of the other's use of the id.
    for who in ["ann", "bob"] {
        let (status, v) = f
            .get(&format!("{who}:viewer"), &format!("/queries/{}", qid(1)))
            .await;
        assert_eq!(status, StatusCode::OK, "{v}");
        assert_eq!(v["query"]["principal"], who);
        assert_eq!(len(&v["plan"]), 0, "{v}");
        assert_ne!(v["planWithheld"], true, "{v}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn partition_advice_needs_monitor() {
    let f = fixture(None);
    let (status, v) = f.get("ann:viewer", "/partitionAdvice").await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{v}");
    let (status, v) = f.get("olga:operator", "/partitionAdvice").await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(len(&v["advice"]), 0, "no history is kept: {v}");
}

#[tokio::test(flavor = "multi_thread")]
async fn partition_advice_is_listed_by_table_and_rank() {
    let history = tempfile::tempdir().unwrap();
    let warehouse = tempfile::tempdir().unwrap();
    let f = fixture(Some(history.path()));
    let s = Session::builder()
        .runtime(Arc::clone(&f.rt))
        .config(
            "spark.sql.warehouse.dir",
            warehouse.path().to_str().unwrap(),
        )
        .build()
        .unwrap();
    let mut sql = vec![
        "CREATE TABLE events USING parquet AS SELECT id, CAST(id % 365 AS INT) AS d FROM range(0, 20000)"
            .to_owned(),
    ];
    sql.extend((0..100).map(|i| format!("SELECT sum(id) FROM events WHERE d = {}", i * 3)));
    for q in &sql {
        s.sql(q).await.unwrap().collect().await.unwrap();
    }
    // The history is written behind the queries.
    let mut listed = Value::Null;
    for _ in 0..200 {
        listed = f.get("olga:operator", "/partitionAdvice").await.1;
        if len(&listed["advice"]) > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let first = &listed["advice"][0];
    assert_eq!(first["column"], "d", "{listed}");
    assert_eq!(first["rank"], 1, "{listed}");
    let table = first["table"].as_str().unwrap();
    assert!(table.contains("events"), "{listed}");
    let (status, other) = f
        .get("olga:operator", "/partitionAdvice?table=no_such_table")
        .await;
    assert_eq!(status, StatusCode::OK, "{other}");
    assert_eq!(len(&other["advice"]), 0, "{other}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_capabilities_name_the_console_views() {
    let f = fixture(None);
    let (status, v) = f.get("ann:viewer", "/capabilities").await;
    assert_eq!(status, StatusCode::OK, "{v}");
    let console: Vec<(&str, &str)> = v["capabilities"]
        .as_array()
        .expect("capabilities")
        .iter()
        .filter(|c| c["kind"] == "console")
        .map(|c| {
            (
                c["name"].as_str().unwrap_or_default(),
                c["value"].as_str().unwrap_or_default(),
            )
        })
        .collect();
    for view in [
        "query.plan",
        "query.operators",
        "query.hints",
        "advice.partition",
        "sessions.kill",
    ] {
        assert!(
            console.iter().any(|(name, _)| *name == view),
            "{view} is missing: {v}"
        );
    }
}
