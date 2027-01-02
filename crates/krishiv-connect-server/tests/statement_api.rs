// SPDX-License-Identifier: Apache-2.0
//! The SQL statement API v1 end to end over its axum router (ADR 0067): authentication, caller
//! isolation, kept results read as Arrow and JSON, waiting, cancel, the per-caller limit, the age
//! sweep, streamed results and every refusal of §6.
#![cfg(unix)]
#![expect(
    clippy::expect_used,
    reason = "integration-test helpers are outside #[test] fns"
)]
#![expect(
    clippy::disallowed_methods,
    reason = "#[tokio::test] blocks on its own runtime; token files are written before it serves"
)]

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use arrow_array::{Array as _, Int64Array, RecordBatch};
use arrow_ipc::reader::StreamReader;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use futures::StreamExt as _;
use krishiv_common::config::Config;
use krishiv_common::principal::{Principal, PrincipalKind};
use krishiv_connect_server::auth::session_open::{
    AccessCheckAnswer, AccessCheckRequest, DenyReason, PlatformAway, SessionOpenCheck,
    SessionOpenGate,
};
use krishiv_connect_server::server::PeerInfo;
use krishiv_connect_server::{
    ConnectAuth, ResultObjectStore, SessionLimits, SessionManager, StatementApi, StatementConfig,
    role_sessions,
};
use krishiv_session::auth::{
    AuthConfig, AuthFailure, Authenticated, Authenticator, Credentials, Method, Role, ServerAuth,
};
use krishiv_session::{BoxFuture, Session, Transport};
use serde_json::{Value, json};
use tower::ServiceExt as _;

const OPERATOR: &str = "operator-token-0123456789abcdefghijklmnopqrstu";
const ADMIN: &str = "admin-token-0123456789abcdefghijklmnopqrstuvw";
const ARROW: &str = "application/vnd.apache.arrow.stream";
const BASE: &str = "/api/sql/v1/statements";

/// A query that runs until cancelled (far more rows than a test waits for).
const SLOW: &str = "SELECT count(*) FROM range(0, 100000000000)";

fn secret(dir: &Path, name: &str, token: &str) -> String {
    use std::os::unix::fs::PermissionsExt;
    let path = dir.join(name);
    std::fs::write(&path, token).expect("write secret");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).expect("chmod");
    format!("file:{}", path.display())
}

struct Api {
    api: StatementApi,
    router: Router,
    manager: Arc<SessionManager>,
    draining: Arc<AtomicBool>,
    dir: tempfile::TempDir,
}

impl Api {
    /// The statement directories left in the result store (the root is never removed, so a
    /// root or an entry that cannot be read fails the test rather than counting as none).
    fn stored_dirs(&self) -> usize {
        std::fs::read_dir(self.dir.path().join("results"))
            .expect("the result store's root")
            .map(|e| e.expect("a result store entry"))
            .filter(|e| e.file_type().expect("an entry's type").is_dir())
            .count()
    }
}

fn api_with(edit: impl FnOnce(&mut StatementConfig)) -> Api {
    build(edit, SessionLimits::default(), None)
}

/// An API whose callers `authenticator` names (the test tokens' `ServerAuth` when `None`, with
/// impersonation decided, so a refusal of act-as is the statement surface's own).
fn build(
    edit: impl FnOnce(&mut StatementConfig),
    limits: SessionLimits,
    authenticator: Option<Arc<dyn Authenticator>>,
) -> Api {
    build_auth(edit, limits, authenticator, &[])
}

/// [`build`] with more `krishiv.auth.*` settings for the test tokens' `ServerAuth`.
fn build_auth(
    edit: impl FnOnce(&mut StatementConfig),
    limits: SessionLimits,
    authenticator: Option<Arc<dyn Authenticator>>,
    extra_auth: &[(&str, &str)],
) -> Api {
    build_gated(edit, limits, authenticator, extra_auth, None)
}

/// [`build_auth`] with the platform's session-open gate on the session manager (MCP-E3).
fn build_gated(
    edit: impl FnOnce(&mut StatementConfig),
    limits: SessionLimits,
    authenticator: Option<Arc<dyn Authenticator>>,
    extra_auth: &[(&str, &str)],
    gate: Option<Arc<SessionOpenGate>>,
) -> Api {
    let dir = tempfile::tempdir().expect("tempdir");
    let o = secret(dir.path(), "o", OPERATOR);
    let a = secret(dir.path(), "a", ADMIN);
    let mut settings = vec![
        ("krishiv.auth.tokens.o.secret", o.as_str()),
        ("krishiv.auth.tokens.o.principal", "olga"),
        ("krishiv.auth.tokens.o.role", "operator"),
        ("krishiv.auth.tokens.a.secret", a.as_str()),
        ("krishiv.auth.tokens.a.principal", "dana"),
        ("krishiv.auth.tokens.a.role", "admin"),
    ];
    settings.extend_from_slice(extra_auth);
    let auth_config = AuthConfig::from_settings(settings).expect("auth config");
    let auth = Arc::new(ServerAuth::new(&auth_config).expect("auth"));
    let config = Config::new();
    let denials = Arc::new(krishiv_session::auth::DeniedCounts::new());
    let factory =
        role_sessions(Session::new().expect("session"), &config, denials).expect("factory");
    let mut manager = SessionManager::new(factory, limits);
    if let Some(gate) = gate {
        manager = manager.with_open_gate(gate);
    }
    let manager = Arc::new(manager);
    let mut statement = StatementConfig::from_config(&config, dir.path().join("results"));
    edit(&mut statement);
    let connect_auth = match authenticator {
        Some(a) => ConnectAuth::new(a),
        None => {
            ConnectAuth::new(Arc::clone(&auth) as Arc<dyn Authenticator>).with_impersonation(auth)
        }
    };
    let draining = Arc::new(AtomicBool::new(false));
    let api = StatementApi::new(
        Arc::clone(&manager),
        Arc::new(connect_auth),
        Arc::clone(&draining),
        statement,
    )
    .expect("statement api");
    let router = api.router();
    Api {
        api,
        router,
        manager,
        draining,
        dir,
    }
}

fn api() -> Api {
    api_with(|_| {})
}

struct Answer {
    status: StatusCode,
    headers: axum::http::HeaderMap,
    body: Vec<u8>,
}

impl Answer {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("a JSON body")
    }
}

async fn call(
    api: &Api,
    method: &str,
    path: &str,
    token: Option<&str>,
    accept: Option<&str>,
    body: Option<Value>,
) -> Answer {
    call_with(api, method, path, token, accept, &[], body).await
}

fn request(
    method: &str,
    path: &str,
    token: Option<&str>,
    accept: Option<&str>,
    extra: &[(&str, &str)],
    body: Body,
) -> Request<Body> {
    let mut request = Request::builder().method(method).uri(path);
    for (k, v) in extra {
        request = request.header(*k, *v);
    }
    if !extra.iter().any(|(k, _)| k.eq_ignore_ascii_case("host")) {
        request = request.header(header::HOST, "localhost:15002");
    }
    if method != "GET"
        && !extra
            .iter()
            .any(|(k, _)| k.eq_ignore_ascii_case("content-type"))
    {
        request = request.header(header::CONTENT_TYPE, "application/json");
    }
    if let Some(t) = token {
        request = request.header(header::AUTHORIZATION, format!("Bearer {t}"));
    }
    if let Some(a) = accept {
        request = request.header(header::ACCEPT, a);
    }
    let mut request = request.body(body).expect("request");
    request.extensions_mut().insert(PeerInfo {
        remote: Some(SocketAddr::from(([127, 0, 0, 1], 40_000))),
        leaf: None,
    });
    request
}

async fn call_with(
    api: &Api,
    method: &str,
    path: &str,
    token: Option<&str>,
    accept: Option<&str>,
    extra: &[(&str, &str)],
    body: Option<Value>,
) -> Answer {
    let body = body.map_or_else(Body::empty, |b| Body::from(b.to_string()));
    let request = request(method, path, token, accept, extra, body);
    let response = api.router.clone().oneshot(request).await.expect("answer");
    let status = response.status();
    let headers = response.headers().clone();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body")
        .to_vec();
    Answer {
        status,
        headers,
        body,
    }
}

async fn submit(api: &Api, token: &str, body: Value) -> Answer {
    call(api, "POST", BASE, Some(token), None, Some(body)).await
}

fn error_class(answer: &Answer) -> String {
    answer.json()["error"]["error_class"]
        .as_str()
        .expect("an error class")
        .to_owned()
}

fn batches(bytes: &[u8]) -> Vec<RecordBatch> {
    StreamReader::try_new(bytes, None)
        .expect("an Arrow stream")
        .map(|b| b.expect("a batch"))
        .collect()
}

fn longs(batches: &[RecordBatch]) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("bigint")
                .iter()
                .map(|v| v.expect("no null id"))
                .collect::<Vec<_>>()
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kept_result_is_read_as_arrow_and_as_json() {
    let api = api();
    let a = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT id FROM range(5)"}),
    )
    .await;
    assert_eq!(a.status, StatusCode::OK);
    let s = a.json();
    assert_eq!(s["state"], "succeeded", "{s}");
    let id = s["statement_id"].as_str().expect("id").to_owned();
    assert_eq!(id.len(), 32);
    assert_eq!(s["manifest"]["total_rows"], 5);
    assert_eq!(
        s["manifest"]["schema"]["fields"][0],
        json!({"name": "id", "type": "bigint", "nullable": false})
    );
    assert!(s["expires_at"].is_string() && s["created_at"].is_string());
    assert_eq!(
        s["result"],
        Value::Null,
        "an Arrow statement has no inline rows"
    );

    let r = call(
        &api,
        "GET",
        &format!("{BASE}/{id}/result?chunk=0"),
        Some(OPERATOR),
        Some(ARROW),
        None,
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(r.headers[header::CONTENT_TYPE], ARROW);
    assert_eq!(longs(&batches(&r.body)), [0, 1, 2, 3, 4]);
    // Read again, without an Accept header.
    let again = call(
        &api,
        "GET",
        &format!("{BASE}/{id}/result"),
        Some(OPERATOR),
        None,
        None,
    )
    .await;
    assert_eq!(again.body, r.body);

    let j = call(
        &api,
        "GET",
        &format!("{BASE}/{id}/result"),
        Some(OPERATOR),
        Some("application/json"),
        None,
    )
    .await;
    assert_eq!(j.status, StatusCode::OK);
    assert_eq!(
        j.json(),
        json!({"rows": [["0"], ["1"], ["2"], ["3"], ["4"]]})
    );
    assert!(api.api.stored_bytes() > 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_json_statement_answers_its_rows_inline() {
    let api = api();
    let a = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT 1 AS one, 'x' AS s, CAST(NULL AS INT) AS n", "format": "json"}),
    )
    .await;
    let s = a.json();
    assert_eq!(s["state"], "succeeded", "{s}");
    assert_eq!(s["manifest"]["format"], "json");
    assert_eq!(s["result"], json!({"rows": [[1, "x", null]]}));
}

/// A `variant` column in JSON rows is Spark's `cast(v AS STRING)`, not its value and metadata
/// bytes: an object and an array as JSON text, a string as itself, a JSON `null` inside a
/// non-null variant as `null`; nested in a struct, its JSON text (Opus review at 7ff67fca8,
/// finding 3).
#[tokio::test(flavor = "multi_thread")]
async fn a_variant_in_json_rows_is_its_string_cast() {
    let api = api();
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT parse_json('{\"a\":1}') AS o, parse_json('[1,\"x\",null]') AS a, \
                             parse_json('\"s\"') AS s, parse_json('null') AS n, \
                             named_struct('v', parse_json('\"s\"')) AS t", "format": "json"}),
    )
    .await
    .json();
    assert_eq!(s["state"], "succeeded", "{s}");
    assert_eq!(
        s["result"],
        json!({"rows": [["{\"a\":1}", "[1,\"x\",null]", "s", null, {"v": "\"s\""}]]}),
        "{s}"
    );
}

/// A variant nested in an array or a map is its JSON text, as Spark's string cast of the
/// container writes it, and a timestamp inside a variant is written in UTC
/// (#1299 nits).
#[tokio::test(flavor = "multi_thread")]
async fn a_nested_variant_is_json_text_and_a_variant_timestamp_is_utc() {
    let api = api();
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT array(parse_json('{\"a\":1}'), parse_json('\"s\"')) AS a, \
                             map('k', parse_json('[1,2]')) AS m, \
                             to_variant_object(named_struct('t', timestamp'2024-01-02 03:04:05+00:00')) AS ts",
               "settings": {"spark.sql.session.timeZone": "Asia/Kolkata"},
               "format": "json"}),
    )
    .await
    .json();
    assert_eq!(s["state"], "succeeded", "{s}");
    let row = &s["result"]["rows"][0];
    assert_eq!(row[0], json!(["{\"a\":1}", "\"s\""]), "{s}");
    assert_eq!(row[1], json!([["k", "[1,2]"]]), "{s}");
    assert_eq!(
        row[2],
        json!("{\"t\":\"2024-01-02 03:04:05+00:00\"}"),
        "{s}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_result_is_one_chunk_with_the_schema() {
    let api = api();
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT id FROM range(3) WHERE id > 5"}),
    )
    .await
    .json();
    assert_eq!(s["state"], "succeeded", "{s}");
    assert_eq!(s["manifest"]["total_rows"], 0);
    assert_eq!(s["manifest"]["chunks"].as_array().expect("chunks").len(), 1);
    let id = s["statement_id"].as_str().expect("id");
    let r = call(
        &api,
        "GET",
        &format!("{BASE}/{id}/result"),
        Some(OPERATOR),
        None,
        None,
    )
    .await;
    let reader = StreamReader::try_new(&r.body[..], None).expect("stream");
    assert_eq!(reader.schema().field(0).name(), "id");
    assert_eq!(reader.count(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_statement_belongs_to_its_caller() {
    let api = api();
    let s = submit(&api, OPERATOR, json!({"statement": "SELECT 1"}))
        .await
        .json();
    let id = s["statement_id"].as_str().expect("id");
    for path in [format!("{BASE}/{id}"), format!("{BASE}/{id}/result")] {
        let other = call(&api, "GET", &path, Some(ADMIN), None, None).await;
        assert_eq!(other.status, StatusCode::FORBIDDEN, "{path}");
        assert_eq!(error_class(&other), "KRISHIV_STATEMENT_ACCESS_DENIED");
    }
    let cancel = call(
        &api,
        "POST",
        &format!("{BASE}/{id}/cancel"),
        Some(ADMIN),
        None,
        None,
    )
    .await;
    assert_eq!(cancel.status, StatusCode::FORBIDDEN);
    let unknown = call(
        &api,
        "GET",
        &format!("{BASE}/{}", "0".repeat(32)),
        Some(OPERATOR),
        None,
        None,
    )
    .await;
    assert_eq!(
        unknown.status,
        StatusCode::FORBIDDEN,
        "one answer for unknown and foreign ids"
    );
    assert_eq!(
        unknown.json()["error"]["sql_state"],
        other_sql_state(&cancel)
    );
}

fn other_sql_state(a: &Answer) -> Value {
    a.json()["error"]["sql_state"].clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_without_a_valid_token_is_401() {
    let api = api();
    for token in [None, Some("wrong-token-0123456789abcdefghijklmnopqrstuvw")] {
        let a = call(
            &api,
            "POST",
            BASE,
            token,
            None,
            Some(json!({"statement": "SELECT 1"})),
        )
        .await;
        assert_eq!(a.status, StatusCode::UNAUTHORIZED);
        assert_eq!(a.headers[header::WWW_AUTHENTICATE], "Bearer");
        assert_eq!(error_class(&a), "KRISHIV_STATEMENT_UNAUTHENTICATED");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn bad_requests_are_refused_before_anything_runs() {
    let api = api();
    let a = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT 1", "session_id": "x"}),
    )
    .await;
    assert_eq!(a.status, StatusCode::BAD_REQUEST);
    assert_eq!(error_class(&a), "KRISHIV_STATEMENT_INVALID_REQUEST");
    let a = submit(
        &api,
        OPERATOR,
        json!({"statement": "x".repeat(1024 * 1024 + 1)}),
    )
    .await;
    assert_eq!(a.status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(error_class(&a), "KRISHIV_STATEMENT_TOO_LARGE");
    // The raw body limit on its own: short SQL, then more JSON whitespace than any statement
    // needs (7 MiB, past the 6 MiB + 64 KiB a body may take), sent in frames.
    let mut frames = vec![bytes::Bytes::from_static(br#"{"statement": "SELECT 1""#)];
    frames.extend(std::iter::repeat_n(
        bytes::Bytes::from(vec![b' '; 1024 * 1024]),
        7,
    ));
    frames.push(bytes::Bytes::from_static(b"}"));
    let body = Body::from_stream(futures::stream::iter(
        frames.into_iter().map(Ok::<_, std::io::Error>),
    ));
    let response = api
        .router
        .clone()
        .oneshot(request("POST", BASE, Some(OPERATOR), None, &[], body))
        .await
        .expect("answer");
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let body: Value = serde_json::from_slice(&bytes).expect("a JSON body");
    assert_eq!(body["error"]["error_class"], "KRISHIV_STATEMENT_TOO_LARGE");

    let a = call(
        &api,
        "GET",
        "/api/sql/v1/nothing",
        Some(OPERATOR),
        None,
        None,
    )
    .await;
    assert_eq!(a.status, StatusCode::NOT_FOUND);
    let a = call(
        &api,
        "GET",
        &format!("{BASE}/{}?wait_timeout=31", "0".repeat(32)),
        Some(OPERATOR),
        None,
        None,
    )
    .await;
    assert_eq!(
        a.status,
        StatusCode::FORBIDDEN,
        "the owner check comes first"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_statement_is_200_with_its_spark_error() {
    let api = api();
    let a = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT * FROM no_such_table"}),
    )
    .await;
    assert_eq!(a.status, StatusCode::OK);
    let s = a.json();
    assert_eq!(s["state"], "failed");
    assert_eq!(s["error"]["error_class"], "TABLE_OR_VIEW_NOT_FOUND");
    assert_eq!(s["error"]["sql_state"], "42P01");
    assert!(s["error"]["error_id"].is_string());
    let id = s["statement_id"].as_str().expect("id");
    let r = call(
        &api,
        "GET",
        &format!("{BASE}/{id}/result"),
        Some(OPERATOR),
        None,
        None,
    )
    .await;
    assert_eq!(r.status, StatusCode::CONFLICT);
    assert_eq!(error_class(&r), "KRISHIV_STATEMENT_NOT_FINISHED");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_statement_runs_past_its_wait_and_is_cancelled_on_request() {
    let api = api();
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": SLOW, "wait_timeout": 0}),
    )
    .await
    .json();
    let state = s["state"].as_str().expect("state");
    assert!(matches!(state, "pending" | "running"), "{s}");
    let id = s["statement_id"].as_str().expect("id").to_owned();
    let r = call(
        &api,
        "GET",
        &format!("{BASE}/{id}/result"),
        Some(OPERATOR),
        None,
        None,
    )
    .await;
    assert_eq!(r.status, StatusCode::CONFLICT);
    let c = call(
        &api,
        "POST",
        &format!("{BASE}/{id}/cancel"),
        Some(OPERATOR),
        None,
        None,
    )
    .await;
    assert_eq!(c.status, StatusCode::OK);
    let s = call(
        &api,
        "GET",
        &format!("{BASE}/{id}?wait_timeout=30"),
        Some(OPERATOR),
        None,
        None,
    )
    .await
    .json();
    assert_eq!(s["state"], "cancelled", "{s}");
    // A second cancel answers the statement unchanged.
    let c = call(
        &api,
        "POST",
        &format!("{BASE}/{id}/cancel"),
        Some(OPERATOR),
        None,
        None,
    )
    .await;
    assert_eq!(c.json()["state"], "cancelled");
}

/// A cancel that lands while the query runs (not before it starts) answers `cancelled` at once:
/// the state does not wait for the statement's task to reach its next step. Under load the old
/// path read `running` for 30 s and more (#1299, sonnet-4's pre-push).
#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_while_the_query_runs_answers_cancelled_at_once() {
    let api = api();
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": SLOW, "wait_timeout": 0}),
    )
    .await
    .json();
    let id = s["statement_id"].as_str().expect("id").to_owned();
    // Let the query start: running, and some time inside the count.
    let mut saw_running = false;
    for _ in 0..100 {
        let s = call(
            &api,
            "GET",
            &format!("{BASE}/{id}"),
            Some(OPERATOR),
            None,
            None,
        )
        .await
        .json();
        if s["state"] == "running" {
            saw_running = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(saw_running, "the statement never reached running");
    tokio::time::sleep(Duration::from_millis(300)).await;
    let c = call(
        &api,
        "POST",
        &format!("{BASE}/{id}/cancel"),
        Some(OPERATOR),
        None,
        None,
    )
    .await;
    assert_eq!(c.status, StatusCode::OK);
    let c = c.json();
    assert_eq!(c["state"], "cancelled", "{c}");
    assert_eq!(c["error"]["error_class"], "OPERATION_CANCELED", "{c}");
    // The caller's slot is free again: a new statement is admitted at once.
    let s = submit(&api, OPERATOR, json!({"statement": "SELECT 1"})).await;
    assert_eq!(s.status, StatusCode::OK, "{}", s.json());
}

#[tokio::test(flavor = "multi_thread")]
async fn on_wait_timeout_cancel_stops_the_statement() {
    let api = api();
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": SLOW, "wait_timeout": 1, "on_wait_timeout": "cancel"}),
    )
    .await
    .json();
    let id = s["statement_id"].as_str().expect("id");
    let s = call(
        &api,
        "GET",
        &format!("{BASE}/{id}?wait_timeout=30"),
        Some(OPERATOR),
        None,
        None,
    )
    .await
    .json();
    assert_eq!(s["state"], "cancelled", "{s}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_per_caller_limit_answers_429_with_retry_after() {
    let api = api_with(|c| c.max_active_per_caller = 1);
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": SLOW, "wait_timeout": 0}),
    )
    .await
    .json();
    let id = s["statement_id"].as_str().expect("id").to_owned();
    let a = submit(&api, OPERATOR, json!({"statement": "SELECT 1"})).await;
    assert_eq!(a.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(a.headers[header::RETRY_AFTER], "1");
    assert_eq!(error_class(&a), "KRISHIV_STATEMENT_TOO_MANY");
    let other = submit(&api, ADMIN, json!({"statement": "SELECT 1"})).await;
    assert_eq!(
        other.json()["state"],
        "succeeded",
        "another caller has its own limit"
    );
    call(
        &api,
        "POST",
        &format!("{BASE}/{id}/cancel"),
        Some(OPERATOR),
        None,
        None,
    )
    .await;
    call(
        &api,
        "GET",
        &format!("{BASE}/{id}?wait_timeout=30"),
        Some(OPERATOR),
        None,
        None,
    )
    .await;
    let a = submit(&api, OPERATOR, json!({"statement": "SELECT 1"})).await;
    assert_eq!(a.json()["state"], "succeeded");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_sweep_removes_a_result_past_its_age() {
    let api = api_with(|c| c.result_ttl = Duration::ZERO);
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT id FROM range(10)"}),
    )
    .await
    .json();
    let id = s["statement_id"].as_str().expect("id");
    assert!(api.api.stored_bytes() > 0);
    api.api.sweep().await;
    assert_eq!(api.api.stored_bytes(), 0);
    let s = call(
        &api,
        "GET",
        &format!("{BASE}/{id}"),
        Some(OPERATOR),
        None,
        None,
    )
    .await
    .json();
    assert_eq!(s["state"], "closed");
    assert_eq!(s["manifest"], Value::Null);
    let r = call(
        &api,
        "GET",
        &format!("{BASE}/{id}/result"),
        Some(OPERATOR),
        None,
        None,
    )
    .await;
    assert_eq!(r.status, StatusCode::GONE);
    assert_eq!(error_class(&r), "KRISHIV_STATEMENT_EXPIRED");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_streamed_result_is_the_answer_itself() {
    let api = api();
    let a = call(
        &api,
        "POST",
        BASE,
        Some(OPERATOR),
        Some(ARROW),
        Some(json!({"statement": "SELECT id FROM range(1000)", "disposition": "stream"})),
    )
    .await;
    assert_eq!(a.status, StatusCode::OK);
    assert_eq!(a.headers[header::CONTENT_TYPE], ARROW);
    assert_eq!(longs(&batches(&a.body)), (0..1000).collect::<Vec<_>>());
    let id = a.headers["krishiv-statement-id"]
        .to_str()
        .expect("id")
        .to_owned();
    let s = call(
        &api,
        "GET",
        &format!("{BASE}/{id}?wait_timeout=30"),
        Some(OPERATOR),
        None,
        None,
    )
    .await
    .json();
    assert_eq!(
        s["state"], "closed",
        "nothing is kept of a streamed result: {s}"
    );
    assert_eq!(api.api.stored_bytes(), 0);

    let refused = call(
        &api,
        "POST",
        BASE,
        Some(OPERATOR),
        Some("application/json"),
        Some(json!({"statement": "SELECT 1", "disposition": "stream"})),
    )
    .await;
    assert_eq!(refused.status, StatusCode::NOT_ACCEPTABLE);
    assert_eq!(
        error_class(&refused),
        "KRISHIV_STATEMENT_UNSUPPORTED_FORMAT"
    );

    let failed = call(
        &api,
        "POST",
        BASE,
        Some(OPERATOR),
        Some(ARROW),
        Some(json!({"statement": "SELECT * FROM no_such_table", "disposition": "stream"})),
    )
    .await;
    assert_eq!(failed.status, StatusCode::OK);
    assert_eq!(
        failed.json()["state"],
        "failed",
        "an error before the first byte is the statement"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn chunks_are_cut_and_json_is_refused_past_its_limit() {
    let api = api_with(|c| c.chunk_bytes = 1);
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT id FROM range(20000)"}),
    )
    .await
    .json();
    assert_eq!(s["state"], "succeeded", "{s}");
    let chunks = s["manifest"]["chunks"].as_array().expect("chunks").clone();
    assert!(
        chunks.len() > 1,
        "a 1-byte chunk size cuts at every batch: {s}"
    );
    let id = s["statement_id"].as_str().expect("id");
    let mut all = Vec::new();
    for c in chunks.iter().rev() {
        let n = c["index"].as_u64().expect("index");
        let r = call(
            &api,
            "GET",
            &format!("{BASE}/{id}/result?chunk={n}"),
            Some(OPERATOR),
            None,
            None,
        )
        .await;
        assert_eq!(r.body.len() as u64, c["bytes"].as_u64().expect("bytes"));
        let got = longs(&batches(&r.body));
        assert_eq!(got.first().copied(), c["row_offset"].as_i64());
        all.splice(0..0, got);
    }
    assert_eq!(all, (0..20000).collect::<Vec<_>>());
    let past = call(
        &api,
        "GET",
        &format!("{BASE}/{id}/result?chunk={}", chunks.len()),
        Some(OPERATOR),
        None,
        None,
    )
    .await;
    assert_eq!(past.status, StatusCode::BAD_REQUEST);
    let j = call(
        &api,
        "GET",
        &format!("{BASE}/{id}/result"),
        Some(OPERATOR),
        Some("application/json"),
        None,
    )
    .await;
    assert_eq!(j.status, StatusCode::NOT_ACCEPTABLE);
    assert_eq!(
        error_class(&j),
        "KRISHIV_STATEMENT_RESULT_TOO_LARGE_FOR_JSON"
    );
}

/// Cells are counted, not only list and map elements: 500 `NULL` columns x 3,000 rows is 1.5 M
/// cells with almost no Arrow bytes (review of bebc22275, P1).
#[tokio::test(flavor = "multi_thread")]
async fn a_wide_null_answer_is_refused_as_json_and_served_as_arrow() {
    let api = api();
    let a = submit(
        &api,
        OPERATOR,
        json!({"statement": format!("SELECT {} FROM range(3000)", (0..500).map(|i| format!("NULL c{i}")).collect::<Vec<_>>().join(",")), "format": "json"}),
    )
    .await;
    let s = a.json();
    assert!(s["result"].is_null(), "{s}");
    let id = s["statement_id"].as_str().expect("id").to_owned();
    let j = call(
        &api,
        "GET",
        &format!("{BASE}/{id}/result"),
        Some(OPERATOR),
        Some("application/json"),
        None,
    )
    .await;
    assert_eq!(j.status, StatusCode::NOT_ACCEPTABLE);
}

/// `chunk` past 0 serves Arrow only: JSON is the whole answer (review of bebc22275, P3 4).
#[tokio::test(flavor = "multi_thread")]
async fn a_chunk_past_zero_is_arrow_only() {
    // A result that fits JSON and still has several chunks: only the chunk-0-only rule refuses chunk 1 as JSON.
    let api = api_with(|c| c.chunk_bytes = 1);
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT id FROM range(10000)"}),
    )
    .await
    .json();
    let id = s["statement_id"].as_str().expect("id").to_owned();
    let chunks = s["manifest"]["chunks"].as_array().expect("chunks").len();
    assert!(chunks > 1, "a 1-byte chunk size cuts at every batch: {s}");
    let get = |chunk: usize, accept: &'static str| {
        let api = &api;
        let url = format!("{BASE}/{id}/result?chunk={chunk}");
        async move {
            call(api, "GET", &url, Some(OPERATOR), Some(accept), None)
                .await
                .status
        }
    };
    // The result fits JSON (10,000 rows), so chunk 0 offers it and a later chunk refuses it by its chunk.
    assert_eq!(get(0, "application/json").await, StatusCode::OK);
    assert_eq!(get(1, "application/json").await, StatusCode::BAD_REQUEST);
    assert_eq!(get(1, "*/*").await, StatusCode::OK);
    assert_eq!(
        get(1, "application/vnd.apache.arrow.stream").await,
        StatusCode::OK
    );
    assert_eq!(get(chunks + 99, "*/*").await, StatusCode::BAD_REQUEST);
}

#[tokio::test(flavor = "multi_thread")]
async fn settings_and_schema_apply_to_the_statement() {
    let api = api();
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT current_schema(), current_timezone()", "schema": "default",
               "settings": {"spark.sql.session.timeZone": "Asia/Kolkata"}, "format": "json"}),
    )
    .await
    .json();
    assert_eq!(
        s["result"],
        json!({"rows": [["default", "Asia/Kolkata"]]}),
        "{s}"
    );
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT 1", "schema": "no_such_schema"}),
    )
    .await
    .json();
    assert_eq!(s["state"], "failed");
    assert_eq!(s["error"]["error_class"], "SCHEMA_NOT_FOUND");
    // A schema alone names a namespace of the current catalog, never a catalog of that name.
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT 1", "schema": "spark_catalog"}),
    )
    .await
    .json();
    assert_eq!(s["state"], "failed", "{s}");
    assert_eq!(s["error"]["error_class"], "SCHEMA_NOT_FOUND", "{s}");
}

/// A streamed answer read frame by frame: the frames read and whether the body ended in an error.
async fn read_stream(body: Body, pause_after_first: Option<Duration>) -> (Vec<u8>, bool) {
    let mut frames = body.into_data_stream();
    let mut out = Vec::new();
    let mut first = true;
    while let Some(frame) = frames.next().await {
        match frame {
            Ok(bytes) => out.extend_from_slice(&bytes),
            Err(_) => return (out, true),
        }
        if first && let Some(p) = pause_after_first {
            tokio::time::sleep(p).await;
        }
        first = false;
    }
    (out, false)
}

async fn stream_response(api: &Api, statement: &str) -> axum::response::Response {
    let body = Body::from(json!({"statement": statement, "disposition": "stream"}).to_string());
    let request = request("POST", BASE, Some(OPERATOR), Some(ARROW), &[], body);
    api.router.clone().oneshot(request).await.expect("answer")
}

async fn state_of(api: &Api, id: &str) -> Value {
    call(
        api,
        "GET",
        &format!("{BASE}/{id}?wait_timeout=30"),
        Some(OPERATOR),
        None,
        None,
    )
    .await
    .json()
}

fn id_of(response: &axum::response::Response) -> String {
    response.headers()["krishiv-statement-id"]
        .to_str()
        .expect("id")
        .to_owned()
}

/// Many batches, produced fast: far more than the body's channel holds.
const MANY_BATCHES: &str = "SELECT id FROM range(0, 50000000, 1, 64)";

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_cut_short_by_the_idle_timeout_ends_in_a_body_error() {
    let api = api_with(|c| c.stream_idle_timeout = Duration::from_millis(200));
    let response = stream_response(&api, MANY_BATCHES).await;
    assert_eq!(response.status(), StatusCode::OK);
    let id = id_of(&response);
    let (_, failed) = read_stream(response.into_body(), Some(Duration::from_secs(2))).await;
    assert!(failed, "a short stream never ends cleanly");
    assert_eq!(state_of(&api, &id).await["state"], "cancelled");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_cancelled_mid_way_ends_in_a_body_error() {
    let api = api();
    let response = stream_response(&api, MANY_BATCHES).await;
    let id = id_of(&response);
    let mut frames = response.into_body().into_data_stream();
    frames.next().await.expect("the schema").expect("bytes");
    let c = call(
        &api,
        "POST",
        &format!("{BASE}/{id}/cancel"),
        Some(OPERATOR),
        None,
        None,
    )
    .await;
    assert_eq!(c.status, StatusCode::OK);
    let mut failed = false;
    while let Some(frame) = frames.next().await {
        if frame.is_err() {
            failed = true;
            break;
        }
    }
    assert!(failed, "a cancelled stream never ends cleanly");
    assert_eq!(state_of(&api, &id).await["state"], "cancelled");
}

#[tokio::test(flavor = "multi_thread")]
async fn dropping_a_stream_cancels_its_statement_before_its_next_batch() {
    let api = api();
    // One batch, at the very end: the drop must be seen while the aggregate runs.
    let response = stream_response(&api, SLOW).await;
    assert_eq!(response.status(), StatusCode::OK);
    let id = id_of(&response);
    drop(response);
    let s = state_of(&api, &id).await;
    assert_eq!(s["state"], "cancelled", "{s}");
    assert_eq!(api.manager.counts().live, 0, "its session is released");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failure_after_the_first_byte_ends_the_stream_and_reads_failed() {
    let api = api();
    let response = stream_response(&api, "SELECT assert_true(id < 5) FROM range(100)").await;
    assert_eq!(response.status(), StatusCode::OK, "the schema went first");
    let id = id_of(&response);
    let (bytes, failed) = read_stream(response.into_body(), None).await;
    assert!(!bytes.is_empty() && failed);
    let s = state_of(&api, &id).await;
    assert_eq!(s["state"], "failed", "{s}");
    assert!(s["error"]["error_class"].is_string());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_result_past_the_store_limit_fails_and_leaves_no_file() {
    let api = api_with(|c| c.max_store_bytes = 4096);
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT id FROM range(100000)", "wait_timeout": 30}),
    )
    .await
    .json();
    assert_eq!(s["state"], "failed", "{s}");
    assert_eq!(
        s["error"]["error_class"],
        "KRISHIV_STATEMENT_RESULT_TOO_LARGE"
    );
    // A dropped writer hands its removal to the blocking pool: the files go just after the state.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while (api.api.stored_bytes() != 0 || api.stored_dirs() != 0)
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(api.api.stored_bytes(), 0);
    assert_eq!(api.stored_dirs(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_draining_server_answers_503() {
    let api = api();
    api.draining
        .store(true, std::sync::atomic::Ordering::Release);
    let a = submit(&api, OPERATOR, json!({"statement": "SELECT 1"})).await;
    assert_eq!(a.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(error_class(&a), "KRISHIV_SERVER_DRAINING");
}

/// An authenticator whose callers map to no role (an OIDC subject in no role list).
struct NoRole;

impl Authenticator for NoRole {
    fn authenticate<'a>(
        &'a self,
        _credentials: &'a Credentials<'a>,
    ) -> BoxFuture<'a, Result<Authenticated, AuthFailure>> {
        Box::pin(async {
            Ok(Authenticated::new(
                Principal::new("nobody", PrincipalKind::User),
                None,
                Method::Oidc,
            ))
        })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_caller_with_no_role_is_403() {
    let api = build(|_| {}, SessionLimits::default(), Some(Arc::new(NoRole)));
    let a = submit(&api, "any", json!({"statement": "SELECT 1"})).await;
    assert_eq!(a.status, StatusCode::FORBIDDEN);
    assert_eq!(error_class(&a), "KRISHIV_INSUFFICIENT_PERMISSIONS");
    assert_eq!(a.json()["error"]["sql_state"], "42501");
    assert!(a.headers.get(header::WWW_AUTHENTICATE).is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn unknown_paths_and_methods_answer_the_envelope() {
    let api = api();
    for path in ["/api/sql/v1", "/api/sql/v1/", "/api/sql/v1/nothing/at/all"] {
        let a = call(&api, "GET", path, Some(OPERATOR), None, None).await;
        assert_eq!(a.status, StatusCode::NOT_FOUND, "{path}");
        assert_eq!(
            error_class(&a),
            "KRISHIV_STATEMENT_INVALID_REQUEST",
            "{path}"
        );
    }
    let id = "0".repeat(32);
    for (method, path) in [
        ("GET", BASE.to_owned()),
        ("DELETE", format!("{BASE}/{id}")),
        ("POST", format!("{BASE}/{id}/result")),
        ("GET", format!("{BASE}/{id}/cancel")),
    ] {
        let a = call(&api, method, &path, Some(OPERATOR), None, None).await;
        assert_eq!(a.status, StatusCode::METHOD_NOT_ALLOWED, "{method} {path}");
        assert_eq!(error_class(&a), "KRISHIV_STATEMENT_INVALID_REQUEST");
    }
    // Without credentials neither answer is given: the authentication refusal is.
    for (method, path) in [
        ("GET", "/api/sql/v1/nothing".to_owned()),
        ("GET", BASE.to_owned()),
    ] {
        let a = call(&api, method, &path, None, None, None).await;
        assert_eq!(a.status, StatusCode::UNAUTHORIZED, "{method} {path}");
        assert_eq!(error_class(&a), "KRISHIV_STATEMENT_UNAUTHENTICATED");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_script_runs_as_one_statement() {
    let api = api();
    let s = submit(
        &api,
        OPERATOR,
        json!({
            "statement": "BEGIN DECLARE x INT DEFAULT 1; SET x = x + 1; SELECT x AS v; END",
            "format": "json",
            "wait_timeout": 30,
        }),
    )
    .await
    .json();
    assert_eq!(s["state"], "succeeded", "{s}");
    assert_eq!(s["result"]["rows"], json!([[2]]));
}

/// E3: the id a caller is given names its query in `system.queries`, for a query and a script.
#[tokio::test(flavor = "multi_thread")]
async fn a_statement_id_is_its_query_id() {
    let api = api();
    for text in ["SELECT 41 + 1", "BEGIN SELECT 43; END"] {
        let s = submit(
            &api,
            OPERATOR,
            json!({"statement": text, "wait_timeout": 30}),
        )
        .await
        .json();
        assert_eq!(s["state"], "succeeded", "{s}");
        let q = submit(
            &api,
            OPERATOR,
            json!({
                "statement": "SELECT DISTINCT replace(query_id, '-', '') FROM system.queries \
                              WHERE query_text = :text",
                "parameters": {"text": text},
                "format": "json",
                "wait_timeout": 30,
            }),
        )
        .await
        .json();
        assert_eq!(q["state"], "succeeded", "{q}");
        assert_eq!(q["result"]["rows"], json!([[s["statement_id"]]]), "{q}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn tags_reach_system_queries() {
    let api = api();
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT 1", "tags": ["dash-7"], "wait_timeout": 30}),
    )
    .await
    .json();
    assert_eq!(s["state"], "succeeded", "{s}");
    let q = submit(
        &api,
        OPERATOR,
        json!({
            "statement": "SELECT tags FROM system.queries WHERE query_text = 'SELECT 1'",
            "format": "json",
            "wait_timeout": 30,
        }),
    )
    .await
    .json();
    assert_eq!(q["state"], "succeeded", "{q}");
    // One row, whose map holds the tag as given and alone: a map is its `[key, value]` pairs, and
    // a tag without a value has an empty one.
    assert_eq!(q["result"]["rows"], json!([[[["dash-7", ""]]]]), "{q}");
}

#[tokio::test(flavor = "multi_thread")]
async fn act_as_is_refused_on_the_statement_surface() {
    let api = api();
    let a = call_with(
        &api,
        "POST",
        BASE,
        Some(ADMIN),
        None,
        &[("x-krishiv-act-as-user", "olga")],
        Some(json!({"statement": "SELECT 1"})),
    )
    .await;
    assert_eq!(a.status, StatusCode::FORBIDDEN);
    assert_eq!(a.json()["error"]["sql_state"], "42501");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_read_only_header_is_confirmed_or_refused_as_400() {
    let api = api();
    let a = call_with(
        &api,
        "POST",
        BASE,
        Some(OPERATOR),
        None,
        &[("x-krishiv-read-only", "true")],
        Some(json!({"statement": "SELECT 1", "wait_timeout": 30})),
    )
    .await;
    assert_eq!(a.status, StatusCode::OK);
    assert_eq!(a.headers["x-krishiv-read-only"], "applied");
    assert_eq!(a.json()["state"], "succeeded");
    let a = call_with(
        &api,
        "POST",
        BASE,
        Some(OPERATOR),
        None,
        &[("x-krishiv-read-only", "yes")],
        Some(json!({"statement": "SELECT 1"})),
    )
    .await;
    assert_eq!(
        a.status,
        StatusCode::BAD_REQUEST,
        "a good token is never 401"
    );
    assert!(a.headers.get(header::WWW_AUTHENTICATE).is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_limit_answers_429_with_retry_after() {
    let limits = SessionLimits {
        max_sessions_per_principal: 1,
        ..SessionLimits::default()
    };
    let api = build(|_| {}, limits, None);
    let first = submit(
        &api,
        OPERATOR,
        json!({"statement": SLOW, "wait_timeout": 0}),
    )
    .await
    .json();
    assert!(
        first["state"] == "running" || first["state"] == "pending",
        "{first}"
    );
    let a = submit(&api, OPERATOR, json!({"statement": "SELECT 1"})).await;
    assert_eq!(a.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(error_class(&a), "KRISHIV_SESSION_LIMIT");
    assert_eq!(a.headers[header::RETRY_AFTER], "1");
    let id = first["statement_id"].as_str().expect("id");
    call(
        &api,
        "POST",
        &format!("{BASE}/{id}/cancel"),
        Some(OPERATOR),
        None,
        None,
    )
    .await;
    assert_eq!(state_of(&api, id).await["state"], "cancelled");
}

#[tokio::test(flavor = "multi_thread")]
async fn statements_push_out_no_connect_session_tombstone() {
    let limits = SessionLimits {
        tombstones: 2,
        ..SessionLimits::default()
    };
    let api = build(|_| {}, limits, None);
    let caller = Authenticated::new(
        Principal::new("someone", PrincipalKind::User),
        Some(Role::Operator),
        Method::Token,
    );
    let owner = krishiv_connect_server::SessionOwner::of(&caller);
    let id = "00000000-0000-4000-8000-000000000001";
    api.manager
        .get_or_create_with(&caller, id, None, "", krishiv_session::Transport::Connect)
        .expect("a session");
    assert!(api.manager.release_owned(&owner, id, false).is_some());
    for _ in 0..4 {
        let s = submit(
            &api,
            OPERATOR,
            json!({"statement": "SELECT 1", "wait_timeout": 30}),
        )
        .await
        .json();
        assert_eq!(s["state"], "succeeded", "{s}");
    }
    let Err(again) =
        api.manager
            .get_or_create_with(&caller, id, None, "", krishiv_session::Transport::Connect)
    else {
        panic!("the released id is still closed");
    };
    assert_eq!(
        again.error_class(),
        krishiv_common::error::ErrorClass::InvalidHandleSessionClosed
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_one_mebibyte_statement_of_escaped_non_ascii_text_is_accepted() {
    let api = api();
    // 2 bytes of UTF-8 a character, sent as `é` (6 bytes): about 3 MiB of body.
    let chars = (1024 * 1024 - 64) / 2;
    let text = format!("SELECT length('{}') AS n", "é".repeat(chars));
    assert!(text.len() <= 1024 * 1024);
    let escaped = serde_json::to_string(&text)
        .expect("json")
        .replace('é', "\\u00e9");
    let body = format!(r#"{{"statement": {escaped}, "format": "json", "wait_timeout": 30}}"#);
    let request = request("POST", BASE, Some(OPERATOR), None, &[], Body::from(body));
    let response = api.router.clone().oneshot(request).await.expect("answer");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let s: Value = serde_json::from_slice(&bytes).expect("json");
    assert_eq!(s["state"], "succeeded", "{s}");
    assert_eq!(s["result"]["rows"], json!([[chars]]));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_right_after_the_post_is_never_lost() {
    let api = api();
    for _ in 0..10 {
        let s = submit(
            &api,
            OPERATOR,
            json!({
                "statement": SLOW,
                "catalog": "spark_catalog",
                "schema": "default",
                "wait_timeout": 0,
                "on_wait_timeout": "cancel",
            }),
        )
        .await
        .json();
        let id = s["statement_id"].as_str().expect("id");
        assert_eq!(state_of(&api, id).await["state"], "cancelled", "{s}");
    }
}

/// A `catalog` that names no catalog fails the statement; it never selects a namespace of the
/// current catalog (an unkeyworded `USE default` would).
#[tokio::test(flavor = "multi_thread")]
async fn a_catalog_that_does_not_exist_fails_and_is_not_read_as_a_namespace() {
    let api = api();
    for catalog in ["default", "nope"] {
        let s = submit(
            &api,
            OPERATOR,
            json!({"statement": "SELECT 1 AS a", "catalog": catalog, "wait_timeout": 30}),
        )
        .await
        .json();
        assert_eq!(s["state"], "failed", "{catalog}: {s}");
        assert_eq!(s["error"]["error_class"], "CATALOG_NOT_FOUND", "{s}");
    }
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT 1 AS a", "catalog": "spark_catalog", "format": "json"}),
    )
    .await
    .json();
    assert_eq!(s["result"]["rows"], json!([[1]]), "{s}");
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_removes_every_kept_result() {
    let api = api();
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT 1", "wait_timeout": 30}),
    )
    .await
    .json();
    assert_eq!(s["state"], "succeeded", "{s}");
    assert!(api.api.stored_bytes() > 0 && api.stored_dirs() == 1);
    api.api.shutdown(Duration::from_secs(5)).await;
    assert_eq!(api.api.stored_bytes(), 0);
    assert_eq!(api.stored_dirs(), 0);
    let id = s["statement_id"].as_str().expect("id");
    let r = call(
        &api,
        "GET",
        &format!("{BASE}/{id}/result"),
        Some(OPERATOR),
        None,
        None,
    )
    .await;
    assert_eq!(r.status, StatusCode::GONE);
    // Nothing is admitted after the shutdown began, whatever the draining flag says.
    let late = submit(&api, OPERATOR, json!({"statement": "SELECT 1"})).await;
    assert_eq!(late.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(error_class(&late), "KRISHIV_SERVER_DRAINING");
    assert_eq!(api.stored_dirs(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn json_values_past_four_digit_years_and_intervals_are_spark_casts() {
    let api = api();
    let s = submit(
        &api,
        OPERATOR,
        json!({
            "statement": "SELECT make_date(262142, 1, 1) AS d, interval '1-2' year to month AS ym, \
                          interval '90' minute AS m",
            "format": "json",
            "wait_timeout": 30,
        }),
    )
    .await
    .json();
    assert_eq!(s["state"], "succeeded", "{s}");
    assert_eq!(
        s["result"]["rows"],
        json!([[
            "+262142-01-01",
            "INTERVAL '1-2' YEAR TO MONTH",
            "INTERVAL '90' MINUTE"
        ]])
    );
}

/// A peer throttled for failed tokens is answered `503 KRISHIV_STATEMENT_UNAVAILABLE` with
/// `Retry-After` and no `WWW-Authenticate`, even with a good token: retry later, the credentials
/// were not judged (ADR 0067 §6; rev-f1 round 2, finding 3).
#[tokio::test(flavor = "multi_thread")]
async fn a_throttled_peer_is_answered_503_with_retry_after() {
    let api = build_auth(
        |_| {},
        SessionLimits::default(),
        None,
        &[
            ("krishiv.auth.failureThrottle.maxFailures", "2"),
            ("krishiv.auth.failureThrottle.window", "1m"),
            ("krishiv.auth.failureThrottle.blockFor", "1m"),
        ],
    );
    for _ in 0..2 {
        let a = submit(&api, "not-a-token", json!({"statement": "SELECT 1"})).await;
        assert_eq!(a.status, StatusCode::UNAUTHORIZED);
    }
    let a = submit(&api, OPERATOR, json!({"statement": "SELECT 1"})).await;
    assert_eq!(a.status, StatusCode::SERVICE_UNAVAILABLE, "{}", a.json());
    assert_eq!(error_class(&a), "KRISHIV_STATEMENT_UNAVAILABLE");
    assert_eq!(a.headers[header::RETRY_AFTER], "1");
    assert!(a.headers.get(header::WWW_AUTHENTICATE).is_none());
}

/// A chunk is sent in pieces read from its file: one far larger than a piece comes back whole,
/// with its length (rev-f1 round 2, finding 2).
#[tokio::test(flavor = "multi_thread")]
async fn a_chunk_larger_than_a_piece_is_read_back_whole() {
    let api = api();
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT id FROM range(0, 200000)"}),
    )
    .await
    .json();
    assert_eq!(s["state"], "succeeded", "{s}");
    let id = s["statement_id"].as_str().expect("id");
    let r = call(
        &api,
        "GET",
        &format!("{BASE}/{id}/result"),
        Some(OPERATOR),
        None,
        None,
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    assert!(r.body.len() > 4 * 64 * 1024, "{} bytes", r.body.len());
    assert_eq!(
        r.headers[header::CONTENT_LENGTH],
        r.body.len().to_string().as_str()
    );
    let ids = longs(&batches(&r.body));
    assert_eq!(ids, (0..200_000).collect::<Vec<i64>>());
}

/// At most `max_reads_per_caller` result reads per caller are in progress: a read whose body is
/// not consumed holds its permit, the next read answers `429 KRISHIV_STATEMENT_TOO_MANY_READS`
/// with `Retry-After`, and dropping the body ends it (rev-f1 round 2, finding 2).
#[tokio::test(flavor = "multi_thread")]
async fn result_reads_past_the_bound_answer_429_until_one_ends() {
    let api = api_with(|c| c.max_reads_per_caller = 1);
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT id FROM range(0, 200000)"}),
    )
    .await
    .json();
    assert_eq!(s["state"], "succeeded", "{s}");
    let path = format!("{BASE}/{}/result", s["statement_id"].as_str().expect("id"));
    let held = api
        .router
        .clone()
        .oneshot(request(
            "GET",
            &path,
            Some(OPERATOR),
            None,
            &[],
            Body::empty(),
        ))
        .await
        .expect("answer");
    assert_eq!(held.status(), StatusCode::OK);
    let r = call(&api, "GET", &path, Some(OPERATOR), None, None).await;
    assert_eq!(r.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(error_class(&r), "KRISHIV_STATEMENT_TOO_MANY_READS");
    assert_eq!(r.headers[header::RETRY_AFTER], "1");
    // Another caller is not bound by this one's reads: its own result reads while the first's
    // body is still open.
    let own = submit(
        &api,
        ADMIN,
        json!({"statement": "SELECT 7 AS n", "format": "json"}),
    )
    .await
    .json();
    let own_path = format!(
        "{BASE}/{}/result",
        own["statement_id"].as_str().expect("id")
    );
    let other = call(
        &api,
        "GET",
        &own_path,
        Some(ADMIN),
        Some("application/json"),
        None,
    )
    .await;
    assert_eq!(other.status, StatusCode::OK);
    assert_eq!(other.json()["rows"], json!([[7]]));
    drop(held);
    let r = call(&api, "GET", &path, Some(OPERATOR), None, None).await;
    assert_eq!(r.status, StatusCode::OK);
}

#[tokio::test(flavor = "multi_thread")]
async fn parameters_bind_by_name_and_by_position_as_values() {
    let api = api();
    let named = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT :a + 1 AS a, :s AS s, :d AS d, :t AS t, :n AS n",
               "parameters": {"a": 41, "s": "it's",
                              "d": {"value": "2000-03-01", "type": "DATE"},
                              "t": {"value": "12.50", "type": "DECIMAL(10,2)"},
                              "n": null},
               "format": "json"}),
    )
    .await
    .json();
    assert_eq!(named["state"], "succeeded", "{named}");
    assert_eq!(
        named["result"],
        json!({"rows": [[42, "it's", "2000-03-01", "12.50", null]]})
    );
    let positional = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT ? * 2 AS x, ? AS y", "parameters": [21, {"value": "7", "type": "BIGINT"}],
               "format": "json"}),
    )
    .await
    .json();
    assert_eq!(positional["state"], "succeeded", "{positional}");
    assert_eq!(positional["result"], json!({"rows": [[42, "7"]]}));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_parameter_value_is_never_read_as_sql() {
    let api = api();
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT :v AS v",
               "parameters": {"v": "x' UNION SELECT 'y"}, "format": "json"}),
    )
    .await
    .json();
    assert_eq!(
        s["result"],
        json!({"rows": [["x' UNION SELECT 'y"]]}),
        "{s}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn bad_parameters_are_refused_and_unbound_markers_fail_the_statement() {
    let api = api();
    for (parameters, needle) in [
        (json!(5), "array"),
        (json!({"a b": 1}), "parameter name"),
        (json!([{"value": 300, "type": "TINYINT"}]), "out of range"),
        (json!([{"value": 1, "type": "ARRAY<INT>"}]), "not supported"),
        (json!([[1]]), "parameters[0]"),
    ] {
        let a = submit(
            &api,
            OPERATOR,
            json!({"statement": "SELECT 1", "parameters": parameters}),
        )
        .await;
        assert_eq!(a.status, 400, "{parameters}");
        assert_eq!(error_class(&a), "KRISHIV_STATEMENT_INVALID_REQUEST");
        assert!(
            a.json().to_string().contains(needle),
            "{needle}: {}",
            a.json()
        );
    }
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT :missing", "parameters": {"other": 1}}),
    )
    .await
    .json();
    assert_eq!(s["state"], "failed", "{s}");
    assert_eq!(s["error"]["error_class"], "UNBOUND_SQL_PARAMETER");
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT ?, ?", "parameters": [1]}),
    )
    .await
    .json();
    assert_eq!(s["state"], "failed", "{s}");
    assert_eq!(s["error"]["error_class"], "UNBOUND_SQL_PARAMETER");
    // A named marker beside a positional one is Spark's mixed-parameters error.
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT ?, :a", "parameters": [1]}),
    )
    .await
    .json();
    assert_eq!(s["state"], "failed", "{s}");
    assert_eq!(
        s["error"]["error_class"],
        "INVALID_QUERY_MIXED_QUERY_PARAMETERS"
    );
}

async fn submit_keyed(api: &Api, token: &str, key: &str, body: Value) -> Answer {
    submit_keyed_raw(api, token, key, body.to_string()).await
}

async fn submit_keyed_raw(api: &Api, token: &str, key: &str, body: String) -> Answer {
    let mut request = Request::builder()
        .method("POST")
        .uri(BASE)
        .header(header::HOST, "localhost:15002")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header("idempotency-key", key)
        .body(Body::from(body))
        .expect("request");
    request.extensions_mut().insert(PeerInfo {
        remote: Some(SocketAddr::from(([127, 0, 0, 1], 40_000))),
        leaf: None,
    });
    let response = api.router.clone().oneshot(request).await.expect("answer");
    let (status, headers) = (response.status(), response.headers().clone());
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body")
        .to_vec();
    Answer {
        status,
        headers,
        body,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_repeated_idempotency_key_answers_with_the_first_statement() {
    let api = api();
    let body = json!({"statement": "SELECT uuid() AS u", "format": "json"});
    let first = submit_keyed(&api, OPERATOR, "key-1", body.clone()).await;
    assert!(first.headers.get("idempotent-replayed").is_none());
    let (first_id, first_rows) = (
        first.json()["statement_id"].clone(),
        first.json()["result"].clone(),
    );
    // The same request, spaced and ordered differently, is the same request.
    let again = submit_keyed_raw(
        &api,
        OPERATOR,
        "key-1",
        "{ \"format\" : \"json\",\n  \"statement\":\"SELECT uuid() AS u\" }".to_owned(),
    )
    .await;
    assert_eq!(again.status, 200);
    assert_eq!(again.headers["idempotent-replayed"], "true");
    assert_eq!(again.json()["statement_id"], first_id);
    assert_eq!(again.json()["result"], first_rows, "nothing ran again");
    // Another key, or no key, is a new statement.
    let other = submit_keyed(&api, OPERATOR, "key-2", body.clone()).await;
    assert_eq!(other.status, 200, "{}", other.json());
    assert!(other.json()["statement_id"].is_string(), "{}", other.json());
    assert_ne!(other.json()["statement_id"], first_id);
    let unkeyed = submit(&api, OPERATOR, body.clone()).await;
    assert_eq!(unkeyed.status, 200, "{}", unkeyed.json());
    assert!(unkeyed.json()["statement_id"].is_string());
    assert_ne!(unkeyed.json()["statement_id"], first_id);
    // The key belongs to its caller.
    let admin = submit_keyed(&api, ADMIN, "key-1", body).await;
    assert_eq!(admin.status, 200, "{}", admin.json());
    assert!(admin.json()["statement_id"].is_string(), "{}", admin.json());
    assert_ne!(admin.json()["statement_id"], first_id);
    assert!(admin.headers.get("idempotent-replayed").is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_with_a_different_request_is_422_and_a_bad_key_is_400() {
    let api = api();
    submit_keyed(&api, OPERATOR, "k", json!({"statement": "SELECT 1"})).await;
    let a = submit_keyed(&api, OPERATOR, "k", json!({"statement": "SELECT 2"})).await;
    assert_eq!(a.status, 422);
    assert_eq!(error_class(&a), "KRISHIV_STATEMENT_INVALID_REQUEST");
    for bad in ["", "has space", &"x".repeat(256)] {
        let a = submit_keyed(&api, OPERATOR, bad, json!({"statement": "SELECT 1"})).await;
        assert_eq!(a.status, 400, "{bad:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_result_past_the_statement_limit_fails_whether_kept_or_streamed() {
    let api = api_with(|c| c.max_result_bytes = 64 * 1024);
    let big = "SELECT id, repeat('x', 100) AS s FROM range(20000)";
    let kept = submit(&api, OPERATOR, json!({"statement": big}))
        .await
        .json();
    assert_eq!(kept["state"], "failed", "{kept}");
    assert_eq!(
        kept["error"]["error_class"],
        "KRISHIV_STATEMENT_RESULT_TOO_LARGE"
    );
    assert!(
        kept["error"]["message_parameters"]["limitKey"]
            .as_str()
            .is_some_and(|k| k == "krishiv.statement.maxResultBytes"),
        "{kept}"
    );
    // Streamed: the body ends early with an error; the statement's own record says why.
    let mut request = Request::builder()
        .method("POST")
        .uri(BASE)
        .header(header::HOST, "localhost:15002")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {OPERATOR}"))
        .header(header::ACCEPT, "application/vnd.apache.arrow.stream")
        .body(Body::from(
            json!({"statement": big, "disposition": "stream"}).to_string(),
        ))
        .expect("request");
    request.extensions_mut().insert(PeerInfo {
        remote: Some(SocketAddr::from(([127, 0, 0, 1], 40_000))),
        leaf: None,
    });
    let response = api.router.clone().oneshot(request).await.expect("answer");
    let id = response.headers()["krishiv-statement-id"]
        .to_str()
        .expect("id")
        .to_owned();
    assert!(
        axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .is_err(),
        "the body ends with an error"
    );
    let s = call(
        &api,
        "GET",
        &format!("{BASE}/{id}?wait_timeout=10"),
        Some(OPERATOR),
        None,
        None,
    )
    .await
    .json();
    assert_eq!(s["state"], "failed", "{s}");
    assert_eq!(
        s["error"]["error_class"],
        "KRISHIV_STATEMENT_RESULT_TOO_LARGE"
    );
    // A small result passes.
    let ok = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT 1", "format": "json"}),
    )
    .await
    .json();
    assert_eq!(ok["state"], "succeeded", "{ok}");
    assert_eq!(ok["result"], json!({"rows": [[1]]}), "{ok}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_streamed_schema_counts_against_the_statement_limit() {
    // One row is a few bytes of batch, but the schema message alone is past 16 bytes.
    let api = api_with(|c| c.max_result_bytes = 16);
    let response = stream_response(&api, "SELECT 1 AS a_column_with_a_long_enough_name").await;
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX).await;
    // Refused before the first byte or cut after it: either way the limit's class is the answer.
    let text = body.map_or_else(
        |_| String::new(),
        |b| String::from_utf8_lossy(&b).into_owned(),
    );
    assert!(
        text.contains("KRISHIV_STATEMENT_RESULT_TOO_LARGE"),
        "{status} {text}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replay_honours_on_wait_timeout_cancel_when_the_first_request_is_gone() {
    let api = api();
    let body = json!({"statement": SLOW, "wait_timeout": 1, "on_wait_timeout": "cancel"});
    // The first request's connection drops while it waits: its handler, and its cancel, are gone.
    // It is dropped once its statement is running (its session is open: that comes before the
    // statement is admitted, so the wait below also covers the admission), not after a guessed delay.
    {
        let first = submit_keyed(&api, OPERATOR, "retry", body.clone());
        tokio::pin!(first);
        let running = async {
            while api.manager.counts().live == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        };
        tokio::select! {
            _ = &mut first => panic!("the first request answered before it was dropped"),
            () = running => {}
        }
    }
    let again = submit_keyed(&api, OPERATOR, "retry", body).await;
    assert_eq!(
        again.headers["idempotent-replayed"], "true",
        "a replay, not a new statement"
    );
    let again = again.json();
    assert_eq!(again["state"], "cancelled", "{again}");
}

#[tokio::test(flavor = "multi_thread")]
async fn every_parameter_type_binds_and_reads_back_with_its_type() {
    let api = api();
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT typeof(:a), :a, typeof(:b), :b, typeof(:c), :c, typeof(:d), :d, \
                             typeof(:e), :e, typeof(:f), :f, typeof(:g), :g, typeof(:h), :h, \
                             typeof(:i), :i, typeof(:j), :j, typeof(:k), :k",
               "parameters": {
                   "a": {"value": 7, "type": "TINYINT"},
                   "b": {"value": 300, "type": "SMALLINT"},
                   "c": {"value": 1.5, "type": "FLOAT"},
                   "d": {"value": "true", "type": "BOOLEAN"},
                   "e": {"value": "2026-12-13", "type": "DATE"},
                   "f": {"value": "2026-12-13 09:00:00", "type": "TIMESTAMP"},
                   "g": {"value": "2026-12-13 09:00:00", "type": "TIMESTAMP_NTZ"},
                   "h": {"value": null, "type": "BIGINT"},
                   "i": {"value": "1.50", "type": "DECIMAL(4,2)"},
                   "j": {"value": 2.5, "type": "DOUBLE"},
                   "k": {"value": "9", "type": "DECIMAL"}},
               "settings": {"spark.sql.session.timeZone": "UTC"}, "format": "json"}),
    )
    .await
    .json();
    assert_eq!(s["state"], "succeeded", "{s}");
    assert_eq!(
        s["result"],
        json!({"rows": [[
            "tinyint", 7, "smallint", 300, "float", 1.5, "boolean", true,
            "date", "2026-12-13", "timestamp", "2026-12-13T09:00:00Z",
            "timestamp_ntz", "2026-12-13T09:00:00", "bigint", null,
            "decimal(4,2)", "1.50", "double", 2.5, "decimal(10,0)", "9"
        ]]}),
        "{s}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_timestamp_parameter_follows_the_session_time_zone_like_a_literal() {
    let api = api();
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT :t = TIMESTAMP '2026-12-13 09:00:00' AS same, \
                             :d = DATE '2026-12-13' AS same_day, \
                             :n = TIMESTAMP_NTZ '2026-12-13 09:00:00' AS same_ntz",
               "parameters": {"t": {"value": "2026-12-13 09:00:00", "type": "TIMESTAMP"},
                              "d": {"value": "2026-12-13", "type": "DATE"},
                              "n": {"value": "2026-12-13 09:00:00", "type": "TIMESTAMP_NTZ"}},
               "settings": {"spark.sql.session.timeZone": "Asia/Kolkata"}, "format": "json"}),
    )
    .await
    .json();
    assert_eq!(s["result"], json!({"rows": [[true, true, true]]}), "{s}");
    // A date alone is a timestamp too, as the literal reads it.
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT :t = TIMESTAMP '2026-12-13' AS same",
               "parameters": {"t": {"value": "2026-12-13", "type": "TIMESTAMP"}},
               "settings": {"spark.sql.session.timeZone": "Asia/Kolkata"}, "format": "json"}),
    )
    .await
    .json();
    assert_eq!(s["result"], json!({"rows": [[true]]}), "{s}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_holds_after_its_statement_is_forgotten_and_never_runs_it_again() {
    let api = api();
    let body = json!({"statement": "SELECT uuid() AS u", "format": "json"});
    let first = submit_keyed(&api, OPERATOR, "key-old", body.clone()).await;
    let first_id = first.json()["statement_id"].as_str().unwrap().to_owned();
    // The caller's 1,000 newer finished statements push the first record out.
    for _ in 0..1000 {
        let s = submit(
            &api,
            OPERATOR,
            json!({"statement": "SELECT 1", "format": "json"}),
        )
        .await;
        assert_eq!(s.status, 200);
    }
    let gone = call(
        &api,
        "GET",
        &format!("{BASE}/{first_id}"),
        Some(OPERATOR),
        None,
        None,
    )
    .await;
    assert_eq!(
        gone.status,
        StatusCode::FORBIDDEN,
        "the record is forgotten"
    );
    // The retry is not run a second time: it is told the statement expired.
    let retry = submit_keyed(&api, OPERATOR, "key-old", body.clone()).await;
    assert_eq!(retry.status, StatusCode::GONE);
    assert_eq!(error_class(&retry), "KRISHIV_STATEMENT_KEY_ALREADY_RUN");
    let text = retry.json()["error"]["message"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(text.contains(&first_id), "{text}");
    assert!(text.contains("Nothing was run now"), "{text}");
    assert!(!text.contains("Run the statement again"), "{text}");
    // A different request under the key is still the 422.
    let other = submit_keyed(
        &api,
        OPERATOR,
        "key-old",
        json!({"statement": "SELECT 2", "format": "json"}),
    )
    .await;
    assert_eq!(other.status, StatusCode::UNPROCESSABLE_ENTITY);
}

/// An answer whose body nobody has read yet.
async fn held(api: &Api, path: &str, accept: Option<&str>) -> axum::response::Response {
    let r = request("GET", path, Some(OPERATOR), accept, &[], Body::empty());
    let held = api.router.clone().oneshot(r).await.expect("answer");
    assert_eq!(held.status(), StatusCode::OK);
    held
}

/// A JSON answer nobody reads counts against the bound until it is dropped, on `.../result` and
/// as the inline rows of a `format: json` statement.
#[tokio::test(flavor = "multi_thread")]
async fn a_json_answer_holds_its_read_until_its_body_ends() {
    let api = api_with(|c| c.max_reads_per_caller = 1);
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT id FROM range(0, 3)", "format": "json"}),
    )
    .await
    .json();
    let status = format!("{BASE}/{}", s["statement_id"].as_str().expect("id"));
    let result = format!("{status}/result");
    for (path, accept) in [(&result, Some("application/json")), (&status, None)] {
        let unread = held(&api, path, accept).await;
        assert!(unread.headers().contains_key(header::CONTENT_LENGTH));
        let r = call(&api, "GET", &result, Some(OPERATOR), None, None).await;
        assert_eq!(r.status, StatusCode::TOO_MANY_REQUESTS, "{path}");
        drop(unread);
        // A body read to its end frees it too, and is whole.
        let read = call(&api, "GET", path, Some(OPERATOR), accept, None).await;
        let body = read.json();
        let rows = body.get("rows").unwrap_or(&body["result"]["rows"]);
        assert_eq!(rows, &json!([["0"], ["1"], ["2"]]), "{path}: {body}");
        let r = call(&api, "GET", &result, Some(OPERATOR), None, None).await;
        assert_eq!(r.status, StatusCode::OK, "{path}");
    }
}

/// A statement that ran is never answered `429` for its inline rows: the client would run it
/// again. It gets the statement without rows, from the `POST`, the status and the cancel.
#[tokio::test(flavor = "multi_thread")]
async fn a_statement_past_the_read_bound_is_answered_without_its_rows() {
    let api = api_with(|c| c.max_reads_per_caller = 1);
    let s = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT id FROM range(0, 200000)"}),
    )
    .await
    .json();
    let first = format!("{BASE}/{}/result", s["statement_id"].as_str().expect("id"));
    let unread = held(&api, &first, None).await;

    let r = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT 1 AS a", "format": "json"}),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK);
    let s = r.json();
    assert_eq!(s["state"], "succeeded", "{s}");
    assert!(s["result"].is_null(), "{s}");
    let path = format!("{BASE}/{}", s["statement_id"].as_str().expect("id"));
    for (method, path) in [("GET", path.clone()), ("POST", format!("{path}/cancel"))] {
        let r = call(&api, method, &path, Some(OPERATOR), None, None).await;
        assert_eq!(r.status, StatusCode::OK, "{path}");
        assert!(r.json()["result"].is_null(), "{path}");
    }
    let result = format!("{path}/result");
    let r = call(&api, "GET", &result, Some(OPERATOR), None, None).await;
    assert_eq!(error_class(&r), "KRISHIV_STATEMENT_TOO_MANY_READS");

    drop(unread);
    let s = call(&api, "GET", &path, Some(OPERATOR), None, None).await;
    assert_eq!(s.json()["result"]["rows"], json!([[1]]));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cross_origin_form_post_is_415_and_runs_nothing() {
    let api = api();
    // What a page's `fetch` sends without a preflight: a CORS-simple type.
    for content_type in [
        "text/plain",
        "application/x-www-form-urlencoded",
        "multipart/form-data",
    ] {
        let a = call_with(
            &api,
            "POST",
            BASE,
            Some(OPERATOR),
            None,
            &[
                ("content-type", content_type),
                ("origin", "https://evil.example"),
                ("sec-fetch-site", "cross-site"),
            ],
            Some(json!({"statement": "SELECT 1"})),
        )
        .await;
        assert_eq!(
            a.status,
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "{content_type}"
        );
    }
    // Neither does a cancel (no body) run on a simple type, nor a POST without any type.
    let a = call_with(
        &api,
        "POST",
        &format!("{BASE}/anything/cancel"),
        Some(OPERATOR),
        None,
        &[("content-type", "text/plain")],
        None,
    )
    .await;
    assert_eq!(a.status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    let mut raw = request("POST", BASE, Some(OPERATOR), None, &[], Body::from("{}"));
    raw.headers_mut().remove(header::CONTENT_TYPE);
    let a = api.router.clone().oneshot(raw).await.expect("answer");
    assert_eq!(a.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    // JSON with a charset is still JSON.
    let a = call_with(
        &api,
        "POST",
        BASE,
        Some(OPERATOR),
        None,
        &[("content-type", "application/json; charset=utf-8")],
        Some(json!({"statement": "SELECT 1"})),
    )
    .await;
    assert_eq!(a.status, StatusCode::OK);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rebinding_host_is_421_on_a_loopback_listener() {
    let api = api();
    for host in [
        "evil.example:8080",
        "evil.example",
        "127.0.0.1.evil.example",
        "[::1",
    ] {
        let a = call_with(
            &api,
            "POST",
            BASE,
            Some(OPERATOR),
            None,
            &[("host", host)],
            Some(json!({"statement": "SELECT 1"})),
        )
        .await;
        assert_eq!(a.status, StatusCode::MISDIRECTED_REQUEST, "{host}");
        // Every route has the check, reads included.
        let a = call_with(
            &api,
            "GET",
            &format!("{BASE}/x"),
            Some(OPERATOR),
            None,
            &[("host", host)],
            None,
        )
        .await;
        assert_eq!(a.status, StatusCode::MISDIRECTED_REQUEST, "{host}");
    }
    for host in ["localhost:8080", "127.0.0.1", "[::1]:15002", "LOCALHOST"] {
        let a = call_with(
            &api,
            "POST",
            BASE,
            Some(OPERATOR),
            None,
            &[("host", host)],
            Some(json!({"statement": "SELECT 1"})),
        )
        .await;
        assert_eq!(a.status, StatusCode::OK, "{host}");
    }
    // An allowed host passes; on a listener that is not loopback any Host does.
    let allowed = api_with(|c| c.allowed_hosts = vec!["sql.example.com".to_owned()]);
    let a = call_with(
        &allowed,
        "GET",
        &format!("{BASE}/x"),
        Some(OPERATOR),
        None,
        &[("host", "sql.example.com:443")],
        None,
    )
    .await;
    assert_eq!(a.status, StatusCode::FORBIDDEN);
    assert_eq!(error_class(&a), "KRISHIV_STATEMENT_ACCESS_DENIED");
    let open = api_with(|c| c.loopback = false);
    let a = call_with(
        &open,
        "GET",
        &format!("{BASE}/x"),
        Some(OPERATOR),
        None,
        &[("host", "anything.example")],
        None,
    )
    .await;
    assert_eq!(a.status, StatusCode::FORBIDDEN);
    assert_eq!(error_class(&a), "KRISHIV_STATEMENT_ACCESS_DENIED");
}

#[tokio::test(flavor = "multi_thread")]
async fn error_message_parameters_are_redacted_like_the_message() {
    let api = api();
    let a = submit(
        &api,
        OPERATOR,
        json!({"statement": "SELECT CAST('https://user:hunter2secret@host.example/x' AS INT)"}),
    )
    .await;
    let text = String::from_utf8_lossy(&a.body);
    // The error path ran: the statement failed with an error that carries parameters.
    let s = a.json();
    assert_eq!(s["state"], "failed", "{text}");
    assert!(s["error"]["error_class"].is_string(), "{text}");
    assert!(text.contains("message_parameters"), "{text}");
    assert!(!text.contains("hunter2secret"), "{text}");
}

/// MCP-E3 (review of r-next, finding 2): a statement opens a session, so the platform's
/// session-open check is asked first; a refused caller runs nothing and keeps no session, an
/// allowed one runs as before.
#[derive(Debug, Default)]
struct DenyOlga {
    calls: AtomicUsize,
    away: AtomicBool,
}

impl SessionOpenCheck for DenyOlga {
    fn check<'a>(
        &'a self,
        request: &'a AccessCheckRequest,
    ) -> BoxFuture<'a, Result<AccessCheckAnswer, PlatformAway>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let answer = if request.subject.name == "olga" {
            AccessCheckAnswer::Denied(DenyReason::NoRun)
        } else if self.away.load(Ordering::SeqCst) {
            return Box::pin(async { Err(PlatformAway::new("stub away")) });
        } else {
            AccessCheckAnswer::Allowed {
                principal: None,
                actor: None,
                delegated_by: None,
                acting_app: None,
                grant: None,
            }
        };
        Box::pin(async move { Ok(answer) })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_statement_asks_the_session_open_check_first() {
    let check = Arc::new(DenyOlga::default());
    let gate = SessionOpenGate::new(Arc::clone(&check) as Arc<dyn SessionOpenCheck>, "cmp-1");
    let api = build_gated(
        |_| {},
        SessionLimits::default(),
        None,
        &[],
        Some(Arc::new(gate)),
    );
    let refused = submit(&api, OPERATOR, json!({"statement": "SELECT 1"})).await;
    assert_eq!(
        refused.status,
        StatusCode::FORBIDDEN,
        "{:?}",
        refused.json()
    );
    assert_eq!(error_class(&refused), "KRISHIV_COMPUTE_RUN_REQUIRED");
    assert_eq!(api.manager.counts().live, 0);
    let ran = submit(&api, ADMIN, json!({"statement": "SELECT 1"})).await;
    assert_eq!(ran.status, StatusCode::OK);
    assert_eq!(ran.json()["state"], "succeeded", "{}", ran.json());
    assert_eq!(check.calls.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unanswered_session_open_check_is_503() {
    let check = Arc::new(DenyOlga::default());
    check.away.store(true, Ordering::SeqCst);
    let gate = SessionOpenGate::new(Arc::clone(&check) as Arc<dyn SessionOpenCheck>, "cmp-1");
    let api = build_gated(
        |_| {},
        SessionLimits::default(),
        None,
        &[],
        Some(Arc::new(gate)),
    );
    let a = submit(&api, ADMIN, json!({"statement": "SELECT 1"})).await;
    assert_eq!(a.status, StatusCode::SERVICE_UNAVAILABLE, "{:?}", a.json());
    assert_eq!(error_class(&a), "KRISHIV_COMPUTE_ACCESS_CHECK_UNAVAILABLE");
    assert_eq!(api.manager.counts().live, 0);
}

// ---- notebook kept sessions (NB-E1, NB-E3, NB-E4) ----

const KEPT: &str = "5f0b0f3e-6c1a-4d55-9d1e-2b7a3b0c9a11";

/// `POST` of `statement` in the kept session [`KEPT`], with the server-side id when one is held.
async fn kept(api: &Api, token: &str, statement: &str, observed: Option<&str>) -> Answer {
    let mut body = json!({"statement": statement, "format": "json", "session_id": KEPT});
    if let Some(observed) = observed {
        body["server_side_session_id"] = json!(observed);
    }
    submit(api, token, body).await
}

/// Opens [`KEPT`] with a temporary view `v` of three rows and answers its server-side id.
async fn open_kept(api: &Api) -> String {
    let a = kept(
        api,
        OPERATOR,
        "CREATE TEMPORARY VIEW v AS SELECT id FROM range(3)",
        None,
    )
    .await;
    assert_eq!(a.status, StatusCode::OK);
    let s = a.json();
    assert_eq!(s["state"], "succeeded", "{s}");
    assert_eq!(s["statement_kind"], "command", "{s}");
    assert_eq!(s["session_id"], KEPT, "{s}");
    s["server_side_session_id"]
        .as_str()
        .expect("a server-side id")
        .to_owned()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kept_session_keeps_its_temporary_view_between_statements() {
    let api = api();
    let observed = open_kept(&api).await;
    let a = kept(&api, OPERATOR, "SELECT id FROM v", Some(&observed)).await;
    let s = a.json();
    assert_eq!(s["state"], "succeeded", "{s}");
    assert_eq!(s["statement_kind"], "relation", "{s}");
    assert_eq!(s["server_side_session_id"], observed.as_str(), "{s}");
    assert_eq!(s["result"]["rows"], json!([["0"], ["1"], ["2"]]), "{s}");
    // A statement outside the session does not see the view, and names no session.
    let outside = submit(&api, OPERATOR, json!({"statement": "SELECT id FROM v"}))
        .await
        .json();
    assert_eq!(outside["state"], "failed", "{outside}");
    assert!(outside.get("session_id").is_none(), "{outside}");
}

/// A kept session of a caller who asked for read-only or no paths has its own temporary views and
/// one setting; a statement of its own, outside a kept session, stays as strict as before.
#[tokio::test(flavor = "multi_thread")]
async fn a_restricted_kept_session_has_views_and_one_setting() {
    for (header, class) in [
        ("x-krishiv-read-only", "KRISHIV_MCP_STATEMENT_NOT_ALLOWED"),
        ("x-krishiv-no-paths", "KRISHIV_SESSION_MODE_NOT_ALLOWED"),
    ] {
        let api = api();
        let extra = [(header, "true")];
        let send = async |statement: &str, kept: bool, observed: Option<&str>| {
            let mut body = json!({"statement": statement, "format": "json"});
            if kept {
                body["session_id"] = json!(KEPT);
            }
            if let Some(observed) = observed {
                body["server_side_session_id"] = json!(observed);
            }
            call_with(&api, "POST", BASE, Some(OPERATOR), None, &extra, Some(body))
                .await
                .json()
        };
        let create = "CREATE TEMPORARY VIEW v AS SELECT id FROM range(3)";
        let set = "SET spark.sql.shuffle.partitions = 7";
        let mut observed: Option<String> = None;
        for statement in [create, set] {
            let s = send(statement, false, None).await;
            assert_eq!(s["error"]["error_class"], class, "{statement}: {s}");
            let s = send(statement, true, observed.as_deref()).await;
            assert_eq!(s["state"], "succeeded", "{header} {statement}: {s}");
            observed = s["server_side_session_id"].as_str().map(str::to_owned);
        }
        let s = send("SELECT count(*) FROM v", true, observed.as_deref()).await;
        assert_eq!(s["result"]["rows"], json!([["3"]]), "{header}: {s}");
        for statement in [
            "SET TIME ZONE 'UTC'",
            "CREATE GLOBAL TEMPORARY VIEW g AS SELECT 1 AS a",
            "CREATE TEMPORARY VIEW f USING parquet OPTIONS (path '/tmp/x')",
        ] {
            let s = send(statement, true, observed.as_deref()).await;
            assert_eq!(s["error"]["error_class"], class, "{statement}: {s}");
        }
    }
}

/// A session both surfaces use: the statement API's statements have the kept-session rules, a
/// Connect request on the same session never has, whichever of the two opened it.
#[tokio::test(flavor = "multi_thread")]
async fn a_connect_request_never_has_the_kept_session_rules() {
    for (header, class) in [
        ("x-krishiv-read-only", "KRISHIV_MCP_STATEMENT_NOT_ALLOWED"),
        ("x-krishiv-no-paths", "KRISHIV_SESSION_MODE_NOT_ALLOWED"),
    ] {
        for connect_first in [true, false] {
            let api = api();
            let olga = Principal::new("olga", PrincipalKind::User);
            let mut caller = Authenticated::new(olga, Some(Role::Operator), Method::Token);
            if header == "x-krishiv-read-only" {
                caller.read_only = true;
            } else {
                caller.no_paths = true;
            }
            let connect = async || {
                api.manager
                    .open_with(&caller, KEPT, None, "", Transport::Connect)
                    .await
                    .expect("the session")
            };
            if connect_first {
                connect().await;
            }
            let body = json!({"statement": "CREATE TEMPORARY VIEW v AS SELECT 1 AS a",
                              "format": "json", "session_id": KEPT});
            let extra = [(header, "true")];
            let s = call_with(&api, "POST", BASE, Some(OPERATOR), None, &extra, Some(body))
                .await
                .json();
            assert_eq!(s["state"], "succeeded", "{header} {connect_first}: {s}");
            let entry = connect().await;
            assert_eq!(api.manager.counts().live, 1, "{header}: one session");
            for sql in [
                "CREATE TEMPORARY VIEW w AS SELECT 1 AS a",
                "DROP VIEW v",
                "SET spark.sql.shuffle.partitions = 7",
            ] {
                let e = entry.session().sql(sql).await.err();
                let e = e.unwrap_or_else(|| panic!("{header} {connect_first} {sql}: ran"));
                assert_eq!(e.error_class().name(), class, "{sql}: {e}");
            }
            let read = entry.session().sql("SELECT a FROM v").await;
            read.expect("the view is the session's");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kept_session_survives_a_cancelled_statement() {
    let api = api();
    let observed = open_kept(&api).await;
    let slow = json!({"statement": SLOW, "session_id": KEPT,
                      "server_side_session_id": observed, "wait_timeout": 0});
    let mut ids = Vec::new();
    for _ in 0..2 {
        let a = submit(&api, OPERATOR, slow.clone()).await;
        ids.push(a.json()["statement_id"].as_str().expect("id").to_owned());
    }
    let cancel = |id: &str| format!("{BASE}/{id}/cancel");
    let c = call(&api, "POST", &cancel(&ids[0]), Some(OPERATOR), None, None).await;
    assert_eq!(c.status, StatusCode::OK);
    let c = c.json();
    assert_eq!(c["state"], "cancelled", "{c}");
    assert_eq!(c["error"]["error_class"], "OPERATION_CANCELED", "{c}");
    // The other statement of the session is not touched.
    let other = format!("{BASE}/{}", ids[1]);
    let other = call(&api, "GET", &other, Some(OPERATOR), None, None)
        .await
        .json();
    let state = other["state"].as_str().expect("state");
    assert!(matches!(state, "pending" | "running"), "{other}");
    let c = call(&api, "POST", &cancel(&ids[1]), Some(OPERATOR), None, None).await;
    assert_eq!(c.json()["state"], "cancelled");
    let after = kept(&api, OPERATOR, "SELECT count(*) FROM v", Some(&observed))
        .await
        .json();
    assert_eq!(after["result"]["rows"], json!([["3"]]), "{after}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_or_released_kept_session_is_never_silently_recreated() {
    let api = api();
    let observed = open_kept(&api).await;
    // An id another caller holds is unknown to this one.
    let other = kept(&api, ADMIN, "SELECT 1", Some(&observed)).await;
    assert_eq!(other.status, StatusCode::CONFLICT);
    assert_eq!(error_class(&other), "INVALID_HANDLE.SESSION_CHANGED");
    // A server-side id that is not the session's.
    let stale = kept(&api, OPERATOR, "SELECT 1", Some("not-the-session")).await;
    assert_eq!(stale.status, StatusCode::CONFLICT);
    assert_eq!(error_class(&stale), "INVALID_HANDLE.SESSION_CHANGED");
    let released = call(
        &api,
        "DELETE",
        &format!("/api/sql/v1/sessions/{KEPT}"),
        Some(OPERATOR),
        None,
        Some(json!({"server_side_session_id": observed})),
    )
    .await;
    assert_eq!(released.status, StatusCode::NO_CONTENT);
    for observed in [Some(observed.as_str()), None] {
        let gone = kept(&api, OPERATOR, "SELECT 1", observed).await;
        assert_eq!(gone.status, StatusCode::GONE, "{observed:?}");
        assert_eq!(error_class(&gone), "INVALID_HANDLE.SESSION_CLOSED");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn kept_session_fields_are_validated() {
    let api = api();
    for body in [
        json!({"statement": "SELECT 1", "server_side_session_id": "x"}),
        json!({"statement": "SELECT 1", "session_id": "not-a-uuid"}),
        json!({"statement": "SELECT 1", "session_id": KEPT, "schema": "default"}),
    ] {
        let a = submit(&api, OPERATOR, body.clone()).await;
        assert_eq!(a.status, StatusCode::BAD_REQUEST, "{body}");
    }
    open_kept(&api).await;
    // A later request must say which session it saw.
    let a = kept(&api, OPERATOR, "SELECT 1", None).await;
    assert_eq!(a.status, StatusCode::BAD_REQUEST);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_retried_first_statement_of_a_kept_session_is_replayed() {
    let api = api();
    let body = json!({"statement": "SELECT 1", "session_id": KEPT});
    let key = [("idempotency-key", "first-cell")];
    let first = call_with(
        &api,
        "POST",
        BASE,
        Some(OPERATOR),
        None,
        &key,
        Some(body.clone()),
    )
    .await;
    let again = call_with(&api, "POST", BASE, Some(OPERATOR), None, &key, Some(body)).await;
    assert_eq!(again.status, StatusCode::OK);
    assert_eq!(again.json()["statement_id"], first.json()["statement_id"]);
}

/// An API that also keeps results in `store`, as a process started on a shared bucket does.
fn api_on(store: &Arc<object_store::memory::InMemory>) -> Api {
    let remote = ResultObjectStore::new(
        Arc::clone(store) as Arc<dyn object_store::ObjectStore>,
        object_store::path::Path::from("results"),
    );
    api_with(|c| {
        c.result_object_store = Some(remote);
        c.chunk_bytes = 1;
    })
}

async fn get(api: &Api, token: &str, path: &str, accept: Option<&str>) -> Answer {
    call(api, "GET", path, Some(token), accept, None).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kept_result_is_read_after_a_restart_by_its_owner_only() {
    let store = Arc::new(object_store::memory::InMemory::new());
    let first = api_on(&store);
    let s = submit(
        &first,
        OPERATOR,
        json!({"statement": "SELECT id, make_ym_interval(1, 2) AS i FROM range(5)"}),
    )
    .await
    .json();
    assert_eq!(s["state"], "succeeded", "{s}");
    let id = s["statement_id"].as_str().expect("id").to_owned();
    let result = format!("{BASE}/{id}/result");
    let arrow = get(&first, OPERATOR, &result, Some(ARROW)).await.body;
    let rows = get(&first, OPERATOR, &result, Some("application/json"))
        .await
        .json();
    first.api.shutdown(Duration::from_secs(5)).await;

    let second = api_on(&store);
    // Another caller first: nothing is restored for them.
    let other = get(&second, ADMIN, &result, Some(ARROW)).await;
    assert_eq!(other.status, StatusCode::FORBIDDEN);
    assert_eq!(error_class(&other), "KRISHIV_STATEMENT_ACCESS_DENIED");
    assert_eq!(second.api.stored_bytes(), 0);
    // The same principal asking read-only is another caller too.
    let other = call_with(
        &second,
        "GET",
        &result,
        Some(OPERATOR),
        Some(ARROW),
        &[("x-krishiv-read-only", "true")],
        None,
    )
    .await;
    assert_eq!(other.status, StatusCode::FORBIDDEN);
    assert_eq!(second.api.stored_bytes(), 0);

    let status = get(&second, OPERATOR, &format!("{BASE}/{id}"), None)
        .await
        .json();
    assert_eq!(status["state"], "succeeded", "{status}");
    assert_eq!(status["manifest"], s["manifest"]);
    assert_eq!(status["created_at"], s["created_at"]);
    // JSON first: no chunk is on the second server's disk yet.
    let j = get(&second, OPERATOR, &result, Some("application/json"))
        .await
        .json();
    assert_eq!(j, rows);
    let again = get(&second, OPERATOR, &result, Some(ARROW)).await;
    assert_eq!(again.body, arrow);
    // Restored, it is still its owner's alone.
    let other = get(&second, ADMIN, &result, Some(ARROW)).await;
    assert_eq!(other.status, StatusCode::FORBIDDEN);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_result_past_its_age_leaves_the_object_store() {
    let store = Arc::new(object_store::memory::InMemory::new());
    let remote = ResultObjectStore::new(
        Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
        object_store::path::Path::from("results"),
    );
    let first = api_with(|c| {
        c.result_object_store = Some(remote);
        c.result_ttl = Duration::ZERO;
    });
    let s = submit(&first, OPERATOR, json!({"statement": "SELECT 1"}))
        .await
        .json();
    let id = s["statement_id"].as_str().expect("id");
    first.api.sweep().await;

    let second = api_on(&store);
    let gone = get(&second, OPERATOR, &format!("{BASE}/{id}"), None).await;
    assert_eq!(gone.status, StatusCode::FORBIDDEN);
}
