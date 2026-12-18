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
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use arrow_array::{Array as _, Int64Array, RecordBatch};
use arrow_ipc::reader::StreamReader;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use futures::StreamExt as _;
use krishiv_common::config::Config;
use krishiv_common::principal::{Principal, PrincipalKind};
use krishiv_connect_server::server::PeerInfo;
use krishiv_connect_server::{
    ConnectAuth, SessionLimits, SessionManager, StatementApi, StatementConfig, role_sessions,
};
use krishiv_session::auth::{
    AuthConfig, AuthFailure, Authenticated, Authenticator, Credentials, Method, Role, ServerAuth,
};
use krishiv_session::{BoxFuture, Session};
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
    let manager = Arc::new(SessionManager::new(factory, limits));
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
        json!({"statement": "SELECT 1", "parameters": []}),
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
        json!({"statement": "SELECT NULL c0,NULL c1,NULL c2,NULL c3,NULL c4,NULL c5,NULL c6,NULL c7,NULL c8,NULL c9,NULL c10,NULL c11,NULL c12,NULL c13,NULL c14,NULL c15,NULL c16,NULL c17,NULL c18,NULL c19,NULL c20,NULL c21,NULL c22,NULL c23,NULL c24,NULL c25,NULL c26,NULL c27,NULL c28,NULL c29,NULL c30,NULL c31,NULL c32,NULL c33,NULL c34,NULL c35,NULL c36,NULL c37,NULL c38,NULL c39,NULL c40,NULL c41,NULL c42,NULL c43,NULL c44,NULL c45,NULL c46,NULL c47,NULL c48,NULL c49,NULL c50,NULL c51,NULL c52,NULL c53,NULL c54,NULL c55,NULL c56,NULL c57,NULL c58,NULL c59,NULL c60,NULL c61,NULL c62,NULL c63,NULL c64,NULL c65,NULL c66,NULL c67,NULL c68,NULL c69,NULL c70,NULL c71,NULL c72,NULL c73,NULL c74,NULL c75,NULL c76,NULL c77,NULL c78,NULL c79,NULL c80,NULL c81,NULL c82,NULL c83,NULL c84,NULL c85,NULL c86,NULL c87,NULL c88,NULL c89,NULL c90,NULL c91,NULL c92,NULL c93,NULL c94,NULL c95,NULL c96,NULL c97,NULL c98,NULL c99,NULL c100,NULL c101,NULL c102,NULL c103,NULL c104,NULL c105,NULL c106,NULL c107,NULL c108,NULL c109,NULL c110,NULL c111,NULL c112,NULL c113,NULL c114,NULL c115,NULL c116,NULL c117,NULL c118,NULL c119,NULL c120,NULL c121,NULL c122,NULL c123,NULL c124,NULL c125,NULL c126,NULL c127,NULL c128,NULL c129,NULL c130,NULL c131,NULL c132,NULL c133,NULL c134,NULL c135,NULL c136,NULL c137,NULL c138,NULL c139,NULL c140,NULL c141,NULL c142,NULL c143,NULL c144,NULL c145,NULL c146,NULL c147,NULL c148,NULL c149,NULL c150,NULL c151,NULL c152,NULL c153,NULL c154,NULL c155,NULL c156,NULL c157,NULL c158,NULL c159,NULL c160,NULL c161,NULL c162,NULL c163,NULL c164,NULL c165,NULL c166,NULL c167,NULL c168,NULL c169,NULL c170,NULL c171,NULL c172,NULL c173,NULL c174,NULL c175,NULL c176,NULL c177,NULL c178,NULL c179,NULL c180,NULL c181,NULL c182,NULL c183,NULL c184,NULL c185,NULL c186,NULL c187,NULL c188,NULL c189,NULL c190,NULL c191,NULL c192,NULL c193,NULL c194,NULL c195,NULL c196,NULL c197,NULL c198,NULL c199,NULL c200,NULL c201,NULL c202,NULL c203,NULL c204,NULL c205,NULL c206,NULL c207,NULL c208,NULL c209,NULL c210,NULL c211,NULL c212,NULL c213,NULL c214,NULL c215,NULL c216,NULL c217,NULL c218,NULL c219,NULL c220,NULL c221,NULL c222,NULL c223,NULL c224,NULL c225,NULL c226,NULL c227,NULL c228,NULL c229,NULL c230,NULL c231,NULL c232,NULL c233,NULL c234,NULL c235,NULL c236,NULL c237,NULL c238,NULL c239,NULL c240,NULL c241,NULL c242,NULL c243,NULL c244,NULL c245,NULL c246,NULL c247,NULL c248,NULL c249,NULL c250,NULL c251,NULL c252,NULL c253,NULL c254,NULL c255,NULL c256,NULL c257,NULL c258,NULL c259,NULL c260,NULL c261,NULL c262,NULL c263,NULL c264,NULL c265,NULL c266,NULL c267,NULL c268,NULL c269,NULL c270,NULL c271,NULL c272,NULL c273,NULL c274,NULL c275,NULL c276,NULL c277,NULL c278,NULL c279,NULL c280,NULL c281,NULL c282,NULL c283,NULL c284,NULL c285,NULL c286,NULL c287,NULL c288,NULL c289,NULL c290,NULL c291,NULL c292,NULL c293,NULL c294,NULL c295,NULL c296,NULL c297,NULL c298,NULL c299,NULL c300,NULL c301,NULL c302,NULL c303,NULL c304,NULL c305,NULL c306,NULL c307,NULL c308,NULL c309,NULL c310,NULL c311,NULL c312,NULL c313,NULL c314,NULL c315,NULL c316,NULL c317,NULL c318,NULL c319,NULL c320,NULL c321,NULL c322,NULL c323,NULL c324,NULL c325,NULL c326,NULL c327,NULL c328,NULL c329,NULL c330,NULL c331,NULL c332,NULL c333,NULL c334,NULL c335,NULL c336,NULL c337,NULL c338,NULL c339,NULL c340,NULL c341,NULL c342,NULL c343,NULL c344,NULL c345,NULL c346,NULL c347,NULL c348,NULL c349,NULL c350,NULL c351,NULL c352,NULL c353,NULL c354,NULL c355,NULL c356,NULL c357,NULL c358,NULL c359,NULL c360,NULL c361,NULL c362,NULL c363,NULL c364,NULL c365,NULL c366,NULL c367,NULL c368,NULL c369,NULL c370,NULL c371,NULL c372,NULL c373,NULL c374,NULL c375,NULL c376,NULL c377,NULL c378,NULL c379,NULL c380,NULL c381,NULL c382,NULL c383,NULL c384,NULL c385,NULL c386,NULL c387,NULL c388,NULL c389,NULL c390,NULL c391,NULL c392,NULL c393,NULL c394,NULL c395,NULL c396,NULL c397,NULL c398,NULL c399,NULL c400,NULL c401,NULL c402,NULL c403,NULL c404,NULL c405,NULL c406,NULL c407,NULL c408,NULL c409,NULL c410,NULL c411,NULL c412,NULL c413,NULL c414,NULL c415,NULL c416,NULL c417,NULL c418,NULL c419,NULL c420,NULL c421,NULL c422,NULL c423,NULL c424,NULL c425,NULL c426,NULL c427,NULL c428,NULL c429,NULL c430,NULL c431,NULL c432,NULL c433,NULL c434,NULL c435,NULL c436,NULL c437,NULL c438,NULL c439,NULL c440,NULL c441,NULL c442,NULL c443,NULL c444,NULL c445,NULL c446,NULL c447,NULL c448,NULL c449,NULL c450,NULL c451,NULL c452,NULL c453,NULL c454,NULL c455,NULL c456,NULL c457,NULL c458,NULL c459,NULL c460,NULL c461,NULL c462,NULL c463,NULL c464,NULL c465,NULL c466,NULL c467,NULL c468,NULL c469,NULL c470,NULL c471,NULL c472,NULL c473,NULL c474,NULL c475,NULL c476,NULL c477,NULL c478,NULL c479,NULL c480,NULL c481,NULL c482,NULL c483,NULL c484,NULL c485,NULL c486,NULL c487,NULL c488,NULL c489,NULL c490,NULL c491,NULL c492,NULL c493,NULL c494,NULL c495,NULL c496,NULL c497,NULL c498,NULL c499 FROM range(3000)", "format": "json"}),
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
    let api = api();
    let s = submit(&api, OPERATOR, json!({"statement": "SELECT 1 AS one"})).await;
    let id = s.json()["statement_id"].as_str().expect("id").to_owned();
    let get = |chunk: u32, accept: &'static str| {
        let api = &api;
        let url = format!("{BASE}/{id}/result?chunk={chunk}");
        async move {
            call(api, "GET", &url, Some(OPERATOR), Some(accept), None)
                .await
                .status
        }
    };
    assert_eq!(get(1, "application/json").await, StatusCode::BAD_REQUEST);
    assert_eq!(get(1, "*/*").await, StatusCode::BAD_REQUEST);
    assert_eq!(get(99, "application/json").await, StatusCode::BAD_REQUEST);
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
    assert_ne!(a.status, StatusCode::MISDIRECTED_REQUEST);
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
    assert_ne!(a.status, StatusCode::MISDIRECTED_REQUEST);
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
    assert!(!text.contains("hunter2secret"), "{text}");
}
