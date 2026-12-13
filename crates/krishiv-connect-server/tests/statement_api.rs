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
use krishiv_common::config::Config;
use krishiv_connect_server::server::PeerInfo;
use krishiv_connect_server::{
    ConnectAuth, SessionLimits, SessionManager, StatementApi, StatementConfig, role_sessions,
};
use krishiv_session::Session;
use krishiv_session::auth::{AuthConfig, ServerAuth};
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
    _dir: tempfile::TempDir,
}

fn api_with(edit: impl FnOnce(&mut StatementConfig)) -> Api {
    let dir = tempfile::tempdir().expect("tempdir");
    let o = secret(dir.path(), "o", OPERATOR);
    let a = secret(dir.path(), "a", ADMIN);
    let auth_config = AuthConfig::from_settings([
        ("krishiv.auth.tokens.o.secret", o.as_str()),
        ("krishiv.auth.tokens.o.principal", "olga"),
        ("krishiv.auth.tokens.o.role", "operator"),
        ("krishiv.auth.tokens.a.secret", a.as_str()),
        ("krishiv.auth.tokens.a.principal", "dana"),
        ("krishiv.auth.tokens.a.role", "admin"),
    ])
    .expect("auth config");
    let auth = Arc::new(ServerAuth::new(&auth_config).expect("auth"));
    let config = Config::new();
    let denials = Arc::new(krishiv_session::auth::DeniedCounts::new());
    let factory =
        role_sessions(Session::new().expect("session"), &config, denials).expect("factory");
    let manager = Arc::new(SessionManager::new(factory, SessionLimits::default()));
    let mut statement = StatementConfig::from_config(&config, dir.path().join("results"));
    edit(&mut statement);
    let api = StatementApi::new(
        manager,
        Arc::new(ConnectAuth::new(auth)),
        Arc::new(AtomicBool::new(false)),
        statement,
    )
    .expect("statement api");
    let router = api.router();
    Api {
        api,
        router,
        _dir: dir,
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
    let mut request = Request::builder().method(method).uri(path);
    if let Some(t) = token {
        request = request.header(header::AUTHORIZATION, format!("Bearer {t}"));
    }
    if let Some(a) = accept {
        request = request.header(header::ACCEPT, a);
    }
    let body = body.map_or_else(Body::empty, |b| Body::from(b.to_string()));
    let mut request = request.body(body).expect("request");
    request.extensions_mut().insert(PeerInfo {
        remote: Some(SocketAddr::from(([127, 0, 0, 1], 40_000))),
        leaf: None,
    });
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
                .values()
                .to_vec()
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
        json!({"statement": "SELECT ?, :a", "parameters": [1]}),
    )
    .await
    .json();
    assert_eq!(s["state"], "failed", "{s}");
}

async fn submit_keyed(api: &Api, token: &str, key: &str, body: Value) -> Answer {
    submit_keyed_raw(api, token, key, body.to_string()).await
}

async fn submit_keyed_raw(api: &Api, token: &str, key: &str, body: String) -> Answer {
    let mut request = Request::builder()
        .method("POST")
        .uri(BASE)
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
    assert_ne!(other.json()["statement_id"], first_id);
    assert_ne!(
        submit(&api, OPERATOR, body.clone()).await.json()["statement_id"],
        first_id
    );
    // The key belongs to its caller.
    let admin = submit_keyed(&api, ADMIN, "key-1", body).await;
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
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replay_honours_on_wait_timeout_cancel_when_the_first_request_is_gone() {
    let api = api();
    let body = json!({"statement": SLOW, "wait_timeout": 1, "on_wait_timeout": "cancel"});
    // The first request's connection drops while it waits: its handler, and its cancel, are gone.
    let first = tokio::time::timeout(
        Duration::from_millis(300),
        submit_keyed(&api, OPERATOR, "retry", body.clone()),
    )
    .await;
    assert!(first.is_err(), "the first request was still waiting");
    let again = submit_keyed(&api, OPERATOR, "retry", body).await.json();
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
