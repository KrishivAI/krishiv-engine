// SPDX-License-Identifier: Apache-2.0
//! The statement API's HTTP routes (ADR 0067 §1-§6). Every route authenticates its request
//! through the Connect listener's [`ConnectAuth`] (surface `statement`) before it reads the body;
//! every refusal is the error envelope `{"error": {error_class, sql_state, message, ...}}`.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{Path, Request, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse as _, Response};
use axum::routing::{any, get, post};
use futures::StreamExt as _;
use krishiv_common::error::{
    KrishivError, KrishivServerDraining, KrishivStatementAccessDenied, KrishivStatementExpired,
    KrishivStatementInvalidRequest, KrishivStatementNotFinished,
    KrishivStatementResultTooLargeForJson, KrishivStatementTooLarge,
    KrishivStatementUnauthenticated, KrishivStatementUnavailable,
    KrishivStatementUnsupportedFormat,
};
use krishiv_session::auth::{Authenticated, Surface};
use serde_json::{Value, json};
use tonic::Code;

use super::StatementInner;
use super::json::{MAX_JSON_BYTES, MAX_JSON_ROWS};
use super::model::{
    self, Disposition, ErrorBody, Format, OnWaitTimeout, RequestError, State as StmtState,
};
use super::registry::{Admitted, Record};
use super::run::{self, StreamStart};
use crate::auth::SessionOwner;
use crate::server::PeerInfo;

/// The path prefix of the API.
pub const PREFIX: &str = "/api/sql/v1";

/// The media type of an Arrow IPC stream (IANA).
const ARROW_STREAM: &str = "application/vnd.apache.arrow.stream";

/// The response header naming a streamed statement's id.
const STATEMENT_ID_HEADER: &str = "krishiv-statement-id";

/// The most body bytes a `POST` may send: the statement's limit plus room for the other fields.
const MAX_BODY_BYTES: usize = model::MAX_STATEMENT_BYTES + 64 * 1024;

/// How long a `POST` that cancels at its wait's end waits for the cancel to land.
const CANCEL_GRACE: Duration = Duration::from_secs(2);

pub(super) fn router(inner: Arc<StatementInner>) -> Router {
    Router::new()
        .route("/api/sql/v1/statements", post(submit))
        .route("/api/sql/v1/statements/{id}", get(status))
        .route("/api/sql/v1/statements/{id}/result", get(result))
        .route("/api/sql/v1/statements/{id}/cancel", post(cancel))
        .route("/api/sql/v1/{*rest}", any(no_route))
        .with_state(inner)
}

fn json_response(status: StatusCode, body: &Value) -> Response {
    let mut response = (status, body.to_string()).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}

fn error_response(status: StatusCode, error: &KrishivError) -> Response {
    json_response(status, &json!({"error": ErrorBody::of(error).to_json()}))
}

fn invalid(reason: impl Into<String>) -> Response {
    error_response(
        StatusCode::BAD_REQUEST,
        &KrishivStatementInvalidRequest {
            reason: reason.into(),
        }
        .into(),
    )
}

fn access_denied(id: &str) -> Response {
    error_response(
        StatusCode::FORBIDDEN,
        &KrishivStatementAccessDenied {
            statement_id: id.to_owned(),
        }
        .into(),
    )
}

async fn no_route() -> Response {
    error_response(
        StatusCode::NOT_FOUND,
        &KrishivStatementInvalidRequest {
            reason: "no such route".to_owned(),
        }
        .into(),
    )
}

/// The caller of a request: the one the Connect listener's layer attached, else authenticated
/// here (the router served on its own, as in tests).
async fn authenticate(
    inner: &StatementInner,
    parts: &Parts,
) -> Result<Authenticated, Box<Response>> {
    if let Some(caller) = parts.extensions.get::<Authenticated>() {
        return Ok(caller.clone());
    }
    let info = parts.extensions.get::<PeerInfo>();
    let peer = info.and_then(|i| i.remote);
    let leaf = info.and_then(|i| i.leaf.as_deref());
    inner
        .auth
        .authenticate(&parts.headers, peer, leaf, Surface::Statement)
        .await
        .map_err(|status| Box::new(refusal(&status)))
}

/// An authentication refusal as an HTTP answer.
fn refusal(status: &tonic::Status) -> Response {
    let reason = status.message().to_owned();
    match status.code() {
        Code::Unavailable => {
            let mut r = error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                &KrishivStatementUnavailable { reason }.into(),
            );
            r.headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
            r
        }
        Code::PermissionDenied => json_response(
            StatusCode::FORBIDDEN,
            &json!({"error": {
                "error_class": "KRISHIV_INSUFFICIENT_PERMISSIONS",
                "sql_state": "42501",
                "message": reason,
                "message_parameters": {},
            }}),
        ),
        _ => {
            let mut r = error_response(
                StatusCode::UNAUTHORIZED,
                &KrishivStatementUnauthenticated { reason }.into(),
            );
            r.headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
            r
        }
    }
}

/// What an `Accept` header asks for: the first media range the API can serve.
fn accepted(headers: &HeaderMap) -> Option<Format> {
    let Some(value) = headers.get(header::ACCEPT) else {
        return Some(Format::ArrowStream);
    };
    let text = value.to_str().ok()?;
    for range in text.split(',') {
        let media = range
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        match media.as_str() {
            ARROW_STREAM | "*/*" | "application/*" => return Some(Format::ArrowStream),
            "application/json" => return Some(Format::Json),
            _ => {}
        }
    }
    None
}

fn unsupported(format: &str, reason: &str) -> Response {
    error_response(
        StatusCode::NOT_ACCEPTABLE,
        &KrishivStatementUnsupportedFormat {
            format: format.to_owned(),
            reason: reason.to_owned(),
        }
        .into(),
    )
}

/// Whether the whole result of `record` may be answered as JSON.
fn fits_json(manifest: &model::Manifest) -> bool {
    manifest.total_rows() <= MAX_JSON_ROWS && manifest.total_bytes() <= MAX_JSON_BYTES
}

/// The whole result as JSON rows (blocking reads on the blocking pool).
async fn read_json(
    inner: &Arc<StatementInner>,
    record: &Record,
    chunks: usize,
) -> Result<Value, KrishivError> {
    let store = Arc::clone(&inner.store);
    let id = record.id.clone();
    tokio::task::spawn_blocking(move || {
        let mut batches = Vec::new();
        for index in 0..chunks {
            let bytes = store.read_chunk(&id, index).map_err(|e| {
                KrishivError::from(krishiv_common::error::InternalError {
                    message: format!("a kept result chunk: {e}"),
                })
            })?;
            let reader =
                arrow_ipc::reader::StreamReader::try_new(&bytes[..], None).map_err(|e| {
                    KrishivError::from(krishiv_common::error::InternalError {
                        message: format!("a kept result chunk: {e}"),
                    })
                })?;
            for batch in reader {
                batches.push(batch.map_err(|e| {
                    KrishivError::from(krishiv_common::error::InternalError {
                        message: format!("a kept result chunk: {e}"),
                    })
                })?);
            }
        }
        super::json::rows(&batches).map(Value::Array)
    })
    .await
    .map_err(|e| {
        KrishivError::from(krishiv_common::error::InternalError {
            message: format!("a kept result read: {e}"),
        })
    })?
}

/// Fills `record`'s inline rows once, for a succeeded `json` statement whose result fits.
async fn fill_inline(inner: &Arc<StatementInner>, record: &Record) {
    if record.format != Format::Json || record.inline.get().is_some() {
        return;
    }
    let snapshot = record.snapshot();
    let Some(manifest) = snapshot
        .manifest
        .filter(|_| snapshot.state == StmtState::Succeeded)
    else {
        return;
    };
    let rows = if fits_json(&manifest) {
        read_json(inner, record, manifest.chunks.len())
            .await
            .ok()
            .map(Arc::new)
    } else {
        None
    };
    let _ = record.inline.set(rows);
}

async fn statement_answer(inner: &Arc<StatementInner>, record: &Record) -> Response {
    fill_inline(inner, record).await;
    json_response(StatusCode::OK, &record.to_json(inner.config.result_ttl))
}

async fn submit(State(inner): State<Arc<StatementInner>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let caller = match authenticate(&inner, &parts).await {
        Ok(c) => c,
        Err(r) => return *r,
    };
    if inner.draining.load(Ordering::Acquire) {
        return error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            &KrishivServerDraining {}.into(),
        );
    }
    let Ok(bytes) = axum::body::to_bytes(body, MAX_BODY_BYTES).await else {
        return error_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            &KrishivStatementTooLarge {
                bytes: format!("more than {MAX_BODY_BYTES}"),
                limit: model::MAX_STATEMENT_BYTES.to_string(),
            }
            .into(),
        );
    };
    let request = match model::parse_submit(&bytes) {
        Ok(r) => r,
        Err(RequestError::Invalid(reason)) => return invalid(reason),
        Err(RequestError::TooLarge(n)) => {
            return error_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                &KrishivStatementTooLarge {
                    bytes: n.to_string(),
                    limit: model::MAX_STATEMENT_BYTES.to_string(),
                }
                .into(),
            );
        }
    };
    if request.disposition == Disposition::Stream
        && accepted(&parts.headers) != Some(Format::ArrowStream)
    {
        return unsupported(
            "stream",
            "a streamed result is sent only as application/vnd.apache.arrow.stream",
        );
    }
    let key = match idempotency_key(&parts.headers) {
        Ok(k) => k,
        Err(reason) => return invalid(reason),
    };
    let owner = SessionOwner::of(&caller);
    let admitted = match &key {
        None => inner
            .registry
            .admit(owner, request.format)
            .map(Admitted::New),
        Some(key) => inner.registry.admit_keyed(
            owner,
            request.format,
            key,
            fingerprint(&bytes),
            tokio::time::Instant::now(),
        ),
    };
    let record = match admitted {
        Ok(Admitted::New(r)) => r,
        Ok(Admitted::Replay(record)) => {
            // The key's first statement, as it is now: nothing runs a second time.
            // The retry carries the first request's wait and its on_wait_timeout: the first
            // request's own handler may be gone (a dropped connection), and with it the cancel.
            let snapshot = record.wait_final(request.wait).await;
            if !snapshot.state.is_final() && request.on_wait_timeout == OnWaitTimeout::Cancel {
                record.cancel();
                record.wait_final(CANCEL_GRACE).await;
            }
            let mut response = statement_answer(&inner, &record).await;
            response
                .headers_mut()
                .insert(IDEMPOTENT_REPLAYED, HeaderValue::from_static("true"));
            return response;
        }
        Ok(Admitted::Conflict) => {
            return error_response(
                StatusCode::UNPROCESSABLE_ENTITY,
                &KrishivStatementInvalidRequest {
                    reason: "the Idempotency-Key was already used with a different request"
                        .to_owned(),
                }
                .into(),
            );
        }
        Err(e) => {
            let mut r = error_response(StatusCode::TOO_MANY_REQUESTS, &e);
            if e.error_class() == krishiv_common::error::ErrorClass::KrishivStatementTooMany {
                r.headers_mut()
                    .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
            } else {
                *r.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
            }
            return r;
        }
    };
    match request.disposition {
        Disposition::Kept => {
            let wait = request.wait;
            let on_timeout = request.on_wait_timeout;
            tokio::spawn(run::run_kept(
                Arc::clone(&inner),
                Arc::clone(&record),
                request,
                caller,
            ));
            let snapshot = record.wait_final(wait).await;
            if !snapshot.state.is_final() && on_timeout == OnWaitTimeout::Cancel {
                record.cancel();
                record.wait_final(CANCEL_GRACE).await;
            }
            statement_answer(&inner, &record).await
        }
        Disposition::Stream => {
            let idle = inner.config.stream_idle_timeout;
            // A task of its own: a client that goes away while the statement starts still ends it.
            let started = tokio::spawn(run::run_stream(
                Arc::clone(&inner),
                Arc::clone(&record),
                request,
                caller,
                idle,
            ))
            .await;
            match started {
                Ok(StreamStart::Body(rx)) => {
                    let stream = futures::stream::unfold(rx, |mut rx| async move {
                        rx.recv().await.map(|item| (item, rx))
                    })
                    .boxed();
                    let mut response = Response::new(Body::from_stream(stream));
                    let headers = response.headers_mut();
                    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(ARROW_STREAM));
                    if let Ok(v) = HeaderValue::from_str(&record.id) {
                        headers.insert(STATEMENT_ID_HEADER, v);
                    }
                    response
                }
                Ok(StreamStart::Ended) | Err(_) => statement_answer(&inner, &record).await,
            }
        }
    }
}

/// The header a replayed answer carries.
const IDEMPOTENT_REPLAYED: &str = "idempotent-replayed";

/// The longest `Idempotency-Key`.
const MAX_IDEMPOTENCY_KEY: usize = 255;

/// The request's `Idempotency-Key` (HQ12): 1 to 255 printable ASCII characters.
fn idempotency_key(headers: &HeaderMap) -> Result<Option<String>, String> {
    let mut values = headers.get_all("idempotency-key").iter();
    let Some(first) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err("the Idempotency-Key header is given once".to_owned());
    }
    let key = first
        .to_str()
        .ok()
        .filter(|k| {
            !k.is_empty()
                && k.len() <= MAX_IDEMPOTENCY_KEY
                && k.bytes().all(|b| b.is_ascii_graphic())
        })
        .ok_or_else(|| {
            format!("the Idempotency-Key is 1 to {MAX_IDEMPOTENCY_KEY} printable ASCII characters")
        })?;
    Ok(Some(key.to_owned()))
}

/// What identifies a request body for a key: its parsed value, so spacing and key order do not
/// matter. In-process only (never stored or compared across restarts).
fn fingerprint(body: &[u8]) -> u64 {
    use std::hash::{Hash, Hasher};
    let canonical = serde_json::from_slice::<Value>(body).map_or_else(
        |_| String::from_utf8_lossy(body).into_owned(),
        |v| v.to_string(),
    );
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    canonical.hash(&mut hasher);
    hasher.finish()
}

/// `?name=value` pairs of a query string (no percent-decoding needed for the API's values).
fn query_value<'a>(parts: &'a Parts, name: &str) -> Option<&'a str> {
    parts.uri.query()?.split('&').find_map(|pair| {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        (k == name).then_some(v)
    })
}

async fn found(
    inner: &StatementInner,
    request: Request,
    id: &str,
) -> Result<(Parts, Arc<Record>), Box<Response>> {
    let (parts, _body) = request.into_parts();
    let caller = authenticate(inner, &parts).await?;
    inner
        .registry
        .get(id, &SessionOwner::of(&caller))
        .map(|r| (parts, r))
        .ok_or_else(|| Box::new(access_denied(id)))
}

async fn status(
    State(inner): State<Arc<StatementInner>>,
    Path(id): Path<String>,
    request: Request,
) -> Response {
    let (parts, record) = match found(&inner, request, &id).await {
        Ok(f) => f,
        Err(r) => return *r,
    };
    let wait = match query_value(&parts, "wait_timeout") {
        None => Duration::ZERO,
        Some(v) => match v
            .parse::<u64>()
            .ok()
            .filter(|s| *s <= model::MAX_WAIT.as_secs())
        {
            Some(s) => Duration::from_secs(s),
            None => return invalid("wait_timeout must be a whole number of seconds from 0 to 30"),
        },
    };
    if !wait.is_zero() {
        record.wait_final(wait).await;
    }
    statement_answer(&inner, &record).await
}

async fn cancel(
    State(inner): State<Arc<StatementInner>>,
    Path(id): Path<String>,
    request: Request,
) -> Response {
    let (_, record) = match found(&inner, request, &id).await {
        Ok(f) => f,
        Err(r) => return *r,
    };
    record.cancel();
    statement_answer(&inner, &record).await
}

async fn result(
    State(inner): State<Arc<StatementInner>>,
    Path(id): Path<String>,
    request: Request,
) -> Response {
    let (parts, record) = match found(&inner, request, &id).await {
        Ok(f) => f,
        Err(r) => return *r,
    };
    let snapshot = record.snapshot();
    let manifest = match (snapshot.state, &snapshot.manifest) {
        (StmtState::Succeeded, Some(m)) => Arc::clone(m),
        (StmtState::Closed, _) => {
            return error_response(
                StatusCode::GONE,
                &KrishivStatementExpired {
                    statement_id: id.clone(),
                }
                .into(),
            );
        }
        (state, _) => {
            return error_response(
                StatusCode::CONFLICT,
                &KrishivStatementNotFinished {
                    statement_id: id.clone(),
                    state: state.as_str().to_owned(),
                }
                .into(),
            );
        }
    };
    let chunk = match query_value(&parts, "chunk") {
        None => 0,
        Some(v) => match v.parse::<usize>() {
            Ok(n) if n < manifest.chunks.len() => n,
            _ => {
                return invalid(format!(
                    "chunk must be from 0 to {}",
                    manifest.chunks.len() - 1
                ));
            }
        },
    };
    match accepted(&parts.headers) {
        Some(Format::Json) => {
            if !fits_json(&manifest) {
                return error_response(
                    StatusCode::NOT_ACCEPTABLE,
                    &KrishivStatementResultTooLargeForJson {
                        rows: manifest.total_rows().to_string(),
                        bytes: manifest.total_bytes().to_string(),
                        max_rows: MAX_JSON_ROWS.to_string(),
                        max_bytes: MAX_JSON_BYTES.to_string(),
                    }
                    .into(),
                );
            }
            if chunk != 0 {
                return invalid("a JSON answer is the whole result: chunk must be 0");
            }
            match read_json(&inner, &record, manifest.chunks.len()).await {
                Ok(rows) => json_response(StatusCode::OK, &json!({"rows": rows})),
                Err(_) => gone(&id),
            }
        }
        Some(Format::ArrowStream) => {
            let store = Arc::clone(&inner.store);
            let rid = record.id.clone();
            match tokio::task::spawn_blocking(move || store.read_chunk(&rid, chunk)).await {
                Ok(Ok(bytes)) => {
                    let mut response = Response::new(Body::from(bytes));
                    response
                        .headers_mut()
                        .insert(header::CONTENT_TYPE, HeaderValue::from_static(ARROW_STREAM));
                    response
                }
                // Removed between the state read and the file read (the age sweep).
                _ => gone(&id),
            }
        }
        None => unsupported(
            "the Accept header",
            "ask for application/vnd.apache.arrow.stream or application/json",
        ),
    }
}

fn gone(id: &str) -> Response {
    error_response(
        StatusCode::GONE,
        &KrishivStatementExpired {
            statement_id: id.to_owned(),
        }
        .into(),
    )
}

#[cfg(test)]
mod tests {
    use axum::http::Request as HttpRequest;

    use super::*;

    fn headers(accept: Option<&str>) -> HeaderMap {
        let mut h = HeaderMap::new();
        if let Some(a) = accept {
            h.insert(header::ACCEPT, HeaderValue::from_str(a).unwrap());
        }
        h
    }

    #[test]
    fn accept_picks_the_first_range_the_api_serves() {
        assert_eq!(accepted(&headers(None)), Some(Format::ArrowStream));
        assert_eq!(
            accepted(&headers(Some("application/json"))),
            Some(Format::Json)
        );
        assert_eq!(
            accepted(&headers(Some(
                "text/html, application/json;q=0.9, */*;q=0.1"
            ))),
            Some(Format::Json)
        );
        assert_eq!(
            accepted(&headers(Some(ARROW_STREAM))),
            Some(Format::ArrowStream)
        );
        assert_eq!(accepted(&headers(Some("*/*"))), Some(Format::ArrowStream));
        assert_eq!(accepted(&headers(Some("text/csv"))), None);
    }

    #[test]
    fn query_values_are_found_by_name() {
        let (parts, ()) = HttpRequest::get("/x?chunk=2&wait_timeout=5")
            .body(())
            .unwrap()
            .into_parts();
        assert_eq!(query_value(&parts, "chunk"), Some("2"));
        assert_eq!(query_value(&parts, "wait_timeout"), Some("5"));
        assert_eq!(query_value(&parts, "nope"), None);
    }
}
