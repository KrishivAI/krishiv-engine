// SPDX-License-Identifier: Apache-2.0
//! The statement API's HTTP routes (ADR 0067 §1-§6). Every route authenticates its request
//! through the Connect listener's [`ConnectAuth`] (surface `statement`) before it reads the body
//! (the listener's `AuthLayer` passes `/api/sql/` through and strips any caller it attached);
//! every refusal is the error envelope `{"error": {error_class, sql_state, message, ...}}`,
//! including an unknown path or method under the prefix. A request whose `x-krishiv-read-only`
//! header was applied gets `x-krishiv-read-only: applied` on its answer, as on the other surfaces.

use std::cmp::Reverse;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::rejection::PathRejection;
use axum::extract::{Path, Request, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse as _, Response};
use axum::routing::{MethodRouter, any, delete, get, post};
use futures::StreamExt as _;
use krishiv_common::error::{
    ErrorClass, InternalError, KrishivError, KrishivServerDraining, KrishivStatementAccessDenied,
    KrishivStatementExpired, KrishivStatementInvalidRequest, KrishivStatementKeyAlreadyRun,
    KrishivStatementNotFinished, KrishivStatementResultTooLargeForJson, KrishivStatementTooLarge,
    KrishivStatementUnauthenticated, KrishivStatementUnavailable,
    KrishivStatementUnsupportedFormat,
};
use krishiv_session::auth::{AuthFailure, Authenticated, Role, Surface};
use serde_json::{Value, json};
use tokio::sync::mpsc;

use super::StatementInner;
use super::json::{MAX_JSON_BYTES, MAX_JSON_ROWS};
use super::model::{
    self, Disposition, ErrorBody, Format, OnWaitTimeout, RequestError, State as StmtState,
};
use super::reads::ReadPermit;
use super::registry::{Admitted, Record, Snapshot};
use super::run::{self, StreamBody, StreamStart};
use super::store::is_statement_dir;
use crate::auth::read_only::{APPLIED, READ_ONLY};
use crate::auth::{Refusal, SessionOwner};
use crate::server::PeerInfo;

/// The path prefix of the API.
pub const PREFIX: &str = "/api/sql/v1";

/// The media type of an Arrow IPC stream (IANA).
const ARROW_STREAM: &str = "application/vnd.apache.arrow.stream";

/// The response header naming a streamed statement's id.
const STATEMENT_ID_HEADER: &str = "krishiv-statement-id";

/// The most body bytes a `POST` may send: the statement's limit as JSON text at worst (`\uXXXX`
/// for every byte of non-ASCII text is six bytes a byte) plus room for the other fields. The
/// token is checked before the body is read; the 1 MiB limit is checked on the decoded text.
const MAX_BODY_BYTES: usize = 6 * model::MAX_STATEMENT_BYTES + 64 * 1024;

/// A route's methods: any other method is `405` with the envelope.
fn methods(router: MethodRouter<Arc<StatementInner>>) -> MethodRouter<Arc<StatementInner>> {
    router.fallback(wrong_method)
}

pub(super) fn router(inner: Arc<StatementInner>) -> Router {
    Router::new()
        .route("/api/sql/v1/statements", methods(post(submit)))
        .route("/api/sql/v1/statements/{id}", methods(get(status)))
        .route("/api/sql/v1/statements/{id}/result", methods(get(result)))
        .route("/api/sql/v1/statements/{id}/cancel", methods(post(cancel)))
        .route(
            "/api/sql/v1/sessions/{session_id}",
            methods(delete(release)),
        )
        .route("/api/sql/v1", any(no_route))
        .route("/api/sql/v1/", any(no_route))
        .route("/api/sql/v1/{*rest}", any(no_route))
        .layer(axum::middleware::from_fn_with_state(
            Arc::clone(&inner),
            browser_guard,
        ))
        .with_state(inner)
}

/// Requests from a browser (threat model T-W1, T-W5). With authentication off there is no token,
/// so the shape of a request is the only defence against a web page in the operator's browser:
/// a request that is not `GET` or `HEAD` must be `application/json`, which no CORS-simple
/// cross-origin request can be (`415`), and on a loopback listener a `Host` outside `localhost`,
/// `127.0.0.1`, `[::1]` and the allowed hosts is refused (`421`, DNS rebinding). Both checks come
/// before authentication and apply to every route, 404 included.
async fn browser_guard(
    State(inner): State<Arc<StatementInner>>,
    request: Request,
    next: axum::middleware::Next,
) -> Response {
    if inner.config.loopback && !host_allowed(&request, &inner.config.allowed_hosts) {
        return refuse(
            StatusCode::MISDIRECTED_REQUEST,
            "the Host header is not one this listener serves",
        );
    }
    if !matches!(
        *request.method(),
        axum::http::Method::GET | axum::http::Method::HEAD
    ) && !json_content_type(request.headers())
    {
        return refuse(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "the Content-Type must be application/json",
        );
    }
    next.run(request).await
}

fn refuse(status: StatusCode, reason: &str) -> Response {
    let mut response = invalid(reason);
    *response.status_mut() = status;
    response
}

fn json_content_type(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(';')
                .next()
                .unwrap_or("")
                .trim()
                .eq_ignore_ascii_case("application/json")
        })
}

/// The host part of `Host` (no port) is a loopback name or one the operator allowed.
fn host_allowed(request: &Request, allowed: &[String]) -> bool {
    let Some(host) = request
        .headers()
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .or_else(|| request.uri().host())
    else {
        return false;
    };
    let is_port = |p: &str| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit());
    // `[v6]` or `[v6]:port` for an IPv6 literal, else `name` or `name:port`; anything else is refused.
    let name = if let Some(rest) = host.strip_prefix('[') {
        let Some((inner, tail)) = rest.split_once(']') else {
            return false;
        };
        if !(tail.is_empty() || tail.strip_prefix(':').is_some_and(is_port)) {
            return false;
        }
        format!("[{inner}]")
    } else {
        match host.rsplit_once(':') {
            Some((h, port)) if is_port(port) => h.to_owned(),
            Some(_) => return false,
            None => host.to_owned(),
        }
    };
    let name = name.to_ascii_lowercase();
    matches!(name.as_str(), "localhost" | "127.0.0.1" | "[::1]")
        || allowed.iter().any(|a| a.eq_ignore_ascii_case(&name))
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

fn internal_error(e: &KrishivError) -> Response {
    json_response(
        StatusCode::INTERNAL_SERVER_ERROR,
        &json!({"error": ErrorBody::failed(e).to_json()}),
    )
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

/// An unknown route under the prefix: `404` with the envelope, to an authenticated caller only
/// (anyone else gets the authentication refusal, as on every route).
async fn no_route(State(inner): State<Arc<StatementInner>>, request: Request) -> Response {
    let (parts, _) = request.into_parts();
    let caller = match authenticate(&inner, &parts).await {
        Ok(c) => c,
        Err(r) => return *r,
    };
    confirmed(
        &caller,
        error_response(
            StatusCode::NOT_FOUND,
            &KrishivStatementInvalidRequest {
                reason: "no such route".to_owned(),
            }
            .into(),
        ),
    )
}

/// A method a route does not take: `405` with the envelope, to an authenticated caller only.
async fn wrong_method(State(inner): State<Arc<StatementInner>>, request: Request) -> Response {
    let (parts, _) = request.into_parts();
    let caller = match authenticate(&inner, &parts).await {
        Ok(c) => c,
        Err(r) => return *r,
    };
    confirmed(
        &caller,
        error_response(
            StatusCode::METHOD_NOT_ALLOWED,
            &KrishivStatementInvalidRequest {
                reason: format!("the method {} is not allowed here", parts.method),
            }
            .into(),
        ),
    )
}

/// The caller of a request, authenticated here, always: an `Authenticated` extension on the
/// request is never trusted (it may come from another surface's layer and audience).
async fn authenticate(
    inner: &StatementInner,
    parts: &Parts,
) -> Result<Authenticated, Box<Response>> {
    let info = parts.extensions.get::<PeerInfo>();
    let peer = info.and_then(|i| i.remote);
    let leaf = info.and_then(|i| i.leaf.as_deref());
    inner
        .auth
        .authenticate_refusal(&parts.headers, peer, leaf, Surface::Statement)
        .await
        .map_err(|r| Box::new(refusal(r)))
}

/// An authentication refusal as an HTTP answer: `401` (with `WWW-Authenticate`) only when the
/// credentials failed, `503` with `Retry-After` when they cannot be checked now, and for a caller
/// whose credentials were good the error's own class: `403` for who it is (no role, act-as), `400`
/// for a malformed header (an unreadable read-only header).
fn refusal(refusal: Refusal) -> Response {
    match refusal {
        Refusal::Failure(f) if f.is_retryable() => {
            let mut r = error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                &KrishivStatementUnavailable {
                    reason: f.message().to_owned(),
                }
                .into(),
            );
            r.headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
            r
        }
        Refusal::Failure(f) => unauthenticated(f),
        Refusal::Error(e) => error_response(StatusCode::FORBIDDEN, &e),
        Refusal::Invalid(e) => error_response(StatusCode::BAD_REQUEST, &e),
    }
}

fn unauthenticated(f: AuthFailure) -> Response {
    let mut r = error_response(
        StatusCode::UNAUTHORIZED,
        &KrishivStatementUnauthenticated {
            reason: f.message().to_owned(),
        }
        .into(),
    );
    r.headers_mut()
        .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    r
}

/// `response` with the read-only confirmation when `caller`'s read-only header was applied.
fn confirmed(caller: &Authenticated, mut response: Response) -> Response {
    if caller.read_only {
        response
            .headers_mut()
            .insert(READ_ONLY, HeaderValue::from_static(APPLIED));
    }
    response
}

/// The format to answer in among `can` (the formats the operation can serve, its default first),
/// by the `Accept` header (RFC 9110 §12.5.1): each format takes the weight of the most specific
/// range that names it (`application/json` before `application/*` before `*/*`), `q=0` excludes
/// it, the highest weight wins and a tie goes to the range listed first, then to `can`'s order.
/// No header is `can[0]`; `None` when nothing in `can` is acceptable.
fn accepted(headers: &HeaderMap, can: &[Format]) -> Option<Format> {
    // The list may be sent over several header lines (RFC 9110 §5.3).
    let lines: Vec<&str> = headers
        .get_all(header::ACCEPT)
        .iter()
        .map(|v| v.to_str().ok())
        .collect::<Option<_>>()?;
    if lines.is_empty() {
        return can.first().copied();
    }
    let text = lines.join(",");
    // (media type, weight in thousandths) per range, in header order.
    let ranges: Vec<(String, u16)> = text
        .split(',')
        .filter_map(|range| {
            let mut parts = range.split(';');
            let media = parts.next()?.trim().to_ascii_lowercase();
            if media.is_empty() {
                return None;
            }
            let mut q = 1000;
            for param in parts {
                match param.split_once('=') {
                    Some((k, v)) if k.trim().eq_ignore_ascii_case("q") => {
                        // A weight that does not parse is no range at all.
                        q = weight(v.trim())?;
                    }
                    // Neither representation has parameters (RFC 9110 §12.5.1): a range that
                    // asks for one (`profile=`, `charset=`) matches neither.
                    _ if param.trim().is_empty() => {}
                    // `charset=utf-8` is what JSON already is, and some clients send it.
                    Some((k, v))
                        if k.trim().eq_ignore_ascii_case("charset")
                            && v.trim().trim_matches('"').eq_ignore_ascii_case("utf-8")
                            && media == "application/json" => {}
                    _ => return None,
                }
            }
            Some((media, q))
        })
        .collect();
    can.iter()
        .enumerate()
        .filter_map(|(order, &format)| {
            let media = match format {
                Format::ArrowStream => ARROW_STREAM,
                Format::Json => "application/json",
            };
            // The most specific range naming `media`, the first of equally specific ones.
            let (_, Reverse(at), q) = ranges
                .iter()
                .enumerate()
                .filter_map(|(at, (range, q))| {
                    let specific = match range.as_str() {
                        r if r == media => 3,
                        "application/*" => 2,
                        "*/*" => 1,
                        _ => return None,
                    };
                    Some((specific, Reverse(at), *q))
                })
                .max()?;
            (q > 0).then_some(((q, Reverse(at), Reverse(order)), format))
        })
        .max_by_key(|(key, _)| *key)
        .map(|(_, format)| format)
}

/// An RFC 9110 weight (`0` to `1`, at most three decimals) in thousandths.
fn weight(text: &str) -> Option<u16> {
    let (whole, frac) = text.split_once('.').unwrap_or((text, ""));
    if frac.len() > 3 || !frac.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let thousandths = format!("{frac:0<3}").parse::<u16>().ok()?;
    match whole {
        "0" => Some(thousandths),
        "1" if thousandths == 0 => Some(1000),
        _ => None,
    }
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

/// Why the rows of a kept result could not be read.
enum ReadFailure {
    /// A chunk file is gone: the age sweep removed the result.
    Gone,
    /// Anything else (an engine bug): `500`.
    Internal(KrishivError),
    /// More list or map elements than a JSON answer holds: Arrow serves it.
    TooManyElements,
    /// A kept chunk could not be fetched from the object store: `503`, as for Arrow.
    Unavailable(KrishivError),
}

fn internal(what: &str, e: &dyn std::fmt::Display) -> KrishivError {
    InternalError {
        message: format!("{what}: {e}"),
    }
    .into()
}

/// The whole result as JSON rows (blocking reads on the blocking pool), built from the chunk
/// files on each answer: nothing is cached, the files exist exactly while it is `succeeded`.
async fn read_json(
    inner: &Arc<StatementInner>,
    record: &Record,
    manifest: &model::Manifest,
    permit: ReadPermit,
) -> Result<(Value, ReadPermit), ReadFailure> {
    let store = Arc::clone(&inner.store);
    let id = record.id.clone();
    let chunks = manifest.chunks.len();
    let types: Vec<_> = manifest.columns.iter().map(|c| c.spark.clone()).collect();
    match fetch_missing(inner, &id, 0..chunks).await {
        Ok(true) => {}
        Ok(false) => return Err(ReadFailure::Gone),
        Err(e) => return Err(ReadFailure::Unavailable(e)),
    }
    // The permit moves into the job: a request dropped mid-read leaves the read running, and its
    // slot stays taken until the job ends.
    tokio::task::spawn_blocking(move || {
        let mut batches = Vec::new();
        for index in 0..chunks {
            let bytes = store.read_chunk(&id, index).map_err(|e| {
                if e.kind() == std::io::ErrorKind::NotFound {
                    ReadFailure::Gone
                } else {
                    ReadFailure::Internal(internal("a kept result chunk", &e))
                }
            })?;
            let reader = arrow_ipc::reader::StreamReader::try_new(&bytes[..], None)
                .map_err(|e| ReadFailure::Internal(internal("a kept result chunk", &e)))?;
            for batch in reader {
                batches.push(
                    batch
                        .map_err(|e| ReadFailure::Internal(internal("a kept result chunk", &e)))?,
                );
            }
        }
        super::json::rows(&batches, &types)
            .map(|rows| (Value::Array(rows), permit))
            .map_err(|e| match e {
                super::json::RowsError::TooManyElements => ReadFailure::TooManyElements,
                super::json::RowsError::Internal(e) => ReadFailure::Internal(e),
            })
    })
    .await
    .map_err(|e| ReadFailure::Internal(internal("a kept result read", &e)))?
}

/// The statement object of `record` now, with its inline rows for a `json` statement whose whole
/// result fits. Rows that cannot be given now (the caller has the most result reads in progress,
/// the result was just removed, a read failed) leave `result` null: the statement ran, so an
/// error in place of its id and state would make a client run it again (rev-f1 round 3). The
/// client then reads `.../result`, which answers the refusal and is safe to repeat.
async fn statement_answer(inner: &Arc<StatementInner>, record: &Record) -> Response {
    let snapshot = record.snapshot();
    let ttl = inner.config.result_ttl;
    match inline_rows(inner, record, &snapshot).await {
        Ok(Some((rows, permit))) => {
            held_json_response(&record.to_json(&snapshot, ttl, Some(rows)), permit)
        }
        Ok(None) => json_response(StatusCode::OK, &record.to_json(&snapshot, ttl, None)),
        Err(failure) => {
            if let ReadFailure::Internal(e) | ReadFailure::Unavailable(e) = failure {
                tracing::error!(statement_id = %record.id, error = %e, "inline result rows");
            }
            // The result may have been removed since the state was read: answer the state now.
            let now = record.snapshot();
            json_response(StatusCode::OK, &record.to_json(&now, ttl, None))
        }
    }
}

/// The inline rows of a `json` statement and the permit their answer holds; `None` when it has
/// none to give, the caller's bound on reads included.
async fn inline_rows(
    inner: &Arc<StatementInner>,
    record: &Record,
    snapshot: &Snapshot,
) -> Result<Option<(Value, ReadPermit)>, ReadFailure> {
    if record.format != Format::Json || snapshot.state != StmtState::Succeeded {
        return Ok(None);
    }
    let Some(manifest) = snapshot.manifest.as_ref().filter(|m| fits_json(m)) else {
        return Ok(None);
    };
    let Ok(permit) = inner.reads.acquire(&record.owner) else {
        return Ok(None);
    };
    let (rows, permit) = read_json(inner, record, manifest, permit).await?;
    Ok(Some((rows, permit)))
}

/// A `200` JSON answer that holds result rows: its body owns `permit` until it is sent or
/// dropped, so answers nobody reads stay within the caller's bound.
fn held_json_response(body: &Value, permit: ReadPermit) -> Response {
    let text = bytes::Bytes::from(body.to_string());
    let len = text.len();
    let pieces = futures::stream::unfold((text, permit), |(mut rest, permit)| async move {
        if rest.is_empty() {
            return None;
        }
        let piece = rest.split_to(rest.len().min(PIECE_BYTES));
        Some((Ok::<_, std::convert::Infallible>(piece), (rest, permit)))
    });
    let mut response = Response::new(Body::from_stream(pieces));
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(len));
    response
}

/// The size of one piece of a result's body.
const PIECE_BYTES: usize = 64 * 1024;

/// A chunk file as a body of [`PIECE_BYTES`] pieces, each read on the blocking pool when the
/// client asks for it; `permit` is held until the body is done or dropped.
fn chunk_body(file: std::fs::File, permit: ReadPermit) -> Body {
    let pieces = futures::stream::unfold(Some((file, permit)), |state| async move {
        let (mut file, permit) = state?;
        // The permit rides in the job, so a dropped body cannot free it under a running read.
        let read = tokio::task::spawn_blocking(move || {
            use std::io::Read as _;
            let mut buf = vec![0_u8; PIECE_BYTES];
            let n = file.read(&mut buf)?;
            buf.truncate(n);
            Ok::<_, std::io::Error>((file, buf, permit))
        })
        .await;
        match read {
            Ok(Ok((_, buf, _))) if buf.is_empty() => None,
            Ok(Ok((file, buf, permit))) => {
                Some((Ok(bytes::Bytes::from(buf)), Some((file, permit))))
            }
            Ok(Err(e)) => Some((Err(e), None)),
            Err(e) => Some((Err(std::io::Error::other(e)), None)),
        }
    });
    Body::from_stream(pieces)
}

/// Reads a body of at most [`MAX_BODY_BYTES`]: `Err` is the answer (`413` past the limit, `400`
/// when the body cannot be read).
async fn read_body(body: Body) -> Result<Vec<u8>, Box<Response>> {
    let mut stream = body.into_data_stream();
    let mut out = Vec::new();
    while let Some(chunk) = stream.next().await {
        let Ok(chunk) = chunk else {
            return Err(Box::new(invalid("the body could not be read")));
        };
        if out.len() + chunk.len() > MAX_BODY_BYTES {
            return Err(Box::new(error_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                &KrishivStatementTooLarge {
                    bytes: format!("more than {MAX_BODY_BYTES}"),
                    limit: model::MAX_STATEMENT_BYTES.to_string(),
                }
                .into(),
            )));
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

async fn submit(State(inner): State<Arc<StatementInner>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let caller = match authenticate(&inner, &parts).await {
        Ok(c) => c,
        Err(r) => return *r,
    };
    let response = submit_as(&inner, &parts, body, &caller).await;
    confirmed(&caller, response)
}

async fn submit_as(
    inner: &Arc<StatementInner>,
    parts: &Parts,
    body: Body,
    caller: &Authenticated,
) -> Response {
    if inner.draining.load(Ordering::Acquire) {
        return error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            &KrishivServerDraining {}.into(),
        );
    }
    let bytes = match read_body(body).await {
        Ok(b) => b,
        Err(r) => return *r,
    };
    // Again: draining may have begun while the body arrived (the registry refuses anything
    // admitted after the shutdown closed it, see `Registry::close`).
    if inner.draining.load(Ordering::Acquire) {
        return error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            &KrishivServerDraining {}.into(),
        );
    }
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
        && accepted(&parts.headers, &[Format::ArrowStream]).is_none()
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
    let owner = SessionOwner::of(caller);
    // Only a keyed request is compared with its first one.
    let print = if key.is_some() {
        fingerprint(&bytes)
    } else {
        0
    };
    // A key that already decided needs no session: look it up before opening one, so a retry of a
    // caller at its session limit is answered, not refused.
    let peeked = key.as_deref().and_then(|k| {
        inner
            .registry
            .peek_keyed(&owner, k, print, tokio::time::Instant::now())
    });
    let mut session = None;
    let admitted = match peeked {
        Some(decided) => Ok(decided),
        None => {
            // The session first: statements share the Connect session limits, and one that cannot
            // get a session never ran, so it is refused here (`429`), not answered `failed`.
            match run::open_session(inner, caller, request.session.as_ref()).await {
                Ok(s) => session = Some(s),
                Err(e) => return session_refusal(&e, inner.draining.load(Ordering::Acquire)),
            }
            match &key {
                None => inner
                    .registry
                    .admit(owner, request.format)
                    .map(Admitted::New),
                Some(key) => inner.registry.admit_keyed(
                    owner,
                    request.format,
                    key,
                    print,
                    tokio::time::Instant::now(),
                ),
            }
        }
    };
    let record = match admitted {
        Ok(Admitted::New(r)) => r,
        Ok(Admitted::Expired(id)) => {
            return error_response(
                StatusCode::GONE,
                &KrishivStatementKeyAlreadyRun { statement_id: id }.into(),
            );
        }
        Ok(Admitted::Replay(record)) => {
            // The key's first statement, as it is now: nothing runs a second time. The retry
            // carries the first request's wait and its on_wait_timeout: the first request's own
            // handler may be gone (a dropped connection), and with it the cancel.
            drop(session);
            let snapshot = record.wait_final(request.wait).await;
            // Only for a kept statement: the first request of a stream ignores the field, and a
            // duplicate must not cancel a stream its first client still reads.
            if request.disposition == Disposition::Kept
                && !snapshot.state.is_final()
                && request.on_wait_timeout == OnWaitTimeout::Cancel
            {
                run::cancel_now(inner, &record);
            }
            let mut response = statement_answer(inner, &record).await;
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
        Err(e) if e.error_class() == ErrorClass::KrishivStatementTooMany => {
            return too_many(&e);
        }
        // Keys age out after a day, not when a statement ends: a long wait, not a second.
        Err(e) if e.error_class() == ErrorClass::KrishivStatementTooManyKeys => {
            let mut r = error_response(StatusCode::TOO_MANY_REQUESTS, &e);
            r.headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from_static("3600"));
            return r;
        }
        // The shutdown began while the body arrived.
        Err(e) if e.error_class() == ErrorClass::KrishivServerDraining => {
            return error_response(StatusCode::SERVICE_UNAVAILABLE, &e);
        }
        Err(e) => return internal_error(&e),
    };
    // A new statement always has its session (opened above, before its admission).
    let Some(session) = session else {
        return internal_error(
            &InternalError {
                message: "a new statement has no session".to_owned(),
            }
            .into(),
        );
    };
    let kept_ids = session.kept_ids();
    if let Some(ids) = &kept_ids {
        record.set_kept(ids.clone());
        session.answered();
    }
    match request.disposition {
        Disposition::Kept => {
            let wait = request.wait;
            let on_timeout = request.on_wait_timeout;
            tokio::spawn(run::run_kept(
                Arc::clone(inner),
                Arc::clone(&record),
                session,
                request,
            ));
            let snapshot = record.wait_final(wait).await;
            if !snapshot.state.is_final() && on_timeout == OnWaitTimeout::Cancel {
                run::cancel_now(inner, &record);
            }
            statement_answer(inner, &record).await
        }
        Disposition::Stream => {
            let (tx, rx) = mpsc::channel(2);
            let complete = Arc::new(AtomicBool::new(false));
            // The statement runs in a task of its own; this request holds the body's receiving
            // half, so a client that goes away while the statement starts ends it.
            let began = run::run_stream(
                Arc::clone(inner),
                Arc::clone(&record),
                session,
                request,
                tx,
                Arc::clone(&complete),
                inner.config.stream_idle_timeout,
            );
            match began.await {
                Ok(StreamStart::Body) => {
                    let stream = StreamBody { rx, complete }.into_stream();
                    let mut response = Response::new(Body::from_stream(stream));
                    let headers = response.headers_mut();
                    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(ARROW_STREAM));
                    if let Ok(v) = HeaderValue::from_str(&record.id) {
                        headers.insert(STATEMENT_ID_HEADER, v);
                    }
                    if let Some((_, server)) = &kept_ids
                        && let Ok(v) = HeaderValue::from_str(server)
                    {
                        headers.insert(SERVER_SIDE_SESSION_ID_HEADER, v);
                    }
                    response
                }
                Ok(StreamStart::Ended) | Err(_) => statement_answer(inner, &record).await,
            }
        }
    }
}

/// A streamed statement of a kept session: its server-side session id.
const SERVER_SIDE_SESSION_ID_HEADER: &str = "krishiv-server-side-session-id";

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
/// matter. In-process only (never stored or compared across restarts). Not collision resistant
/// (`DefaultHasher` has fixed keys): a caller could build two bodies with one fingerprint, but a
/// key is the caller's own and so is the statement, so only its own retry is affected.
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

fn too_many(e: &KrishivError) -> Response {
    let mut r = error_response(StatusCode::TOO_MANY_REQUESTS, e);
    r.headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
    r
}

/// A session the manager would not open: `429` past a Connect session limit, `503` while the
/// server shuts down or the platform's session-open check cannot be asked, `403` when the
/// platform refuses the caller `RUN` (MCP-E3), `500` otherwise.
fn session_refusal(e: &KrishivError, draining: bool) -> Response {
    match e.error_class() {
        ErrorClass::KrishivSessionLimit => too_many(e),
        ErrorClass::KrishivComputeRunRequired => error_response(StatusCode::FORBIDDEN, e),
        ErrorClass::KrishivComputeAccessCheckUnavailable => {
            error_response(StatusCode::SERVICE_UNAVAILABLE, e)
        }
        ErrorClass::InvalidHandleSessionClosed if draining => error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            &KrishivServerDraining {}.into(),
        ),
        ErrorClass::InvalidHandleSessionClosed => error_response(StatusCode::GONE, e),
        ErrorClass::InvalidHandleSessionChanged => error_response(StatusCode::CONFLICT, e),
        ErrorClass::InvalidHandleSessionNotFound => error_response(StatusCode::NOT_FOUND, e),
        ErrorClass::InvalidHandleFormat | ErrorClass::KrishivStatementInvalidRequest => {
            error_response(StatusCode::BAD_REQUEST, e)
        }
        _ => internal_error(e),
    }
}

/// The observed id in the body of `DELETE /sessions/{session_id}`, which holds nothing else.
fn release_body(bytes: &[u8]) -> Option<String> {
    let Value::Object(mut body) = serde_json::from_slice(bytes).ok()? else {
        return None;
    };
    match body.remove("server_side_session_id") {
        Some(Value::String(id)) if body.is_empty() => Some(id),
        _ => None,
    }
}

/// Releases a kept session (NB-E1): the same owner and the observed server-side id. Its id is
/// tombstoned, as a released Connect session's is.
async fn release(
    State(inner): State<Arc<StatementInner>>,
    id: Result<Path<String>, PathRejection>,
    request: Request,
) -> Response {
    let (parts, body) = request.into_parts();
    let caller = match authenticate(&inner, &parts).await {
        Ok(c) => c,
        Err(r) => return *r,
    };
    let response = match (id, read_body(body).await) {
        (Err(_), _) => invalid("the session id is not UTF-8 text"),
        (_, Err(r)) => *r,
        (Ok(Path(id)), Ok(bytes)) => match release_body(&bytes) {
            None => invalid("the body must be {\"server_side_session_id\": \"...\"}"),
            Some(observed) => release_session(&inner, &caller, &id, &observed),
        },
    };
    confirmed(&caller, response)
}

fn release_session(
    inner: &StatementInner,
    caller: &Authenticated,
    id: &str,
    observed: &str,
) -> Response {
    let draining = inner.draining.load(Ordering::Acquire);
    let entry = match inner.manager.get_kept(caller, id, observed) {
        Ok(entry) => entry,
        Err(e) => return session_refusal(&e, draining),
    };
    // It ended since the lookup: say how, and end nothing made under the id since.
    if !inner.manager.release_observed(caller, id, &entry)
        && let Err(e) = inner.manager.get_kept(caller, id, observed)
    {
        return session_refusal(&e, draining);
    }
    StatusCode::NO_CONTENT.into_response()
}

/// The value of the query parameter `name`, key and value percent-decoded (`chunk=%30` is
/// `chunk=0`; `+` is a space, as in a form). A value that does not decode to text is `""`,
/// which no parameter takes, so it is refused as a bad value.
fn query_value(parts: &Parts, name: &str) -> Option<String> {
    parts.uri.query()?.split('&').find_map(|pair| {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        (decode(k).as_deref() == Some(name)).then(|| decode(v).unwrap_or_default())
    })
}

/// `text` percent-decoded (`+` as a space); `None` for a bad escape or bytes that are not UTF-8.
fn decode(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while let Some(&b) = bytes.get(i) {
        match b {
            b'%' => {
                let hex = bytes.get(i + 1..i + 3)?;
                // `from_str_radix` alone takes a sign: `%+f`.
                if !hex.iter().all(u8::is_ascii_hexdigit) {
                    return None;
                }
                out.push(u8::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok()?);
                i += 3;
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            _ => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8(out).ok()
}

/// The statement `id` an earlier process uploaded, when `caller` may still read it: the same
/// owner, role and policy version, inside its time (ADR 0067 §8). `None` otherwise, which the
/// caller answers as it does an unknown id.
async fn restored(
    inner: &Arc<StatementInner>,
    id: &str,
    caller: &Authenticated,
) -> Result<Option<Arc<Record>>, KrishivError> {
    let Some(remote) = &inner.config.result_object_store else {
        return Ok(None);
    };
    if !is_statement_dir(id) || inner.registry.knows(id) {
        return Ok(None);
    }
    let Some(stored) = remote.record(id).await? else {
        return Ok(None);
    };
    let owner = SessionOwner::of(caller);
    let age = stored.finished_at.elapsed().unwrap_or_default();
    if stored.owner != owner.fingerprint()
        || stored.role.as_deref() != caller.role.map(Role::as_str)
        || age >= inner.config.result_ttl
    {
        return Ok(None);
    }
    let session = run::open_session(inner, caller, None).await?;
    if session.durable_identity().map(|(_, v)| v) != Some(stored.policy_version) {
        return Ok(None);
    }
    drop(session);
    let bytes = stored.manifest.total_bytes();
    let store = Arc::clone(&inner.store);
    let rid = id.to_owned();
    // Held until a record owns the bytes: a request cancelled here gives them back.
    let adopted = tokio::task::spawn_blocking(move || store.adopt(&rid, bytes))
        .await
        .map_err(|e| internal("a restored result", &e))??;
    // Lost to another request or to the shutdown: the bytes go back, the files stay.
    let Some((record, added, removals)) = inner.registry.restore(id, owner, stored, age) else {
        return Ok(None);
    };
    if added {
        adopted.keep();
    }
    run::remove_results(inner, removals);
    Ok(Some(record))
}

/// Fetches from the object store the chunks of a restored result that are not on local disk.
/// `false` when one is gone.
async fn fetch_missing(
    inner: &StatementInner,
    id: &str,
    chunks: impl IntoIterator<Item = usize>,
) -> Result<bool, KrishivError> {
    let Some(remote) = &inner.config.result_object_store else {
        return Ok(true);
    };
    for index in chunks {
        let path = inner.store.chunk_path(id, index);
        if tokio::fs::try_exists(&path).await.unwrap_or(false) {
            continue;
        }
        // A name of its own: two reads may fetch one chunk at once.
        let partial = path.with_extension(format!("part-{}", super::registry::new_id()?));
        if !remote.fetch(id, index, &path, &partial).await? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The caller's statement `id`: the request's parts, its caller and the record, or the answer.
/// The caller is authenticated first, so an id that is not even text (a `%FF` in the path) is
/// answered, in the envelope, only to an authenticated caller.
async fn found(
    inner: &Arc<StatementInner>,
    request: Request,
    id: Result<Path<String>, PathRejection>,
) -> Result<(Parts, Authenticated, Arc<Record>), Box<Response>> {
    let (parts, _body) = request.into_parts();
    let caller = authenticate(inner, &parts).await?;
    let Ok(Path(id)) = id else {
        return Err(Box::new(confirmed(
            &caller,
            invalid("the statement id is not UTF-8 text"),
        )));
    };
    let owner = SessionOwner::of(&caller);
    let found = match inner.registry.get(&id, &owner) {
        Some(r) => Some(r),
        None => match restored(inner, &id, &caller).await {
            Ok(r) => r,
            Err(e) => {
                return Err(Box::new(confirmed(
                    &caller,
                    error_response(StatusCode::SERVICE_UNAVAILABLE, &e),
                )));
            }
        },
    };
    match found {
        Some(r) => Ok((parts, caller, r)),
        None => Err(Box::new(confirmed(&caller, access_denied(&id)))),
    }
}

async fn status(
    State(inner): State<Arc<StatementInner>>,
    id: Result<Path<String>, PathRejection>,
    request: Request,
) -> Response {
    let (parts, caller, record) = match found(&inner, request, id).await {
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
            None => {
                return confirmed(
                    &caller,
                    invalid("wait_timeout must be a whole number of seconds from 0 to 30"),
                );
            }
        },
    };
    if !wait.is_zero() {
        record.wait_final(wait).await;
    }
    confirmed(&caller, statement_answer(&inner, &record).await)
}

async fn cancel(
    State(inner): State<Arc<StatementInner>>,
    id: Result<Path<String>, PathRejection>,
    request: Request,
) -> Response {
    let (_, caller, record) = match found(&inner, request, id).await {
        Ok(f) => f,
        Err(r) => return *r,
    };
    run::cancel_now(&inner, &record);
    confirmed(&caller, statement_answer(&inner, &record).await)
}

async fn result(
    State(inner): State<Arc<StatementInner>>,
    id: Result<Path<String>, PathRejection>,
    request: Request,
) -> Response {
    let (parts, caller, record) = match found(&inner, request, id).await {
        Ok(f) => f,
        Err(r) => return *r,
    };
    confirmed(&caller, result_of(&inner, &parts, &record).await)
}

async fn result_of(inner: &Arc<StatementInner>, parts: &Parts, record: &Record) -> Response {
    let id = &record.id;
    let snapshot = record.snapshot();
    let manifest = match (snapshot.state, &snapshot.manifest) {
        (StmtState::Succeeded, Some(m)) => Arc::clone(m),
        (StmtState::Closed, _) => return gone(id),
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
    let chunk = match query_value(parts, "chunk") {
        None => 0,
        Some(v) => match v.parse::<usize>() {
            Ok(n) if n < manifest.chunks.len() => n,
            _ => {
                return invalid(format!(
                    "chunk must be from 0 to {}",
                    manifest.chunks.len().saturating_sub(1)
                ));
            }
        },
    };
    // JSON only when the whole result fits it; a client that accepts nothing else is told why.
    // JSON is the whole result, so only chunk 0 offers it: a later chunk goes to Arrow when the
    // request accepts it, and a JSON-only request for one is refused as such.
    let can: &[Format] = if fits_json(&manifest) && chunk == 0 {
        &[Format::ArrowStream, Format::Json]
    } else {
        &[Format::ArrowStream]
    };
    let chosen = accepted(&parts.headers, can);
    if chosen.is_none()
        && chunk != 0
        && fits_json(&manifest)
        && accepted(&parts.headers, &[Format::Json]).is_some()
    {
        return invalid("a JSON answer is the whole result: chunk must be 0");
    }
    match chosen {
        Some(Format::Json) => {
            let permit = match inner.reads.acquire(&record.owner) {
                Ok(p) => p,
                Err(e) => return too_many(&e),
            };
            match read_json(inner, record, &manifest, permit).await {
                Ok((rows, permit)) => held_json_response(&json!({ "rows": rows }), permit),
                Err(ReadFailure::Gone) => gone(id),
                Err(ReadFailure::Internal(e)) => internal_error(&e),
                Err(ReadFailure::TooManyElements) => too_large_for_json(&manifest),
                Err(ReadFailure::Unavailable(e)) => {
                    error_response(StatusCode::SERVICE_UNAVAILABLE, &e)
                }
            }
        }
        None if accepted(&parts.headers, &[Format::Json]).is_some() => {
            too_large_for_json(&manifest)
        }
        Some(Format::ArrowStream) => {
            let permit = match inner.reads.acquire(&record.owner) {
                Ok(p) => p,
                Err(e) => return too_many(&e),
            };
            match fetch_missing(inner, id, [chunk]).await {
                Ok(true) => {}
                Ok(false) => return gone(id),
                Err(e) => return error_response(StatusCode::SERVICE_UNAVAILABLE, &e),
            }
            let store = Arc::clone(&inner.store);
            let rid = record.id.clone();
            let opened = tokio::task::spawn_blocking(move || {
                store
                    .open_chunk(&rid, chunk)
                    .map(|(file, len)| (file, len, permit))
            })
            .await;
            match opened {
                Ok(Ok((file, len, permit))) => {
                    let mut response = Response::new(chunk_body(file, permit));
                    let headers = response.headers_mut();
                    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(ARROW_STREAM));
                    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(len));
                    response
                }
                // Removed between the state read and the file read (the age sweep).
                Ok(Err(e)) if e.kind() == std::io::ErrorKind::NotFound => gone(id),
                Ok(Err(e)) => internal_error(&internal("a kept result chunk", &e)),
                Err(e) => internal_error(&internal("a kept result read", &e)),
            }
        }
        None => unsupported(
            "the Accept header",
            "ask for application/vnd.apache.arrow.stream or application/json",
        ),
    }
}

/// `406`: the result does not fit a JSON answer (rows, bytes, or list and map elements); Arrow
/// serves it.
fn too_large_for_json(manifest: &model::Manifest) -> Response {
    error_response(
        StatusCode::NOT_ACCEPTABLE,
        &KrishivStatementResultTooLargeForJson {
            rows: manifest.total_rows().to_string(),
            bytes: manifest.total_bytes().to_string(),
            max_rows: MAX_JSON_ROWS.to_string(),
            max_bytes: MAX_JSON_BYTES.to_string(),
        }
        .into(),
    )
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
    fn an_accept_list_over_several_lines_is_one_list() {
        let mut h = headers(Some("text/html"));
        h.append(
            header::ACCEPT,
            HeaderValue::from_static("application/json;q=0.5"),
        );
        let can = [Format::ArrowStream, Format::Json];
        assert_eq!(accepted(&h, &can), Some(Format::Json));
        h.append(header::ACCEPT, HeaderValue::from_static(ARROW_STREAM));
        assert_eq!(accepted(&h, &can), Some(Format::ArrowStream));
    }

    #[test]
    fn a_parameterized_range_matches_neither_representation() {
        let can = [Format::ArrowStream, Format::Json];
        let h = headers(Some(
            "application/json;profile=\"x\", application/vnd.apache.arrow.stream;q=0.5",
        ));
        assert_eq!(accepted(&h, &can), Some(Format::ArrowStream));
        // A parameterless range, and one with only a weight, still match.
        let h = headers(Some("application/json; charset=utf-8"));
        assert_eq!(accepted(&h, &[Format::Json]), Some(Format::Json));
        let h = headers(Some("application/json;q=0.9"));
        assert_eq!(accepted(&h, &can), Some(Format::Json));
        let h = headers(Some("application/json;profile=\"x\""));
        assert_eq!(accepted(&h, &[Format::Json]), None);
    }

    #[test]
    fn an_escape_is_two_hex_digits() {
        assert_eq!(decode("%30+a").as_deref(), Some("0 a"));
        for bad in ["%+f", "%-1", "%3", "%", "%zz"] {
            assert_eq!(decode(bad), None, "{bad}");
        }
    }

    #[test]
    fn accept_picks_the_best_weighted_format_the_operation_serves() {
        const BOTH: &[Format] = &[Format::ArrowStream, Format::Json];
        const ARROW: &[Format] = &[Format::ArrowStream];
        let pick = |accept: Option<&str>, can: &[Format]| accepted(&headers(accept), can);
        assert_eq!(pick(None, BOTH), Some(Format::ArrowStream));
        assert_eq!(pick(Some("application/json"), BOTH), Some(Format::Json));
        assert_eq!(
            pick(Some("text/html, application/json;q=0.9, */*;q=0.1"), BOTH),
            Some(Format::Json)
        );
        assert_eq!(pick(Some(ARROW_STREAM), BOTH), Some(Format::ArrowStream));
        assert_eq!(pick(Some("*/*"), BOTH), Some(Format::ArrowStream));
        assert_eq!(pick(Some("text/csv"), BOTH), None);
        // Listed first wins a tie; a higher weight wins over the order.
        let both = format!("application/json, {ARROW_STREAM}");
        assert_eq!(pick(Some(&both), BOTH), Some(Format::Json));
        let weighted = format!("application/json;q=0.5, {ARROW_STREAM}");
        assert_eq!(pick(Some(&weighted), BOTH), Some(Format::ArrowStream));
        // q=0 excludes a format, even when a wildcard would let it in.
        let excluded = format!("{ARROW_STREAM};q=0, application/json");
        assert_eq!(pick(Some(&excluded), BOTH), Some(Format::Json));
        let wildcard = format!("{ARROW_STREAM};q=0, */*");
        assert_eq!(pick(Some(&wildcard), BOTH), Some(Format::Json));
        assert_eq!(
            pick(Some("application/json;q=0, */*"), BOTH),
            Some(Format::ArrowStream)
        );
        assert_eq!(pick(Some(&wildcard), ARROW), None);
        // Only what the operation serves is chosen among.
        assert_eq!(pick(Some(&both), ARROW), Some(Format::ArrowStream));
        assert_eq!(pick(Some("application/json"), ARROW), None);
        // A weight that is not one is no range.
        assert_eq!(pick(Some("application/json;q=2"), BOTH), None);
        assert_eq!(weight("0.125"), Some(125));
        assert_eq!(weight("1.000"), Some(1000));
        assert_eq!(weight("0.1234"), None);
        assert_eq!(weight("1.5"), None);
    }

    /// Credentials that cannot be checked now (an OIDC key that could not be fetched, a throttled
    /// peer) answer 503 `KRISHIV_STATEMENT_UNAVAILABLE` with `Retry-After`, never 401.
    #[tokio::test]
    #[expect(
        clippy::disallowed_methods,
        reason = "#[tokio::test] blocks on its own runtime"
    )]
    async fn credentials_that_cannot_be_checked_now_answer_503_with_retry_after() {
        for failure in [AuthFailure::Unavailable, AuthFailure::Throttled] {
            let r = refusal(Refusal::Failure(failure));
            assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(r.headers()[header::RETRY_AFTER], "1");
            let bytes = axum::body::to_bytes(r.into_body(), usize::MAX)
                .await
                .unwrap();
            let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(
                body["error"]["error_class"],
                "KRISHIV_STATEMENT_UNAVAILABLE"
            );
            assert!(
                body["error"]["message"]
                    .as_str()
                    .unwrap()
                    .contains(failure.message()),
                "{body}"
            );
        }
        let r = refusal(Refusal::Failure(AuthFailure::Invalid));
        assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
    }

    #[test]
    fn query_values_are_found_by_name() {
        let (parts, ()) = HttpRequest::get("/x?chunk=2&wait_timeout=5")
            .body(())
            .unwrap()
            .into_parts();
        assert_eq!(query_value(&parts, "chunk").as_deref(), Some("2"));
        assert_eq!(query_value(&parts, "wait_timeout").as_deref(), Some("5"));
        assert_eq!(query_value(&parts, "nope"), None);
        let (parts, ()) = HttpRequest::get("/x?%63hunk=%30&w=%E2%82%AC+x&bad=%FF&cut=%3")
            .body(())
            .unwrap()
            .into_parts();
        assert_eq!(query_value(&parts, "chunk").as_deref(), Some("0"));
        assert_eq!(query_value(&parts, "w").as_deref(), Some("\u{20ac} x"));
        assert_eq!(query_value(&parts, "bad").as_deref(), Some(""));
        assert_eq!(query_value(&parts, "cut").as_deref(), Some(""));
    }
}
