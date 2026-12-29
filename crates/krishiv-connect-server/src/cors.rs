// SPDX-License-Identifier: Apache-2.0
//! Cross-origin answers for the SQL statement API (HQ-E3, ADR 0067 §1; the rules of review
//! `review-p2-t8-router-edb10bd04` finding 1): [`AllowedOrigins`], the list read from
//! `krishiv.statement.allowedOriginsFile` and swapped on reload, and [`CorsLayer`], the tower layer the statement
//! router is wrapped in.
//!
//! Under the layer's path prefix:
//! - a preflight (`OPTIONS` with `Origin` and `Access-Control-Request-Method`) from a listed origin is answered `204`
//!   here, without a token and without reaching the routes, naming that origin, the routes' methods, the two headers
//!   a page sends (`authorization`, `content-type`) and a `Max-Age`;
//! - any other response names a listed origin in `Access-Control-Allow-Origin` only when the request carries an
//!   `Authorization` header; whether the token is good is the routes' answer (a `401` the page can then read);
//!   such a response also names the routes' own headers in `Access-Control-Expose-Headers`;
//! - `Access-Control-Allow-Credentials` is never sent (the API takes no cookie);
//! - every response carries `Vary: Origin`.
//!
//! An origin not on the list, a request without `Origin`, and every path outside the prefix (Spark Connect, Arrow
//! Flight SQL) get no `Access-Control-*` header; the admin listener never has this layer.

use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, PoisonError, RwLock};
use std::task::{Context, Poll};

use krishiv_common::config::STATEMENT_ALLOWED_ORIGINS_FILE;
use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue};
use krishiv_common::origin::{is_origin, without_default_port};
use tonic::codegen::http::header::{
    ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS, ACCESS_CONTROL_ALLOW_ORIGIN,
    ACCESS_CONTROL_EXPOSE_HEADERS, ACCESS_CONTROL_MAX_AGE, ACCESS_CONTROL_REQUEST_METHOD,
    AUTHORIZATION, ORIGIN, VARY,
};
use tonic::codegen::http::{HeaderMap, HeaderValue, Method, Request, Response, StatusCode};
use tower::Service;

/// The statement API's path prefix (ADR 0067 §1).
pub const STATEMENT_PREFIX: &str = "/api/sql/v1/";

/// The methods of the statement routes: `POST` to submit and cancel, `GET` to poll and fetch,
/// `DELETE` to release a kept session.
const ALLOW_METHODS: &str = "GET, POST, DELETE";
/// The response headers of the routes a page may read besides the safelisted ones.
const EXPOSE_HEADERS: &str =
    "krishiv-statement-id, krishiv-server-side-session-id, idempotent-replayed";
/// The request headers a page sends besides the safelisted ones.
const ALLOW_HEADERS: &str = "authorization, content-type";
/// How long a browser may keep a preflight's answer, in seconds.
const MAX_AGE: &str = "600";
/// The longest origins file read; a list of origins is a few kilobytes.
const MAX_FILE_BYTES: u64 = 1024 * 1024;

/// The origins whose pages may call the statement API, shared by every clone; [`AllowedOrigins::reload`] swaps the
/// whole list at once, so a request sees the old list or the new one, never a mix.
#[derive(Debug, Clone, Default)]
pub struct AllowedOrigins {
    list: Arc<RwLock<Arc<[String]>>>,
}

impl AllowedOrigins {
    /// No origin allowed (the key unset).
    #[must_use]
    pub fn none() -> Self {
        Self::default()
    }

    /// The list of the file at `path`.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` naming `krishiv.statement.allowedOriginsFile` when the file cannot be read, is
    /// over 1 MiB or has a line that is not an origin.
    ///
    /// Reads the file synchronously: call it at start-up or on the blocking pool, never on a worker.
    pub fn from_file(path: &Path) -> Result<Self, KrishivError> {
        let list = read_list(path)?;
        Ok(Self {
            list: Arc::new(RwLock::new(list.into())),
        })
    }

    /// Reads the file at `path` again and swaps the list in; returns how many origins it holds. A file that does not
    /// load leaves the last good list in place. Blocks like [`AllowedOrigins::from_file`].
    ///
    /// # Errors
    /// As [`AllowedOrigins::from_file`].
    pub fn reload(&self, path: &Path) -> Result<usize, KrishivError> {
        let list = read_list(path)?;
        let n = list.len();
        *self.list.write().unwrap_or_else(PoisonError::into_inner) = list.into();
        Ok(n)
    }

    /// Whether `origin`, as a browser sent it, is on the list.
    #[must_use]
    pub fn allows(&self, origin: &str) -> bool {
        let list = Arc::clone(&self.list.read().unwrap_or_else(PoisonError::into_inner));
        let origin = origin.to_ascii_lowercase();
        let origin = without_default_port(&origin);
        list.iter().any(|o| o == origin)
    }

    /// The listed origins, in file order.
    #[must_use]
    pub fn origins(&self) -> Vec<String> {
        self.list
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .to_vec()
    }
}

/// Parses an origins file: one origin per line, ASCII case and the scheme's default port ignored, duplicates kept
/// once; blank lines and lines starting with `#` skipped.
///
/// # Errors
/// A message naming the first line that is not an origin.
pub fn parse_origins_file(text: &str) -> Result<Vec<String>, String> {
    let mut out: Vec<String> = Vec::new();
    for (i, raw) in text.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let lower = line.to_ascii_lowercase();
        if !is_origin(&lower) {
            return Err(format!(
                "line {}: `{line}` is not an origin (scheme://host[:port], no path or wildcard)",
                i + 1
            ));
        }
        let o = without_default_port(&lower);
        if !out.iter().any(|x| x == o) {
            out.push(o.to_owned());
        }
    }
    Ok(out)
}

#[expect(
    clippy::disallowed_methods,
    reason = "a small config file read at start-up, before anything listens, or on the blocking pool (reload): no worker blocks"
)]
fn read_list(path: &Path) -> Result<Vec<String>, KrishivError> {
    let invalid = |reason: String| -> KrishivError {
        KrishivInvalidConfigValue {
            value: format!("'{}'", path.display()),
            key: format!("\"{}\"", STATEMENT_ALLOWED_ORIGINS_FILE.key),
            reason,
        }
        .into()
    };
    let len = std::fs::metadata(path)
        .map_err(|e| invalid(format!("cannot read the file: {}", e.kind())))?
        .len();
    if len > MAX_FILE_BYTES {
        return Err(invalid(format!(
            "the file is {len} bytes, over the {MAX_FILE_BYTES} a list of origins may take"
        )));
    }
    let text = std::fs::read_to_string(path)
        .map_err(|e| invalid(format!("cannot read the file: {}", e.kind())))?;
    parse_origins_file(&text).map_err(invalid)
}

/// The tower layer that gives the statement routes their cross-origin answers (module doc).
#[derive(Debug, Clone)]
pub struct CorsLayer {
    origins: AllowedOrigins,
    prefix: Arc<str>,
}

impl CorsLayer {
    /// The layer for the paths under `prefix` ([`STATEMENT_PREFIX`] for the statement API), over `origins`.
    #[must_use]
    pub fn new(origins: AllowedOrigins, prefix: &str) -> Self {
        Self {
            origins,
            prefix: prefix.into(),
        }
    }
}

impl<S> tower::Layer<S> for CorsLayer {
    type Service = CorsService<S>;

    fn layer(&self, inner: S) -> CorsService<S> {
        CorsService {
            inner,
            origins: self.origins.clone(),
            prefix: Arc::clone(&self.prefix),
        }
    }
}

/// The service [`CorsLayer`] wraps around the statement router.
#[derive(Debug, Clone)]
pub struct CorsService<S> {
    inner: S,
    origins: AllowedOrigins,
    prefix: Arc<str>,
}

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

/// The request's one `Origin`, when it is on the list. Two `Origin` headers, or one that is not text, count as none.
fn listed_origin(headers: &HeaderMap, origins: &AllowedOrigins) -> Option<HeaderValue> {
    let mut all = headers.get_all(ORIGIN).iter();
    let origin = all.next()?;
    if all.next().is_some() {
        return None;
    }
    origins
        .allows(origin.to_str().ok()?)
        .then(|| origin.clone())
}

impl<S, ReqBody, ResBody> Service<Request<ReqBody>> for CorsService<S>
where
    S: Service<Request<ReqBody>, Response = Response<ResBody>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
    ReqBody: Send + 'static,
    ResBody: Default + Send + 'static,
{
    type Response = Response<ResBody>;
    type Error = S::Error;
    type Future = BoxFuture<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: Request<ReqBody>) -> Self::Future {
        // The service that was polled ready serves this request; a fresh clone stays behind for the next one.
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);
        if !request.uri().path().starts_with(&*self.prefix) {
            return Box::pin(inner.call(request));
        }
        let origin = listed_origin(request.headers(), &self.origins);
        let preflight = request.method() == Method::OPTIONS
            && request
                .headers()
                .contains_key(ACCESS_CONTROL_REQUEST_METHOD);
        if let (true, Some(origin)) = (preflight, &origin) {
            let mut response = Response::new(ResBody::default());
            *response.status_mut() = StatusCode::NO_CONTENT;
            let h = response.headers_mut();
            h.insert(ACCESS_CONTROL_ALLOW_ORIGIN, origin.clone());
            h.insert(
                ACCESS_CONTROL_ALLOW_METHODS,
                HeaderValue::from_static(ALLOW_METHODS),
            );
            h.insert(
                ACCESS_CONTROL_ALLOW_HEADERS,
                HeaderValue::from_static(ALLOW_HEADERS),
            );
            h.insert(ACCESS_CONTROL_MAX_AGE, HeaderValue::from_static(MAX_AGE));
            h.append(VARY, HeaderValue::from_static("origin"));
            return Box::pin(std::future::ready(Ok(response)));
        }
        let allow = origin.filter(|_| request.headers().contains_key(AUTHORIZATION));
        Box::pin(async move {
            let mut response = inner.call(request).await?;
            let h = response.headers_mut();
            // The routes set no cross-origin header of their own; the layer's answer is the only one.
            h.remove(ACCESS_CONTROL_ALLOW_ORIGIN);
            if let Some(origin) = allow {
                h.insert(ACCESS_CONTROL_ALLOW_ORIGIN, origin);
                h.insert(
                    ACCESS_CONTROL_EXPOSE_HEADERS,
                    HeaderValue::from_static(EXPOSE_HEADERS),
                );
            }
            h.append(VARY, HeaderValue::from_static("origin"));
            Ok(response)
        })
    }
}

#[cfg(test)]
#[path = "cors_tests.rs"]
mod tests;
