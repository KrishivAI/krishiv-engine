// SPDX-License-Identifier: Apache-2.0
//! Admin and UI API server (layer L6).
//!
//! Serves the embedded SPA at `/` and the versioned REST surface under
//! `/api/v1`. Binds loopback by default (ADR 0024); guarded routes ask a
//! [`guard::Guard`] (P3-T002).

#![forbid(unsafe_code)]
// `CheckStatement` awaits a whole analysis: the `Send` check of its future nests deeper than the default limit, as in
// `krishiv-session`.
#![recursion_limit = "256"]

use std::io;
use std::net::SocketAddr;

use axum::Router;
use axum::http::{StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get};
use tokio::net::TcpListener;

/// Crate (and workspace) version reported by `/api/v1/version`.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Prometheus exposition over the engine metrics snapshot (feature
/// `metrics-prometheus`).
#[cfg(feature = "metrics-prometheus")]
pub mod metrics;

#[cfg(feature = "access-check")]
pub mod access_check;
#[cfg(feature = "access-external")]
pub mod access_external;
pub mod admin;
#[cfg(feature = "admin-api")]
pub mod admin_v1;
mod advice;
pub mod drain;
pub mod embed;
#[cfg(feature = "ai-gateway")]
pub mod gateway_token;
pub mod guard;
pub mod internal;
#[cfg(feature = "mcp-http")]
pub mod mcp_http;
mod mvs;
pub mod pages;
#[cfg(feature = "access-check")]
mod platform_http;
pub mod readiness;
mod serve;
mod streams;
#[cfg(feature = "tls")]
pub mod tls;
pub mod udf_workers;
mod workload;

#[cfg(feature = "session")]
pub mod embedded;
#[cfg(feature = "session")]
pub mod session_guard;
#[cfg(feature = "session")]
pub mod session_source;

/// `GET /api/v1/version`, a deprecated alias of `GET /api/admin/v1/version` (design P3-T066 D6):
/// answered with `Deprecation` (RFC 9745) and a `Link` to its successor, and removed at 1.0.
async fn version() -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, "application/json"),
            (
                axum::http::HeaderName::from_static("deprecation"),
                "@1794787200",
            ),
            (
                header::LINK,
                "</api/admin/v1/version>; rel=\"successor-version\"",
            ),
        ],
        format!("{{\"version\":\"{VERSION}\"}}"),
    )
}

/// Unknown `/api/*` paths are a JSON 404, never the SPA shell.
async fn api_not_found() -> impl IntoResponse {
    (
        StatusCode::NOT_FOUND,
        [(header::CONTENT_TYPE, "application/json")],
        "{\"error\":\"not_found\"}",
    )
}

/// Serves an embedded asset; extension-less paths fall back to the SPA shell.
async fn assets(uri: Uri) -> Response {
    let path = uri.path().trim_start_matches('/');
    // The page's asset links are relative (`./assets/x.js`, ADR 0024), so on a deep link (`/queries/q1/profile`) the
    // browser asks for `/queries/q1/assets/x.js` or `/queries/q1/favicon.svg`: those are the root's files (T071).
    let rooted = path
        .rfind("assets/")
        .map(|i| &path[i..])
        .or_else(|| path.ends_with("/favicon.svg").then_some("favicon.svg"));
    let found = krishiv_ui_assets::get(path)
        .or_else(|| rooted.and_then(krishiv_ui_assets::get))
        .or_else(|| {
            let last = path.rsplit('/').next().unwrap_or(path);
            (!last.contains('.'))
                .then(|| krishiv_ui_assets::get(""))
                .flatten()
        });
    match found {
        Some(a) => (
            [(header::CONTENT_TYPE, a.content_type)],
            a.data.into_owned(),
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

/// The admin/UI router.
pub fn router() -> Router {
    Router::new()
        .route("/api/v1/version", get(version))
        .route("/api", any(api_not_found))
        .route("/api/", any(api_not_found))
        .route("/api/{*rest}", any(api_not_found))
        .fallback(assets)
}

/// The admin API without the web UI: [`router`] with no asset fallback (a
/// server built or configured without the UI serves no page).
pub fn api_router() -> Router {
    Router::new()
        .route("/api/v1/version", get(version))
        .route("/api", any(api_not_found))
        .route("/api/", any(api_not_found))
        .route("/api/{*rest}", any(api_not_found))
}

/// Serves on an already-bound listener until the future is dropped.
///
/// # Errors
/// Returns an I/O error if the server fails.
pub async fn serve(listener: TcpListener) -> io::Result<()> {
    axum::serve(listener, router()).await
}

/// Binds `addr` and serves on a fresh multi-thread runtime, blocking forever.
/// `on_bound` is called with the actual address (useful for port 0).
///
/// # Errors
/// Returns an I/O error if the runtime, bind or server fails.
pub fn run_blocking(addr: SocketAddr, on_bound: impl FnOnce(SocketAddr)) -> io::Result<()> {
    run_blocking_with(addr, router(), on_bound)
}

/// Like [`run_blocking`], serving `app` (for example [`internal::router_with_ui`]).
///
/// # Errors
/// Returns an I/O error if the runtime, bind or server fails.
pub fn run_blocking_with(
    addr: SocketAddr,
    app: Router,
    on_bound: impl FnOnce(SocketAddr),
) -> io::Result<()> {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_io()
        .enable_time()
        .build()?;
    rt.block_on(async {
        let listener = TcpListener::bind(addr).await?;
        on_bound(listener.local_addr()?);
        axum::serve(listener, app).await
    })
}
