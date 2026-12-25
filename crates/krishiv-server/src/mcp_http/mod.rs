// SPDX-License-Identifier: Apache-2.0
//! MCP over streamable HTTP at `/mcp`, on the admin listener (feature `mcp-http`, ADR 0025).
//!
//! Every `POST` is checked from the start: the throttle of its address, its `Host` (loopback
//! listeners), its one bearer token, then the limits of its principal. Only then is the body read.
//! Each token problem gets the same 401, byte for byte; the reason goes to the log. The caller is
//! put in the request's extensions, and [`PrincipalTools`] runs the tool as that caller.

mod admin;
mod audit;
mod limits;
mod tools;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{Extensions, HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use futures::future::BoxFuture;
use krishiv_mcp::http::{Service, service};
use krishiv_mcp::tools::Answer;
use krishiv_session::auth::{McpAuth, McpCaller, McpLimits};
use serde_json::{Map, Value};

use crate::admin::{HttpLimits, with_limits};
use crate::admin_v1::browser::host_allowed;
use crate::admin_v1::rest::json_response;
use crate::guard::{Guard, peer_leaf_of, peer_of};

use self::audit::AuditedTools;
use self::limits::{Limiter, OverLimit};
pub use self::tools::{OpenSession, SessionTools};

/// The path of the MCP endpoint.
pub const MCP_PATH: &str = "/mcp";

/// The path of the local issuer's public keys.
pub const JWKS_PATH: &str = "/.well-known/jwks.json";

/// The admin route that signs a token.
pub const TOKENS_PATH: &str = "/api/admin/v1/mcp/tokens";

/// The admin route that refuses a token, or every token of a principal.
pub const REVOCATIONS_PATH: &str = "/api/admin/v1/mcp/revocations";

/// The body of every 401.
const UNAUTHORIZED_BODY: &str = "{\"error\":\"unauthorized\"}";

/// How long a request may take beyond the time limit of its tool: reading the body and planning.
const REQUEST_SLACK: Duration = Duration::from_secs(30);

/// Runs a tool as one caller. The implementation opens a new session for each call.
pub trait PrincipalTools: Send + Sync + 'static {
    /// Runs the tool `name` with the rights of `caller`. Dropping the future cancels the query.
    fn call<'a>(
        &'a self,
        caller: &'a McpCaller,
        name: &'a str,
        args: &'a Map<String, Value>,
    ) -> BoxFuture<'a, Answer>;

    /// Whether `caller` has the write tool.
    fn can_write(&self, caller: &McpCaller) -> bool {
        let _ = caller;
        false
    }
}

/// What the MCP routes need.
#[non_exhaustive]
pub struct McpRoutes {
    /// Checks the tokens of `/mcp`, and signs and revokes them.
    pub auth: Arc<McpAuth>,
    /// Checks the callers of the mint and revoke routes, as on the rest of the admin API.
    pub guard: Arc<dyn Guard>,
    /// Runs the tools.
    pub tools: Arc<dyn PrincipalTools>,
    /// The limits of one principal, as `limiter` applies them.
    limits: McpLimits,
    limiter: Arc<Limiter>,
    /// Whether the listener is bound to a loopback address, where `Host` is checked.
    pub loopback: bool,
    /// Host names served besides the loopback ones.
    pub allowed_hosts: Vec<String>,
    /// The request limits of the mint and revoke routes; the defaults unless changed.
    pub admin_limits: HttpLimits,
}

impl McpRoutes {
    /// The routes of a listener that is not on a loopback address.
    #[must_use]
    pub fn new(
        auth: Arc<McpAuth>,
        guard: Arc<dyn Guard>,
        tools: Arc<dyn PrincipalTools>,
        limits: McpLimits,
    ) -> Self {
        Self {
            auth,
            guard,
            tools,
            limiter: Limiter::new(limits.concurrent, limits.per_minute, limits.per_token),
            limits,
            loopback: false,
            allowed_hosts: Vec::new(),
            admin_limits: HttpLimits::default(),
        }
    }

    /// Counts the requests of `/mcp` that run now, for the server's drain.
    pub fn running(&self) -> impl Fn() -> usize + Send + Sync + 'static {
        let limiter = Arc::clone(&self.limiter);
        move || limiter.running()
    }

    /// Checks `Host` against the loopback names and `allowed_hosts` (DNS rebinding).
    #[must_use]
    pub fn on_loopback(mut self, allowed_hosts: Vec<String>) -> Self {
        self.loopback = true;
        self.allowed_hosts = allowed_hosts;
        self
    }
}

impl std::fmt::Debug for McpRoutes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("McpRoutes")
            .field("limits", &self.limits)
            .field("loopback", &self.loopback)
            .field("allowed_hosts", &self.allowed_hosts)
            .finish_non_exhaustive()
    }
}

struct Shared {
    auth: Arc<McpAuth>,
    guard: Arc<dyn Guard>,
    limiter: Arc<Limiter>,
    service: Service,
    request_timeout: Duration,
    loopback: bool,
    allowed_hosts: Vec<String>,
}

impl Shared {
    fn host_ok(&self, req: &Request) -> bool {
        !self.loopback || host_allowed(req, &self.allowed_hosts)
    }
}

/// `/mcp`, the mint and revoke routes and, with a local issuer, its public keys. Merge it into the
/// admin listener's router after the general request limits are applied: a tool call may outlive them. The mint and revoke
/// routes get [`McpRoutes::admin_limits`] here.
pub fn router(routes: McpRoutes) -> Router {
    let shared = Arc::new(Shared {
        limiter: routes.limiter,
        service: service(Arc::new(AuditedTools::new(routes.tools))),
        request_timeout: routes.limits.timeout.saturating_add(REQUEST_SLACK),
        guard: routes.guard,
        loopback: routes.loopback,
        allowed_hosts: routes.allowed_hosts,
        auth: routes.auth,
    });
    let admin_routes = Router::new()
        .route(TOKENS_PATH, post(admin::mint))
        .route(REVOCATIONS_PATH, post(admin::revoke))
        .with_state(Arc::clone(&shared));
    let mut router = Router::new().route(MCP_PATH, any(serve_mcp));
    if shared.auth.jwks().is_some() {
        router = router.route(JWKS_PATH, get(jwks));
    }
    router
        .with_state(shared)
        .merge(with_limits(admin_routes, routes.admin_limits))
}

async fn serve_mcp(State(shared): State<Arc<Shared>>, mut req: Request) -> Response {
    // Without a peer the throttle cannot count, so such a request is refused.
    let Some(peer) = peer_of(req.extensions()) else {
        return unauthorized();
    };
    if shared.auth.check_throttle(peer).is_err() {
        return unauthorized();
    }
    if !shared.host_ok(&req) {
        return misdirected();
    }
    let Some(caller) = authenticate(&shared.auth, peer, req.headers(), req.extensions()).await
    else {
        return unauthorized();
    };
    let admitted = shared.limiter.admit(&caller.principal, &caller.token_id);
    let running = match admitted {
        Ok(running) => running,
        Err(over) => {
            audit::over_limit(&caller);
            return too_many(over);
        }
    };
    // The handler runs in its own task, which can outlive this future when the client goes away.
    // The guard travels with the request, so the call counts until it has really ended.
    req.extensions_mut().insert(Arc::new(running));
    req.extensions_mut().insert(caller);
    match tokio::time::timeout(shared.request_timeout, shared.service.handle(req)).await {
        Ok(response) => response.map(Body::new),
        Err(_) => StatusCode::REQUEST_TIMEOUT.into_response(),
    }
}

/// Takes the parts of the request: a borrowed body cannot be held over an await.
async fn authenticate(
    auth: &McpAuth,
    peer: SocketAddr,
    headers: &HeaderMap,
    extensions: &Extensions,
) -> Option<McpCaller> {
    let authorization: Vec<&[u8]> = (headers.get_all(header::AUTHORIZATION).iter())
        .map(HeaderValue::as_bytes)
        .collect();
    let leaf = peer_leaf_of(extensions);
    auth.authenticate(peer, &authorization, leaf.as_deref())
        .await
        .ok()
}

/// The local issuer's public keys. They are public, so no token is asked for.
async fn jwks(State(shared): State<Arc<Shared>>, req: Request) -> Response {
    if !shared.host_ok(&req) {
        return misdirected();
    }
    match shared.auth.jwks() {
        Some(keys) => json_response(StatusCode::OK, keys.to_string()),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

/// The one answer to every token problem.
fn unauthorized() -> Response {
    let mut response = json_response(StatusCode::UNAUTHORIZED, UNAUTHORIZED_BODY.to_owned());
    response
        .headers_mut()
        .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    response
}

fn misdirected() -> Response {
    json_response(
        StatusCode::MISDIRECTED_REQUEST,
        "{\"error\":\"the Host header is not one this listener serves\"}".to_owned(),
    )
}

fn too_many(over: OverLimit) -> Response {
    let mut response = json_response(
        StatusCode::TOO_MANY_REQUESTS,
        "{\"error\":\"too many requests\"}".to_owned(),
    );
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from(over.retry_after));
    response
}
