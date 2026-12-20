// SPDX-License-Identifier: Apache-2.0
//! [`AuthLayer`]: the tower layer in front of the Connect service that authenticates each
//! request from its headers and peer address before tonic reads or decodes the body (design
//! P3-T002 §3.1). A refusal is answered here as a gRPC status; an accepted request carries its
//! `Authenticated` caller in the request extensions, where [`super::ConnectAuth::caller`] reads
//! it. The layer wraps the whole router, so a service added with
//! `ConnectServer::with_routes` (Flight SQL, P3-T101 §2 H1) passes it too: the request's
//! [`Surface`] comes from its path ([`surface_of_path`], H2) and rides in the extensions beside
//! the caller ([`super::request_surface`]).
//!
//! The response to a request whose read-only header was applied (ON-E1) carries
//! `x-krishiv-read-only: applied` in its headers (gRPC initial metadata, so on a stream, a reply and
//! a refusal alike): a client that needs a read-only session refuses an answer without it, since
//! an engine without ON-E1 ignores the request header and runs the statement read-write.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use tonic::codegen::http::{HeaderValue, Request, Response};
use tower::Service;

use krishiv_session::auth::{Authenticated, Surface};

use super::ConnectAuth;
use super::read_only::{APPLIED, NO_PATHS, READ_ONLY};
use crate::server::PeerInfo;

/// The path prefix of the Arrow Flight service (`arrow.flight.protocol.FlightService`), which
/// Flight SQL runs on.
const FLIGHT_SERVICE_PREFIX: &str = "/arrow.flight.protocol.FlightService/";

/// The path prefix of the SQL statement API (`crate::statement`), which authenticates itself.
const STATEMENT_PREFIX: &str = "/api/sql/";

/// The surface a request for `path` is for: `FlightSql` for the Arrow Flight service, `Connect`
/// for anything else (Spark Connect, and paths no service answers, which tonic refuses as
/// `UNIMPLEMENTED` after authentication). A Flight path counts as `FlightSql` even when the
/// server serves no Flight service (`krishiv.flightSql.enabled=false`, or built without it): the
/// client asked for Flight, so its authentication failures are counted under `flight-sql` before
/// tonic answers `UNIMPLEMENTED`.
///
/// A path under `/api/sql/` is the statement API's (ADR 0067): `Statement`. The layer passes such a
/// request on without authenticating it, because the statement routes authenticate every request
/// themselves and answer a refusal as HTTP with the API's error envelope, not as a gRPC status.
#[must_use]
pub fn surface_of_path(path: &str) -> Surface {
    if path.starts_with(FLIGHT_SERVICE_PREFIX) {
        Surface::FlightSql
    } else if path.starts_with(STATEMENT_PREFIX) {
        Surface::Statement
    } else {
        Surface::Connect
    }
}

/// Authenticates every request before the wrapped service sees it.
#[derive(Debug, Clone)]
pub struct AuthLayer {
    auth: Arc<ConnectAuth>,
}

impl AuthLayer {
    /// The layer of `auth`.
    #[must_use]
    pub fn new(auth: Arc<ConnectAuth>) -> Self {
        Self { auth }
    }
}

impl<S> tower::Layer<S> for AuthLayer {
    type Service = AuthService<S>;

    fn layer(&self, inner: S) -> AuthService<S> {
        AuthService {
            inner,
            auth: Arc::clone(&self.auth),
        }
    }
}

/// The service [`AuthLayer`] wraps around the Connect router.
#[derive(Debug, Clone)]
pub struct AuthService<S> {
    inner: S,
    auth: Arc<ConnectAuth>,
}

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

impl<S, ReqBody, ResBody> Service<Request<ReqBody>> for AuthService<S>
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

    fn call(&mut self, mut request: Request<ReqBody>) -> Self::Future {
        // The service that was polled ready serves this request; a fresh clone stays behind
        // for the next one (tower's usual clone-and-swap).
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);
        let auth = Arc::clone(&self.auth);
        Box::pin(async move {
            let info = request.extensions().get::<PeerInfo>().cloned();
            let peer = info.as_ref().and_then(|i| i.remote);
            let leaf = info.as_ref().and_then(|i| i.leaf.as_deref());
            let surface = surface_of_path(request.uri().path());
            if surface == Surface::Statement {
                // The statement routes authenticate every request themselves (module docs of
                // `crate::statement`); nothing is attached, so a forged extension cannot exist.
                request.extensions_mut().remove::<Authenticated>();
                return inner.call(request).await;
            }
            match auth
                .authenticate(request.headers(), peer, leaf, surface)
                .await
            {
                Ok(caller) => {
                    let (read_only, no_paths) = (caller.read_only, caller.no_paths);
                    request.extensions_mut().insert(caller);
                    request.extensions_mut().insert(surface);
                    let mut response = inner.call(request).await?;
                    if read_only {
                        response
                            .headers_mut()
                            .insert(READ_ONLY, HeaderValue::from_static(APPLIED));
                    }
                    // A request that sent both gets the read-only session, which is stricter.
                    if no_paths {
                        response
                            .headers_mut()
                            .insert(NO_PATHS, HeaderValue::from_static(APPLIED));
                    }
                    Ok(response)
                }
                Err(status) => Ok(status.into_http()),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_surface_follows_the_service_path() {
        assert_eq!(
            surface_of_path("/arrow.flight.protocol.FlightService/GetFlightInfo"),
            Surface::FlightSql
        );
        assert_eq!(
            surface_of_path("/spark.connect.SparkConnectService/ExecutePlan"),
            Surface::Connect
        );
        // A look-alike service name is not the Flight service.
        assert_eq!(
            surface_of_path("/arrow.flight.protocol.FlightServiceX/DoGet"),
            Surface::Connect
        );
        assert_eq!(surface_of_path("/"), Surface::Connect);
        assert_eq!(
            surface_of_path("/api/sql/v1/statements"),
            Surface::Statement
        );
        assert_eq!(surface_of_path("/api/sqlx"), Surface::Connect);
    }
}
