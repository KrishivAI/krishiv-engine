// SPDX-License-Identifier: Apache-2.0
//! The accept loop of the admin listener, plain and TLS. It is `axum::serve` with the HTTP/2
//! limits set here (`axum::serve` offers no way to set them).

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::pin;

use axum::extract::ConnectInfo;
use axum::serve::Listener;
use axum::{Extension, Router};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder;
use hyper_util::service::TowerToHyperService;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::watch;
use tower::Layer as _;

use crate::guard::PeerAddr;

/// The router with one connection's peer on every request.
type PeerService = axum::middleware::AddExtension<Router, ConnectInfo<PeerAddr>>;

/// Streams one HTTP/2 connection may have open at once.
#[cfg(feature = "admin-api")]
const MAX_CONCURRENT_STREAMS: u32 = 100;
/// Bytes of one request's header list.
#[cfg(feature = "admin-api")]
const MAX_HEADER_LIST_SIZE: u32 = 16 << 10;
/// Streams reset by the peer before they were accepted, past which the connection closes.
#[cfg(feature = "admin-api")]
const MAX_PENDING_ACCEPT_RESET_STREAMS: usize = 20;
/// Streams the server itself had to reset over a connection's life, past which it closes.
#[cfg(feature = "admin-api")]
const MAX_LOCAL_ERROR_RESET_STREAMS: usize = 1024;

/// Serves `app` on `listener` until `shutdown` resolves; then stops accepting and waits for
/// the open connections to finish their requests. `peer` reads a connection's [`PeerAddr`],
/// which rides on each of its requests (the authentication throttle's key).
pub(crate) async fn serve<L>(
    mut listener: L,
    app: Router,
    peer: fn(&L::Io, SocketAddr) -> PeerAddr,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()>
where
    L: Listener<Addr = SocketAddr>,
    L::Io: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    // Every connection holds a receiver: the send asks them to finish, and `closed` resolves
    // when the last one has.
    let (stop, stopped) = watch::channel(());
    let mut shutdown = pin!(shutdown);
    loop {
        let (io, addr) = tokio::select! {
            () = &mut shutdown => break,
            accepted = listener.accept() => accepted,
        };
        let service = Extension(ConnectInfo(peer(&io, addr))).layer(app.clone());
        tokio::spawn(connection(io, service, stopped.clone()));
    }
    drop((listener, stopped));
    // An error means no connection is left to tell.
    let _ = stop.send(());
    stop.closed().await;
    Ok(())
}

async fn connection<I>(io: I, service: PeerService, mut stop: watch::Receiver<()>)
where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let builder = builder();
    let mut served = pin!(
        builder.serve_connection_with_upgrades(TokioIo::new(io), TowerToHyperService::new(service))
    );
    // A connection error is the peer's: there is nobody to answer.
    tokio::select! {
        _ = served.as_mut() => {}
        _ = stop.changed() => {
            served.as_mut().graceful_shutdown();
            let _ = served.await;
        }
    }
}

/// HTTP/1.1 and, with the admin API, HTTP/2 under explicit limits (P3-T001 design §3.3).
#[cfg(feature = "admin-api")]
fn builder() -> Builder<TokioExecutor> {
    let mut builder = Builder::new(TokioExecutor::new());
    builder
        .http2()
        .enable_connect_protocol()
        .max_concurrent_streams(MAX_CONCURRENT_STREAMS)
        .max_header_list_size(MAX_HEADER_LIST_SIZE)
        .max_pending_accept_reset_streams(MAX_PENDING_ACCEPT_RESET_STREAMS)
        .max_local_error_reset_streams(MAX_LOCAL_ERROR_RESET_STREAMS);
    builder
}

#[cfg(not(feature = "admin-api"))]
fn builder() -> Builder<TokioExecutor> {
    Builder::new(TokioExecutor::new()).http1_only()
}
