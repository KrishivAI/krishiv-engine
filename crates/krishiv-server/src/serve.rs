// SPDX-License-Identifier: Apache-2.0
//! The accept loop of the admin listener, with the limits `axum::serve` does
//! not set (design P3-T001 §5, threat model §4.9): a time limit on reading a
//! request head, a limit on how long a new connection may send no request,
//! and HTTP/2 stream and header limits with a keep-alive ping.
//!
//! The head limit also closes a kept-alive HTTP/1 connection that stays idle.
//! An HTTP/2 peer that has sent a request and answers pings keeps its
//! connection while idle.

use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::Router;
use axum::extract::ConnectInfo;
use axum::serve::Listener;
use futures::future::{Either, select};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder;
use hyper_util::service::TowerToHyperService;
use tokio::sync::watch;
use tower::ServiceExt as _;

use crate::guard::PeerAddr;

/// How long a peer has to send a request head, and a new connection its first
/// request.
const HEAD_TIMEOUT: Duration = Duration::from_secs(10);
/// Concurrent HTTP/2 streams per connection.
const MAX_STREAMS: u32 = 64;
/// Bytes of request headers per HTTP/2 request.
const MAX_HEADER_LIST: u32 = 16 * 1024;
/// Streams an HTTP/2 peer reset before they were accepted, past which its
/// connection closes.
const MAX_PENDING_ACCEPT_RESETS: usize = 20;
/// Streams the server itself had to reset over a connection's life, past which
/// it closes.
const MAX_LOCAL_ERROR_RESETS: usize = 1024;
/// How often an HTTP/2 peer is pinged, and how long it has to answer.
const PING_INTERVAL: Duration = Duration::from_secs(30);
const PING_TIMEOUT: Duration = Duration::from_secs(10);

/// Serve `app` on `listener` until `shutdown` resolves, then wait for the open
/// connections to finish. `peer` builds the address each request carries.
pub(crate) async fn serve<L>(
    mut listener: L,
    app: Router,
    peer: impl Fn(&L::Io, SocketAddr) -> PeerAddr,
    shutdown: impl Future<Output = ()> + Send + 'static,
) where
    L: Listener<Addr = SocketAddr>,
{
    let mut builder = Builder::new(TokioExecutor::new());
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(HEAD_TIMEOUT);
    builder
        .http2()
        .timer(TokioTimer::new())
        .max_concurrent_streams(MAX_STREAMS)
        .max_header_list_size(MAX_HEADER_LIST)
        .max_pending_accept_reset_streams(MAX_PENDING_ACCEPT_RESETS)
        .max_local_error_reset_streams(MAX_LOCAL_ERROR_RESETS)
        .keep_alive_interval(PING_INTERVAL)
        .keep_alive_timeout(PING_TIMEOUT)
        // WebSocket over HTTP/2, as `axum::serve` offers it.
        .enable_connect_protocol();
    let builder = Arc::new(builder);
    // `true` tells the connections to finish; `closed()` resolves once every
    // connection task has dropped its receiver.
    let (stop, stopped) = watch::channel(false);
    let mut shutdown = pin!(shutdown);
    loop {
        let (io, addr) = {
            let accept = pin!(listener.accept());
            match select(accept, shutdown.as_mut()).await {
                Either::Left((accepted, _)) => accepted,
                Either::Right(_) => break,
            }
        };
        let peer = peer(&io, addr);
        tokio::spawn(connection(
            Arc::clone(&builder),
            TokioIo::new(io),
            app.clone(),
            peer,
            stopped.clone(),
        ));
    }
    drop(listener);
    drop(stopped);
    // An error means no connection is open.
    let _ = stop.send(true);
    stop.closed().await;
}

/// Serve one connection until it ends, goes [`HEAD_TIMEOUT`] without a first
/// request, or the server stops.
async fn connection<I>(
    builder: Arc<Builder<TokioExecutor>>,
    io: TokioIo<I>,
    app: Router,
    peer: PeerAddr,
    mut stopped: watch::Receiver<bool>,
) where
    I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let asked = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&asked);
    let service = tower::service_fn(move |mut request: axum::http::Request<_>| {
        seen.store(true, Ordering::Relaxed);
        request.extensions_mut().insert(ConnectInfo(peer.clone()));
        let app = app.clone();
        async move { Ok::<_, Infallible>(app.oneshot(request).await.unwrap_or_else(|e| match e {})) }
    });
    let service = TowerToHyperService::new(service);
    let mut served = pin!(builder.serve_connection_with_upgrades(io, service));
    let mut stop = pin!(async move {
        // An error means the accept loop is gone: stop as well.
        let _ = stopped.wait_for(|stop| *stop).await;
        stopped
    });
    // Phase 1: the protocol detection of the builder has no time limit of its
    // own, so a silent or half-written connection is dropped here.
    // The block ends the borrows of `served` and `stop` before phase 2.
    let held = {
        let first = pin!(tokio::time::sleep(HEAD_TIMEOUT));
        let guard = select(first, stop.as_mut());
        match select(served.as_mut(), guard).await {
            // The connection ended; a peer error is not a server error.
            Either::Left(_) => return,
            Either::Right((Either::Left(_), _)) => {
                if !asked.load(Ordering::Relaxed) {
                    return;
                }
                None
            }
            Either::Right((Either::Right((held, _)), _)) => Some(held),
        }
    };
    // Phase 2: run to the end, finishing in-flight requests on shutdown. The
    // receiver is held until the connection is done.
    let _held = match held {
        Some(held) => held,
        None => match select(served.as_mut(), stop.as_mut()).await {
            Either::Left(_) => return,
            Either::Right((held, _)) => held,
        },
    };
    served.as_mut().graceful_shutdown();
    let _ = served.await;
}
