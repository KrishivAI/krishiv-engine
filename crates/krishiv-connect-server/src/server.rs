// SPDX-License-Identifier: Apache-2.0
//! The gRPC listener (design P3-T001 §3.3, §3.4): HTTP/2 limits set before
//! any request is read, a connection cap on the accept loop, the idle
//! sweeper, the abandoned-operation maintenance, and graceful shutdown.
//!
//! Shutdown: once the shutdown future resolves the server is draining (new
//! RPCs get `UNAVAILABLE`, no new connection is accepted), running queries
//! get up to [`ConnectServerConfig::shutdown_timeout`] to finish, then every
//! session is closed, which cancels what is left.
//!
//! TLS ([`ConnectServer::with_tls`], design P3-T002 §3.5): each accepted
//! connection finishes its handshake on a task of its own within
//! [`ConnectServerConfig::handshake_timeout`] before tonic sees it; the
//! verified client certificate rides on the connection ([`PeerInfo`]) for
//! the authenticator.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use krishiv_common::config::{
    CONNECT_HANDSHAKE_TIMEOUT, CONNECT_HTTP2_MAX_CONCURRENT_STREAMS,
    CONNECT_HTTP2_MAX_HEADER_LIST_BYTES, CONNECT_HTTP2_MAX_PENDING_ACCEPT_RESETS,
    CONNECT_INFLIGHT_DECODE_BYTES, CONNECT_KEEPALIVE_ENABLED, CONNECT_KEEPALIVE_TIME,
    CONNECT_KEEPALIVE_TIMEOUT, CONNECT_MAX_CONCURRENT_ANALYSES_PER_PRINCIPAL,
    CONNECT_MAX_CONNECTIONS, CONNECT_MAX_INBOUND_MESSAGE_SIZE,
    CONNECT_SESSION_MAINTENANCE_INTERVAL, Config, ConfigValue, SERVER_SHUTDOWN_TIMEOUT,
};
use krishiv_common::error::KrishivError;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::server::TlsStream;
use tonic::service::Routes;
use tonic::transport::Server;
use tonic::transport::server::Connected;

use crate::artifacts::ArtifactLimits;
use crate::auth::{AuthLayer, ConnectAuth};
use crate::decode_budget::DecodeBudgetLayer;
use crate::execute::ResponseBudget;
use crate::manager::SessionManager;
use crate::operation::ExecuteLimits;
use crate::service::{ConnectService, SparkConnectServiceServer};
use crate::trace_errors::TraceErrorLayer;

/// The listener's settings. The defaults are Spark 4.3.0's where Spark has
/// the setting, the threat model's otherwise (design P3-T001 §3.3).
#[derive(Debug, Clone)]
pub struct ConnectServerConfig {
    /// The largest request message (`spark.connect.grpc.maxInboundMessageSize`,
    /// 128 MiB; tonic's own default is 4 MiB).
    pub max_inbound_message_size: usize,
    /// Server keepalive pings: interval and timeout
    /// (`spark.connect.grpc.keepAlive.{time,timeout}`, 60 s and 20 s);
    /// `None` when `spark.connect.grpc.keepAlive.enabled` is false.
    pub keepalive: Option<(Duration, Duration)>,
    /// Concurrent HTTP/2 streams per connection
    /// (`krishiv.connect.http2.maxConcurrentStreams`, 100; tonic's default
    /// is unlimited).
    pub max_concurrent_streams: u32,
    /// The largest request header list
    /// (`krishiv.connect.http2.maxHeaderListBytes`, 16 KiB).
    pub max_header_list_bytes: u32,
    /// Reset streams not yet accepted before the connection is closed with
    /// `GOAWAY` (`krishiv.connect.http2.maxPendingAcceptResets`, 20: the
    /// HTTP/2 rapid-reset bound).
    pub max_pending_accept_resets: usize,
    /// Streams the server reset because of an error before the connection
    /// is closed (1024, hyper's default, set explicitly).
    pub max_local_error_resets: usize,
    /// Open connections (`krishiv.connect.maxConnections`, 1024); past it
    /// the accept loop waits for one to close.
    pub max_connections: usize,
    /// `AnalyzePlan` requests of one principal that run at once
    /// (`krishiv.connect.maxConcurrentAnalysesPerPrincipal`, 8); further ones wait.
    pub max_concurrent_analyses_per_principal: usize,
    /// Bytes of request messages decoded or being handled at once, over all
    /// requests (`krishiv.connect.inflightDecodeBytes`, 1 GiB).
    pub inflight_decode_bytes: usize,
    /// A new connection that has not finished its handshake (TLS, if any,
    /// then the first 24 bytes, the length of the HTTP/2 client preface) within this long is closed
    /// (`krishiv.connect.handshakeTimeout`, 10 s; zero: no deadline).
    pub handshake_timeout: Duration,
    /// How often idle sessions are swept
    /// (`spark.connect.session.manager.maintenanceInterval`, 30 s).
    pub maintenance_interval: Duration,
    /// How long running queries may finish after shutdown starts
    /// (`krishiv.server.shutdownTimeout`, 30 s).
    pub shutdown_timeout: Duration,
    /// The limits of `ExecutePlan`.
    pub execute: ExecuteLimits,
    /// The artifact quotas (`krishiv.connect.artifacts.*`).
    pub artifacts: ArtifactLimits,
}

impl Default for ConnectServerConfig {
    fn default() -> Self {
        Self {
            max_inbound_message_size: 128 * 1024 * 1024,
            keepalive: Some((Duration::from_secs(60), Duration::from_secs(20))),
            max_concurrent_streams: 100,
            max_header_list_bytes: 16 * 1024,
            max_pending_accept_resets: 20,
            max_local_error_resets: 1024,
            max_connections: 1024,
            max_concurrent_analyses_per_principal: 8,
            inflight_decode_bytes: 1024 * 1024 * 1024,
            handshake_timeout: Duration::from_secs(10),
            maintenance_interval: Duration::from_secs(30),
            shutdown_timeout: Duration::from_secs(30),
            execute: ExecuteLimits::default(),
            artifacts: ArtifactLimits::default(),
        }
    }
}

impl ConnectServerConfig {
    /// The settings `config` gives (the `krishiv.connect.*` and
    /// `krishiv.server.*` keys, or their Spark names); defaults otherwise.
    #[must_use]
    pub fn from_config(config: &Config) -> Self {
        let d = Self::default();
        let duration = |e| config.get(e).and_then(ConfigValue::as_duration);
        let count = |e| {
            config
                .get(e)
                .and_then(ConfigValue::as_int)
                .and_then(|v| usize::try_from(v).ok())
        };
        let keepalive = config
            .get(&CONNECT_KEEPALIVE_ENABLED)
            .and_then(ConfigValue::as_bool)
            .unwrap_or(true)
            .then(|| {
                (
                    duration(&CONNECT_KEEPALIVE_TIME).unwrap_or(Duration::from_secs(60)),
                    duration(&CONNECT_KEEPALIVE_TIMEOUT).unwrap_or(Duration::from_secs(20)),
                )
            });
        Self {
            max_inbound_message_size: config
                .get(&CONNECT_MAX_INBOUND_MESSAGE_SIZE)
                .and_then(ConfigValue::as_size)
                .and_then(|v| usize::try_from(v).ok())
                .unwrap_or(d.max_inbound_message_size),
            keepalive,
            max_concurrent_streams: count(&CONNECT_HTTP2_MAX_CONCURRENT_STREAMS)
                .and_then(|v| u32::try_from(v).ok())
                .unwrap_or(d.max_concurrent_streams),
            max_header_list_bytes: config
                .get(&CONNECT_HTTP2_MAX_HEADER_LIST_BYTES)
                .and_then(ConfigValue::as_size)
                .and_then(|v| u32::try_from(v).ok())
                .unwrap_or(d.max_header_list_bytes),
            max_pending_accept_resets: count(&CONNECT_HTTP2_MAX_PENDING_ACCEPT_RESETS)
                .unwrap_or(d.max_pending_accept_resets),
            max_local_error_resets: d.max_local_error_resets,
            max_connections: count(&CONNECT_MAX_CONNECTIONS).unwrap_or(d.max_connections),
            max_concurrent_analyses_per_principal: count(
                &CONNECT_MAX_CONCURRENT_ANALYSES_PER_PRINCIPAL,
            )
            .unwrap_or(d.max_concurrent_analyses_per_principal),
            inflight_decode_bytes: config
                .get(&CONNECT_INFLIGHT_DECODE_BYTES)
                .and_then(ConfigValue::as_size)
                .and_then(|v| usize::try_from(v).ok())
                .unwrap_or(d.inflight_decode_bytes),
            handshake_timeout: duration(&CONNECT_HANDSHAKE_TIMEOUT).unwrap_or(d.handshake_timeout),
            maintenance_interval: duration(&CONNECT_SESSION_MAINTENANCE_INTERVAL)
                .unwrap_or(d.maintenance_interval),
            shutdown_timeout: duration(&SERVER_SHUTDOWN_TIMEOUT).unwrap_or(d.shutdown_timeout),
            execute: ExecuteLimits::from_config(config),
            artifacts: ArtifactLimits::from_config(config),
        }
    }
}

/// How long the listener may take to stop after every session was closed.
pub const CLOSE_WAIT: Duration = Duration::from_secs(5);

/// How long a closed connection keeps reading what its client still sends
/// (the lingering close in [`CappedStream`]'s `Drop`).
pub const LINGER: Duration = CLOSE_WAIT;

/// The grace period when `krishiv.server.shutdownTimeout` overflows a clock.
const MAX_GRACE: Duration = Duration::from_secs(24 * 60 * 60);

/// Aborts its task when dropped.
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The Spark Connect gRPC server of one process.
#[derive(Debug)]
pub struct ConnectServer {
    manager: Arc<SessionManager>,
    draining: Arc<AtomicBool>,
    config: ConnectServerConfig,
    auth: Arc<ConnectAuth>,
    tls: Option<Arc<ServerConfig>>,
    budget: ResponseBudget,
    routes: Option<Routes>,
    http1: bool,
}

impl ConnectServer {
    /// A server over `manager`, with authentication off (loopback only:
    /// `krishiv server` refuses another address without it).
    #[must_use]
    pub fn new(manager: Arc<SessionManager>, config: ConnectServerConfig) -> Self {
        // A Krishiv client learns the `krishiv.v1` extensions this server offers from the
        // `surface` row of `system.capabilities` (or a `Config` read of the capabilities key).
        krishiv_session::register_surface(
            krishiv_connect::extension::PACKAGE,
            "1",
            &krishiv_connect::extension::capabilities_value(),
        );
        Self {
            manager,
            draining: Arc::new(AtomicBool::new(false)),
            budget: ResponseBudget::new(config.execute.max_response_bytes),
            config,
            auth: Arc::new(ConnectAuth::off()),
            tls: None,
            routes: None,
            http1: false,
        }
    }

    /// This server speaking TLS with `config` (`krishiv_session::auth::ServerTls`): every
    /// connection completes a TLS handshake before its first request. The ALPN list is set to
    /// `h2` (gRPC), and `http/1.1` after it once [`Self::with_http1`] asked for it; the
    /// certificate resolver is shared, so a reload of the server's TLS material reaches new
    /// handshakes here too.
    #[must_use]
    pub fn with_tls(mut self, config: &ServerConfig) -> Self {
        let mut config = config.clone();
        config.alpn_protocols = vec![b"h2".to_vec()];
        self.tls = Some(Arc::new(config));
        self
    }

    /// This server also accepting HTTP/1.1 connections (ADR 0067 §1, HQ-E7): the SQL statement API
    /// added with [`Self::with_routes`] is for clients without HTTP/2 (`curl` over plain HTTP, a
    /// runtime's `fetch`). gRPC needs HTTP/2, so a Spark Connect or Flight SQL call over HTTP/1.1
    /// fails as it would at any HTTP/1.1 server; with TLS, ALPN offers `h2` first.
    #[must_use]
    pub fn with_http1(mut self) -> Self {
        self.http1 = true;
        self
    }

    /// This server authenticating every RPC with `auth` (P3-T002).
    #[must_use]
    pub fn with_auth(mut self, auth: ConnectAuth) -> Self {
        self.auth = Arc::new(auth);
        self
    }

    /// This server refusing new work while `flag` is set (the drain controller's flag, design
    /// P3-T066 §5.1), in place of its own flag, which `serve` sets at shutdown. The flag gates what
    /// Connect itself admits: a new session, `CloneSession`, `AddArtifacts`. A new query on a session
    /// that already exists is refused by the engine at admission, so the drain controller must also
    /// call `EngineRuntime::set_draining` on the runtime the sessions come from (`krishiv server`'s
    /// `Drainer` sets both); the flag alone does not stop it.
    #[must_use]
    pub fn with_draining(mut self, flag: Arc<AtomicBool>) -> Self {
        self.draining = flag;
        self
    }

    /// This server also serving `routes` on its listener (P3-T101 §2 H1: `krishiv server` adds
    /// the Flight SQL service; Connect itself never depends on Flight). They get the same HTTP/2
    /// limits, connection cap, TLS, [`AuthLayer`] and shutdown as the Connect service; each
    /// service keeps its own message-size limits. A later call replaces the earlier routes.
    /// `routes` must not contain the Spark Connect service: `serve` adds it, and a second copy of
    /// its path is an overlapping route. Shutdown waits `krishiv.server.shutdownTimeout` only for
    /// the work the session manager tracks (running queries, live operations); a response of an
    /// added service that registers no operation gets the listener's 5 s close wait, as Connect's
    /// own non-operation RPCs do. Flight SQL registers an operation per fetch and per command.
    #[must_use]
    pub fn with_routes(mut self, routes: Routes) -> Self {
        self.routes = Some(routes);
        self
    }

    /// The server's response budget (`krishiv.connect.maxResponseBytes`),
    /// shared with the service it serves.
    #[must_use]
    pub fn response_budget(&self) -> &ResponseBudget {
        &self.budget
    }

    /// The flag that is set once shutdown starts (`/readyz` answers 503
    /// from then on).
    #[must_use]
    pub fn draining(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.draining)
    }

    /// The session manager.
    #[must_use]
    pub fn manager(&self) -> &Arc<SessionManager> {
        &self.manager
    }

    /// Serves on `listener` until `shutdown` resolves, then shuts down
    /// gracefully (module docs): at most `shutdown_timeout` plus
    /// [`CLOSE_WAIT`] after the signal. Connection tasks may outlive it
    /// until the tokio runtime is dropped. Returns once every session is
    /// closed and
    /// the listener is stopped.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` before serving when the `ExecutePlan`
    /// limits do not fit together ([`ExecuteLimits::validate`]) or the
    /// artifact limits do not ([`ArtifactLimits::validate`]);
    /// `INTERNAL_ERROR` for a transport failure.
    pub async fn serve(
        self,
        listener: TcpListener,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<(), KrishivError> {
        let Self {
            manager,
            draining,
            config,
            auth,
            tls,
            budget,
            routes,
            http1,
        } = self;
        config.execute.validate()?;
        config.artifacts.validate()?;
        let service = ConnectService::new(Arc::clone(&manager), Arc::clone(&draining))
            .with_auth(Arc::clone(&auth))
            .with_limits(config.execute.clone())
            .with_analysis_limit(config.max_concurrent_analyses_per_principal)
            .with_budget(budget)
            .with_artifacts(config.artifacts.clone());
        let artifacts = Arc::clone(service.artifacts());
        let service = SparkConnectServiceServer::from_arc(Arc::new(service))
            .max_decoding_message_size(config.max_inbound_message_size)
            .max_encoding_message_size(config.max_inbound_message_size);
        let (keepalive_interval, keepalive_timeout) = match config.keepalive {
            Some((i, t)) => (Some(i), Some(t)),
            None => (None, None),
        };
        let router = Server::builder()
            .max_concurrent_streams(config.max_concurrent_streams)
            .http2_max_header_list_size(config.max_header_list_bytes)
            .http2_max_pending_accept_reset_streams(Some(config.max_pending_accept_resets))
            .http2_max_local_error_reset_streams(Some(config.max_local_error_resets))
            .http2_keepalive_interval(keepalive_interval)
            .http2_keepalive_timeout(keepalive_timeout)
            .tcp_nodelay(true)
            .accept_http1(http1)
            // Outermost, so a refusal by authentication names the trace too (OB4).
            .layer(TraceErrorLayer)
            // Authentication runs on the headers, before the body is decoded.
            .layer(AuthLayer::new(Arc::clone(&auth)))
            .layer(DecodeBudgetLayer::new(config.inflight_decode_bytes))
            .add_routes(routes.unwrap_or_default().add_service(service));

        // Aborted on drop, so a caller that cancels `serve` leaves no task
        // holding the manager (and through it the engine runtime).
        let _sweeper = AbortOnDrop(tokio::spawn(sweep_loop(
            Arc::clone(&manager),
            config.maintenance_interval,
        )));
        let _abandoner = AbortOnDrop(tokio::spawn(abandon_loop(
            Arc::clone(&manager),
            config.execute.maintenance_interval,
            config.execute.detached_timeout,
        )));
        let lingering = Lingering::default();
        // `with_tls` offers `h2` only; HTTP/1.1 is offered after it when asked for.
        let tls = tls.map(|c| {
            if http1 {
                let mut c = (*c).clone();
                c.alpn_protocols.push(b"http/1.1".to_vec());
                Arc::new(c)
            } else {
                c
            }
        });
        let incoming = capped(
            listener,
            config.max_connections,
            config.handshake_timeout,
            tls.map(TlsAcceptor::from),
            lingering.clone(),
        );
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let server = router.serve_with_incoming_shutdown(incoming, async {
            let _ = stop_rx.await;
        });
        tokio::pin!(server);
        tokio::pin!(shutdown);

        let early = tokio::select! {
            result = &mut server => Some(result),
            () = &mut shutdown => None,
        };
        let result = match early {
            Some(result) => result,
            None => {
                draining.store(true, Ordering::Release);
                let _ = stop_tx.send(());
                tracing::info!(target: "krishiv::connect", "shutting down: draining");
                let grace = config.shutdown_timeout;
                let now = tokio::time::Instant::now();
                let deadline = now.checked_add(grace).unwrap_or(now + MAX_GRACE);
                // The listener may stop first (no stream open): queries
                // still get their grace period.
                let stopped = tokio::select! {
                    result = &mut server => Some(result),
                    () = queries_done(&manager, deadline) => None,
                };
                if stopped.is_some() {
                    queries_done(&manager, deadline).await;
                }
                let closed = manager.close_all();
                if closed > 0 {
                    tracing::info!(
                        target: "krishiv::connect",
                        sessions = closed,
                        "closed the remaining sessions"
                    );
                }
                let close = close_by(deadline);
                let result = match stopped {
                    Some(result) => result,
                    // The cancelled streams end at once, but a finished
                    // stream may still have its last responses in the
                    // HTTP/2 buffers of a slow reader: the connections
                    // get the rest of the grace period (at least
                    // `CLOSE_WAIT`) to flush them. tonic runs each
                    // connection as a task of its own, which outlives this
                    // future: the caller drops the tokio runtime to end a
                    // connection that still holds on.
                    None => tokio::time::timeout_at(close, &mut server)
                        .await
                        .unwrap_or(Ok(())),
                };
                // The connections tonic closed are still in their lingering
                // close (`CappedStream`): a client reading the end of a
                // response must not get a reset from the dropped runtime.
                let _ = tokio::time::timeout_at(close, lingering.closed()).await;
                result
            }
        };
        manager.close_all();
        // The artifact root goes before `serve` returns: a removal queued on
        // the blocking pool may never run once the runtime is dropped.
        artifacts.shutdown().await;
        result.map_err(|e| listener_error("serve connections", &e))
    }
}

/// The local address a listener bound, for logs.
///
/// # Errors
/// When the socket has no local address.
pub fn local_addr(listener: &TcpListener) -> Result<SocketAddr, KrishivError> {
    listener
        .local_addr()
        .map_err(|e| listener_error("read its address", &e))
}

/// `KRISHIV_LISTENER_IO_ERROR` for what the listener could not do, with `e` and its sources as the
/// reason (tonic's own text is only "transport error").
pub(crate) fn listener_error(
    operation: &str,
    e: &(dyn std::error::Error + 'static),
) -> KrishivError {
    let chain: Vec<String> = std::iter::successors(Some(e), |e| e.source())
        .map(ToString::to_string)
        .collect();
    krishiv_common::error::KrishivListenerIoError {
        operation: operation.to_owned(),
        reason: chain.join(": "),
    }
    .into()
}

/// When the listener must have stopped once every session is closed: the
/// drain deadline, but never less than [`CLOSE_WAIT`] from now.
fn close_by(deadline: tokio::time::Instant) -> tokio::time::Instant {
    let now = tokio::time::Instant::now();
    deadline.max(now.checked_add(CLOSE_WAIT).unwrap_or(deadline))
}

/// Waits until no session runs a query or holds a live operation (a stream
/// still sending its last responses), or `deadline` passed.
async fn queries_done(manager: &SessionManager, deadline: tokio::time::Instant) {
    while manager.busy() > 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn sweep_loop(manager: Arc<SessionManager>, every: Duration) {
    let mut tick = tokio::time::interval(every.max(Duration::from_millis(10)));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        manager.sweep();
    }
}

/// Spark's execution maintenance (`SparkConnectExecutionManager`, v4.3.0
/// lines 315-362): every `every`, operations detached for `timeout` are
/// abandoned.
async fn abandon_loop(manager: Arc<SessionManager>, every: Duration, timeout: Duration) {
    let mut tick = tokio::time::interval(every.max(Duration::from_millis(10)));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        manager.abandon_detached(timeout);
    }
}

/// The length of the HTTP/2 client connection preface (RFC 9113 §3.4),
/// which every client sends before it waits for anything.
const PREFACE_LEN: usize = 24;

/// The accepted connections of `listener`, at most `max` open at once. A
/// connection is handed to the server only once it has sent
/// [`PREFACE_LEN`] bytes (the length of the HTTP/2 client preface; a
/// shorter HTTP/1.x request is not answered), after the TLS handshake with
/// `tls`. All of that must finish within `handshake` (zero: no deadline), or
/// the connection is closed, so a socket that sends nothing or stalls part
/// way holds a slot for at most that long (threat model T-D6). The server
/// checks the bytes themselves; from there on its keepalive, when on, covers
/// an HTTP/2 connection and its header read timeout (30 s) an HTTP/1.1 request.
/// Accepting runs on a task of its own, aborted when the stream is dropped;
/// each new connection does its handshake on a task of its own, so one slow
/// client delays no other.
fn capped(
    listener: TcpListener,
    max: usize,
    handshake: Duration,
    tls: Option<TlsAcceptor>,
    lingering: Lingering,
) -> impl futures::Stream<Item = io::Result<CappedStream>> + Send + 'static {
    let permits = Arc::new(Semaphore::new(max.clamp(1, Semaphore::MAX_PERMITS)));
    let (tx, rx) = tokio::sync::mpsc::channel::<io::Result<CappedStream>>(64);
    let acceptor = AbortOnDrop(tokio::spawn(accept_loop(
        listener, permits, tx, handshake, tls, lingering,
    )));
    futures::stream::unfold((rx, acceptor), |(mut rx, acceptor)| async move {
        rx.recv().await.map(|item| (item, (rx, acceptor)))
    })
}

async fn accept_loop(
    listener: TcpListener,
    permits: Arc<Semaphore>,
    tx: tokio::sync::mpsc::Sender<io::Result<CappedStream>>,
    handshake: Duration,
    tls: Option<TlsAcceptor>,
    lingering: Lingering,
) {
    let mut backoff = Duration::from_millis(10);
    loop {
        let Ok(permit) = Arc::clone(&permits).acquire_owned().await else {
            return;
        };
        let (stream, remote) = loop {
            match listener.accept().await {
                Ok(accepted) => break accepted,
                // A failed accept (the peer reset before it was taken, too
                // many open files) does not stop the server; back off, as
                // every retry fails while file descriptors are out.
                Err(e) => {
                    tracing::warn!(target: "krishiv::connect", error = %e, "accept failed");
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(1));
                }
            }
        };
        backoff = Duration::from_millis(10);
        let _ = stream.set_nodelay(true);
        let sender = tx.clone();
        let tls = tls.clone();
        let lingering = lingering.clone();
        tokio::spawn(async move {
            let opened = async {
                let (mut inner, leaf) = match tls {
                    None => (Conn::Plain(stream), None),
                    Some(acceptor) => match acceptor.accept(stream).await {
                        Ok(tls) => {
                            let leaf = verified_leaf(&tls);
                            (Conn::Tls(Box::new(tls)), leaf)
                        }
                        Err(e) => {
                            tracing::debug!(
                                target: "krishiv::connect",
                                peer = %remote,
                                error = %e,
                                "TLS handshake failed"
                            );
                            return None;
                        }
                    },
                };
                let mut preface = [0_u8; PREFACE_LEN];
                match &mut inner {
                    Conn::Plain(s) => s.read_exact(&mut preface).await,
                    Conn::Tls(s) => s.read_exact(&mut preface).await,
                    // Only a dropped stream is `Gone`.
                    Conn::Gone => return None,
                }
                // Closed or failed.
                .ok()?;
                Some((inner, leaf, preface))
            };
            // A zero deadline means none (as `0s` for the session idle
            // timeout).
            let opened = if handshake.is_zero() {
                Ok(opened.await)
            } else {
                tokio::time::timeout(handshake, opened).await
            };
            // Stalled, closed, failed or a failed handshake: drop it and its permit.
            if let Ok(Some((inner, leaf, preface))) = opened {
                let _ = sender
                    .send(Ok(CappedStream {
                        inner,
                        preface,
                        replayed: 0,
                        info: PeerInfo {
                            remote: Some(remote),
                            leaf,
                        },
                        held: Some(Held {
                            _permit: permit,
                            _open: lingering.open(),
                        }),
                    }))
                    .await;
            }
        });
        if tx.is_closed() {
            return;
        }
    }
}

/// The verified client leaf certificate of a TLS connection (rustls checked
/// its chain against the client CA at the handshake), if the client sent one.
fn verified_leaf(tls: &TlsStream<TcpStream>) -> Option<Arc<[u8]>> {
    tls.get_ref()
        .1
        .peer_certificates()
        .and_then(<[_]>::first)
        .map(|c| Arc::from(c.as_ref()))
}

/// What a connection tells the authenticator: the peer's address (the
/// throttle's key) and, over TLS, the client certificate rustls verified.
#[derive(Debug, Clone, Default)]
pub struct PeerInfo {
    /// The peer's address.
    pub remote: Option<SocketAddr>,
    /// The verified client leaf certificate (DER), if the client sent one.
    pub leaf: Option<Arc<[u8]>>,
}

/// A plain or TLS connection.
#[derive(Debug)]
enum Conn {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
    /// Handed to the lingering close (only while the stream is dropped).
    Gone,
}

/// A connection that holds one of the listener's permits until it closes.
///
/// Dropping it closes the connection lingeringly, as HTTP servers do: the
/// socket is shut down for writing (a FIN after everything sent), then what
/// the client still sends is read and discarded until it closes its side,
/// for at most [`LINGER`], on a task of its own that keeps the permit.
/// Closing a socket that has unread bytes makes the kernel answer a reset,
/// and a client that gets one while it still sends (an HTTP/2
/// `WINDOW_UPDATE` for the last frames of a stream it reads) fails its
/// write and drops the end of the response it had already received: a
/// fetch that ends as the server shuts down lost its trailers that way.
#[derive(Debug)]
pub struct CappedStream {
    inner: Conn,
    /// The bytes read to finish the handshake; reads return them first.
    preface: [u8; PREFACE_LEN],
    /// How many of `preface` reads have returned.
    replayed: usize,
    info: PeerInfo,
    /// Taken by the lingering close.
    held: Option<Held>,
}

/// What a connection holds until it is closed: its listener permit and its
/// place in [`Lingering`].
#[derive(Debug)]
struct Held {
    _permit: OwnedSemaphorePermit,
    _open: Open,
}

impl Drop for CappedStream {
    fn drop(&mut self) {
        let conn = std::mem::replace(&mut self.inner, Conn::Gone);
        let held = self.held.take();
        // Without a runtime (one being dropped) the socket just closes.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            drop(runtime.spawn(async move {
                linger(conn).await;
                drop(held);
            }));
        }
    }
}

/// The lingering close of a connection: shut it down for writing, then
/// read until the client closes, fails, or [`LINGER`] passed.
async fn linger(conn: Conn) {
    let mut tcp = match conn {
        Conn::Plain(tcp) => tcp,
        Conn::Tls(mut tls) => {
            // `close_notify`, if HTTP/2 did not send it already.
            let _ = tokio::time::timeout(
                LINGER,
                std::future::poll_fn(|cx| Pin::new(tls.as_mut()).poll_shutdown(cx)),
            )
            .await;
            tls.into_inner().0
        }
        Conn::Gone => return,
    };
    let _ = std::future::poll_fn(|cx| Pin::new(&mut tcp).poll_shutdown(cx)).await;
    let mut buf = [0_u8; 4096];
    let _ = tokio::time::timeout(LINGER, async {
        loop {
            if tcp.readable().await.is_err() {
                return;
            }
            match tcp.try_read(&mut buf) {
                Ok(0) => return,
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(_) => return,
            }
        }
    })
    .await;
}

#[cfg(test)]
mod linger_tests;

/// The connections of a listener still open or in their lingering close:
/// `serve` waits for them (within its close deadline) before it returns, so
/// a caller that drops the runtime next does not cut a lingering close.
#[derive(Debug, Clone, Default)]
struct Lingering(Arc<LingerCount>);

#[derive(Debug, Default)]
struct LingerCount {
    open: std::sync::atomic::AtomicUsize,
    closed: tokio::sync::Notify,
}

/// One connection counted in [`Lingering`] until it is dropped.
#[derive(Debug)]
struct Open(Arc<LingerCount>);

impl Drop for Open {
    fn drop(&mut self) {
        if self.0.open.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.closed.notify_waiters();
        }
    }
}

impl Lingering {
    fn open(&self) -> Open {
        self.0.open.fetch_add(1, Ordering::AcqRel);
        Open(Arc::clone(&self.0))
    }

    /// Returns once no connection is open or lingering.
    async fn closed(&self) {
        loop {
            let notified = self.0.closed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.0.open.load(Ordering::Acquire) == 0 {
                return;
            }
            notified.await;
        }
    }
}

impl Connected for CappedStream {
    type ConnectInfo = PeerInfo;

    fn connect_info(&self) -> PeerInfo {
        self.info.clone()
    }
}

macro_rules! conn {
    ($self:expr, $s:ident => $e:expr) => {
        match &mut $self.inner {
            Conn::Plain($s) => {
                let $s = Pin::new($s);
                $e
            }
            Conn::Tls($s) => {
                let $s = Pin::new($s.as_mut());
                $e
            }
            Conn::Gone => Poll::Ready(Err(io::ErrorKind::NotConnected.into())),
        }
    };
}

impl AsyncRead for CappedStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let rest = self.preface.get(self.replayed..).unwrap_or_default();
        if !rest.is_empty() {
            let n = rest.len().min(buf.remaining());
            buf.put_slice(rest.get(..n).unwrap_or_default());
            self.replayed += n;
            return Poll::Ready(Ok(()));
        }
        conn!(self, s => s.poll_read(cx, buf))
    }
}

impl AsyncWrite for CappedStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        conn!(self, s => s.poll_write(cx, buf))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        conn!(self, s => s.poll_flush(cx))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        conn!(self, s => s.poll_shutdown(cx))
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        conn!(self, s => s.poll_write_vectored(cx, bufs))
    }

    fn is_write_vectored(&self) -> bool {
        match &self.inner {
            Conn::Plain(s) => s.is_write_vectored(),
            Conn::Tls(s) => s.is_write_vectored(),
            Conn::Gone => false,
        }
    }
}
