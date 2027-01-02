// SPDX-License-Identifier: Apache-2.0
//! Opens a session with a Postgres server (design 1.2 and 1.3).
//!
//! The connector dials and shakes hands itself and gives the driver a finished stream, so that the driver
//! only ever reads through [`SignInStream`] and [`BoundedStream`].

use std::convert::Infallible;
use std::future::{Ready, ready};
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_postgres::config::{SslMode as DriverSslMode, SslNegotiation};
use tokio_postgres::tls::{ChannelBinding, TlsConnect, TlsStream};
use tokio_postgres::{CancelToken, Client, Config, Connection};

use crate::certhash::server_end_point;
use crate::dial::{DialError, dial};
use crate::limits::{BoundedStream, LimitError, Memory};
use crate::signin::{SignInPolicy, SignInRefused, SignInStream, is_loopback};
use crate::tls::{Check, TlsError, client_config, handshake, request_tls};
use crate::url::SslMode;

/// Everything a connection is made from.
#[derive(Clone)]
pub struct Target {
    /// The host the URL names; the certificate is checked against it.
    pub host: String,
    /// The server's port.
    pub port: u16,
    /// The database, when one is named.
    pub database: Option<String>,
    /// The role to sign in as.
    pub user: String,
    /// The role's password.
    pub password: Option<String>,
    /// Server settings for the session, as name and value.
    pub settings: Vec<(String, String)>,
    /// How the connection is encrypted.
    pub ssl_mode: SslMode,
    /// Root certificates in PEM form, for `verify-ca` and `verify-full`.
    pub roots: Vec<u8>,
    /// Whether the certificates this machine trusts count as roots too, as libpq's
    /// `sslrootcert=system`.
    pub system_roots: bool,
    /// Whether only SCRAM is answered, as for a registered connection.
    pub scram_only: bool,
    /// The longest message taken after sign-in.
    pub max_message: usize,
    /// The time for everything from the name lookup to the end of sign-in.
    pub timeout: Duration,
}

impl std::fmt::Debug for Target {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Target")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("ssl_mode", &self.ssl_mode)
            .finish_non_exhaustive()
    }
}

/// Why no session was opened. No message holds the password.
#[derive(Debug, thiserror::Error)]
pub enum ConnectError {
    /// No address was reached.
    #[error(transparent)]
    Dial(#[from] DialError),
    /// TLS was asked for and the server has none.
    #[error("the Postgres server does not offer TLS, which sslmode asks for")]
    NoTls,
    /// TLS could not be set up from what was given.
    #[error(transparent)]
    Setup(#[from] TlsError),
    /// The TLS request or handshake failed, the certificate check included.
    #[error("TLS with the Postgres server failed: {0}")]
    Tls(#[source] io::Error),
    /// The server asked for a sign-in this client does not answer.
    #[error(transparent)]
    SignIn(#[from] SignInRefused),
    /// A message was over the limit, or there was no memory for it.
    #[error(transparent)]
    Limit(#[from] LimitError),
    /// The time ran out.
    #[error("no Postgres session after {} seconds", .0.as_secs())]
    TimedOut(Duration),
    /// The server or the driver refused.
    #[error("{}", server_message(.0))]
    Server(#[source] tokio_postgres::Error),
}

/// The server's message and SQLSTATE, without its `DETAIL`, which may hold values of a row.
pub(crate) fn server_message(error: &tokio_postgres::Error) -> String {
    use std::error::Error as _;
    match (error.as_db_error(), error.source()) {
        (Some(db), _) => format!("{} (SQLSTATE {})", db.message(), db.code().code()),
        (None, Some(source)) => format!("{error}: {source}"),
        (None, None) => error.to_string(),
    }
}

/// The reason one of the checking streams gave, which the driver carries as the source of its own error.
pub(crate) fn cause(error: tokio_postgres::Error) -> ConnectError {
    let mut next = std::error::Error::source(&error);
    while let Some(source) = next {
        if let Some(inner) = source
            .downcast_ref::<io::Error>()
            .and_then(io::Error::get_ref)
        {
            if let Some(why) = inner.downcast_ref::<SignInRefused>() {
                return why.clone().into();
            }
            if let Some(why) = inner.downcast_ref::<LimitError>() {
                return why.clone().into();
            }
        }
        next = source.source();
    }
    ConnectError::Server(error)
}

/// The socket, encrypted or not.
#[derive(Debug)]
pub enum Transport {
    /// Without TLS.
    Plain(TcpStream),
    /// With TLS.
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

macro_rules! on_transport {
    ($self:ident, $stream:ident => $call:expr) => {
        match $self.get_mut() {
            Transport::Plain($stream) => $call,
            Transport::Tls($stream) => $call,
        }
    };
}

impl AsyncRead for Transport {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        on_transport!(self, s => Pin::new(s).poll_read(cx, buf))
    }
}

impl AsyncWrite for Transport {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        on_transport!(self, s => Pin::new(s).poll_write(cx, buf))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        on_transport!(self, s => Pin::new(s).poll_flush(cx))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        on_transport!(self, s => Pin::new(s).poll_shutdown(cx))
    }
}

/// The stream the driver reads.
pub type Checked<M> = BoundedStream<SignInStream<Transport>, M>;

/// [`Checked`], with what a sign-in over it binds to.
#[derive(Debug)]
pub struct Bound<S> {
    inner: S,
    binding: Option<Vec<u8>>,
}

impl<S: AsyncRead + Unpin> AsyncRead for Bound<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Bound<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> TlsStream for Bound<S> {
    fn channel_binding(&self) -> ChannelBinding {
        self.binding
            .clone()
            .map_or_else(ChannelBinding::none, |hash| {
                ChannelBinding::tls_server_end_point(hash)
            })
    }
}

/// Stands where the driver expects its TLS connector: the handshake is already done.
struct Done(Option<Vec<u8>>);

impl<S: AsyncRead + AsyncWrite + Unpin> TlsConnect<S> for Done {
    type Stream = Bound<S>;
    type Error = Infallible;
    type Future = Ready<Result<Bound<S>, Infallible>>;

    fn connect(self, inner: S) -> Self::Future {
        ready(Ok(Bound {
            inner,
            binding: self.0,
        }))
    }
}

/// An open session.
pub struct Session<M> {
    /// Sends queries. It makes progress only while [`Session::connection`] is polled.
    pub client: Client,
    /// Drives the socket.
    pub connection: Connection<Checked<M>, Bound<Checked<M>>>,
    /// The address that was dialled; a cancel request goes to the same one.
    pub address: SocketAddr,
    /// Whether the session is encrypted, and so a cancel request for it must be.
    pub encrypted: bool,
}

impl<M> std::fmt::Debug for Session<M> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Session")
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

/// `name=value` settings as the startup packet's `options`, where the server splits on white space, so it
/// and the backslash are escaped.
fn options(settings: &[(String, String)]) -> String {
    let escape = |text: &str| {
        let mut escaped = String::with_capacity(text.len());
        for character in text.chars() {
            // C's `isspace`, which has the vertical tab that `char::is_ascii_whitespace` lacks.
            if matches!(character, ' ' | '\t'..='\r' | '\\') {
                escaped.push('\\');
            }
            escaped.push(character);
        }
        escaped
    };
    settings
        .iter()
        .map(|(name, value)| format!("-c {}={}", escape(name), escape(value)))
        .collect::<Vec<_>>()
        .join(" ")
}

fn application_name(target: &Target) -> &str {
    let named = target.settings.iter().rev();
    named
        .filter(|(name, _)| name == "application_name")
        .map(|(_, value)| value.as_str())
        .next()
        .unwrap_or("Krishiv")
}

fn config(target: &Target) -> Config {
    let mut config = Config::new();
    // Direct negotiation hands the stream to `Done` without the driver writing anything first.
    config
        .ssl_mode(DriverSslMode::Require)
        .ssl_negotiation(SslNegotiation::Direct)
        .user(&target.user)
        // The start-up parameter beats the same name in `options`, so the caller's name goes here.
        .application_name(application_name(target));
    if let Some(database) = &target.database {
        config.dbname(database);
    }
    if let Some(password) = &target.password {
        config.password(password);
    }
    if !target.settings.is_empty() {
        config.options(options(&target.settings));
    }
    config
}

/// Whether a session that `check` says to encrypt goes on in plain text to another machine: only
/// `allow` and `prefer` get there, when the server has no TLS or the handshake fails.
fn falls_back(check: Option<Check>, encrypted: bool, peer: IpAddr) -> bool {
    check.is_some() && !encrypted && !is_loopback(peer)
}

/// The socket to `target`, encrypted as `ssl_mode` says, and what a sign-in over it binds to.
async fn transport(
    target: &Target,
    check: Option<Check>,
    allowed: &impl Fn(IpAddr) -> bool,
) -> Result<(Transport, SocketAddr, Option<Vec<u8>>), ConnectError> {
    let tls = match check {
        Some(check) => Some(client_config(check, &target.roots, target.system_roots)?),
        None => None,
    };
    // As pgjdbc: these two go on without TLS when the server has none or the handshake fails.
    let optional = matches!(target.ssl_mode, SslMode::Allow | SslMode::Prefer);
    let (mut stream, address) = dial(&target.host, target.port, allowed).await?;
    let Some(tls) = tls else {
        return Ok((Transport::Plain(stream), address, None));
    };
    if !request_tls(&mut stream).await.map_err(ConnectError::Tls)? {
        if optional {
            return Ok((Transport::Plain(stream), address, None));
        }
        return Err(ConnectError::NoTls);
    }
    match handshake(stream, tls, &target.host).await {
        Ok(stream) => {
            let binding = stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(<[_]>::first)
                .and_then(|certificate| server_end_point(certificate));
            Ok((Transport::Tls(Box::new(stream)), address, binding))
        }
        Err(_) if optional => {
            let (stream, address) = dial(&target.host, target.port, allowed).await?;
            Ok((Transport::Plain(stream), address, None))
        }
        Err(error) => Err(ConnectError::Tls(error)),
    }
}

async fn open<M: Memory + Unpin>(
    target: &Target,
    allowed: &impl Fn(IpAddr) -> bool,
    memory: M,
) -> Result<Session<M>, ConnectError> {
    let check = Check::of(target.ssl_mode);
    let (transport, address, binding) = transport(target, check, allowed).await?;
    let policy = if target.scram_only {
        SignInPolicy::ScramOnly
    } else {
        SignInPolicy::AsSpark {
            tls: matches!(transport, Transport::Tls(_)),
            loopback: is_loopback(address.ip()),
        }
    };
    let encrypted = matches!(transport, Transport::Tls(_));
    if falls_back(check, encrypted, address.ip()) {
        tracing::warn!(
            host = %target.host,
            "the connection to this PostgreSQL server is not encrypted; use sslmode=verify-full"
        );
    }
    let stream = BoundedStream::new(
        SignInStream::new(transport, policy),
        memory,
        target.max_message,
    );
    let (client, connection) = config(target)
        .connect_raw(stream, Done(binding))
        .await
        .map_err(cause)?;
    Ok(Session {
        client,
        connection,
        address,
        encrypted,
    })
}

/// Asks the server to stop what the session behind `token` runs, over a connection of its own to
/// the address the session dialled: the name is not looked up again (design 3).
pub(crate) async fn cancel(
    target: &Target,
    address: SocketAddr,
    encrypted: bool,
    token: CancelToken,
) -> Result<(), ConnectError> {
    let send = async {
        let mut stream = TcpStream::connect(address)
            .await
            .map_err(DialError::Connect)?;
        let check = Check::of(target.ssl_mode).filter(|_| encrypted);
        let transport = match check {
            None => Transport::Plain(stream),
            Some(check) => {
                let tls = client_config(check, &target.roots, target.system_roots)?;
                if !request_tls(&mut stream).await.map_err(ConnectError::Tls)? {
                    return Err(ConnectError::NoTls);
                }
                let stream = handshake(stream, tls, &target.host)
                    .await
                    .map_err(ConnectError::Tls)?;
                Transport::Tls(Box::new(stream))
            }
        };
        token
            .cancel_query_raw(transport, Done(None))
            .await
            .map_err(ConnectError::Server)
    };
    tokio::time::timeout(target.timeout, send)
        .await
        .map_err(|_| ConnectError::TimedOut(target.timeout))?
}

/// Opens a session, dialling only addresses `allowed` accepts and reserving every message from `memory`.
///
/// # Errors
/// [`ConnectError`].
pub async fn connect<M: Memory + Unpin>(
    target: &Target,
    allowed: impl Fn(IpAddr) -> bool,
    memory: M,
) -> Result<Session<M>, ConnectError> {
    tokio::time::timeout(target.timeout, open(target, &allowed, memory))
        .await
        .map_err(|_| ConnectError::TimedOut(target.timeout))?
}

#[cfg(test)]
#[path = "connect_tests.rs"]
mod tests;
