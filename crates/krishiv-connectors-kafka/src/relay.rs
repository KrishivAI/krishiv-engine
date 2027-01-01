// SPDX-License-Identifier: Apache-2.0
//! Every connection of a Kafka client through an [`AddressRule`].
//!
//! krafka resolves and dials the brokers itself: the addresses in the options and the ones the
//! cluster advertises later. Its one hook is a SOCKS5 proxy, which gets each `host:port` as text.
//! [`Relay`] is such a proxy inside this process: it listens on a loopback port, resolves the host,
//! asks the rule about the addresses and connects to one the rule allows, so no address is checked
//! that is not the one dialled. TLS stays between the client and the broker, with the broker's name.
//!
//! A relay takes only its own client: the user name and password are random for each relay and never
//! leave the process. It ends, with its connections, when the last clone of the client is dropped.

use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use krafka::network::ProxyConfig;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{Instant, timeout, timeout_at};

/// Which of a broker's addresses a client may connect to. It gets the host name as the client gave it,
/// or `None` for an address literal, and the addresses it resolved to.
#[derive(Clone)]
pub struct AddressRule(Arc<Check>);

type Check = dyn Fn(Option<&str>, &[IpAddr]) -> Vec<IpAddr> + Send + Sync;

impl AddressRule {
    /// A rule that returns the allowed ones of the addresses it is given.
    pub fn new(
        check: impl Fn(Option<&str>, &[IpAddr]) -> Vec<IpAddr> + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(check))
    }

    /// The allowed ones of `resolved`, the addresses of `host`.
    pub(crate) fn check(&self, host: Option<&str>, resolved: &[IpAddr]) -> Vec<IpAddr> {
        (self.0)(host, resolved)
    }
}

impl fmt::Debug for AddressRule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AddressRule")
    }
}

/// How long the client has for the SOCKS5 exchange; it is in this process.
const HANDSHAKE: Duration = Duration::from_secs(10);
/// How long the lookup of a broker and the connection to it may take. The client gives up by its own
/// `socket.connection.setup.timeout.ms`; this only ends what it left.
const DIAL: Duration = Duration::from_secs(60);

const VERSION: u8 = 5;
const WITH_PASSWORD: u8 = 2;
const PASSWORD_VERSION: u8 = 1;
const CONNECT: u8 = 1;
const IPV4: u8 = 1;
const NAME: u8 = 3;
const IPV6: u8 = 4;

/// The SOCKS5 reply codes the relay uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum Reply {
    Connected = 0,
    Refused = 2,
    Unreachable = 4,
    CommandNotSupported = 7,
    AddressNotSupported = 8,
}

/// A running relay. Dropping it ends it.
pub(crate) struct Relay {
    address: SocketAddr,
    user: String,
    password: String,
    refused: Arc<AtomicBool>,
    accepting: JoinHandle<()>,
}

impl fmt::Debug for Relay {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Relay")
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        // The connections are in the task's `JoinSet`, which ends them when it is dropped.
        self.accepting.abort();
    }
}

impl Relay {
    /// Starts a relay on a free loopback port.
    ///
    /// # Errors
    /// No port to listen on, or no random source.
    pub(crate) async fn start(rule: AddressRule) -> io::Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?;
        let (user, password) = (random_text()?, random_text()?);
        let refused = Arc::new(AtomicBool::new(false));
        let shared = Arc::new(Shared {
            rule,
            login: login(&user, &password),
            refused: Arc::clone(&refused),
        });
        Ok(Self {
            address,
            user,
            password,
            refused,
            accepting: tokio::spawn(accept(listener, shared)),
        })
    }

    /// What the client connects through.
    pub(crate) fn proxy(&self) -> ProxyConfig {
        ProxyConfig::with_credentials(
            self.address.to_string(),
            self.user.as_str(),
            self.password.as_str(),
        )
    }

    /// Whether the rule refused a broker.
    pub(crate) fn refused(&self) -> bool {
        self.refused.load(Ordering::Relaxed)
    }
}

/// What the relay's connections share.
struct Shared {
    rule: AddressRule,
    /// The client's password message, as it must come.
    login: Vec<u8>,
    refused: Arc<AtomicBool>,
}

/// 32 random bytes as hexadecimal text.
fn random_text() -> io::Result<String> {
    use fmt::Write as _;
    let mut bytes = [0_u8; 32];
    getrandom::fill(&mut bytes).map_err(|e| io::Error::other(format!("no random source: {e}")))?;
    Ok(bytes.iter().fold(String::new(), |mut text, b| {
        // Writing to a string cannot fail.
        let _ = write!(text, "{b:02x}");
        text
    }))
}

/// The password message of RFC 1929 for two texts of [`random_text`].
fn login(user: &str, password: &str) -> Vec<u8> {
    let mut message = vec![PASSWORD_VERSION];
    for text in [user, password] {
        // Both are 64 bytes long.
        message.push(u8::try_from(text.len()).unwrap_or(u8::MAX));
        message.extend_from_slice(text.as_bytes());
    }
    message
}

async fn accept(listener: TcpListener, shared: Arc<Shared>) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((client, _)) => {
                    let shared = Arc::clone(&shared);
                    connections.spawn(async move {
                        if let Err(e) = serve(client, &shared).await {
                            tracing::debug!(error = %e, "a connection to a Kafka broker ended");
                        }
                    });
                }
                Err(e) => {
                    // Out of file descriptors, for example: a retry at once would spin.
                    tracing::warn!(error = %e, "the Kafka relay cannot accept a connection");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            },
            Some(_) = connections.join_next() => {}
        }
    }
}

/// One connection of the client, from the SOCKS5 exchange to its end.
async fn serve(mut client: TcpStream, shared: &Shared) -> io::Result<()> {
    client.set_nodelay(true)?;
    let asked = timeout(HANDSHAKE, handshake(&mut client, &shared.login)).await??;
    let target = match asked {
        Ok(target) => target,
        Err(reply) => return answer(&mut client, reply).await,
    };
    match dial(&target, shared).await {
        Ok(mut broker) => {
            answer(&mut client, Reply::Connected).await?;
            tokio::io::copy_bidirectional(&mut client, &mut broker).await?;
            Ok(())
        }
        Err(reply) => answer(&mut client, reply).await,
    }
}

/// A broker as the client names it.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Target {
    Name(String, u16),
    Address(SocketAddr),
}

/// The SOCKS5 exchange (RFC 1928 and 1929) up to the request. The inner error is the reply to send.
///
/// # Errors
/// A connection that ended, or one that is not this relay's client.
async fn handshake(client: &mut TcpStream, login: &[u8]) -> io::Result<Result<Target, Reply>> {
    let [version, methods] = read(client).await?;
    let mut offered = vec![0; usize::from(methods)];
    client.read_exact(&mut offered).await?;
    if version != VERSION || !offered.contains(&WITH_PASSWORD) {
        return Err(stranger());
    }
    client.write_all(&[VERSION, WITH_PASSWORD]).await?;
    let mut given = vec![0; login.len()];
    client.read_exact(&mut given).await?;
    if !same(&given, login) {
        return Err(stranger());
    }
    client.write_all(&[PASSWORD_VERSION, 0]).await?;

    let [version, command, _, kind] = read(client).await?;
    if version != VERSION {
        return Err(stranger());
    }
    if command != CONNECT {
        return Ok(Err(Reply::CommandNotSupported));
    }
    Ok(match kind {
        IPV4 => {
            let ip = Ipv4Addr::from(read::<4>(client).await?);
            Ok(Target::Address((ip, port(client).await?).into()))
        }
        IPV6 => {
            let ip = Ipv6Addr::from(read::<16>(client).await?);
            Ok(Target::Address((ip, port(client).await?).into()))
        }
        NAME => {
            let [length] = read(client).await?;
            let mut name = vec![0; usize::from(length)];
            client.read_exact(&mut name).await?;
            let port = port(client).await?;
            match String::from_utf8(name) {
                // A name that is an address is checked as one.
                Ok(name) => Ok(match name.parse::<IpAddr>() {
                    Ok(ip) => Target::Address((ip, port).into()),
                    Err(_) => Target::Name(name, port),
                }),
                Err(_) => Err(Reply::AddressNotSupported),
            }
        }
        _ => Err(Reply::AddressNotSupported),
    })
}

async fn read<const N: usize>(client: &mut TcpStream) -> io::Result<[u8; N]> {
    let mut bytes = [0; N];
    client.read_exact(&mut bytes).await?;
    Ok(bytes)
}

async fn port(client: &mut TcpStream) -> io::Result<u16> {
    Ok(u16::from_be_bytes(read(client).await?))
}

fn stranger() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "not the client of this relay",
    )
}

/// Whether two texts are the same, in a time that does not tell where they differ.
fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0, |d, (x, y)| d | (x ^ y)) == 0
}

async fn answer(client: &mut TcpStream, reply: Reply) -> io::Result<()> {
    // The bound address is not told: no client needs it.
    client
        .write_all(&[VERSION, reply as u8, 0, IPV4, 0, 0, 0, 0, 0, 0])
        .await
}

/// Connects to the first allowed address that answers; each one gets an equal part of the time left.
async fn dial(target: &Target, shared: &Shared) -> Result<TcpStream, Reply> {
    let end = Instant::now() + DIAL;
    let (host, port, resolved) = match target {
        Target::Address(a) => (None, a.port(), vec![a.ip()]),
        Target::Name(name, port) => {
            let found = timeout_at(end, tokio::net::lookup_host((name.as_str(), *port)))
                .await
                .map_err(|_| Reply::Unreachable)?
                .map_err(|_| Reply::Unreachable)?;
            (Some(name.as_str()), *port, found.map(|a| a.ip()).collect())
        }
    };
    if resolved.is_empty() {
        return Err(Reply::Unreachable);
    }
    let allowed = shared.rule.check(host, &resolved);
    if allowed.is_empty() {
        shared.refused.store(true, Ordering::Relaxed);
        // Without the address: it can tell a user what the network of a server looks like.
        tracing::warn!("the egress policy refuses the address of a Kafka broker");
        return Err(Reply::Refused);
    }
    let mut left = u32::try_from(allowed.len()).unwrap_or(u32::MAX);
    for ip in allowed {
        let share = end.saturating_duration_since(Instant::now()) / left.max(1);
        left = left.saturating_sub(1);
        if let Ok(Ok(broker)) = timeout(share, TcpStream::connect((ip, port))).await
            && broker.set_nodelay(true).is_ok()
        {
            return Ok(broker);
        }
    }
    Err(Reply::Unreachable)
}

#[cfg(test)]
mod tests;
