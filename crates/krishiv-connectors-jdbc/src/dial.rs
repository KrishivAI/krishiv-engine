// SPDX-License-Identifier: Apache-2.0
//! Connects to a server, asking the caller about every address right before it is dialled (design 6.5).
//!
//! The rule gets the address alone, never the host's name, and the name is looked up once: the address that
//! passed is returned, so a cancel request can go to it again.

use std::io;
use std::net::{IpAddr, SocketAddr};

use tokio::net::TcpStream;

/// Why no connection was made.
#[derive(Debug, thiserror::Error)]
pub enum DialError {
    /// The name could not be looked up.
    #[error("the host could not be looked up: {0}")]
    Lookup(#[source] io::Error),
    /// The rule refused every address the name has.
    #[error("connecting to this server is not allowed")]
    Refused,
    /// No allowed address answered; the error is the last one's.
    #[error("the server could not be reached: {0}")]
    Connect(#[source] io::Error),
}

/// A connected socket to `host`, and the address it goes to. `allowed` judges each address.
///
/// # Errors
/// [`DialError`].
pub async fn dial(
    host: &str,
    port: u16,
    allowed: impl Fn(IpAddr) -> bool,
) -> Result<(TcpStream, SocketAddr), DialError> {
    dial_addresses(resolve(host, port).await?, allowed).await
}

/// The addresses of `host` that `allowed` passes, for a driver that dials itself. Never empty.
///
/// # Errors
/// [`DialError`], never `Connect`.
pub async fn lookup(
    host: &str,
    port: u16,
    allowed: impl Fn(IpAddr) -> bool,
) -> Result<Vec<IpAddr>, DialError> {
    let addresses: Vec<IpAddr> = resolve(host, port)
        .await?
        .map(|address| address.ip().to_canonical())
        .filter(|address| allowed(*address))
        .collect();
    if addresses.is_empty() {
        return Err(DialError::Refused);
    }
    Ok(addresses)
}

async fn resolve(host: &str, port: u16) -> Result<impl Iterator<Item = SocketAddr>, DialError> {
    // A URL writes an IPv6 address in brackets.
    let host = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host)
        .to_owned();
    tokio::net::lookup_host((host, port))
        .await
        .map_err(DialError::Lookup)
}

async fn dial_addresses(
    addresses: impl Iterator<Item = SocketAddr>,
    allowed: impl Fn(IpAddr) -> bool,
) -> Result<(TcpStream, SocketAddr), DialError> {
    let mut failed = None;
    for address in addresses {
        // An IPv4-mapped address reaches the IPv4 host, so it is judged as one.
        if !allowed(address.ip().to_canonical()) {
            continue;
        }
        match TcpStream::connect(address).await {
            Ok(stream) => return Ok((stream, address)),
            Err(error) => failed = Some(error),
        }
    }
    Err(failed.map_or(DialError::Refused, DialError::Connect))
}

#[cfg(test)]
#[path = "dial_tests.rs"]
mod tests;
