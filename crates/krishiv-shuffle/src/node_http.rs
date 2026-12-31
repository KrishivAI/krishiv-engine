// SPDX-License-Identifier: Apache-2.0
//! HTTP/2 between the nodes of a cluster: the one place that makes a server
//! or a client for a node port ([`HttpProfile`]), the pool of data
//! connections ([`ConnectionPool`]), the reader's end of an exchange stream
//! ([`ExchangeStream`]) and the holder's end ([`serve_stream`]).
//!
//! Every setting that a library default could change is set here, and
//! `cargo xtask source-guard` refuses a server or client made elsewhere in
//! the crates that talk between nodes. Two settings have no config key:
//! adaptive windows stay off, because turning them on discards both windows,
//! and a server sets no connection age, because it would end healthy streams.
//! The windows do not limit memory; the credit a reader grants does.

use std::net::SocketAddr;
use std::time::Duration;

use krishiv_common::config::{
    CLUSTER_ALLOW_INSECURE, CLUSTER_CONNECTIONS_IDLE_TIMEOUT, CLUSTER_CONNECTIONS_PER_PEER,
    CLUSTER_HTTP2_CONNECTION_WINDOW, CLUSTER_HTTP2_KEEP_ALIVE_INTERVAL,
    CLUSTER_HTTP2_KEEP_ALIVE_TIMEOUT, CLUSTER_HTTP2_LOCAL_ERROR_RESETS,
    CLUSTER_HTTP2_MAX_CONCURRENT_STREAMS, CLUSTER_HTTP2_MAX_FRAME_SIZE,
    CLUSTER_HTTP2_MAX_HEADER_LIST_SIZE, CLUSTER_HTTP2_PENDING_ACCEPT_RESETS,
    CLUSTER_HTTP2_STREAM_WINDOW, Config, ConfigEntry, ConfigValue,
};
use krishiv_common::error::{
    InternalError, KrishivClusterInsecure, KrishivError, KrishivInvalidConfigValue,
};
use tokio::net::TcpListener;
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Endpoint, Server};

mod pool;
mod serve;
mod stream;

pub use pool::{ConnectionPool, PoolConfig, PoolError, PoolStats, PooledConnection, socket_share};
pub use serve::{Credit, ReaderMessage, serve_stream};
pub use stream::{CancelReason, ExchangeStream, RequestStream, ResponseStream};

/// TCP keepalive of a server's connections: how a holder notices a reader
/// that is gone, since only clients send HTTP/2 pings.
const TCP_KEEPALIVE: Duration = Duration::from_secs(10);

/// How long opening a connection may take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// The smallest window allowed here; HTTP/2 connections start with 64 KiB - 1.
const MIN_WINDOW: u32 = 65_536;
/// The largest window HTTP/2 allows.
const MAX_WINDOW: u32 = (1 << 31) - 1;
/// The range HTTP/2 allows for the largest frame.
const FRAME_SIZES: std::ops::RangeInclusive<u32> = 16_384..=16_777_215;

/// The HTTP/2 settings of every connection between nodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HttpProfile {
    max_concurrent_streams: u32,
    stream_window: u32,
    connection_window: u32,
    max_frame_size: u32,
    max_header_list_size: u32,
    pending_accept_resets: usize,
    local_error_resets: usize,
    keep_alive_interval: Duration,
    keep_alive_timeout: Duration,
}

/// A refused value of `entry`.
fn invalid(entry: &ConfigEntry, value: impl std::fmt::Display, reason: &str) -> KrishivError {
    KrishivInvalidConfigValue {
        value: format!("'{value}'"),
        key: format!("\"{}\"", entry.key),
        reason: reason.to_owned(),
    }
    .into()
}

/// The size or count `entry` has in `config`; every entry read here has a
/// default.
fn number(config: &Config, entry: &ConfigEntry) -> Result<u64, KrishivError> {
    config
        .get(entry)
        .and_then(|v| {
            v.as_size()
                .or_else(|| v.as_int().and_then(|n| u64::try_from(n).ok()))
        })
        .ok_or_else(|| invalid(entry, "", "it must be a number"))
}

fn number_u32(config: &Config, entry: &ConfigEntry) -> Result<u32, KrishivError> {
    let n = number(config, entry)?;
    u32::try_from(n).map_err(|_| invalid(entry, n, "it must be below 4 GiB"))
}

fn number_usize(config: &Config, entry: &ConfigEntry) -> Result<usize, KrishivError> {
    let n = number(config, entry)?;
    usize::try_from(n).map_err(|_| invalid(entry, n, "it is too large for this machine"))
}

fn duration(config: &Config, entry: &ConfigEntry) -> Result<Duration, KrishivError> {
    config
        .get(entry)
        .and_then(ConfigValue::as_duration)
        .filter(|d| !d.is_zero())
        .ok_or_else(|| invalid(entry, "0", "it must be longer than zero"))
}

impl HttpProfile {
    /// The profile `config` asks for.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` for a value HTTP/2 does not allow.
    pub fn from_config(config: &Config) -> Result<Self, KrishivError> {
        let window = |entry| {
            let n = number_u32(config, entry)?;
            if (MIN_WINDOW..=MAX_WINDOW).contains(&n) {
                Ok(n)
            } else {
                Err(invalid(entry, n, "it must be from 65536 to 2147483647"))
            }
        };
        let stream_window = window(&CLUSTER_HTTP2_STREAM_WINDOW)?;
        let connection_window = window(&CLUSTER_HTTP2_CONNECTION_WINDOW)?;
        if connection_window < stream_window {
            return Err(invalid(
                &CLUSTER_HTTP2_CONNECTION_WINDOW,
                connection_window,
                "it must be at least \"krishiv.cluster.http2.streamWindow\"",
            ));
        }
        let max_frame_size = number_u32(config, &CLUSTER_HTTP2_MAX_FRAME_SIZE)?;
        if !FRAME_SIZES.contains(&max_frame_size) {
            return Err(invalid(
                &CLUSTER_HTTP2_MAX_FRAME_SIZE,
                max_frame_size,
                "it must be from 16384 to 16777215",
            ));
        }
        Ok(Self {
            max_concurrent_streams: number_u32(config, &CLUSTER_HTTP2_MAX_CONCURRENT_STREAMS)?,
            stream_window,
            connection_window,
            max_frame_size,
            max_header_list_size: number_u32(config, &CLUSTER_HTTP2_MAX_HEADER_LIST_SIZE)?,
            pending_accept_resets: number_usize(config, &CLUSTER_HTTP2_PENDING_ACCEPT_RESETS)?,
            local_error_resets: number_usize(config, &CLUSTER_HTTP2_LOCAL_ERROR_RESETS)?,
            keep_alive_interval: duration(config, &CLUSTER_HTTP2_KEEP_ALIVE_INTERVAL)?,
            keep_alive_timeout: duration(config, &CLUSTER_HTTP2_KEEP_ALIVE_TIMEOUT)?,
        })
    }

    /// A server for a node port. Its connections come from [`bind`]: TCP
    /// settings of a server apply only to a listener it opens itself.
    #[must_use]
    pub fn server(&self) -> Server {
        Server::builder()
            .http2_adaptive_window(Some(false))
            .initial_stream_window_size(self.stream_window)
            .initial_connection_window_size(self.connection_window)
            .max_concurrent_streams(self.max_concurrent_streams)
            .max_frame_size(self.max_frame_size)
            .http2_max_header_list_size(self.max_header_list_size)
            .http2_max_pending_accept_reset_streams(Some(self.pending_accept_resets))
            .http2_max_local_error_reset_streams(Some(self.local_error_resets))
            .http2_keepalive_interval(None)
    }

    /// A client for the node port at `address` (`host:port`).
    ///
    /// # Errors
    /// `address` is not a host and a port.
    pub fn endpoint(&self, address: &str) -> Result<Endpoint, tonic::transport::Error> {
        Ok(Endpoint::from_shared(format!("http://{address}"))?
            .http2_adaptive_window(false)
            .initial_stream_window_size(self.stream_window)
            .initial_connection_window_size(self.connection_window)
            .max_frame_size(self.max_frame_size)
            .http2_max_header_list_size(self.max_header_list_size)
            .http2_keep_alive_interval(self.keep_alive_interval)
            .keep_alive_timeout(self.keep_alive_timeout)
            .keep_alive_while_idle(false)
            .connect_timeout(CONNECT_TIMEOUT)
            .tcp_nodelay(true))
    }
}

/// Opens the listener of a node port, with the TCP settings of
/// [`HttpProfile::server`]'s connections.
///
/// Peers cannot prove who they are yet, so only a loopback address is
/// allowed unless `krishiv.cluster.allowInsecure` is on; then every start
/// logs a warning.
///
/// # Errors
/// `KRISHIV_CLUSTER_INSECURE` for another address, or the address cannot be
/// bound.
pub async fn bind(address: SocketAddr, config: &Config) -> Result<TcpIncoming, KrishivError> {
    if !address.ip().is_loopback() {
        let allowed = config
            .get(&CLUSTER_ALLOW_INSECURE)
            .and_then(ConfigValue::as_bool)
            .unwrap_or(false);
        if !allowed {
            return Err(KrishivClusterInsecure {
                address: address.to_string(),
            }
            .into());
        }
        tracing::warn!(
            target: "krishiv::cluster",
            %address,
            "this node port is open without authentication: whoever reaches it can read exchange data and run plans"
        );
    }
    let listener = TcpListener::bind(address)
        .await
        .map_err(|e| InternalError {
            message: format!("cannot listen on {address}: {e}"),
        })?;
    Ok(TcpIncoming::from(listener)
        .with_nodelay(Some(true))
        .with_keepalive(Some(TCP_KEEPALIVE)))
}

impl PoolConfig {
    /// The pool settings of `config`, for a cluster of one node until
    /// [`ConnectionPool::set_limit`] says otherwise.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` for a value out of range.
    pub fn from_config(config: &Config) -> Result<Self, KrishivError> {
        Ok(Self {
            per_peer: number_usize(config, &CLUSTER_CONNECTIONS_PER_PEER)?,
            idle_timeout: duration(config, &CLUSTER_CONNECTIONS_IDLE_TIMEOUT)?,
            limit: 1,
        })
    }
}

#[cfg(test)]
mod tests;
