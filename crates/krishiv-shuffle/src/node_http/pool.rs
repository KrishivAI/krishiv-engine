// SPDX-License-Identifier: Apache-2.0
//! The data connections from this node to the others: at most `per_peer` per
//! peer and `limit` in all, shared by the streams.
//!
//! A stream takes an idle connection to its peer, else a new one while the
//! peer has fewer than `per_peer`, else the one with the fewest streams. At
//! the limit the connection that was idle longest is closed. If none is idle
//! and the peer has no connection, the stream **waits**; it never fails for a
//! full pool. A task that needs streams to several peers at once therefore
//! needs a limit of at least that many, which [`socket_share`] gives unless
//! the process may open very few files.
//!
//! A connection the peer closed is opened again by its channel at the next
//! stream, so it keeps its place here.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::runtime::Handle;
use tokio::sync::Notify;
use tokio::time::Instant;
use tonic::transport::Channel;

use super::HttpProfile;

/// Descriptors of the socket share that are for the object store.
const STORE_SOCKETS: usize = 64;

/// How many connections a node may open to its peers: `per_peer` to each of
/// the other `workers - 1`, unless both directions and the object store's
/// sockets would take more than half of the process's `descriptors`.
#[must_use]
pub fn socket_share(per_peer: usize, workers: usize, descriptors: usize) -> usize {
    let wanted = per_peer.saturating_mul(workers.saturating_sub(1));
    let room = (descriptors / 2).saturating_sub(STORE_SOCKETS) / 2;
    wanted.min(room).max(1)
}

/// The settings of a [`ConnectionPool`].
#[derive(Debug, Clone, Copy)]
pub struct PoolConfig {
    /// The most connections to one peer (at least 1).
    pub per_peer: usize,
    /// How long a connection without a stream stays open.
    pub idle_timeout: Duration,
    /// The most connections in all (at least 1).
    pub limit: usize,
}

/// Why a connection could not be had.
#[derive(Debug, thiserror::Error)]
pub enum PoolError {
    /// The peer did not take the connection.
    #[error("cannot connect to {address}: {source}")]
    Connect {
        /// The peer.
        address: Arc<str>,
        /// The transport's error.
        source: tonic::transport::Error,
    },
    /// The runtime of the pool has stopped.
    #[error("the connection pool has stopped")]
    Stopped,
}

/// What a [`ConnectionPool`] holds and has done.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolStats {
    /// Connections open or being opened.
    pub connections: usize,
    /// Streams on them.
    pub streams: usize,
    /// Streams that did not end in time after a cancel and were reset; 0 in
    /// a healthy cluster.
    pub stream_resets: u64,
}

#[derive(Debug)]
struct Connection {
    id: u64,
    channel: Channel,
    streams: usize,
    /// Since when it has no stream; meaningless while it has one.
    idle_since: Instant,
}

#[derive(Debug, Default)]
struct Peer {
    connections: Vec<Connection>,
    opening: usize,
}

#[derive(Debug)]
struct State {
    peers: HashMap<Arc<str>, Peer>,
    /// Connections open or being opened.
    open: usize,
    limit: usize,
    next_id: u64,
}

impl State {
    /// Takes the connection that was idle longest out of the pool.
    fn take_longest_idle(&mut self) -> Option<Channel> {
        let (peer, id) = self
            .peers
            .iter()
            .flat_map(|(peer, p)| p.connections.iter().map(move |c| (peer, c)))
            .filter(|(_, c)| c.streams == 0)
            .min_by_key(|(_, c)| c.idle_since)
            .map(|(peer, c)| (Arc::clone(peer), c.id))?;
        self.take(&peer, id)
    }

    fn take(&mut self, peer: &Arc<str>, id: u64) -> Option<Channel> {
        let p = self.peers.get_mut(peer)?;
        let at = p.connections.iter().position(|c| c.id == id)?;
        let gone = p.connections.swap_remove(at);
        self.open -= 1;
        self.forget_if_empty(peer);
        Some(gone.channel)
    }

    fn forget_if_empty(&mut self, peer: &Arc<str>) {
        if self
            .peers
            .get(peer)
            .is_some_and(|p| p.connections.is_empty() && p.opening == 0)
        {
            self.peers.remove(peer);
        }
    }
}

#[derive(Debug)]
pub(super) struct Inner {
    profile: HttpProfile,
    per_peer: usize,
    idle_timeout: Duration,
    pub(super) runtime: Handle,
    state: Mutex<State>,
    /// A connection became idle or usable, or room was made.
    changed: Notify,
    pub(super) stream_resets: AtomicU64,
}

/// What a stream gets when it asks.
enum Turn {
    Use(PooledConnection),
    /// Open one, after closing the connection given.
    Open(Option<Channel>),
    Wait,
}

impl Inner {
    fn lock(&self) -> MutexGuard<'_, State> {
        // No operation under the lock can panic half way.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn turn(self: &Arc<Self>, address: &Arc<str>) -> Turn {
        let mut state = self.lock();
        let (least, held) = state.peers.get(address).map_or((None, 0), |p| {
            let least = p
                .connections
                .iter()
                .min_by_key(|c| c.streams)
                .map(|c| (c.id, c.streams));
            (least, p.connections.len() + p.opening)
        });
        if held < self.per_peer && least.is_none_or(|(_, streams)| streams > 0) {
            let closed = if state.open < state.limit {
                Some(None)
            } else {
                state.take_longest_idle().map(Some)
            };
            // Above a lowered limit one closed connection makes no room.
            if let Some(closed) = closed
                && state.open < state.limit
            {
                state.open += 1;
                state.peers.entry(Arc::clone(address)).or_default().opening += 1;
                return Turn::Open(closed);
            }
        }
        let Some((id, _)) = least else {
            return Turn::Wait;
        };
        let connection = state
            .peers
            .get_mut(address)
            .and_then(|p| p.connections.iter_mut().find(|c| c.id == id));
        match connection {
            Some(c) => {
                c.streams += 1;
                Turn::Use(PooledConnection {
                    pool: Arc::clone(self),
                    peer: Arc::clone(address),
                    id,
                    channel: c.channel.clone(),
                })
            }
            None => Turn::Wait,
        }
    }

    /// Opens a connection whose place [`Inner::turn`] has taken; its first
    /// stream is the caller's.
    async fn open(self: Arc<Self>, address: Arc<str>) -> Result<PooledConnection, PoolError> {
        let connected = match self.profile.endpoint(&address) {
            Ok(endpoint) => endpoint.connect().await,
            Err(e) => Err(e),
        };
        let result = {
            let mut state = self.lock();
            let id = state.next_id;
            state.next_id += 1;
            let peer = state.peers.entry(Arc::clone(&address)).or_default();
            peer.opening -= 1;
            match connected {
                Ok(channel) => {
                    peer.connections.push(Connection {
                        id,
                        channel: channel.clone(),
                        streams: 1,
                        idle_since: Instant::now(),
                    });
                    Ok(PooledConnection {
                        pool: Arc::clone(&self),
                        peer: address,
                        id,
                        channel,
                    })
                }
                Err(source) => {
                    state.open -= 1;
                    state.forget_if_empty(&address);
                    Err(PoolError::Connect { address, source })
                }
            }
        };
        self.changed.notify_waiters();
        result
    }

    fn release(&self, peer: &Arc<str>, id: u64) {
        let closed = {
            let mut state = self.lock();
            let over = state.open > state.limit;
            let Some(c) = state
                .peers
                .get_mut(peer)
                .and_then(|p| p.connections.iter_mut().find(|c| c.id == id))
            else {
                return;
            };
            c.streams -= 1;
            if c.streams > 0 {
                return;
            }
            c.idle_since = Instant::now();
            if over { state.take(peer, id) } else { None }
        };
        drop(closed);
        self.changed.notify_waiters();
    }

    /// Closes the connections idle for the timeout or longer.
    fn close_idle(&self) {
        let now = Instant::now();
        let mut closed = Vec::new();
        let mut state = self.lock();
        state.peers.retain(|_, p| {
            closed.extend(p.connections.extract_if(.., |c| {
                c.streams == 0 && now.duration_since(c.idle_since) >= self.idle_timeout
            }));
            !p.connections.is_empty() || p.opening > 0
        });
        state.open -= closed.len();
        drop(state);
        if !closed.is_empty() {
            self.changed.notify_waiters();
        }
    }
}

/// The data connections from this node to the others.
#[derive(Debug, Clone)]
pub struct ConnectionPool(Arc<Inner>);

impl ConnectionPool {
    /// An empty pool whose connections run on `runtime`, the I/O runtime.
    #[must_use]
    pub fn new(profile: HttpProfile, config: PoolConfig, runtime: Handle) -> Self {
        let inner = Arc::new(Inner {
            profile,
            per_peer: config.per_peer.max(1),
            idle_timeout: config.idle_timeout,
            runtime,
            state: Mutex::new(State {
                peers: HashMap::new(),
                open: 0,
                limit: config.limit.max(1),
                next_id: 0,
            }),
            changed: Notify::new(),
            stream_resets: AtomicU64::new(0),
        });
        let pool = Arc::downgrade(&inner);
        let every =
            (config.idle_timeout / 4).clamp(Duration::from_millis(10), Duration::from_secs(15));
        // Ends at the first turn after the pool is gone.
        inner.runtime.spawn(async move {
            loop {
                tokio::time::sleep(every).await;
                let Some(inner) = pool.upgrade() else { return };
                inner.close_idle();
            }
        });
        Self(inner)
    }

    /// A connection to `address` (`host:port`) for one stream, which counts
    /// until the connection given is dropped. Waits while the pool is full.
    ///
    /// # Errors
    /// The peer did not take the connection.
    pub async fn connection(&self, address: &Arc<str>) -> Result<PooledConnection, PoolError> {
        loop {
            let changed = self.0.changed.notified();
            tokio::pin!(changed);
            // Counts from here, so a change after the look below is not missed.
            changed.as_mut().enable();
            match self.0.turn(address) {
                Turn::Use(connection) => return Ok(connection),
                Turn::Open(closed) => {
                    drop(closed);
                    // On its own task: a caller that gives up leaves the
                    // connection to the next stream, and the count right.
                    let open = Arc::clone(&self.0).open(Arc::clone(address));
                    return self
                        .0
                        .runtime
                        .spawn(open)
                        .await
                        .unwrap_or(Err(PoolError::Stopped));
                }
                Turn::Wait => changed.await,
            }
        }
    }

    /// Changes the most connections in all, for example when the number of
    /// workers changed ([`socket_share`]). Idle connections above it are
    /// closed now, longest idle first, the others when their last stream ends.
    pub fn set_limit(&self, limit: usize) {
        let mut closed = Vec::new();
        {
            let mut state = self.0.lock();
            state.limit = limit.max(1);
            while state.open > state.limit
                && let Some(channel) = state.take_longest_idle()
            {
                closed.push(channel);
            }
        }
        drop(closed);
        self.0.changed.notify_waiters();
    }

    /// What the pool holds now.
    #[must_use]
    pub fn stats(&self) -> PoolStats {
        let state = self.0.lock();
        PoolStats {
            connections: state.open,
            streams: state
                .peers
                .values()
                .flat_map(|p| &p.connections)
                .map(|c| c.streams)
                .sum(),
            stream_resets: self.0.stream_resets.load(Ordering::Relaxed),
        }
    }
}

/// A connection lent to one stream.
#[derive(Debug)]
pub struct PooledConnection {
    pub(super) pool: Arc<Inner>,
    peer: Arc<str>,
    id: u64,
    channel: Channel,
}

impl PooledConnection {
    /// The channel to call on. It must not be used for more than the one
    /// stream, nor after this is dropped.
    #[must_use]
    pub fn channel(&self) -> Channel {
        self.channel.clone()
    }

    /// The peer.
    #[must_use]
    pub fn address(&self) -> &Arc<str> {
        &self.peer
    }
}

impl Drop for PooledConnection {
    fn drop(&mut self) {
        self.pool.release(&self.peer, self.id);
    }
}
