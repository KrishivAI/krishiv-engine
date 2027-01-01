// SPDX-License-Identifier: Apache-2.0
//! Bounds the messages the Postgres driver is allowed to buffer (design 1.2).
//!
//! The driver sizes its buffer from the length in a message's header, so [`BoundedStream`] reads that length
//! first: it refuses one over the limit, and reserves memory for it, before the driver sees the header whole.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// The limit until the server has said that it is ready for a query.
pub(crate) const SIGN_IN_LIMIT: usize = 1024 * 1024;

/// Type byte and length.
const HEAD: usize = 5;

/// Where the memory for the driver's buffer comes from.
pub trait Memory {
    /// Reserves `bytes` more, held until this is dropped. `false` when there is none to give.
    fn grow(&mut self, bytes: usize) -> bool;
}

/// Why a message was not passed on.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LimitError {
    /// The message is longer than the limit in force.
    #[error(
        "the Postgres server sent a message of {length} bytes, over the limit of {limit}; a large row needs \
         a larger krishiv.jdbc.maxMessageBytes"
    )]
    TooLarge {
        /// The length the message's header gives.
        length: usize,
        /// The limit in force.
        limit: usize,
    },
    /// The query has no memory left for the message.
    #[error("no memory for a Postgres message of {0} bytes")]
    NoMemory(usize),
    /// The header gives a length shorter than the length field itself.
    #[error("the Postgres server sent a message with an impossible length")]
    BadLength,
}

/// A stream that checks the length of every message read from it.
#[derive(Debug)]
pub struct BoundedStream<S, M> {
    inner: S,
    memory: M,
    limit: usize,
    ready: bool,
    head: [u8; HEAD],
    have: usize,
    /// Bytes of the current message still to come.
    body: usize,
    /// The longest message memory is held for.
    reserved: usize,
    failed: Option<LimitError>,
}

impl<S, M: Memory> BoundedStream<S, M> {
    /// Wraps `inner`, on which the next byte read starts a message. `limit` applies after sign-in.
    pub fn new(inner: S, memory: M, limit: usize) -> Self {
        Self {
            inner,
            memory,
            limit,
            ready: false,
            head: [0; HEAD],
            have: 0,
            body: 0,
            reserved: 0,
            failed: None,
        }
    }

    /// Why the stream stopped, if a message stopped it.
    pub fn failure(&self) -> Option<&LimitError> {
        self.failed.as_ref()
    }

    fn check(&mut self, mut bytes: &[u8]) -> Result<(), LimitError> {
        while !bytes.is_empty() {
            if self.body > 0 {
                let n = self.body.min(bytes.len());
                self.body -= n;
                bytes = &bytes[n..];
                continue;
            }
            let n = (HEAD - self.have).min(bytes.len());
            self.head[self.have..self.have + n].copy_from_slice(&bytes[..n]);
            self.have += n;
            bytes = &bytes[n..];
            if self.have < HEAD {
                break;
            }
            self.have = 0;
            let [kind, l0, l1, l2, l3] = self.head;
            // The length counts itself and not the type byte.
            let length =
                usize::try_from(u32::from_be_bytes([l0, l1, l2, l3])).unwrap_or(usize::MAX);
            let body = length.checked_sub(4).ok_or(LimitError::BadLength)?;
            let limit = if self.ready {
                self.limit
            } else {
                SIGN_IN_LIMIT
            };
            if length > limit {
                return Err(LimitError::TooLarge { length, limit });
            }
            if length > self.reserved {
                if !self.memory.grow(length - self.reserved) {
                    return Err(LimitError::NoMemory(length));
                }
                self.reserved = length;
            }
            self.body = body;
            // ReadyForQuery ends sign-in.
            self.ready |= kind == b'Z';
        }
        Ok(())
    }
}

fn stopped(why: &LimitError) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, why.clone())
}

impl<S: AsyncRead + Unpin, M: Memory + Unpin> AsyncRead for BoundedStream<S, M> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if let Some(why) = &this.failed {
            return Poll::Ready(Err(stopped(why)));
        }
        let start = buf.filled().len();
        ready!(Pin::new(&mut this.inner).poll_read(cx, buf))?;
        if let Err(why) = this.check(&buf.filled()[start..]) {
            buf.set_filled(start);
            let error = stopped(&why);
            this.failed = Some(why);
            return Poll::Ready(Err(error));
        }
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncWrite + Unpin, M: Unpin> AsyncWrite for BoundedStream<S, M> {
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

#[cfg(test)]
#[path = "limits_tests.rs"]
mod tests;
