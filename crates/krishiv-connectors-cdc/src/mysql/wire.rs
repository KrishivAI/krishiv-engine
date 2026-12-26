// SPDX-License-Identifier: Apache-2.0
//! Packets of the MySQL protocol over a stream the caller opened, with a limit on what a server may send.
//!
//! A message longer than a packet comes in several. The buffer grows with what arrives, never to a claimed length.

use bytes::{Buf, Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::client::ClientError;

/// The length that says that another packet of the same message follows.
const FULL: usize = 0x00FF_FFFF;
const HEADER: usize = 4;

/// The packets of one connection.
#[derive(Debug)]
pub(crate) struct Wire<S> {
    stream: S,
    read: BytesMut,
    /// The parts of a message whose last packet has not come.
    parts: BytesMut,
    /// The number the next packet must have, in either direction.
    next: u8,
    limit: usize,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Wire<S> {
    pub(crate) fn new(stream: S, limit: usize) -> Self {
        Self {
            stream,
            read: BytesMut::new(),
            parts: BytesMut::new(),
            next: 0,
            limit,
        }
    }

    /// The most bytes that a message may have from now on.
    pub(crate) fn set_limit(&mut self, limit: usize) {
        self.limit = limit;
    }

    /// The stream, when nothing was read ahead: what came unasked and unencrypted may not be taken for an answer that
    /// came over TLS.
    pub(crate) fn into_stream(self) -> Result<(S, u8), ClientError> {
        if self.read.is_empty() && self.parts.is_empty() {
            Ok((self.stream, self.next))
        } else {
            Err(ClientError::Protocol("data before its request"))
        }
    }

    /// Goes on after the packets of another stream, for sign-in over TLS.
    pub(crate) fn numbered(mut self, next: u8) -> Self {
        self.next = next;
        self
    }

    /// Starts a new command: its packets count from zero.
    pub(crate) fn restart(&mut self) -> Result<(), ClientError> {
        if !self.read.is_empty() || !self.parts.is_empty() {
            return Err(ClientError::Protocol("data after an answer"));
        }
        self.next = 0;
        Ok(())
    }

    /// Sends one message. Ours are short: a statement of our own, or a sign-in.
    pub(crate) async fn send(&mut self, message: &[u8]) -> Result<(), ClientError> {
        if message.len() >= FULL {
            return Err(ClientError::TooLarge {
                size: message.len(),
                limit: FULL - 1,
            });
        }
        let length = u32::try_from(message.len())
            .unwrap_or_default()
            .to_le_bytes();
        let mut packet = Vec::with_capacity(HEADER + message.len());
        packet.extend_from_slice(&length[..3]);
        packet.push(self.next);
        packet.extend_from_slice(message);
        self.next = self.next.wrapping_add(1);
        self.stream.write_all(&packet).await?;
        self.stream.flush().await?;
        Ok(())
    }

    /// The next message. May be cancelled: what was read stays for the next call.
    pub(crate) async fn receive(&mut self) -> Result<Bytes, ClientError> {
        loop {
            if let Some(message) = self.take()? {
                return Ok(message);
            }
            if self.stream.read_buf(&mut self.read).await? == 0 {
                return Err(ClientError::Closed);
            }
        }
    }

    fn take(&mut self) -> Result<Option<Bytes>, ClientError> {
        while let Some(&[a, b, c, number]) = self.read.first_chunk::<HEADER>() {
            let length = u32::from_le_bytes([a, b, c, 0]) as usize;
            let size = self.parts.len() + length;
            if size > self.limit {
                return Err(ClientError::TooLarge {
                    size,
                    limit: self.limit,
                });
            }
            if number != self.next {
                return Err(ClientError::Protocol("a packet out of order"));
            }
            if self.read.len() < HEADER + length {
                return Ok(None);
            }
            self.read.advance(HEADER);
            let part = self.read.split_to(length);
            self.next = self.next.wrapping_add(1);
            if length < FULL && self.parts.is_empty() {
                return Ok(Some(part.freeze()));
            }
            self.parts.extend_from_slice(&part);
            if length < FULL {
                return Ok(Some(self.parts.split().freeze()));
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn packet(number: u8, body: &[u8]) -> Vec<u8> {
        let mut packet = u32::try_from(body.len()).unwrap().to_le_bytes()[..3].to_vec();
        packet.push(number);
        packet.extend_from_slice(body);
        packet
    }

    #[tokio::test]
    async fn a_long_message_comes_in_several_packets() {
        let (ours, mut theirs) = tokio::io::duplex(1 << 16);
        let body = vec![7u8; FULL];
        let sent = [
            packet(0, &body),
            packet(1, b"end"),
            packet(2, &body),
            packet(3, b""),
        ]
        .concat();
        let server = tokio::spawn(async move { theirs.write_all(&sent).await.unwrap() });
        let mut wire = Wire::new(ours, FULL + 10);
        let first = wire.receive().await.unwrap();
        assert_eq!((first.len(), &first[FULL..]), (FULL + 3, &b"end"[..]));
        assert_eq!(
            wire.receive().await.unwrap().len(),
            FULL,
            "an empty last packet ends a message that fits exactly"
        );
        server.await.unwrap();
        assert!(matches!(wire.receive().await, Err(ClientError::Closed)));
    }

    #[tokio::test]
    async fn a_claimed_size_is_refused_before_it_is_read() {
        let (ours, mut theirs) = tokio::io::duplex(64);
        theirs.write_all(&[101, 0, 0, 0]).await.unwrap();
        let mut wire = Wire::new(ours, 100);
        assert!(matches!(
            wire.receive().await,
            Err(ClientError::TooLarge {
                size: 101,
                limit: 100
            })
        ));
    }

    #[tokio::test]
    async fn a_packet_that_is_missing_is_noticed() {
        let (ours, mut theirs) = tokio::io::duplex(64);
        theirs.write_all(&packet(1, b"x")).await.unwrap();
        assert!(matches!(
            Wire::new(ours, 100).receive().await,
            Err(ClientError::Protocol(_))
        ));
    }

    #[tokio::test]
    async fn a_cancelled_read_loses_nothing() {
        let (ours, mut theirs) = tokio::io::duplex(64);
        let mut wire = Wire::new(ours, 100);
        let whole = packet(0, b"hello");
        theirs.write_all(&whole[..6]).await.unwrap();
        let wait = tokio::time::timeout(std::time::Duration::from_millis(5), wire.receive());
        assert!(wait.await.is_err());
        theirs.write_all(&whole[6..]).await.unwrap();
        assert_eq!(wire.receive().await.unwrap(), &b"hello"[..]);
    }
}
