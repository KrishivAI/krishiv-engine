// SPDX-License-Identifier: Apache-2.0
//! What travels inside `CopyData` while a replication stream runs.

use bytes::{BufMut, Bytes, BytesMut};

use super::reader::Reader;
use super::{Lsn, ProtocolError};

/// A message from the server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerFrame {
    /// One output-plugin message.
    Data {
        /// Where the message's change starts in the log; zero for messages that have no place of their own.
        start: Lsn,
        /// The server's log end when it sent this.
        server_end: Lsn,
        /// The plugin message ([`super::pgoutput::Message`]).
        payload: Bytes,
    },
    /// The server is alive.
    Keepalive {
        /// How far the server has read the log for this slot. With no transaction open, everything the
        /// publication sends up to here has arrived.
        server_end: Lsn,
        /// The server ends the connection unless it gets a [`standby_status`] soon.
        reply_requested: bool,
    },
}

impl ServerFrame {
    /// Reads the body of one `CopyData` message.
    ///
    /// # Errors
    /// The bytes are not a replication message.
    pub fn decode(body: Bytes) -> Result<Self, ProtocolError> {
        let mut r = Reader::new(body);
        match r.u8()? {
            b'w' => {
                let start = r.lsn()?;
                let server_end = r.lsn()?;
                r.i64()?; // the server's clock
                Ok(Self::Data {
                    start,
                    server_end,
                    payload: r.rest(),
                })
            }
            b'k' => {
                let server_end = r.lsn()?;
                r.i64()?; // the server's clock
                let reply_requested = r.u8()? != 0;
                r.end()?;
                Ok(Self::Keepalive {
                    server_end,
                    reply_requested,
                })
            }
            byte => Err(ProtocolError::UnknownByte {
                what: "replication message type",
                byte,
            }),
        }
    }
}

/// The body of a standby status update.
///
/// `durable` is what the server may forget: the slot moves there, and the log before it cannot be read
/// again. Only a position whose commit is durable in every attached table may be passed. `received` keeps
/// the connection alive and moves nothing. `clock` is microseconds since 2000-01-01 UTC.
#[must_use]
pub fn standby_status(received: Lsn, durable: Lsn, clock: i64) -> Bytes {
    let mut b = BytesMut::with_capacity(34);
    b.put_u8(b'r');
    b.put_u64(received.0);
    b.put_u64(durable.0); // flushed
    b.put_u64(durable.0); // applied
    b.put_i64(clock);
    b.put_u8(0); // no reply wanted
    b.freeze()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_keeps_the_payload() {
        let mut b = vec![b'w'];
        b.extend(5u64.to_be_bytes());
        b.extend(9u64.to_be_bytes());
        b.extend(7i64.to_be_bytes());
        b.extend(b"payload");
        assert_eq!(
            ServerFrame::decode(b.into()),
            Ok(ServerFrame::Data {
                start: Lsn(5),
                server_end: Lsn(9),
                payload: Bytes::from_static(b"payload"),
            })
        );
    }

    #[test]
    fn keepalive_is_read_whole() {
        let mut b = vec![b'k'];
        b.extend(9u64.to_be_bytes());
        b.extend(7i64.to_be_bytes());
        for (flag, reply_requested) in [(0, false), (1, true)] {
            let mut m = b.clone();
            m.push(flag);
            assert_eq!(
                ServerFrame::decode(m.into()),
                Ok(ServerFrame::Keepalive {
                    server_end: Lsn(9),
                    reply_requested,
                })
            );
        }
        assert_eq!(
            ServerFrame::decode(b.clone().into()),
            Err(ProtocolError::Truncated)
        );
        b.extend([0, 0]);
        assert_eq!(
            ServerFrame::decode(b.into()),
            Err(ProtocolError::TrailingBytes(1))
        );
    }

    #[test]
    fn unknown_frame_is_refused() {
        assert!(matches!(
            ServerFrame::decode(Bytes::from_static(b"z")),
            Err(ProtocolError::UnknownByte { byte: b'z', .. })
        ));
        assert_eq!(
            ServerFrame::decode(Bytes::new()),
            Err(ProtocolError::Truncated)
        );
    }

    #[test]
    fn status_confirms_only_the_durable_position() {
        let b = standby_status(Lsn(0x0102), Lsn(0x03), -1);
        let mut want = vec![b'r'];
        want.extend(0x0102u64.to_be_bytes());
        want.extend(3u64.to_be_bytes());
        want.extend(3u64.to_be_bytes());
        want.extend([0xFF; 8]);
        want.push(0);
        assert_eq!(b, want);
    }
}
