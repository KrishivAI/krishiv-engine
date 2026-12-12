// SPDX-License-Identifier: Apache-2.0
//! The remote stream channel over simulated TCP (0.4 S1): a
//! [`WireTx`] / [`WireRx`] pair over one turmoil connection, so a sim test
//! runs krishiv-shuffle's `RemoteSender` and `bridge` between two hosts.
//! Each message is its `meta` length and its `body` length (4-byte
//! little-endian each), then the two parts; a connection closed between two
//! messages is the end of the stream, one closed inside a message an error.

use futures::future::BoxFuture;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_shuffle::stream_remote::{WireRx, WireTx};
use krishiv_shuffle::stream_wire::WireMessage;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use turmoil::net::TcpStream;
use turmoil::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

/// The largest message part a host accepts.
const MAX_PART: u32 = 1 << 28;

type Result<T> = std::result::Result<T, KrishivError>;

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

fn io(e: &std::io::Error) -> KrishivError {
    internal(format!("simulated network: {e}"))
}

fn part_len(len: usize) -> Result<u32> {
    u32::try_from(len)
        .ok()
        .filter(|l| *l <= MAX_PART)
        .ok_or_else(|| internal(format!("a stream message part of {len} bytes")))
}

/// The sending half of a simulated connection.
#[derive(Debug)]
pub struct TcpWireTx(OwnedWriteHalf);

/// The receiving half of a simulated connection.
#[derive(Debug)]
pub struct TcpWireRx(OwnedReadHalf);

/// `stream`'s two halves as a wire.
#[must_use]
pub fn tcp_wire(stream: TcpStream) -> (Box<dyn WireTx>, Box<dyn WireRx>) {
    let (read, write) = stream.into_split();
    (Box::new(TcpWireTx(write)), Box::new(TcpWireRx(read)))
}

impl WireTx for TcpWireTx {
    fn send(&mut self, msg: WireMessage) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let mut head = [0; 8];
            head[..4].copy_from_slice(&part_len(msg.meta.len())?.to_le_bytes());
            head[4..].copy_from_slice(&part_len(msg.body.len())?.to_le_bytes());
            let out = &mut self.0;
            out.write_all(&head).await.map_err(|e| io(&e))?;
            out.write_all(&msg.meta).await.map_err(|e| io(&e))?;
            out.write_all(&msg.body).await.map_err(|e| io(&e))?;
            out.flush().await.map_err(|e| io(&e))
        })
    }
}

impl WireRx for TcpWireRx {
    fn recv(&mut self) -> BoxFuture<'_, Result<Option<WireMessage>>> {
        Box::pin(async move {
            let input = &mut self.0;
            let mut head = [0; 8];
            // A clean close lands between messages: no byte of the next.
            let first = input.read(&mut head).await.map_err(|e| io(&e))?;
            if first == 0 {
                return Ok(None);
            }
            input
                .read_exact(&mut head[first..])
                .await
                .map_err(|e| io(&e))?;
            let meta_len = u32::from_le_bytes([head[0], head[1], head[2], head[3]]);
            let body_len = u32::from_le_bytes([head[4], head[5], head[6], head[7]]);
            if meta_len > MAX_PART || body_len > MAX_PART {
                return Err(internal(format!(
                    "a stream message of {meta_len} + {body_len} bytes"
                )));
            }
            let mut meta = vec![0; meta_len as usize];
            input.read_exact(&mut meta).await.map_err(|e| io(&e))?;
            let mut body = vec![0; body_len as usize];
            input.read_exact(&mut body).await.map_err(|e| io(&e))?;
            Ok(Some(WireMessage { meta, body }))
        })
    }
}
