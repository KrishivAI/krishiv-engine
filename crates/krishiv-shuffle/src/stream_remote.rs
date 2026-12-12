// SPDX-License-Identifier: Apache-2.0
//! The remote stream channel (0.4 S1): one input of a streaming exchange
//! whose sender and receiver run on two hosts. Internal: no stability
//! promise (ADR 0026).
//!
//! The receiving host keeps its [`LocalStreamChannel`]; for a remote input it
//! takes a [`BridgedInput`] in place of a local sender and runs [`bridge`]
//! over the connection. The sending host's task gets a [`RemoteSender`], a
//! [`StreamSender`] like any other. Both ends speak [`stream_wire`]
//! messages over a [`WireTx`] / [`WireRx`] pair, so the same code runs over
//! turmoil TCP in krishiv-sim and over Flight `DoExchange` in a cluster.
//!
//! - **Handshake.** Each side sends `Hello` first and reads the peer's; the
//!   version is [`negotiate`]'s.
//! - **Credit.** The bridge tells the sender each grant of the local input
//!   as it grows (`Credit`). The sender slices `Data` by the credit it holds
//!   with the local rule ([`next_slice`]) and states each frame's charge; the
//!   bridge charges exactly that to the local input, refusing a charge above
//!   the credit it advertised. The receiver's reservation so bounds the
//!   bytes buffered on the receiving host; the transport adds only its own
//!   buffers. An oversized row is sent alone; the bridge waits until the
//!   input's queue is empty and it is not blocked before it grows the
//!   reservation, as a local sender does.
//! - **Failure.** A connection that ends before `End`, a malformed message
//!   or a message of the wrong direction ends the bridge with an error and
//!   drops its input, so the receiver fails the epoch (S0 §1.2). A receiver
//!   that goes away ends the bridge, which closes the connection, and the
//!   sender's next send fails.
//! - **Close.** After `End` the sender reads until the bridge closes the
//!   connection (the bridge does once it queued `End`), dropping late
//!   credit, so it never closes with unread bytes: TCP would reset the
//!   connection and could discard the `End` in flight.
//! - **Ordering** is checked where the frames are queued, on the receiving
//!   host: a violation fails the bridge and so the epoch.
//!
//! [`LocalStreamChannel`]: krishiv_exec::exchange::stream::LocalStreamChannel
//! [`stream_wire`]: crate::stream_wire

use futures::StreamExt as _;
use futures::future::{BoxFuture, Either, select};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::exchange::stream::{
    BridgedInput, StreamChannelConfig, StreamFrame, StreamSender, next_slice,
};

use crate::frame::FrameError;
use crate::stream_wire::{
    WireEvent, WireMessage, credit, decode, encode, encode_data, hello, negotiate,
};

type Result<T> = std::result::Result<T, KrishivError>;

/// The sending half of a connection.
pub trait WireTx: Send {
    /// Sends one message.
    ///
    /// # Errors
    /// The connection failed or was closed by the peer.
    fn send(&mut self, msg: WireMessage) -> BoxFuture<'_, Result<()>>;
}

/// The receiving half of a connection.
pub trait WireRx: Send {
    /// The next message; `None` once the peer closed the connection.
    ///
    /// # Errors
    /// The connection failed.
    fn recv(&mut self) -> BoxFuture<'_, Result<Option<WireMessage>>>;
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

fn wire_error(from: u32, e: &FrameError) -> KrishivError {
    internal(format!("stream input {from}: a bad message: {e}"))
}

/// Sends `Hello`, reads the peer's and returns the version both use.
async fn handshake(from: u32, tx: &mut dyn WireTx, rx: &mut dyn WireRx) -> Result<u8> {
    tx.send(hello()).await?;
    let msg = rx.recv().await?.ok_or_else(|| {
        internal(format!(
            "stream input {from}: the connection closed before Hello"
        ))
    })?;
    match decode(0, &msg).map_err(|e| wire_error(from, &e))? {
        WireEvent::Hello(v) => negotiate(v).map_err(|e| wire_error(from, &e)),
        other => Err(internal(format!(
            "stream input {from}: {other:?} before Hello"
        ))),
    }
}

/// The sending host's end of a remote input (see the module docs).
pub struct RemoteSender {
    tx: Box<dyn WireTx>,
    rx: Box<dyn WireRx>,
    from: u32,
    config: StreamChannelConfig,
    version: u8,
    /// Credit the bridge granted and this side has not spent.
    credit: usize,
}

impl std::fmt::Debug for RemoteSender {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteSender")
            .field("from", &self.from)
            .field("version", &self.version)
            .field("credit", &self.credit)
            .finish_non_exhaustive()
    }
}

impl RemoteSender {
    /// Opens input `from` over a connection to the receiving host's bridge,
    /// with the receiver's budgets.
    ///
    /// # Errors
    /// The handshake failed.
    pub async fn connect(
        mut tx: Box<dyn WireTx>,
        mut rx: Box<dyn WireRx>,
        from: u32,
        config: StreamChannelConfig,
    ) -> Result<Self> {
        let version = handshake(from, tx.as_mut(), rx.as_mut()).await?;
        Ok(Self {
            tx,
            rx,
            from,
            config,
            version,
            credit: 0,
        })
    }

    /// Waits for the next `Credit`.
    async fn await_credit(&mut self) -> Result<()> {
        let msg =
            self.rx.recv().await?.ok_or_else(|| {
                internal(format!("stream input {}: the receiver is gone", self.from))
            })?;
        match decode(self.version, &msg).map_err(|e| wire_error(self.from, &e))? {
            WireEvent::Credit(bytes) => {
                self.credit = self
                    .credit
                    .saturating_add(usize::try_from(bytes).unwrap_or(usize::MAX));
                Ok(())
            }
            other => Err(internal(format!(
                "stream input {}: {other:?} sent to a sender",
                self.from
            ))),
        }
    }

    /// After `End`: reads (and drops) the credit still on the way until the
    /// bridge closes its side, which it does once it queued `End`. Closing
    /// first would leave unread credit in this side's socket, and TCP then
    /// resets the connection, which may discard the `End` the bridge has not
    /// read yet.
    async fn await_close(&mut self) -> Result<()> {
        while let Some(msg) = self.rx.recv().await? {
            match decode(self.version, &msg).map_err(|e| wire_error(self.from, &e))? {
                WireEvent::Credit(_) => {}
                other => {
                    return Err(internal(format!(
                        "stream input {}: {other:?} sent to a sender",
                        self.from
                    )));
                }
            }
        }
        Ok(())
    }

    async fn send_data(&mut self, batch: krishiv_types::batch::Batch) -> Result<()> {
        let mut offset = 0;
        while offset < batch.num_rows() {
            let rest = batch.num_rows() - offset;
            match next_slice(&batch, rest, self.credit, true, &self.config) {
                Some(slice) => {
                    let part = batch.slice(offset, slice.rows)?;
                    let msg = encode_data(&part, slice.bytes as u64, slice.excess as u64)
                        .map_err(|e| wire_error(self.from, &e))?;
                    self.tx.send(msg).await?;
                    self.credit -= slice.bytes;
                    offset += slice.rows;
                }
                None => self.await_credit().await?,
            }
        }
        Ok(())
    }
}

impl StreamSender for RemoteSender {
    fn send(&mut self, frame: StreamFrame) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            match frame {
                StreamFrame::Data(batch) => self.send_data(batch).await,
                StreamFrame::End => {
                    let msg = encode(&StreamFrame::End).map_err(|e| wire_error(self.from, &e))?;
                    self.tx.send(msg).await?;
                    self.await_close().await
                }
                frame => {
                    let msg = encode(&frame).map_err(|e| wire_error(self.from, &e))?;
                    self.tx.send(msg).await
                }
            }
        })
    }
}

/// Runs the receiving host's end of a remote input until the sender's `End`
/// (`Ok`), or until the connection, the peer or the receiver fails (`Err`;
/// the input is dropped without `End`, so the receiver fails the epoch).
///
/// `rx` is read on its own, so an [`WireRx::recv`] in flight is never
/// dropped half-read while the bridge sends credit.
///
/// # Errors
/// See above.
pub async fn bridge(
    mut input: BridgedInput,
    mut tx: Box<dyn WireTx>,
    mut rx: Box<dyn WireRx>,
    from: u32,
) -> Result<()> {
    let version = handshake(from, tx.as_mut(), rx.as_mut()).await?;
    // The in-flight read lives inside the stream, not in the select below.
    let mut incoming = Box::pin(futures::stream::unfold(rx, |mut rx| async move {
        let next = rx.recv().await;
        Some((next, rx))
    }));
    // Credit stops once a send fails: a sender that sent `End` may close its
    // side before the last grant; what the connection delivers decides.
    let mut credit_open = true;
    loop {
        let grant = input.take_credit()?;
        if grant > 0 && credit_open {
            credit_open = tx.send(credit(grant)).await.is_ok();
        }
        let msg = match select(incoming.next(), Box::pin(input.changed())).await {
            Either::Left((Some(msg), _)) => msg?,
            Either::Left((None, _)) => None,
            Either::Right(((), _)) => continue,
        };
        let Some(msg) = msg else {
            return Err(internal(format!(
                "stream input {from}: the sender's connection closed before End"
            )));
        };
        match decode(version, &msg).map_err(|e| wire_error(from, &e))? {
            WireEvent::Data {
                batch,
                charge,
                excess,
            } => {
                let charge = usize::try_from(charge).unwrap_or(usize::MAX);
                let excess = usize::try_from(excess).unwrap_or(usize::MAX);
                input.push_data(batch, charge, excess).await?;
            }
            WireEvent::Frame(StreamFrame::End) => {
                input.push_control(StreamFrame::End)?;
                return Ok(());
            }
            WireEvent::Frame(frame) => input.push_control(frame)?,
            other => {
                return Err(internal(format!(
                    "stream input {from}: {other:?} sent to a receiver"
                )));
            }
        }
    }
}

#[cfg(test)]
mod tests;
