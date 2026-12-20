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
//! - **Credit.** The bridge tells the sender the grants of the local input
//!   as they grow (`Credit`), small ones merged
//!   ([`BridgedInput::take_credit`]). The sender takes in the credit waiting
//!   on every send, control frames included, slices `Data` by the credit it
//!   holds with the local rule ([`next_slice`]) and charges each frame its
//!   encoded body's bytes, view columns compacted first; the bridge charges
//!   exactly that to the local input, refusing a charge above the credit it
//!   advertised and a body larger than its charge. The receiver's
//!   reservation so bounds the bytes buffered on the receiving host; the
//!   transport adds only its own buffers.
//! - **Oversized rows.** A row whose body is larger than the sender's
//!   credit and than `min_input_bytes` is sent alone, charged the credit
//!   left, the rest as excess, but only as a local sender may: to an empty,
//!   unblocked queue (S0 §1.3). A grant says whether the queue was empty and
//!   how many of the sender's frames the bridge had seen; the sender sends
//!   the row only right after an empty grant that saw every frame it sent,
//!   and otherwise waits for one (the bridge tells an empty queue once per
//!   frame, with or without new credit). A smaller row waits for credit,
//!   which the input gets back once its queue is empty. The bridge grows
//!   the reservation by the excess when the row arrives and keeps reading:
//!   inputs may share a connection, and a bridge that stopped reading could
//!   hold back the barrier that unblocks its own input. It refuses an
//!   oversized row that does not follow an empty grant, so the reservation
//!   stays bounded by the budgets plus one row per input.
//! - **Dictionaries.** A dictionary column writes its whole dictionary in
//!   every frame. The frame is charged those bytes, so this costs credit and
//!   bytes on the wire, not the bound.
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
use futures::future::{BoxFuture, Either, FutureExt as _, select};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::exchange::stream::{
    BridgedInput, StreamChannelConfig, StreamFrame, StreamSender, compact_batch, next_slice,
};

use crate::frame::FrameError;
use crate::stream_wire::{
    DataBody, WireEvent, WireMessage, credit, decode, encode, hello, negotiate,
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

/// The messages a peer sends, read on their own so a read in flight is
/// never dropped half-read: a `recv` that has not finished stays in the
/// stream's state between polls.
type Incoming = std::pin::Pin<Box<dyn futures::Stream<Item = Result<Option<WireMessage>>> + Send>>;

fn incoming(rx: Box<dyn WireRx>) -> Incoming {
    Box::pin(futures::stream::unfold(rx, |mut rx| async move {
        let next = rx.recv().await;
        Some((next, rx))
    }))
}

/// The sending host's end of a remote input (see the module docs).
pub struct RemoteSender {
    tx: Box<dyn WireTx>,
    incoming: Incoming,
    from: u32,
    config: StreamChannelConfig,
    version: u8,
    /// Credit the bridge granted and this side has not spent.
    credit: usize,
    /// Frames sent (`Data` and control).
    sent: u64,
    /// The last grant said the queue was empty after every frame sent: an
    /// oversized row may go now.
    may_oversize: bool,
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
            incoming: incoming(rx),
            from,
            config,
            version,
            credit: 0,
            sent: 0,
            may_oversize: false,
        })
    }

    fn gone(&self) -> KrishivError {
        internal(format!("stream input {}: the receiver is gone", self.from))
    }

    /// Takes in a `Credit` message.
    fn take(&mut self, msg: &WireMessage) -> Result<()> {
        match decode(self.version, msg).map_err(|e| wire_error(self.from, &e))? {
            WireEvent::Credit { bytes, seen, empty } => {
                self.credit = self
                    .credit
                    .saturating_add(usize::try_from(bytes).unwrap_or(usize::MAX));
                if empty && seen == self.sent {
                    self.may_oversize = true;
                }
                Ok(())
            }
            other => Err(internal(format!(
                "stream input {}: {other:?} sent to a sender",
                self.from
            ))),
        }
    }

    /// Takes in every `Credit` already waiting, without waiting for more.
    /// Called on every send: unread messages use up the transport's budget
    /// for the connection, which other inputs may share (an HTTP/2 client
    /// closes a connection that leaves many small frames unread).
    fn take_waiting(&mut self) -> Result<()> {
        while let Some(next) = self.incoming.next().now_or_never() {
            match next {
                Some(Ok(Some(msg))) => self.take(&msg)?,
                Some(Err(e)) => return Err(e),
                Some(Ok(None)) | None => return Err(self.gone()),
            }
        }
        Ok(())
    }

    /// Waits for the next `Credit`.
    async fn await_credit(&mut self) -> Result<()> {
        match self.incoming.next().await {
            Some(Ok(Some(msg))) => self.take(&msg),
            Some(Err(e)) => Err(e),
            Some(Ok(None)) | None => Err(self.gone()),
        }
    }

    /// After `End`: reads (and drops) the credit still on the way until the
    /// bridge closes its side, which it does once it queued `End`. Closing
    /// first would leave unread credit in this side's socket, and TCP then
    /// resets the connection, which may discard the `End` the bridge has not
    /// read yet.
    async fn await_close(&mut self) -> Result<()> {
        loop {
            match self.incoming.next().await {
                Some(Ok(Some(msg))) => self.take(&msg)?,
                Some(Err(e)) => return Err(e),
                Some(Ok(None)) | None => return Ok(()),
            }
        }
    }

    /// Sends one forward message; the last grant's empty queue no longer
    /// holds for it.
    async fn send_msg(&mut self, msg: WireMessage) -> Result<()> {
        self.may_oversize = false;
        self.sent += 1;
        self.tx.send(msg).await
    }

    /// Sends `batch` in frames cut by credit ([`next_slice`] picks the rows
    /// by estimate; a frame whose encoded body is larger than the credit is
    /// cut again). Each frame is charged its body's bytes, so the receiver's
    /// reservation bounds what arrives. A single row whose body is larger
    /// than the credit goes as oversized only when it is larger than
    /// `min_input_bytes`, the credit the input is always granted again once
    /// its queue is empty, and only right after a grant that told an empty
    /// queue; otherwise it waits for one (S0 §1.3).
    async fn send_data(&mut self, batch: krishiv_types::batch::Batch) -> Result<()> {
        // Compacted once so `next_slice`'s estimate is of the rows' own
        // bytes; a slice is compacted again only when it does not cover the
        // whole batch (a slice of a view column shares its buffers).
        let batch = compact_batch(&batch)?;
        let mut offset = 0;
        while offset < batch.num_rows() {
            self.take_waiting()?;
            let rest = batch.num_rows() - offset;
            let Some(slice) = next_slice(&batch, rest, self.credit, true, &self.config) else {
                self.await_credit().await?;
                continue;
            };
            let mut rows = slice.rows;
            loop {
                let part = if offset == 0 && rows == batch.num_rows() {
                    batch.clone()
                } else {
                    compact_batch(&batch.slice(offset, rows)?)?
                };
                let body = DataBody::new(&part).map_err(|e| wire_error(self.from, &e))?;
                let len = body.len();
                // `max_frame_bytes` bounds the encoded body, which is what
                // crosses the wire, not only `next_slice`'s estimate; one
                // row above it still goes alone, as it does locally.
                let limit = self.credit.min(self.config.max_frame_bytes);
                let (charge, excess) = if len <= limit {
                    (len, 0)
                } else if rows > 1 {
                    // `len > limit`, so this is fewer rows.
                    rows = (rows.saturating_mul(limit) / len).clamp(1, rows - 1);
                    continue;
                } else if len <= self.credit {
                    (len, 0)
                } else if len > self.config.min_input_bytes && self.credit > 0 && self.may_oversize
                {
                    (self.credit, len - self.credit)
                } else {
                    self.await_credit().await?;
                    break;
                };
                self.send_msg(body.charged(charge as u64, excess as u64))
                    .await?;
                self.credit -= charge;
                offset += rows;
                break;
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
                    self.take_waiting()?;
                    let msg = encode(&StreamFrame::End).map_err(|e| wire_error(self.from, &e))?;
                    self.send_msg(msg).await?;
                    self.await_close().await
                }
                frame => {
                    self.take_waiting()?;
                    let msg = encode(&frame).map_err(|e| wire_error(self.from, &e))?;
                    self.send_msg(msg).await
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
    let mut incoming = incoming(rx);
    // Credit stops once a send fails: a sender that sent `End` may close its
    // side before the last grant; what the connection delivers decides.
    let mut credit_open = true;
    loop {
        if credit_open && let Some(grant) = input.take_credit()? {
            credit_open = tx
                .send(credit(grant.bytes, grant.seen, grant.empty))
                .await
                .is_ok();
            if credit_open {
                input.told(grant);
            }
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
        let body = msg.body.len();
        match decode(version, &msg).map_err(|e| wire_error(from, &e))? {
            WireEvent::Data {
                batch,
                charge,
                excess,
            } => {
                let charge = usize::try_from(charge).unwrap_or(usize::MAX);
                let excess = usize::try_from(excess).unwrap_or(usize::MAX);
                input.push_data(batch, body, charge, excess)?;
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
