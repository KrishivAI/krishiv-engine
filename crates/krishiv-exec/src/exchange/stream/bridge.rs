// SPDX-License-Identifier: Apache-2.0
//! [`BridgedInput`]: the receiving host's end of an input whose sender runs
//! on another host (0.4 S1, the remote stream channel). The remote sender
//! slices by the credit this input advertised, with the same rule as a local
//! sender ([`next_slice`](super::next_slice)); each frame that arrives is
//! charged what the sender charged, so the receiver's reservation bounds the
//! bytes on the wire too (the remote sender charges a frame its body's
//! bytes, and the bridge refuses a body larger than its charge).
//!
//! An oversized row (S0 §1.3) may go only to an empty, unblocked queue, as
//! from a local sender. A grant says so ([`Grant::empty`]) together with
//! how many frames of the sender it has seen ([`Grant::seen`]); the sender
//! sends an oversized row only right after such a grant that saw every
//! frame it sent, and [`BridgedInput::push_data`] refuses one that does not
//! follow such a grant. Only the sender fills the queue, and the input is
//! blocked only at the sender's own barrier (true while
//! [`StreamExchangeReader`](super::StreamExchangeReader)'s barrier
//! alignment is the only caller of `block`; a new caller must keep it), so
//! the statement still holds when the row arrives, and the reservation stays
//! bounded by the budgets plus one row per input.

use std::future::Future;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_common::error::KrishivError;
use krishiv_types::batch::Batch;

use super::{
    Port, PortState, StreamChannelConfig, StreamFrame, check_order, enqueue_charged, push_control,
    sender_dropped,
};
use crate::error::{Result, internal};
use crate::sync::lock;

/// The local end of a remote input (see the module docs). Dropping it
/// without having pushed `End` fails the receiver, as a dropped sender does.
pub struct BridgedInput {
    pub(super) port: Arc<Port>,
    pub(super) from: u32,
    pub(super) schema: SchemaRef,
    pub(super) config: StreamChannelConfig,
    /// Frames of the sender queued so far (`Data` and control).
    pub(super) seen: u64,
    /// A grant with [`Grant::empty`] was told since the last frame queued:
    /// the one moment an oversized row may arrive.
    pub(super) told_empty: bool,
}

/// What to tell the remote sender (see the module docs).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Grant {
    /// New credit in bytes.
    pub bytes: u64,
    /// Frames of the sender queued when the grant was made.
    pub seen: u64,
    /// The input's queue was empty and the input unblocked when the grant
    /// was made: a row larger than the credit may follow, if the sender has
    /// sent no frame past `seen`.
    pub empty: bool,
}

impl std::fmt::Debug for BridgedInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BridgedInput")
            .field("from", &self.from)
            .finish_non_exhaustive()
    }
}

impl BridgedInput {
    /// The grant to tell the remote sender now, if any: the credit granted
    /// since the last grant told, and whether the queue is empty and the
    /// input unblocked. `None` after `End`.
    ///
    /// Small grants are merged: while the sender still holds at least
    /// `min_input_bytes` (all a frame waits for, and more than any row it may
    /// not send as oversized), new credit is told only once it reaches half
    /// of `min_input_bytes`. An empty queue is told once per frame queued,
    /// even with no new credit: a sender waiting to send an oversized row
    /// waits for it. A sender reads grants only when it sends, so this
    /// bounds the messages an idle one leaves unread on a connection shared
    /// with other inputs (every message a transport frame).
    ///
    /// Call [`told`](Self::told) once the grant was sent.
    ///
    /// # Errors
    /// The receiver is gone.
    pub fn take_credit(&mut self) -> Result<Option<Grant>> {
        let st = lock(&self.port.state);
        if st.receiver_gone {
            return Err(self.receiver_gone());
        }
        let Some(input) = st.inputs.get(&self.from) else {
            return Ok(None);
        };
        if input.sent_end {
            return Ok(None);
        }
        let new = input.grant().saturating_sub(input.advertised);
        let low = input.advertised < self.config.min_input_bytes;
        let credit = new > 0 && (low || new >= self.config.min_input_bytes / 2);
        let empty = input.queue.is_empty() && !input.blocked;
        if !credit && !(empty && !self.told_empty) {
            return Ok(None);
        }
        Ok(Some(Grant {
            bytes: u64::try_from(new).unwrap_or(u64::MAX),
            seen: self.seen,
            empty,
        }))
    }

    /// Records that `grant`, from [`take_credit`](Self::take_credit), was
    /// told to the sender: its bytes are now the sender's to spend.
    pub fn told(&mut self, grant: Grant) {
        let mut st = lock(&self.port.state);
        if let Some(input) = st.inputs.get_mut(&self.from) {
            input.advertised = input
                .advertised
                .saturating_add(usize::try_from(grant.bytes).unwrap_or(usize::MAX));
        }
        if grant.empty && grant.seen == self.seen {
            self.told_empty = true;
        }
    }

    /// Resolves when the input may have new credit or the receiver went
    /// away. Owns what it needs, so it can be
    /// raced against the transport.
    pub fn changed(&self) -> impl Future<Output = ()> + Send + 'static {
        let wake = Arc::clone(
            &lock(&self.port.state)
                .inputs
                .entry(self.from)
                .or_default()
                .sender_wake,
        );
        async move { wake.notified().await }
    }

    /// Enqueues a `Data` frame of `body` bytes on the wire that the remote
    /// sender charged `charge` bytes of the advertised credit, `excess` more
    /// for an oversized row, and wakes the receiver. An oversized row grows
    /// the receiver's reservation by `excess` at once and never waits (the
    /// bridge keeps reading the connection, which other inputs may share);
    /// it is accepted only as the sender may send one: a single row of more
    /// than `min_input_bytes` bytes, charged some credit, right after a
    /// grant that told an empty queue (see the module docs).
    ///
    /// # Errors
    /// An ordering violation, a charge above the advertised credit, a body
    /// larger than its charge, an oversized row the sender may not send
    /// (`INTERNAL_ERROR`), the receiver gone, or a memory error for the
    /// excess.
    pub fn push_data(
        &mut self,
        batch: Batch,
        body: usize,
        charge: usize,
        excess: usize,
    ) -> Result<()> {
        // The sender charges a frame its body's bytes: a larger body would
        // be bytes the receiver's reservation does not bound.
        if body > charge.saturating_add(excess) {
            return Err(internal(format!(
                "stream input {}: a frame of {body} bytes charged {charge} + {excess}",
                self.from
            )));
        }
        if excess > 0
            && !(self.told_empty
                && charge > 0
                && batch.num_rows() == 1
                && body > self.config.min_input_bytes)
        {
            return Err(internal(format!(
                "stream input {}: an oversized frame of {} rows, {body} bytes, charged \
                 {charge} + {excess}, not right after an empty-queue grant",
                self.from,
                batch.num_rows()
            )));
        }
        let frame = StreamFrame::Data(batch);
        {
            let mut st = lock(&self.port.state);
            if st.receiver_gone {
                return Err(self.receiver_gone());
            }
            let PortState { inputs, memory, .. } = &mut *st;
            let input = inputs.entry(self.from).or_default();
            check_order(input, self.from, &self.schema, &frame)?;
            if charge > input.advertised {
                return Err(internal(format!(
                    "stream input {}: a frame charged {charge} bytes, {} advertised",
                    self.from, input.advertised
                )));
            }
            if excess > 0 {
                let memory = memory
                    .as_mut()
                    .ok_or_else(|| internal("stream port without memory".into()))?;
                memory.try_grow(excess).map_err(KrishivError::from)?;
            }
            enqueue_charged(input, frame, charge, excess);
            input.advertised -= charge;
        }
        self.seen += 1;
        self.told_empty = false;
        self.port.receiver_wake.notify_one();
        Ok(())
    }

    /// Enqueues a control frame (no credit).
    ///
    /// # Errors
    /// A `Data` frame (use [`push_data`](Self::push_data)), an ordering
    /// violation, or the receiver gone.
    pub fn push_control(&mut self, frame: StreamFrame) -> Result<()> {
        if matches!(frame, StreamFrame::Data(_)) {
            return Err(internal(format!(
                "stream input {}: data pushed as a control frame",
                self.from
            )));
        }
        push_control(&self.port, &self.config, self.from, &self.schema, frame)?;
        self.seen += 1;
        self.told_empty = false;
        Ok(())
    }

    fn receiver_gone(&self) -> KrishivError {
        internal(format!("stream input {}: the receiver is gone", self.from))
    }
}

impl Drop for BridgedInput {
    fn drop(&mut self) {
        sender_dropped(&self.port, self.from);
    }
}
