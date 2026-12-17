// SPDX-License-Identifier: Apache-2.0
//! [`BridgedInput`]: the receiving host's end of an input whose sender runs
//! on another host (0.4 S1, the remote stream channel). The remote sender
//! slices by the credit this input advertised, with the same rule as a local
//! sender ([`next_slice`](super::next_slice)); each frame that arrives is
//! charged what the sender charged, so the receiver's reservation bounds the
//! bytes on the wire too (the remote sender charges a frame its body's
//! bytes, and the bridge refuses a body larger than its charge).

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
}

impl std::fmt::Debug for BridgedInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BridgedInput")
            .field("from", &self.from)
            .finish_non_exhaustive()
    }
}

impl BridgedInput {
    /// The credit granted since the last call, in bytes: what to tell the
    /// remote sender it may now spend. 0 after `End`.
    ///
    /// Small grants are merged: while the sender still holds at least
    /// `min_input_bytes` (all a frame waits for, and more than any row it may
    /// not send as oversized), new credit is told only once it reaches half
    /// of `min_input_bytes`. A sender reads credit only when it sends, so
    /// this bounds the messages an idle one leaves unread on a connection
    /// shared with other inputs (every message a transport frame).
    ///
    /// # Errors
    /// The receiver is gone.
    pub fn take_credit(&mut self) -> Result<u64> {
        let mut st = lock(&self.port.state);
        if st.receiver_gone {
            return Err(self.receiver_gone());
        }
        let input = st.inputs.entry(self.from).or_default();
        let grant = input.grant();
        let new = grant.saturating_sub(input.advertised);
        let low = input.advertised < self.config.min_input_bytes;
        if new == 0 || (!low && new < self.config.min_input_bytes / 2) {
            return Ok(0);
        }
        input.advertised = grant;
        Ok(u64::try_from(new).unwrap_or(u64::MAX))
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

    /// Enqueues a `Data` frame the remote sender charged `charge` bytes of
    /// the advertised credit, `excess` more for an oversized row, and wakes
    /// the receiver. An oversized row grows the receiver's reservation by
    /// `excess` at once, queued or blocked: its bytes are already on this
    /// host, and waiting for an empty queue would stop the bridge from
    /// reading the connection, which other inputs may share (the remote
    /// sender only sends a row larger than `min_input_bytes` as oversized).
    ///
    /// # Errors
    /// An ordering violation, a charge above the advertised credit
    /// (`INTERNAL_ERROR`), the receiver gone, or a memory error for the
    /// excess.
    pub fn push_data(&mut self, batch: Batch, charge: usize, excess: usize) -> Result<()> {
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
        push_control(&self.port, &self.config, self.from, &self.schema, frame)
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
