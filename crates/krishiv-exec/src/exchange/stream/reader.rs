// SPDX-License-Identifier: Apache-2.0
//! [`StreamExchangeReader`]: the receiving side of a
//! [`PhysNode::StreamExchangeSource`](crate::physical::PhysNode) in one task
//! (0.4 S1, S0 §1.1, §1.2, §2.3). It turns the frames of every input of a
//! [`StreamReceiver`] into the one frame sequence a task sees, through an
//! [`EpochAligner`] over the edge's inputs (barrier alignment, `EpochStart`
//! dedup, watermark merge, one `End`; see [`align`](super::align)): it applies
//! the aligner's block requests to the receiver at once and its unblocks on the
//! next [`recv`](StreamExchangeReader::recv), after the caller's barrier step.

use std::ops::Range;
use std::sync::Arc;

use krishiv_memory::{Clock, Reservation};
use krishiv_types::stream::EdgeId;

use super::align::{AlignmentSpan, EpochAligner, Step};
use super::{StreamChannel, StreamFrame, StreamReceiver};
use crate::error::{Result, internal};

/// The merging reader of one task's inputs (see the module docs).
pub struct StreamExchangeReader {
    rx: Box<dyn StreamReceiver>,
    first: u32,
    aligner: EpochAligner,
}

impl std::fmt::Debug for StreamExchangeReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamExchangeReader")
            .field("first", &self.first)
            .field("aligner", &self.aligner)
            .finish_non_exhaustive()
    }
}

impl StreamExchangeReader {
    /// The reader of task `to` over `inputs` of `edge`; the channel's floors
    /// and shared part are reserved on `memory`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for no input; the channel's error for a receiver it
    /// cannot build.
    pub fn open(
        channel: &dyn StreamChannel,
        edge: EdgeId,
        to: u32,
        inputs: Range<u32>,
        memory: Reservation,
    ) -> Result<Self> {
        if inputs.is_empty() {
            return Err(internal(format!(
                "stream exchange on edge {}: task {to} has no input",
                edge.0
            )));
        }
        let aligner = EpochAligner::new("stream exchange", (inputs.end - inputs.start) as usize)?;
        let first = inputs.start;
        let rx = channel.receiver(edge, to, inputs, memory)?;
        Ok(Self { rx, first, aligner })
    }

    /// Times the alignment of the edge's inputs by `clock` ([`EpochAligner::set_clock`]).
    pub fn set_clock(&mut self, clock: Arc<dyn Clock>) {
        self.aligner.set_clock(clock);
    }

    /// The span of the last aligned barrier, taken ([`EpochAligner::take_alignment`]).
    pub fn take_alignment(&mut self) -> Option<AlignmentSpan> {
        self.aligner.take_alignment()
    }

    /// The next frame of the merged stream; `None` after the `End`.
    ///
    /// # Errors
    /// A protocol violation or the channel's error.
    pub async fn recv(&mut self) -> Result<Option<StreamFrame>> {
        loop {
            if let Some((_, frame)) = self.aligner.pop() {
                return Ok(Some(frame));
            }
            if self.aligner.finished() {
                return Ok(None);
            }
            for slot in self.aligner.release() {
                self.rx.unblock(self.input(slot));
            }
            let Some((input, frame)) = self.rx.recv().await? else {
                return Err(internal(
                    "stream exchange: every input closed before the merged End".to_owned(),
                ));
            };
            let slot = input
                .checked_sub(self.first)
                .map(|i| i as usize)
                .filter(|i| *i < self.aligner.inputs())
                .ok_or_else(|| internal(format!("stream exchange: frame from input {input}")))?;
            if self.aligner.accept(slot, frame)? == Step::Block {
                self.rx.block(input);
            }
        }
    }

    fn input(&self, slot: usize) -> u32 {
        // `slot < inputs`, which came from a `Range<u32>`, so it fits.
        self.first + u32::try_from(slot).unwrap_or(u32::MAX - self.first)
    }
}
