// SPDX-License-Identifier: Apache-2.0
//! [`TaskAligner`]: the input of a task with several edges (S2 R4, design
//! `0.4-S2-epoch-coordinator` §3 item 1). One [`EpochAligner`] over the task's edges, each an
//! already merged [`FrameInput`] (an edge's `StreamExchangeReader`): an edge that delivered
//! `Barrier(e)` is not read again until every edge that has not ended delivered it and the task
//! asked for its next frame (after its barrier step); then one `Barrier(e)` and one
//! `EpochStart(e+1)` reach the task. Watermarks merge across edges by R5, never across a barrier.
//! A task with one edge reads that edge directly; this type is for two or more.
//!
//! The edges are read concurrently: every edge not blocked is polled, the first frame wins and
//! the other reads are dropped, so an edge's `next` must be cancel-safe (the exchange reader's
//! is: it changes its state only after its await returns). The edges are polled starting one
//! past the edge that delivered last, so a busy edge does not starve the others.

use std::sync::Arc;

use futures::future::{BoxFuture, select_all};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::exchange::stream::{AlignmentSpan, EpochAligner, Step, StreamFrame};
use krishiv_memory::Clock;

use super::run::FrameInput;

/// The aligned input of a task over several edges (see the module docs).
pub struct TaskAligner {
    edges: Vec<Box<dyn FrameInput>>,
    aligner: EpochAligner,
    /// The edge after the one that delivered last: where the next poll round starts.
    next_first: usize,
}

impl std::fmt::Debug for TaskAligner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskAligner")
            .field("edges", &self.edges.len())
            .field("aligner", &self.aligner)
            .finish_non_exhaustive()
    }
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

impl TaskAligner {
    /// The aligner over `edges`, in the task's edge order: a frame's input index is its edge's
    /// position here.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for no edge.
    pub fn new(edges: Vec<Box<dyn FrameInput>>) -> Result<Self, KrishivError> {
        let aligner = EpochAligner::new("task aligner", edges.len())?;
        Ok(Self {
            edges,
            aligner,
            next_first: 0,
        })
    }

    /// The edges, in input order (for a test or a task that ends).
    pub fn into_edges(self) -> Vec<Box<dyn FrameInput>> {
        self.edges
    }

    async fn next_frame(&mut self) -> Result<Option<(usize, StreamFrame)>, KrishivError> {
        loop {
            if let Some(next) = self.aligner.pop() {
                return Ok(Some(next));
            }
            if self.aligner.finished() {
                return Ok(None);
            }
            // The task ran its barrier step since the barrier went out: the edges read again.
            self.aligner.release();
            let count = self.edges.len();
            let first = self.next_first % count;
            let aligner = &self.aligner;
            let (tail, head) = self.edges.split_at_mut(first);
            let reads: Vec<_> = head
                .iter_mut()
                .zip(first..)
                .chain(tail.iter_mut().zip(0..))
                .filter(|(_, edge)| !aligner.is_blocked(*edge) && !aligner.has_ended(*edge))
                .map(|(input, edge)| {
                    let read: BoxFuture<'_, _> =
                        Box::pin(async move { (edge, input.next().await) });
                    read
                })
                .collect();
            if reads.is_empty() {
                return Err(internal(
                    "task aligner: every edge is blocked or ended, and nothing is aligned"
                        .to_owned(),
                ));
            }
            let ((edge, read), _, _) = select_all(reads).await;
            self.next_first = edge + 1;
            let Some((_, frame)) = read? else {
                return Err(internal(format!(
                    "task aligner: edge {edge} finished before its End"
                )));
            };
            // An edge's own block needs no request: it is not polled while blocked.
            let _: Step = self.aligner.accept(edge, frame)?;
        }
    }
}

impl FrameInput for TaskAligner {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<(usize, StreamFrame)>, KrishivError>> {
        Box::pin(self.next_frame())
    }

    fn set_clock(&mut self, clock: &Arc<dyn Clock>) {
        self.aligner.set_clock(Arc::clone(clock));
        for edge in &mut self.edges {
            edge.set_clock(clock);
        }
    }

    /// From the first barrier that reached any edge: an edge aligns its own inputs before its
    /// barrier counts here, so the parts are one span, not a sum.
    fn take_alignment(&mut self) -> Option<AlignmentSpan> {
        // Every edge's is taken, so none is left for a later barrier.
        let first = self
            .edges
            .iter_mut()
            .filter_map(|edge| edge.take_alignment())
            .map(|span| span.start)
            .min();
        let own = self.aligner.take_alignment()?;
        Some(AlignmentSpan {
            start: first.map_or(own.start, |start| start.min(own.start)),
            end: own.end,
        })
    }
}

#[cfg(test)]
#[path = "align_tests.rs"]
mod tests;
