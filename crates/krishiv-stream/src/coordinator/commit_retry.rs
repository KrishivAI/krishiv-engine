// SPDX-License-Identifier: Apache-2.0

//! The sinks' commit of one group, repeated after a failure (`krishiv.stream.sinkCommitRetryTimeout`).
//!
//! The group's manifest is durable before the commit starts, and a sink's commit is idempotent
//! ([`super::io::CheckpointWriter::commit`]), so a store that is away for some seconds need not end
//! the query. Attempts follow each other after a wait that doubles from [`FIRST_WAIT`] to
//! [`MAX_WAIT`]. No attempt starts once the limit, counted from the first failure, has passed: the
//! last failure is returned then, also in the middle of a wait. An attempt in flight at the limit
//! is not cut short, and its success counts.
//!
//! Every error is repeated, also `INTERNAL_ERROR`, because a sink may wrap a store's failure in
//! it: a failure that cannot go away ends the query only at the limit. The exception is that
//! another writer took over the query or its sink ([`is_final`], also as a cause), which is
//! returned at once.

use std::future::poll_fn;
use std::task::{Context, Poll};
use std::time::Duration;

use futures::future::BoxFuture;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_types::stream::EpochId;

use super::io::CoordinatorIo;

/// The wait after the first failure.
const FIRST_WAIT: Duration = Duration::from_millis(100);

/// The longest wait between two attempts.
const MAX_WAIT: Duration = Duration::from_secs(10);

enum Phase<'a> {
    /// A commit is in flight.
    Call(BoxFuture<'a, Result<(), KrishivError>>),
    /// The wait before the next attempt, and the failure it follows.
    Wait(BoxFuture<'a, ()>, KrishivError),
    /// The outcome was returned.
    Done,
}

/// One group's commit with its repeats.
pub(super) struct GroupCommit<'a> {
    io: &'a dyn CoordinatorIo,
    epoch: EpochId,
    limit: Duration,
    /// Runs from the first failure.
    deadline: Option<BoxFuture<'a, ()>>,
    wait: Duration,
    phase: Phase<'a>,
}

impl<'a> GroupCommit<'a> {
    /// Commits the group that ends at `epoch`; `limit` zero makes one attempt.
    pub(super) fn new(io: &'a dyn CoordinatorIo, epoch: EpochId, limit: Duration) -> Self {
        Self {
            io,
            epoch,
            limit,
            deadline: None,
            wait: FIRST_WAIT,
            phase: Phase::Call(io.writer().commit(epoch)),
        }
    }

    pub(super) fn epoch(&self) -> EpochId {
        self.epoch
    }

    /// The group's outcome. Cancel safe; pending for ever once the outcome was returned.
    pub(super) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), KrishivError>> {
        loop {
            match &mut self.phase {
                Phase::Call(call) => {
                    let Poll::Ready(outcome) = call.as_mut().poll(cx) else {
                        return Poll::Pending;
                    };
                    self.phase = match outcome {
                        Err(e) if self.may_repeat(&e, cx) => {
                            let wait = self.wait;
                            self.wait = wait.saturating_mul(2).min(MAX_WAIT);
                            Phase::Wait(self.io.sleep(wait), e)
                        }
                        outcome => {
                            self.phase = Phase::Done;
                            return Poll::Ready(outcome);
                        }
                    };
                }
                Phase::Wait(wait, _) => {
                    let waited = wait.as_mut().poll(cx).is_ready();
                    if self.past_limit(cx) {
                        if let Phase::Wait(_, last) =
                            std::mem::replace(&mut self.phase, Phase::Done)
                        {
                            return Poll::Ready(Err(last));
                        }
                    } else if waited {
                        self.phase = Phase::Call(self.io.writer().commit(self.epoch));
                    } else {
                        return Poll::Pending;
                    }
                }
                Phase::Done => return Poll::Pending,
            }
        }
    }

    /// Ends the commit early: a call in flight is not cut short (R12), its outcome no longer
    /// counts; no further attempt is made.
    pub(super) async fn finish(self) {
        if let Phase::Call(call) = self.phase {
            let _dropped_outcome = call.await;
        }
    }

    /// [`GroupCommit::poll`] as a future.
    pub(super) async fn outcome(&mut self) -> Result<(), KrishivError> {
        poll_fn(|cx| self.poll(cx)).await
    }

    fn may_repeat(&mut self, error: &KrishivError, cx: &mut Context<'_>) -> bool {
        !self.limit.is_zero() && !is_final(error) && !self.past_limit(cx)
    }

    /// Whether the limit has passed; the first call, at the first failure, starts it. Not called
    /// again once it returned true.
    fn past_limit(&mut self, cx: &mut Context<'_>) -> bool {
        let (io, limit) = (self.io, self.limit);
        let deadline = self.deadline.get_or_insert_with(|| io.sleep(limit));
        deadline.as_mut().poll(cx).is_ready()
    }
}

/// Whether another writer owns the query, or its sink's table, now: no attempt of this one may
/// follow. The causes count too: a sink that lost the answer to a commit reports that, and names
/// the writer it then found as the cause.
fn is_final(error: &KrishivError) -> bool {
    std::iter::once(error).chain(error.causes()).any(|error| {
        matches!(
            error.error_class(),
            ErrorClass::ConcurrentStreamLogUpdate
                | ErrorClass::KrishivSinkWriterConflict
                | ErrorClass::KrishivStreamWriterFencedLowerToken
                | ErrorClass::KrishivStreamWriterFencedReplaced
                | ErrorClass::KrishivStreamWriterFencedSealed
                | ErrorClass::KrishivStreamWriterFencedTokenRequired
        )
    })
}
