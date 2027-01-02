// SPDX-License-Identifier: Apache-2.0

//! The sinks' commit of one group, repeated after a failure (`krishiv.stream.sinkCommitRetryTimeout`).
//!
//! The group's manifest is durable before the commit starts, and a sink's commit is idempotent
//! ([`super::io::CheckpointWriter::commit`]), so a store that is away for some seconds need not end
//! the query. Attempts follow each other after a wait that doubles from [`FIRST_WAIT`] to
//! [`MAX_WAIT`]; the first failure after the limit, counted from the first failure, is returned.
//!
//! Every error is repeated, also `INTERNAL_ERROR`, because a sink may wrap a store's failure in
//! it: a failure that cannot go away ends the query only at the limit. The exceptions are
//! that another writer took over the query or its target and that the target lost or changed the
//! query's commit mark ([`is_final`]), which are returned at once.

use std::future::poll_fn;
use std::task::{Context, Poll};
use std::time::Duration;

use futures::FutureExt as _;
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
    /// The wait before the next attempt.
    Wait(BoxFuture<'a, ()>),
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
                        Err(e) if self.may_repeat(&e) => {
                            let wait = self.wait;
                            self.wait = wait.saturating_mul(2).min(MAX_WAIT);
                            Phase::Wait(self.io.sleep(wait))
                        }
                        outcome => {
                            self.phase = Phase::Done;
                            return Poll::Ready(outcome);
                        }
                    };
                }
                Phase::Wait(wait) => {
                    if wait.as_mut().poll(cx).is_pending() {
                        return Poll::Pending;
                    }
                    self.phase = Phase::Call(self.io.writer().commit(self.epoch));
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

    fn may_repeat(&mut self, error: &KrishivError) -> bool {
        if self.limit.is_zero() || is_final(error) {
            return false;
        }
        let (io, limit) = (self.io, self.limit);
        let deadline = self.deadline.get_or_insert_with(|| io.sleep(limit));
        deadline.as_mut().now_or_never().is_none()
    }
}

/// Whether another writer owns the query or its target now, or the target no longer has the query's commit mark:
/// no attempt of this run may follow.
fn is_final(error: &KrishivError) -> bool {
    matches!(
        error.error_class(),
        ErrorClass::ConcurrentStreamLogUpdate
            | ErrorClass::KrishivSinkWriterConflict
            | ErrorClass::KrishivSinkWriterFencedLowerToken
            | ErrorClass::KrishivSinkWriterFencedReplaced
            | ErrorClass::KrishivSinkWriterFencedTokenRequired
            | ErrorClass::KrishivStreamCommitMarkLost
            | ErrorClass::KrishivStreamCommitMarkReplaced
            | ErrorClass::KrishivStreamSinkChanged
            | ErrorClass::KrishivStreamWriterFencedLowerToken
            | ErrorClass::KrishivStreamWriterFencedReplaced
            | ErrorClass::KrishivStreamWriterFencedSealed
            | ErrorClass::KrishivStreamWriterFencedTokenRequired
    )
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::{
        InternalError, KrishivSinkWriterConflict, KrishivSinkWriterFencedReplaced,
        KrishivStreamCommitMarkLost, KrishivStreamSinkChanged,
    };

    use super::*;

    #[test]
    fn a_target_that_another_writer_or_sink_has_is_not_tried_again() {
        let text = || "x".to_owned();
        let errors: [KrishivError; 4] = [
            KrishivSinkWriterConflict {
                table: text(),
                sink: text(),
                stored: text(),
                writer: text(),
            }
            .into(),
            KrishivSinkWriterFencedReplaced {
                table: text(),
                sink: text(),
                scope: text(),
                generation: text(),
                max_generation: text(),
            }
            .into(),
            KrishivStreamCommitMarkLost {
                table: text(),
                query: text(),
                sink: text(),
                group: text(),
                stored: text(),
                expected: text(),
            }
            .into(),
            KrishivStreamSinkChanged {
                epoch: text(),
                staged: text(),
                now: text(),
            }
            .into(),
        ];
        for error in &errors {
            assert!(is_final(error), "{error}");
        }
        let away = InternalError { message: text() };
        assert!(!is_final(&away.into()));
    }
}
