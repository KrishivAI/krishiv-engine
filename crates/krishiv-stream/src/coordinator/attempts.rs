// SPDX-License-Identifier: Apache-2.0
//! R17 (S0 §2.7): how many attempts an epoch gets before the query fails, pure.
//!
//! [`Attempts`] counts the attempts since the newest `Durable` manifest; the first run counts,
//! as with `spark.task.maxFailures`. After a failed attempt the driver settles the generation,
//! lists the manifests (S0 §5.4 step 3) and asks [`Attempts::after_failure`] with the newest one
//! it found: a newer manifest than the last one seen resets the count, so the failed attempt is
//! the first since it. A deterministic failure, or one the loop marked not retryable (a
//! `foreachBatch` call still running past its grace, [`super::run::EpochBatchedLoop::retryable`]),
//! is never retried. A taken epoch record, cut, commit marker or source-log name is retryable while this run is the
//! newest start ([`crate::recovery::WriterClaim::name_taken`]); any other taken name is final.
//! Otherwise the query retries while the count stays within
//! `krishiv.stream.maxEpochAttempts`. A failure inside the restore steps does not count: the
//! driver does not ask.

use krishiv_types::stream::EpochId;

/// How a failed attempt may be retried (S0 §2.7's attempt-outcome rule).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureKind {
    /// A lost task, a lost worker or another non-deterministic error: retried within the limit.
    Retryable,
    /// A deterministic failure (S0 §2.7): retrying would fail the same way.
    Deterministic,
    /// A cancelled `foreachBatch` call did not return within twice `cancelGracePeriod`.
    CallStillRunning,
}

/// What the driver does after a failed attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retry {
    /// Restore in place: attempt number `attempt` (counted since the newest durable manifest).
    Again {
        /// The new attempt's number, 2 or more.
        attempt: u32,
    },
    /// The query fails with the attempt's primary failure.
    Fail(FailReason),
}

/// Why the query is not retried.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailReason {
    /// The failure is deterministic.
    Deterministic,
    /// A `foreachBatch` call is still running after its grace.
    CallStillRunning,
    /// `attempts` attempts since the newest durable manifest reached `maxEpochAttempts`.
    Exhausted {
        /// The attempts made.
        attempts: u32,
    },
}

/// The attempt count of a run (R17); see the module docs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attempts {
    max: u32,
    attempt: u32,
    /// The newest durable manifest the count started from; `None` before any.
    since: Option<EpochId>,
}

impl Attempts {
    /// A run's first attempt, with `max` from `krishiv.stream.maxEpochAttempts` (at least 1)
    /// and `durable` the newest durable manifest it starts from.
    #[must_use]
    pub fn new(max: u32, durable: Option<EpochId>) -> Self {
        Self {
            max: max.max(1),
            attempt: 1,
            since: durable,
        }
    }

    /// The running attempt's number since the newest durable manifest, from 1.
    #[must_use]
    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    /// Decides after a failed attempt of `kind`, with `durable` the newest durable manifest
    /// the settled listing found. On [`Retry::Again`] the count moved to the retry.
    pub fn after_failure(&mut self, kind: FailureKind, durable: Option<EpochId>) -> Retry {
        if durable > self.since {
            self.since = durable;
            self.attempt = 1;
        }
        match kind {
            FailureKind::Deterministic => Retry::Fail(FailReason::Deterministic),
            FailureKind::CallStillRunning => Retry::Fail(FailReason::CallStillRunning),
            FailureKind::Retryable if self.attempt >= self.max => {
                Retry::Fail(FailReason::Exhausted {
                    attempts: self.attempt,
                })
            }
            FailureKind::Retryable => {
                self.attempt += 1;
                Retry::Again {
                    attempt: self.attempt,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
