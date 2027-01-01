// SPDX-License-Identifier: Apache-2.0
//! Where a run's checkpoints stand in the log, shared by the coordinator loop, which moves it, and
//! the [`sweep`](super::sweep), which reads the checkpoints down from it by their number.

use std::future::poll_fn;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Poll, Waker};

/// The checkpoints a sweep reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Held {
    /// The slot of the newest durable checkpoint the run was told of.
    pub newest: u64,
    /// The slot of the oldest checkpoint a start may still fall back to. An earlier run may have
    /// removed any entry below it, and this run any that it has moved past.
    pub oldest: u64,
}

#[derive(Debug)]
struct Position {
    held: Option<Held>,
    /// The newest slot the run made an entry in, or may be making one in.
    begun: u64,
    waiting: Vec<Waker>,
}

/// A run's position in the checkpoint log; clones share it.
#[derive(Debug, Clone)]
pub struct LogPosition(Arc<Mutex<Position>>);

impl LogPosition {
    /// The position of a run whose start entry stands in `start_slot`, before its first durable
    /// checkpoint.
    #[must_use]
    pub fn new(start_slot: u64) -> Self {
        Self(Arc::new(Mutex::new(Position {
            held: None,
            begun: start_slot,
            waiting: Vec::new(),
        })))
    }

    fn lock(&self) -> MutexGuard<'_, Position> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// What the run holds; `None` before its first durable checkpoint.
    #[must_use]
    pub fn held(&self) -> Option<Held> {
        self.lock().held
    }

    /// The newest slot the run made an entry in, or may be making one in.
    #[must_use]
    pub fn begun(&self) -> u64 {
        self.lock().begun
    }

    /// The run is about to make the entry in `slot`. Call it before the create.
    pub fn begin(&self, slot: u64) {
        let mut position = self.lock();
        position.begun = position.begun.max(slot);
    }

    /// The checkpoint in `held.newest` is durable. A later one may have been told before it: the
    /// newest slot never goes back. Call it before anything that `held` leaves out
    /// is deleted: a reader that finds an entry gone asks here whether this run removed it.
    pub fn set(&self, held: Held) {
        let mut position = self.lock();
        let newest = position.held.map_or(0, |h| h.newest).max(held.newest);
        position.held = Some(Held { newest, ..held });
        position.begun = position.begun.max(newest);
        for waker in std::mem::take(&mut position.waiting) {
            waker.wake();
        }
    }

    /// Waits until a checkpoint above slot `after` is durable, or no entry is being made; the slot
    /// of the newest durable checkpoint then. It never returns when the run ends in between: drop
    /// it with the run.
    pub async fn settled(&self, after: u64) -> u64 {
        poll_fn(|cx| {
            let mut position = self.lock();
            match position.held {
                Some(held) if held.newest > after || held.newest == position.begun => {
                    Poll::Ready(held.newest)
                }
                _ => {
                    if !position.waiting.iter().any(|w| w.will_wake(cx.waker())) {
                        position.waiting.push(cx.waker().clone());
                    }
                    Poll::Pending
                }
            }
        })
        .await
    }
}

#[cfg(test)]
#[path = "log_position/tests.rs"]
mod tests;
