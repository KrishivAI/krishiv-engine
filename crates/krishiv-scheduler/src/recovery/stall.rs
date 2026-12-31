// SPDX-License-Identifier: Apache-2.0
//! [`StallWatch`]: the worker's own watch over its attempts. A hang gives no
//! error, so this turns it into one.

use std::collections::BTreeMap;

use super::{Attempt, Millis};

/// What an attempt does right now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Doing {
    /// It computes, or should.
    Work,
    /// It waits for input, credit, memory or a store request that is still in
    /// its own time limit. What it waits for is watched where that runs.
    Wait,
    /// It is in a call of a UDF, which may be slow.
    Udf,
}

#[derive(Debug, Clone, Copy)]
struct Watched {
    steps: u64,
    /// The time without a step that counts, up to `seen`.
    idle: Millis,
    seen: Millis,
    doing: Doing,
}

/// Finds the attempts that no longer move.
#[derive(Debug, Clone)]
pub struct StallWatch {
    timeout: Millis,
    attempts: BTreeMap<Attempt, Watched>,
}

impl StallWatch {
    /// A watch that allows `timeout` without a step.
    #[must_use]
    pub const fn new(timeout: Millis) -> Self {
        Self {
            timeout,
            attempts: BTreeMap::new(),
        }
    }

    /// Looks at an attempt. `steps` counts its progress: rows, bytes fetched,
    /// spilled or written, and the steps of its blocking operators. Returns
    /// whether it has stalled.
    pub fn look(&mut self, attempt: Attempt, steps: u64, doing: Doing, now: Millis) -> bool {
        let watched = self.attempts.entry(attempt).or_insert(Watched {
            steps,
            idle: 0,
            seen: now,
            doing,
        });
        if watched.steps != steps {
            watched.steps = steps;
            watched.idle = 0;
        } else if watched.doing == Doing::Work && doing == Doing::Work {
            // Time counts only if it worked at both ends of it.
            watched.idle += now.saturating_sub(watched.seen);
        }
        watched.seen = now;
        watched.doing = doing;
        watched.idle >= self.timeout
    }

    /// Forgets an attempt that has ended.
    pub fn ended(&mut self, attempt: Attempt) {
        self.attempts.remove(&attempt);
    }
}
