// SPDX-License-Identifier: Apache-2.0
//! What makes a run of the SlateDB backend repeat (feature `test-slatedb`; krishiv-sim): the clock and the random seed
//! every SlateDB object of the backend gets.
//!
//! SlateDB's own clock starts at the machine's time. [`Simulation`]'s starts where the test says and moves with
//! tokio's time, so under a paused tokio runtime nothing in SlateDB depends on when or how fast the test runs.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use slatedb_common::clock::{SystemClock, SystemClockTicker};
use tokio::time::Instant;

/// The clock and seed of a simulated backend.
#[derive(Clone)]
pub(super) struct Simulation {
    pub(super) clock: Arc<dyn SystemClock>,
    pub(super) seed: u64,
}

impl Simulation {
    /// A clock that reads `start` after the Unix epoch now, and `seed`.
    pub(super) fn new(seed: u64, start: Duration) -> Self {
        let clock = SimClock {
            start: DateTime::UNIX_EPOCH + start,
            origin: Instant::now(),
        };
        Self {
            clock: Arc::new(clock),
            seed,
        }
    }
}

/// A fixed start plus the tokio time since then.
#[derive(Debug)]
struct SimClock {
    start: DateTime<Utc>,
    origin: Instant,
}

impl SystemClock for SimClock {
    fn now(&self) -> DateTime<Utc> {
        self.start + self.origin.elapsed()
    }

    fn sleep<'a>(&'a self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(tokio::time::sleep(duration))
    }

    fn ticker<'a>(&'a self, duration: Duration) -> SystemClockTicker<'a> {
        SystemClockTicker::new(self, duration)
    }
}
