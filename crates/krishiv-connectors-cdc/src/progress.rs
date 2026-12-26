// SPDX-License-Identifier: Apache-2.0
//! What a stream tells about itself while it runs: its phase, its last commit, its rows and how far behind it is.
//!
//! These events are a view of the stream, not its state: one that is lost changes nothing, and a start reads the
//! position from the target ([`position::start`](crate::position::start)), never from an event. So [`Progress`] may
//! hold them back to one in [`INTERVAL`]. The events that somebody acts on are not here: a table that leaves a
//! PostgreSQL pipeline is told by [`LeaveEvent`](crate::postgres::leave::LeaveEvent), each time.

use std::time::Duration;

use tokio::time::Instant;

use crate::position::Found;

/// The shortest time between two events of one stream.
pub const INTERVAL: Duration = Duration::from_secs(10);

/// What a stream does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// It copies the rows that were there before it began.
    Snapshot {
        /// The parts of the copy that are durable in the target.
        done: u32,
        /// The parts there are. A PostgreSQL table is copied as one.
        of: u32,
    },
    /// It follows the changes.
    Streaming,
    /// It stopped on an error.
    Stopped,
}

/// Rows, by what became of them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Rows {
    /// Rows committed to the target. The two counts below are not part of it.
    pub written: u64,
    /// Rows committed with a value put aside because it did not fit its column.
    pub rescued: u64,
    /// Rows put aside whole.
    pub quarantined: u64,
}

impl Rows {
    fn add(&mut self, more: Self) {
        self.written = self.written.saturating_add(more.written);
        self.rescued = self.rescued.saturating_add(more.rescued);
        self.quarantined = self.quarantined.saturating_add(more.quarantined);
    }
}

/// How far a stream is behind its source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lag {
    /// Bytes of a database's log.
    Bytes(u64),
    /// Records of a log such as Kafka's.
    Records(u64),
}

/// One event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamProgress {
    /// The id of the stream.
    pub stream: String,
    /// What it does.
    pub phase: Phase,
    /// Its last commit in the target and the position in it; `None` before the first.
    pub committed: Option<Found>,
    /// The rows since this run of the stream began.
    pub rows: Rows,
    /// How far behind it is, where that is known.
    pub lag: Option<Lag>,
}

/// Collects what one stream does and gives an event when one is due.
#[derive(Debug)]
pub struct Progress {
    now: StreamProgress,
    sent: Option<Instant>,
}

impl Progress {
    /// A stream that begins in `phase`, from the position its start found.
    #[must_use]
    pub fn new(stream: String, phase: Phase, committed: Option<Found>) -> Self {
        let now = StreamProgress {
            stream,
            phase,
            committed,
            rows: Rows::default(),
            lag: None,
        };
        Self { now, sent: None }
    }

    /// The stream does something else now.
    pub fn phase(&mut self, phase: Phase) {
        self.now.phase = phase;
    }

    /// How far behind the stream is now; `None` when it cannot be told.
    pub fn lag(&mut self, lag: Option<Lag>) {
        self.now.lag = lag;
    }

    /// A commit is durable in the target. Told twice in a row, as after a retry that found its own commit, it counts
    /// once.
    pub fn committed(&mut self, commit: Found, rows: Rows) {
        if self.now.committed.as_ref().map(|c| &c.commit) == Some(&commit.commit) {
            return;
        }
        self.now.rows.add(rows);
        self.now.committed = Some(commit);
    }

    /// The event to send now, or `None` while the last one is younger than [`INTERVAL`]. A stream without changes is
    /// told too, so silence means that it does not run.
    pub fn due(&mut self) -> Option<StreamProgress> {
        if self.sent.is_some_and(|sent| sent.elapsed() < INTERVAL) {
            return None;
        }
        self.sent = Some(Instant::now());
        Some(self.now.clone())
    }

    /// The last event of a run, whenever the one before was.
    #[must_use]
    pub fn finish(self) -> StreamProgress {
        self.now
    }
}

#[cfg(test)]
#[path = "progress_tests.rs"]
mod tests;
