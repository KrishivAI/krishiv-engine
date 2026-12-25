// SPDX-License-Identifier: Apache-2.0
//! Where each table of a slot stands: copying or streaming, up to which position, and how far behind the server.
//!
//! The numbers come from the slot's record and from what the tables reported since the process started. Rows are
//! counted where they are read ([`TableCopy::rows_read`](super::copy::TableCopy::rows_read)). What the slot holds back
//! on the server is per slot, not per table: [`SlotStatus`](super::server::SlotStatus).

use super::Lsn;
use super::slot::{Slot, TableState};
use crate::progress::{self, Lag};

/// What a table does now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// Its first copy is being made, or waits to be made again. The target may have none of it.
    Copying {
        /// The position of the copy's snapshot, once it is taken.
        point: Option<Lsn>,
    },
    /// It follows the log.
    Streaming,
    /// It stopped on an error, and the slot keeps the log for it.
    Stopped,
    /// It left the slot, which keeps nothing for it.
    Detached,
}

/// One table's state at one moment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableProgress {
    /// The table's name in the slot's record.
    pub table: String,
    /// What it does.
    pub phase: Phase,
    /// Its changes up to here are durable in the target. After a restart this is a lower bound until the table's
    /// first commit. `None` while it is copied, since a copy counts only as a whole, and once it is detached.
    pub position: Option<Lsn>,
    /// How much log the server wrote after `position`, of all tables and databases: a table without changes of its
    /// own is behind too, until its next commit.
    pub lag_bytes: Option<u64>,
}

impl TableProgress {
    /// The phase and the lag as every kind of stream tells them ([`Progress`](crate::progress::Progress)); `None` for
    /// a table that left, whose stream is no more.
    #[must_use]
    pub fn stream(&self) -> Option<(progress::Phase, Option<Lag>)> {
        let phase = match self.phase {
            // One commit has the whole copy, and the table streams from then on.
            Phase::Copying { .. } => progress::Phase::Snapshot { done: 0, of: 1 },
            Phase::Streaming => progress::Phase::Streaming,
            Phase::Stopped => progress::Phase::Stopped,
            Phase::Detached => return None,
        };
        Some((phase, self.lag_bytes.map(Lag::Bytes)))
    }
}

/// Every table in the record of `slot`, by name. `flushed` is the server's position now
/// ([`Identity::flushed`](super::server::Identity::flushed)).
pub(super) fn tables(slot: &Slot, flushed: Lsn) -> Vec<TableProgress> {
    let progress = |(table, state): (&String, &TableState)| {
        let phase = match *state {
            TableState::Joining { start, .. } => Phase::Copying { point: start },
            TableState::Attached { .. } => Phase::Streaming,
            TableState::Stopped { .. } => Phase::Stopped,
            TableState::Detached => Phase::Detached,
        };
        let position = slot.position(table);
        TableProgress {
            table: table.clone(),
            phase,
            position,
            lag_bytes: position.map(|p| flushed.0.saturating_sub(p.0)),
        }
    };
    slot.record().tables.iter().map(progress).collect()
}

#[cfg(test)]
#[path = "progress_tests.rs"]
mod tests;
