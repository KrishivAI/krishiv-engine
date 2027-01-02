// SPDX-License-Identifier: Apache-2.0
//! The barrier ack (S0 §2.2): the only path source positions, event-time stats, watermarks, state
//! snapshots and prepared txns take from a task to the coordinator.

use krishiv_exec::exchange::stream::InputState;
use krishiv_state::StateSnapshot;
use krishiv_types::stream::{EpochId, SourceOffset, SourceSplit, TaskId, WatermarkId};

use crate::data_loss::SourceGap;
use crate::key_load::KeyLoad;
use crate::propagate::StatefulOpId;
use crate::sink::PreparedTxn;
use crate::source::ReadUnit;

/// What a task sends the coordinator after it forwarded `Barrier(epoch)`.
#[derive(Debug, Clone, PartialEq)]
pub struct BarrierAck {
    /// The epoch the barrier ended.
    pub epoch: EpochId,
    /// The sender's generation; the coordinator drops acks of another one (S0 §5.1).
    pub generation: u32,
    /// The sender.
    pub task: TaskId,
    /// Source tasks: per read unit, the position at `Barrier(epoch)`.
    pub source_positions: Vec<(SourceSplit, ReadUnit, SourceOffset)>,
    /// Assigner tasks: the event-time stats of the epoch's rows per watermark.
    pub event_time: Vec<(WatermarkId, EventTimeStats)>,
    /// Assigner tasks: each hosted assigner's value, microseconds, and its state (the
    /// continuous profile leaves `Idle` assigners out of the min, S2 R6).
    pub watermarks: Vec<(WatermarkId, i64, InputState)>,
    /// Assigner tasks: per-split values (a restore seeds them).
    pub split_watermarks: Vec<(SourceSplit, i64, InputState)>,
    /// Stateful tasks at checkpoint barriers: the snapshots of `commit_epoch`.
    pub state: Vec<StateSnapshot>,
    /// Sink tasks at checkpoint barriers (row-scoped sinks at every barrier).
    pub prepared: Vec<PreparedTxn>,
    /// Source tasks: splits that reached their end in the epoch (into the manifest's `ended_splits`).
    pub ended_splits: Vec<SourceSplit>,
    /// Source tasks, continuous: splits found mid-epoch; the coordinator assigns them from a later record (S2 R2).
    pub new_splits: Vec<SourceSplit>,
    /// Rows the task read in the epoch (`StreamingQueryProgress`).
    pub rows_in: u64,
    /// Rows the task wrote in the epoch.
    pub rows_out: u64,
    /// Stateful tasks: per operator, the late rows dropped in the epoch (Spark's
    /// `numRowsDroppedByWatermark`; folded by [`LateRowsTally`](crate::LateRowsTally)).
    pub late_rows: Vec<(StatefulOpId, u64)>,
    /// Stateful tasks: the hot and wide keys of the epoch, per operator.
    pub key_load: Vec<KeyLoad>,
    /// Assigner tasks: per watermark, the rows of the epoch dated too far ahead
    /// ([`EventTimeGuard`](crate::EventTimeGuard)).
    pub future_rows: Vec<(WatermarkId, u64)>,
    /// Records the task left out in the epoch (`onBadRecord=skip|dead_letter`).
    pub bad_records: u64,
    /// Source tasks: gaps the readers found in the epoch, with `failOnDataLoss` off
    /// ([`DataLossGuard`](crate::DataLossGuard)).
    pub source_gaps: Vec<SourceGap>,
    /// Source tasks: per read unit, how many requests its reader has sent
    /// ([`SplitReader::requests`](crate::SplitReader::requests)); none of a reader that does not
    /// count them.
    pub source_requests: Vec<(SourceSplit, u64)>,
}

/// Max, min, average and count of the event times an assigner saw (Spark's `EventTimeStats`,
/// in microseconds). Empty stats have `count == 0`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct EventTimeStats {
    /// The largest event time.
    pub max_us: i64,
    /// The smallest event time.
    pub min_us: i64,
    /// The mean event time.
    pub avg_us: f64,
    /// How many event times.
    pub count: u64,
}

impl Default for EventTimeStats {
    fn default() -> Self {
        Self::EMPTY
    }
}

impl EventTimeStats {
    /// No event time seen (Spark's `EventTimeStats.zero`).
    pub const EMPTY: Self = Self {
        max_us: i64::MIN,
        min_us: i64::MAX,
        avg_us: 0.0,
        count: 0,
    };

    /// Adds one event time.
    pub fn add(&mut self, event_us: i64) {
        self.merge(&Self {
            max_us: event_us,
            min_us: event_us,
            #[expect(
                clippy::cast_precision_loss,
                reason = "Spark keeps the mean as a double"
            )]
            avg_us: event_us as f64,
            count: 1,
        });
    }

    /// Merges `other` into `self` (Spark's `EventTimeStats.merge`: a count-weighted mean).
    pub fn merge(&mut self, other: &Self) {
        if other.count == 0 {
            return;
        }
        if self.count == 0 {
            *self = *other;
            return;
        }
        self.max_us = self.max_us.max(other.max_us);
        self.min_us = self.min_us.min(other.min_us);
        self.count = self.count.saturating_add(other.count);
        #[expect(
            clippy::cast_precision_loss,
            reason = "Spark keeps the mean as a double"
        )]
        let weight = other.count as f64 / self.count as f64;
        self.avg_us += (other.avg_us - self.avg_us) * weight;
    }
}

/// What the crate root re-exports from this module.
pub(crate) mod exports {
    pub use super::{BarrierAck, EventTimeStats};
}

#[cfg(test)]
mod tests {
    use super::EventTimeStats;

    #[test]
    fn event_time_stats_merge_like_spark() {
        let mut a = EventTimeStats::EMPTY;
        a.add(10);
        a.add(30);
        let mut b = EventTimeStats::EMPTY;
        b.add(-50);
        b.merge(&EventTimeStats::EMPTY);
        a.merge(&b);
        assert_eq!((a.max_us, a.min_us, a.count), (30, -50, 3));
        assert!((a.avg_us - (-10.0 / 3.0)).abs() < 1e-9);
        let mut e = EventTimeStats::default();
        e.merge(&a);
        assert_eq!(e, a);
    }
}
