// SPDX-License-Identifier: Apache-2.0
//! What the receivers and the source of one inbox share in this process: which segments wait to be
//! committed, how far each lane is committed, and whether a receiver stopped.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use krishiv_common::error::KrishivError;

/// A segment as far as it is known.
#[derive(Debug, Clone, Copy)]
struct Known {
    bytes: u64,
    /// `None` until this process wrote or read the segment.
    rows: Option<u64>,
}

#[derive(Debug, Default)]
struct Lane {
    /// Segments below it are not needed again: the offset of the last commit of this run. With
    /// `onCorruptCheckpoint = previous` it is one manifest behind `read`.
    committed: u64,
    /// Where the next epoch starts: segments below it do not wait to be read.
    read: u64,
    /// The segments from `committed` on. Segments never change, so an entry stays true.
    segments: BTreeMap<u64, Known>,
}

#[derive(Debug, Default)]
struct State {
    lanes: BTreeMap<u32, Lane>,
    failure: Option<KrishivError>,
}

/// The shared state of one source's inbox.
#[derive(Debug, Default)]
pub(super) struct InboxState(Mutex<State>);

impl InboxState {
    // Every update is a single insert or assignment, so the state is whole after a panic.
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Records a durable segment.
    pub(super) fn saw(&self, lane: u32, seq: u64, bytes: u64, rows: Option<u64>) {
        let mut state = self.state();
        let lane = state.lanes.entry(lane).or_default();
        if seq < lane.committed {
            return;
        }
        let known = lane.segments.entry(seq).or_insert(Known { bytes, rows });
        known.rows = known.rows.or(rows);
    }

    /// The segment's row count, if known.
    pub(super) fn rows(&self, lane: u32, seq: u64) -> Option<u64> {
        self.state().lanes.get(&lane)?.segments.get(&seq)?.rows
    }

    /// Records where the lane's next epoch starts.
    pub(super) fn read(&self, lane: u32, offset: u64) {
        let mut state = self.state();
        let lane = state.lanes.entry(lane).or_default();
        lane.read = lane.read.max(offset);
    }

    /// Records the offset below which no retained manifest needs the lane's segments.
    pub(super) fn commit(&self, lane: u32, offset: u64) {
        let mut state = self.state();
        let lane = state.lanes.entry(lane).or_default();
        if offset > lane.committed {
            lane.committed = offset;
            lane.segments = lane.segments.split_off(&offset);
        }
    }

    /// The offset of the lane's last commit in this run; 0 before the first one.
    pub(super) fn committed(&self, lane: u32) -> u64 {
        self.state().lanes.get(&lane).map_or(0, |l| l.committed)
    }

    /// The bytes of all segments that wait to be read. Those that were read and are only kept for
    /// an older manifest do not count: they go with the next epoch, and a full backlog that held
    /// the receivers back would keep that epoch from coming. A segment known to hold no rows does
    /// not count either: the fence a lane starts with would fill a small limit on its own.
    pub(super) fn backlog(&self) -> u64 {
        let state = self.state();
        let lanes = state.lanes.values();
        let segments = lanes.flat_map(|l| l.segments.range(l.read.max(l.committed)..));
        let holding = segments.filter(|(_, s)| s.rows != Some(0));
        holding.map(|(_, s)| s.bytes).sum()
    }

    /// Records why a receiver stopped; the first reason stays.
    pub(super) fn fail(&self, error: KrishivError) {
        self.state().failure.get_or_insert(error);
    }

    /// The error of a receiver that stopped, if one did.
    pub(super) fn check(&self) -> Result<(), KrishivError> {
        self.state().failure.clone().map_or(Ok(()), Err)
    }
}
