// SPDX-License-Identifier: Apache-2.0

//! What the coordinator knows about an epoch beside its acks: the late and future rows so far
//! and the time through which the sources are in the query's output.

use std::collections::BTreeMap;

use krishiv_types::stream::{SourceSplit, WatermarkId};

use super::io::Offsets;
use crate::data_loss::SourceLoss;
use crate::key_load::KeyLoad;
use crate::propagate::StatefulOpId;

/// Facts of one aligned epoch, for its manifest
/// ([`CoordinatorIo::epoch_facts`](super::io::CoordinatorIo::epoch_facts)).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EpochFacts {
    /// Late input rows per operator over the query's life, this epoch's among them.
    pub late_rows: BTreeMap<StatefulOpId, u64>,
    /// Rows dated too far ahead per watermark over the query's life, this epoch's among them.
    pub future_rows: BTreeMap<WatermarkId, u64>,
    /// The global watermark after this epoch, microseconds, under every watermark id
    /// ([`WatermarkTracker::manifest_values`](super::watermark::WatermarkTracker::manifest_values)).
    pub watermarks: BTreeMap<WatermarkId, i64>,
    /// Records left out (`onBadRecord`) over the query's life, this epoch's among them.
    pub bad_records: u64,
    /// What each split lost over the query's life, this epoch's gaps among them.
    pub source_loss: BTreeMap<SourceSplit, SourceLoss>,
    /// The data time, in microseconds since the epoch, once this epoch is committed; `None`
    /// while a source's newest position is not known.
    pub data_time_us: Option<i64>,
    /// The hot and wide keys of this epoch alone, one entry per stateful operator by id.
    pub key_load: Vec<KeyLoad>,
    /// Where the epoch ended in each split, for a continuous epoch: its record was written before
    /// its rows were read, so it holds no end offsets. `None` when the record has them.
    pub positions: Option<Offsets>,
}
