// SPDX-License-Identifier: Apache-2.0
//! Records a source lost before the query read them (a Kafka retention that ran over, a deleted
//! file, an expired shard): Spark's `failOnDataLoss`, for every source (design 0.4 stream input
//! safety §3).
//!
//! By default the query stops with an error that names the split, the position it wanted and what
//! is left. With `failOnDataLoss` set to `false` it goes on with what is left, warns, and counts
//! the gap: a [`SourceGap`] travels from the source ([`StreamSource::take_gaps`]) or its reader
//! ([`SplitReader::take_gaps`]) to the coordinator, which keeps one [`SourceLoss`] per split in
//! the manifest. A gap whose size the source cannot tell counts as a gap of unknown size, never
//! as zero records.
//!
//! The same gap is often found more than once: by the coordinator's cut and by the reader, at
//! every cut while the split has no new data, and again by a replay. A split's gap is known by
//! the position it starts at, so it is counted once.
//!
//! [`StreamSource::take_gaps`]: crate::source::StreamSource::take_gaps
//! [`SplitReader::take_gaps`]: crate::source::SplitReader::take_gaps

use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};

use krishiv_common::error::{KrishivError, KrishivStreamSourceDataLoss};
use krishiv_types::stream::{EpochId, SourceOffset, SourceSplit};

/// The source option that lets a query go on after lost records.
pub const FAIL_ON_DATA_LOSS: &str = "failOnDataLoss";

/// Records of one split that were gone before the query read them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceGap {
    /// The split that lost them.
    pub split: SourceSplit,
    /// The position the query wanted to read from: the gap's start, and its identity in the split.
    pub from: SourceOffset,
    /// How many records are missing, or `None` when the source cannot tell.
    pub missing: Option<u64>,
}

/// What one split lost over the query's life.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceLoss {
    /// The gaps found.
    pub gaps: u64,
    /// The missing records of the gaps whose size is known.
    pub missing: u64,
    /// The gaps whose size is not known; `missing` leaves them out.
    pub unknown_gaps: u64,
    /// Where the last counted gap starts: finding it again counts nothing.
    pub last_from: SourceOffset,
}

/// A source's `failOnDataLoss`, and the gaps found since they were last taken.
///
/// The source has one for its own cuts and every reader another ([`for_reader`](Self::for_reader)):
/// a reader's gap belongs to the epoch it read, whose offsets already lie after the gap, so the
/// coordinator must not take it for a later epoch, which a crash could drop.
#[derive(Debug)]
pub struct DataLossGuard {
    format: &'static str,
    fail: bool,
    found: Mutex<Found>,
}

#[derive(Debug, Default)]
struct Found {
    /// Not taken yet.
    gaps: Vec<SourceGap>,
    /// Per split, where the last gap warned of starts: found again, it is returned again (a replay
    /// has to count it) but not warned of.
    warned: BTreeMap<SourceSplit, SourceOffset>,
}

impl DataLossGuard {
    /// The guard of a `format` source built with `failOnDataLoss` = `fail_on_data_loss`.
    #[must_use]
    pub fn new(format: &'static str, fail_on_data_loss: bool) -> Self {
        Self {
            format,
            fail: fail_on_data_loss,
            found: Mutex::default(),
        }
    }

    /// The guard of one of the source's readers: the same option, its own gaps.
    #[must_use]
    pub fn for_reader(&self) -> Self {
        Self::new(self.format, self.fail)
    }

    /// Whether the source may drop records: what its
    /// [`may_lose`](crate::source::StreamSource::may_lose) answers.
    #[must_use]
    pub fn may_lose(&self) -> bool {
        !self.fail
    }

    /// Records of a split are gone. `wanted` is what the query asked for and `available` what is
    /// left, both in the source's words.
    ///
    /// # Errors
    /// `KRISHIV_STREAM_SOURCE_DATA_LOSS` unless `failOnDataLoss` is `false`.
    pub fn lost(&self, gap: SourceGap, wanted: &str, available: &str) -> Result<(), KrishivError> {
        let (format, split) = (self.format, gap.split.split.as_str().to_owned());
        self.lost_or(gap, || {
            KrishivStreamSourceDataLoss {
                format: format.to_owned(),
                split,
                wanted: wanted.to_owned(),
                available: available.to_owned(),
            }
            .into()
        })
    }

    /// [`lost`](Self::lost) with the source's own error, for a source whose error class is part of
    /// Spark's behaviour (Kafka's `KAFKA_DATA_LOSS`).
    ///
    /// # Errors
    /// `error`'s unless `failOnDataLoss` is `false`.
    pub fn lost_or(
        &self,
        gap: SourceGap,
        error: impl FnOnce() -> KrishivError,
    ) -> Result<(), KrishivError> {
        if self.fail {
            return Err(error());
        }
        let mut found = self.found.lock().unwrap_or_else(PoisonError::into_inner);
        add_gap(&mut found.gaps, &gap);
        if found.warned.get(&gap.split) == Some(&gap.from) {
            return Ok(());
        }
        let missing = gap
            .missing
            .map_or_else(|| "unknown".to_owned(), |n| n.to_string());
        tracing::warn!(
            format = self.format,
            source = gap.split.source.0,
            split = gap.split.split.as_str(),
            missing_records = missing,
            "records were lost before the query read them; it goes on without them because \
             failOnDataLoss is false"
        );
        found.warned.insert(gap.split, gap.from);
        Ok(())
    }

    /// The gaps found since the last call.
    #[must_use]
    pub fn take(&self) -> Vec<SourceGap> {
        let mut found = self.found.lock().unwrap_or_else(PoisonError::into_inner);
        std::mem::take(&mut found.gaps)
    }
}

/// Adds `gap` to `gaps` unless it is there; a known size replaces an unknown one.
pub(crate) fn add_gap(gaps: &mut Vec<SourceGap>, gap: &SourceGap) {
    match gaps
        .iter_mut()
        .find(|g| g.split == gap.split && g.from == gap.from)
    {
        Some(known) => known.missing = known.missing.or(gap.missing),
        None => gaps.push(gap.clone()),
    }
}

/// The gaps of one query run: those of each open epoch, and what each split lost in the epochs
/// that ended.
#[derive(Debug, Clone, Default)]
pub(crate) struct LossTally {
    open: BTreeMap<EpochId, Vec<SourceGap>>,
    totals: BTreeMap<SourceSplit, SourceLoss>,
}

impl LossTally {
    /// A tally that goes on from `totals`, those of the manifest the query restarts from.
    pub(crate) fn restored(totals: BTreeMap<SourceSplit, SourceLoss>) -> Self {
        Self {
            open: BTreeMap::new(),
            totals,
        }
    }

    /// Adds gaps found while `epoch` was cut or read.
    pub(crate) fn record(&mut self, epoch: EpochId, gaps: &[SourceGap]) {
        if gaps.is_empty() {
            return;
        }
        let open = self.open.entry(epoch).or_default();
        for gap in gaps {
            add_gap(open, gap);
        }
    }

    /// Ends `epoch`: counts its gaps and returns those not counted before.
    pub(crate) fn end_epoch(&mut self, epoch: EpochId) -> Vec<SourceGap> {
        let mut new = self.open.remove(&epoch).unwrap_or_default();
        new.retain(|gap| {
            let (missing, unknown) = match gap.missing {
                Some(n) => (n, 0),
                None => (0, 1),
            };
            match self.totals.get_mut(&gap.split) {
                Some(loss) if loss.last_from == gap.from => return false,
                Some(loss) => {
                    loss.gaps = loss.gaps.saturating_add(1);
                    loss.missing = loss.missing.saturating_add(missing);
                    loss.unknown_gaps = loss.unknown_gaps.saturating_add(unknown);
                    loss.last_from = gap.from.clone();
                }
                None => {
                    self.totals.insert(
                        gap.split.clone(),
                        SourceLoss {
                            gaps: 1,
                            missing,
                            unknown_gaps: unknown,
                            last_from: gap.from.clone(),
                        },
                    );
                }
            }
            true
        });
        new
    }

    /// What each split lost in the ended epochs.
    pub(crate) fn totals(&self) -> &BTreeMap<SourceSplit, SourceLoss> {
        &self.totals
    }
}

/// What the crate root re-exports from this module.
pub(crate) mod exports {
    pub use super::{DataLossGuard, FAIL_ON_DATA_LOSS, SourceGap, SourceLoss};
}

#[cfg(test)]
mod tests;
