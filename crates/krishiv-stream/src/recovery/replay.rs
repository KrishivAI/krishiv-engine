// SPDX-License-Identifier: Apache-2.0
//! What a start replays (design P4-FEB-1 §3 "What a start replays"; S0 §5.4 step 3a): the chain of
//! epoch records from the restored checkpoint, followed by their `prev_epoch`. Pure: the caller
//! lists and reads the files.

use std::collections::{BTreeMap, BTreeSet};

use krishiv_common::error::{InternalError, KrishivError};
use krishiv_types::stream::{EpochId, EpochRecord, SourceOffset, SourceSplit};

use crate::checkpoint_file::{CheckpointFileError, refused_file};
use crate::record::{EpochCut, RecordHeader, cut_path, record_path};

/// An epoch record as a start reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredRecord {
    /// Its header fields.
    pub header: RecordHeader,
    /// The record.
    pub record: EpochRecord,
}

/// The files a start found, and what it restores.
#[derive(Debug, Clone, Default)]
pub struct ReplayFiles {
    /// The epoch of the restored checkpoint; `None` without one.
    pub restored: Option<EpochId>,
    /// After a fall-back: the epoch of the newest checkpoint entry (`max_epoch`), which the chain
    /// must hold, because that checkpoint existed and so did its record and its cut.
    pub required: Option<EpochId>,
    /// The highest epoch with a name under `epochs/`, readable or not.
    pub newest_name: Option<EpochId>,
    /// The records above the restored checkpoint.
    pub records: BTreeMap<EpochId, Result<StoredRecord, CheckpointFileError>>,
    /// The cut files above the restored checkpoint.
    pub cuts: BTreeMap<EpochId, Result<EpochCut, CheckpointFileError>>,
    /// The commit markers above the restored checkpoint.
    pub markers: BTreeSet<EpochId>,
    /// An operator's fence lies above the restored checkpoint: nothing says which of two branches
    /// was committed, so a start that finds two is refused.
    pub operator_fence: bool,
    /// The splits the restored checkpoint holds a position of, or knows as ended.
    pub positioned: BTreeSet<SourceSplit>,
}

/// Where a run takes its recorded confs from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfSource {
    /// The record of this epoch.
    Record(EpochId),
    /// The epoch record of the restored checkpoint; the start is refused when it does not read.
    Checkpoint(EpochId),
    /// No epoch was recorded: the session's confs.
    Session,
}

/// What a start replays, and how its first new epoch follows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Replay {
    /// The epochs replayed with their records, in order.
    pub chain: Vec<EpochId>,
    /// The records above the restored checkpoint that are not replayed; they never get a new cut.
    pub skipped: Vec<EpochId>,
    /// The first new epoch: above every name under `epochs/`.
    pub first_new: EpochId,
    /// The `prev_epoch` of the first new record: the chain's last epoch, else the restored one.
    pub follows: Option<EpochId>,
    /// Start offsets that only skipped records hold. The first new record takes them over: a
    /// source is asked once where a split starts.
    pub start_offsets: BTreeMap<SourceSplit, SourceOffset>,
    /// Where the confs come from.
    pub conf: ConfSource,
}

/// Why no replay exists. Nothing was committed or written by the start that finds it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ReplayError {
    /// A record or cut above the restored checkpoint exists and does not read. It may belong to a
    /// committed epoch.
    #[error("{path} cannot be read: {source}")]
    Unreadable {
        /// The file, under the checkpoint root.
        path: String,
        /// What is wrong with it.
        source: CheckpointFileError,
    },
    /// The record another one follows is not there.
    #[error("{path} is missing, and epoch {needed_by} follows it")]
    MissingRecord {
        /// The missing file.
        path: String,
        /// The epoch whose record names it.
        needed_by: EpochId,
    },
    /// An epoch has a cut although the one before it has none: a cut is written only after it.
    #[error("{path} is missing, and epoch {needed_by} after it has its cut")]
    MissingCut {
        /// The missing file.
        path: String,
        /// The later epoch with a cut.
        needed_by: EpochId,
    },
    /// An epoch that must be replayed is on no complete chain of records, or not on the one that
    /// holds the others.
    #[error(
        "epoch {0} was committed or had a checkpoint, and no complete chain of records holds it"
    )]
    NotOnChain(EpochId),
    /// After an operator's fence, two branches could each be the committed one.
    #[error(
        "epochs {chosen} and {other} are on different branches above the restored checkpoint, and \
         after an operator's fence nothing says which one was committed; run a full refresh"
    )]
    TwoBranches {
        /// The newest epoch of the branch with the higher epoch.
        chosen: EpochId,
        /// The newest epoch of the other one.
        other: EpochId,
    },
    /// There is no epoch number above the newest one.
    #[error("the epoch number is exhausted")]
    Exhausted,
}

impl From<ReplayError> for KrishivError {
    fn from(e: ReplayError) -> Self {
        let message = e.to_string();
        match e {
            ReplayError::Unreadable { source, .. } => refused_file(message, Some(source)),
            ReplayError::Exhausted => InternalError { message }.into(),
            ReplayError::MissingRecord { .. }
            | ReplayError::MissingCut { .. }
            | ReplayError::NotOnChain(_)
            | ReplayError::TwoBranches { .. } => refused_file(message, None),
        }
    }
}

impl Replay {
    /// The global watermark the run starts from, in microseconds (`i64::MIN`: none): the higher of
    /// the one the chain's last record carries and the restored checkpoint's `checkpoint_ms`. A
    /// skipped record never gives it: its epoch's input is read again.
    #[must_use]
    pub fn watermark_seed(&self, files: &ReplayFiles, checkpoint_ms: Option<i64>) -> i64 {
        let checkpoint = checkpoint_ms.map_or(i64::MIN, |ms| ms.saturating_mul(1_000));
        let recorded = self.chain.last().and_then(|top| files.stored(*top));
        recorded.map_or(checkpoint, |stored| {
            checkpoint.max(stored.record.context.watermark.for_eviction_us)
        })
    }

    /// The first epoch after a fall-back that may have a checkpoint (S0 §5.4 step 3a, `F`): the
    /// first replayed checkpoint epoch above `b_max`, the highest epoch that ever had one, else
    /// the first new epoch.
    #[must_use]
    pub fn next_checkpoint(&self, files: &ReplayFiles, b_max: EpochId) -> EpochId {
        self.chain
            .iter()
            .copied()
            .filter(|epoch| *epoch > b_max)
            .find(|epoch| files.stored(*epoch).is_some_and(|s| s.record.checkpoint))
            .unwrap_or(self.first_new)
    }
}

impl ReplayFiles {
    fn stored(&self, epoch: EpochId) -> Option<&StoredRecord> {
        self.records.get(&epoch)?.as_ref().ok()
    }
}

/// Decides what a start with `files` replays. The records, cuts and commit markers of runs
/// a rollback undid are not in `files` ([`crate::checkpoint_log::CheckpointLog::replay_files`]);
/// their names still count in `newest_name`, so no new epoch reuses one.
///
/// # Errors
/// [`ReplayError`]: the start is refused; going on could read input again under another epoch or
/// leave a committed epoch out.
pub fn plan_replay(files: &ReplayFiles) -> Result<Replay, ReplayError> {
    let above = |epoch: &EpochId| files.restored.is_none_or(|c| *epoch > c);
    let mut records = BTreeMap::new();
    for (epoch, read) in files.records.iter().filter(|(e, _)| above(e)) {
        let stored = read.as_ref().map_err(|source| ReplayError::Unreadable {
            path: record_path(*epoch),
            source: source.clone(),
        })?;
        records.insert(*epoch, stored);
    }
    for (epoch, read) in files.cuts.iter().filter(|(e, _)| above(e)) {
        if let Err(source) = read {
            return Err(ReplayError::Unreadable {
                path: cut_path(*epoch),
                source: source.clone(),
            });
        }
    }
    let fixed = |epoch: &EpochId, stored: &StoredRecord| {
        stored.record.end_offsets.is_some() || files.cuts.contains_key(epoch)
    };

    let must_hold: BTreeSet<EpochId> = files
        .markers
        .iter()
        .chain(&files.required)
        .copied()
        .filter(|e| above(e))
        .collect();
    let mut chain: Option<Vec<EpochId>> = None;
    let mut other = None;
    // Every walk runs, also below the chosen top: a hole on any of them refuses the start.
    for (top, stored) in records.iter().rev() {
        if !fixed(top, stored) {
            continue;
        }
        let Some(walked) = walk(*top, files.restored, &records, &fixed)? else {
            continue;
        };
        if !must_hold.iter().all(|e| walked.contains(e)) {
            continue;
        }
        match &chain {
            None => chain = Some(walked),
            Some(chosen) if files.operator_fence && !chosen.contains(top) => {
                other.get_or_insert(*top);
            }
            Some(_) => {}
        }
    }
    let chain = match (chain, must_hold.last()) {
        (Some(chain), _) => chain,
        (None, None) => Vec::new(),
        (None, Some(newest)) => return Err(ReplayError::NotOnChain(*newest)),
    };

    let top = chain.last().copied();
    if let (Some(chosen), Some(other)) = (top, other) {
        return Err(ReplayError::TwoBranches { chosen, other });
    }
    let follows = top.or(files.restored);
    let newest = files
        .newest_name
        .max(follows)
        .max(records.keys().next_back().copied());
    let first_new = match newest {
        Some(e) => e.next().ok_or(ReplayError::Exhausted)?,
        None => EpochId::FIRST,
    };
    let conf = match (top, files.restored, records.keys().next_back()) {
        (Some(top), _, _) => ConfSource::Record(top),
        (None, Some(c), _) => ConfSource::Checkpoint(c),
        (None, None, Some(newest)) => ConfSource::Record(*newest),
        (None, None, None) => ConfSource::Session,
    };
    Ok(Replay {
        start_offsets: taken_over(files, &records, &chain, follows),
        skipped: records
            .keys()
            .filter(|e| !chain.contains(e))
            .copied()
            .collect(),
        chain,
        first_new,
        follows,
        conf,
    })
}

/// The chain from the restored checkpoint to `top`, in order; `None` when `top` is on a branch
/// that left before the checkpoint.
fn walk(
    top: EpochId,
    restored: Option<EpochId>,
    records: &BTreeMap<EpochId, &StoredRecord>,
    fixed: &impl Fn(&EpochId, &StoredRecord) -> bool,
) -> Result<Option<Vec<EpochId>>, ReplayError> {
    let mut chain = Vec::new();
    let mut at = Some(top);
    let mut needed_by = top;
    while at != restored {
        // `None` is below every epoch, so this also covers "to none although a checkpoint exists".
        let Some(epoch) = at.filter(|_| at > restored) else {
            return Ok(None);
        };
        let Some(stored) = records.get(&epoch) else {
            return Err(ReplayError::MissingRecord {
                path: record_path(epoch),
                needed_by,
            });
        };
        if !fixed(&epoch, stored) {
            return Err(ReplayError::MissingCut {
                path: cut_path(epoch),
                needed_by,
            });
        }
        chain.push(epoch);
        needed_by = epoch;
        // A record's header is refused on read unless `prev_epoch` is below its own epoch, so the
        // walk ends.
        at = stored.header.prev_epoch;
    }
    chain.reverse();
    Ok(Some(chain))
}

/// The start offsets of the skipped records above `follows`, the lowest epoch first, without the
/// splits that the checkpoint or the chain gives a position.
fn taken_over(
    files: &ReplayFiles,
    records: &BTreeMap<EpochId, &StoredRecord>,
    chain: &[EpochId],
    follows: Option<EpochId>,
) -> BTreeMap<SourceSplit, SourceOffset> {
    let mut positioned: BTreeSet<&SourceSplit> = files.positioned.iter().collect();
    for epoch in chain {
        if let Some(stored) = records.get(epoch) {
            positioned.extend(stored.record.start_offsets.keys());
            positioned.extend(stored.record.end_offsets.iter().flat_map(BTreeMap::keys));
        }
        if let Some(Ok(cut)) = files.cuts.get(epoch) {
            positioned.extend(cut.positions.keys());
            positioned.extend(&cut.ended);
        }
    }
    let mut taken = BTreeMap::new();
    for (_, stored) in records.iter().filter(|(e, _)| Some(**e) > follows) {
        for (split, offset) in &stored.record.start_offsets {
            if !positioned.contains(split) {
                taken.entry(split.clone()).or_insert_with(|| offset.clone());
            }
        }
    }
    taken
}

#[cfg(test)]
mod tests;
