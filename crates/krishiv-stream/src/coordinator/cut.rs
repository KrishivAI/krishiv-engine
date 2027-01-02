// SPDX-License-Identifier: Apache-2.0
//! The coordinator's cut decisions, without I/O (S2 R2, R3, R8, R9, R10). The loops (`run.rs`,
//! `continuous.rs`) ask the sources and the store; this module decides what a record holds and
//! whether an epoch is cut.
//!
//! - [`Assignment`] (R3): each split goes to one source task, stable while that task lives; a new
//!   split goes to the task with the fewest.
//! - [`first_seen`] and [`read_starts`] (R2): a split no earlier record holds gets its start once,
//!   from the source, into the record that first assigns it; later epochs start at the previous
//!   record's end.
//! - [`has_new_data`] (R9): epoch-batched, an epoch is cut when some split's end moved, a split is
//!   new, or it is the first epoch (Spark runs batch 0 with an empty input).
//! - [`NoDataRule`] (R8): one more epoch after an epoch with no new data, per the operators'
//!   [`NoDataEpoch`].
//! - [`barrier_positions`] (R10): continuous, the acks' per-unit positions grouped per split, for the
//!   source's `combine_positions` into the cut file.

use std::collections::{BTreeMap, BTreeSet};

use krishiv_common::error::{InternalError, KrishivError};
use krishiv_types::stream::{NoDataEpoch, SourceId, SourceOffset, SourceSplit, TaskId};

use crate::ack::BarrierAck;
use crate::source::ReadUnit;

/// Offsets keyed by split, as records and manifests hold them.
pub type SplitOffsets = BTreeMap<SourceSplit, SourceOffset>;

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// Which live source task reads which split (R3).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Assignment {
    tasks: BTreeMap<TaskId, BTreeSet<SourceSplit>>,
    /// The source a task reads; one without an entry takes a split of any source.
    sources: BTreeMap<TaskId, SourceId>,
}

impl Assignment {
    /// An assignment over `tasks`, none holding a split yet.
    #[must_use]
    pub fn new(tasks: impl IntoIterator<Item = TaskId>) -> Self {
        Self {
            tasks: tasks.into_iter().map(|t| (t, BTreeSet::new())).collect(),
            sources: BTreeMap::new(),
        }
    }

    /// The same tasks, each in `sources` taking only splits of that source.
    #[must_use]
    pub fn reading(mut self, sources: BTreeMap<TaskId, SourceId>) -> Self {
        self.sources = sources;
        self
    }

    /// The live source tasks, in task order (every one gets a `StartEpoch` every epoch, R3).
    pub fn tasks(&self) -> impl Iterator<Item = TaskId> + '_ {
        self.tasks.keys().copied()
    }

    /// The splits `task` reads, in split order.
    pub fn splits_of(&self, task: TaskId) -> impl Iterator<Item = &SourceSplit> {
        self.tasks.get(&task).into_iter().flatten()
    }

    /// The task reading `split`, if one is.
    #[must_use]
    pub fn owner(&self, split: &SourceSplit) -> Option<TaskId> {
        self.tasks
            .iter()
            .find(|(_, s)| s.contains(split))
            .map(|(t, _)| *t)
    }

    /// Gives `split` to the task with the fewest splits among those that read its source (the lowest
    /// task id on a tie) and returns it; a split already held stays with its task.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when no live task reads the split's source.
    pub fn assign(&mut self, split: SourceSplit) -> Result<TaskId, KrishivError> {
        if let Some(owner) = self.owner(&split) {
            return Ok(owner);
        }
        let (task, splits) = self
            .tasks
            .iter_mut()
            .filter(|(t, _)| self.sources.get(t).is_none_or(|s| *s == split.source))
            .min_by_key(|(t, s)| (s.len(), **t))
            .ok_or_else(|| internal(format!("split {split:?} has no live source task to go to")))?;
        splits.insert(split);
        Ok(*task)
    }

    /// Gives `split` to `task`, as the record of a replayed epoch says; another task's hold on it
    /// ends.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when `task` is not a live source task.
    pub fn place(&mut self, split: &SourceSplit, task: TaskId) -> Result<(), KrishivError> {
        if !self.tasks.contains_key(&task) {
            return Err(internal(format!(
                "split {split:?} was read by {task:?}, which is not a live source task"
            )));
        }
        self.retire(split);
        self.tasks.entry(task).or_default().insert(split.clone());
        Ok(())
    }

    /// Takes `split` away (it ended, R3's split end); its task keeps getting `StartEpoch`.
    pub fn retire(&mut self, split: &SourceSplit) {
        for splits in self.tasks.values_mut() {
            splits.remove(split);
        }
    }

    /// Drops an ended task (R15) and returns the splits it held, for reassignment by the caller.
    pub fn remove_task(&mut self, task: TaskId) -> BTreeSet<SourceSplit> {
        self.tasks.remove(&task).unwrap_or_default()
    }
}

/// The listed splits that no earlier record holds and that have not ended, in split order: each
/// gets its start from the source once, into the record being built (R2).
#[must_use]
pub fn first_seen(
    known: &SplitOffsets,
    ended: &BTreeSet<SourceSplit>,
    listed: impl IntoIterator<Item = SourceSplit>,
) -> Vec<SourceSplit> {
    let new: BTreeSet<SourceSplit> = listed
        .into_iter()
        .filter(|s| !known.contains_key(s) && !ended.contains(s))
        .collect();
    new.into_iter().collect()
}

/// Where each split's reading starts in an epoch: the previous record's end, else the start this
/// record or an earlier one resolved (R2). Ended splits are left out.
#[must_use]
pub fn read_starts(
    previous_end: &SplitOffsets,
    resolved_starts: &SplitOffsets,
    ended: &BTreeSet<SourceSplit>,
) -> SplitOffsets {
    let mut starts: SplitOffsets = resolved_starts
        .iter()
        .chain(previous_end)
        .map(|(s, o)| (s.clone(), o.clone()))
        .collect();
    starts.retain(|s, _| !ended.contains(s));
    starts
}

/// Whether an epoch-batched epoch has new data (R9): it is the first (`starts` of no previous
/// record), a split is new in it, or some split's end differs from its start.
#[must_use]
pub fn has_new_data(
    first_epoch: bool,
    new_splits: &SplitOffsets,
    starts: &SplitOffsets,
    ends: &SplitOffsets,
) -> bool {
    first_epoch || !new_splits.is_empty() || ends.iter().any(|(s, end)| starts.get(s) != Some(end))
}

/// One stateful operator's view for R8: its [`NoDataEpoch`] and its input watermark in the new
/// record (the global in a single-watermark query, else S5's propagator).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OperatorNoData {
    /// What the operator asks for.
    pub policy: NoDataEpoch,
    /// Its input watermark under the new record, microseconds.
    pub input_watermark_us: i64,
}

/// R8's rule for one more epoch after an epoch with no new data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NoDataRule {
    enabled: bool,
    once: bool,
    ran_in_this_run: bool,
}

impl NoDataRule {
    /// The rule for a run: `enabled` is `spark.sql.streaming.noDataMicroBatches.enabled`, `once`
    /// the `Once` trigger. A new run (a start or a restart) has run no epoch yet.
    #[must_use]
    pub const fn new(enabled: bool, once: bool) -> Self {
        Self {
            enabled,
            once,
            ran_in_this_run: false,
        }
    }

    /// An epoch ran in this run. A retry in place is the same run and keeps it (R8).
    pub fn ran(&mut self) {
        self.ran_in_this_run = true;
    }

    /// Whether to cut a no-data epoch: on by conf, not `Once`, an epoch already ran in this run,
    /// and some operator asks `Always`, or `OnWatermarkAdvance` with its input watermark above
    /// `last_eviction_us`, the last record's eviction value.
    #[must_use]
    pub fn wants(&self, operators: &[OperatorNoData], last_eviction_us: i64) -> bool {
        self.enabled
            && !self.once
            && self.ran_in_this_run
            && operators.iter().any(|op| match op.policy {
                NoDataEpoch::Never => false,
                NoDataEpoch::Always => true,
                NoDataEpoch::OnWatermarkAdvance => op.input_watermark_us > last_eviction_us,
            })
    }
}

/// The continuous cut's raw positions (R10): every ack's per-unit positions grouped per split, in
/// unit order, for the source's `combine_positions`.
///
/// # Errors
/// `INTERNAL_ERROR` when two acks report the same unit, or a unit's split differs from the split it
/// is reported under.
pub fn barrier_positions<'a>(
    acks: impl IntoIterator<Item = &'a BarrierAck>,
) -> Result<BTreeMap<SourceSplit, Vec<(ReadUnit, SourceOffset)>>, KrishivError> {
    let mut out: BTreeMap<SourceSplit, BTreeMap<ReadUnit, SourceOffset>> = BTreeMap::new();
    for ack in acks {
        for (split, unit, offset) in &ack.source_positions {
            if unit.split != split.split {
                return Err(internal(format!(
                    "task {:?} reported unit {unit:?} under split {split:?} at epoch {}",
                    ack.task, ack.epoch.0
                )));
            }
            if out
                .entry(split.clone())
                .or_default()
                .insert(unit.clone(), offset.clone())
                .is_some()
            {
                return Err(internal(format!(
                    "unit {unit:?} of split {split:?} has two positions at epoch {}",
                    ack.epoch.0
                )));
            }
        }
    }
    Ok(out
        .into_iter()
        .map(|(s, units)| (s, units.into_iter().collect()))
        .collect())
}

#[cfg(test)]
mod tests;
