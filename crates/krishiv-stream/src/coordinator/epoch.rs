// SPDX-License-Identifier: Apache-2.0
//! The coordinator's epoch state machine (S2 R11) and its ended tasks (R15).
//!
//! An epoch moves `Open → Injected → Aligned → Durable → Committed`, in epoch order at every step:
//! `Open` once its record exists, `Injected` once its barrier was requested (continuous) or its
//! `StartEpoch` sent (epoch-batched), `Aligned` once every task it waits for acked and the caller ran
//! what goes between the acks and alignment (R14's `foreachBatch` call), `Durable` once its manifest
//! landed, `Committed` once its commit group's lake commit did. A non-checkpoint epoch ends at
//! `Aligned`; a checkpoint epoch at `Committed`.
//!
//! Acks are keyed (generation, epoch, task). An ack of another generation is dropped and counted; a
//! repeat equal to the ack taken is dropped and counted too; a different repeat is `INTERNAL_ERROR`,
//! also after the epoch finished, for as long as the epoch is kept ([`EpochTracker::forget_through`]
//! drops finished epochs; a repeat of a forgotten epoch can no longer be compared and is dropped as
//! [`Dropped::Forgotten`]).
//!
//! Two bounds hold barrier requests back ([`EpochTracker::may_inject`]): at most
//! `maxInFlightCheckpoints` checkpoint epochs between their barrier request and a durable manifest
//! (a `Durable` epoch that waits only for its group's lake commit does not count), and at most
//! [`MAX_QUEUED_BARRIERS`] epochs of any kind between their barrier request and `Aligned`.
//!
//! An ended task (R15) sends its last ack as `Ended` for the epoch it was in: that ack is its ack of
//! that epoch, and no later epoch waits for it. Its positions and state go into every later manifest
//! ([`EpochTracker::ended`]); its prepared txns go once, into the first checkpoint epoch from its
//! epoch on ([`EpochTracker::carried_acks`]).
//!
//! The tracker does no I/O: the coordinator's loops (`run.rs`, `continuous.rs`) drive it.

use std::collections::{BTreeMap, BTreeSet};

use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::exchange::stream::MAX_QUEUED_BARRIERS;
use krishiv_types::stream::{EpochId, SourceSplit, TaskId};

use crate::ack::BarrierAck;

use crate::task::AckKind;

/// Where an epoch is (R11).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum EpochPhase {
    /// Its record exists; no barrier was requested yet.
    Open,
    /// Its barrier was requested; acks are coming in.
    Injected,
    /// Every task acked and the caller aligned it; a non-checkpoint epoch ends here.
    Aligned,
    /// Its manifest is durable; it waits for its group's lake commit.
    Durable,
    /// Its group's lake commit landed.
    Committed,
}

/// Why an ack was dropped (each counted in [`EpochTracker::dropped`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dropped {
    /// The ack's generation is not the tracker's.
    OtherGeneration,
    /// The same ack was taken before.
    Repeat,
    /// Its epoch was finished and forgotten, so it cannot be compared.
    Forgotten,
}

/// What [`EpochTracker::ack`] did with an ack.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AckOutcome {
    /// Taken; `complete` when its epoch now has every ack it waits for.
    Taken {
        /// Every task the epoch waits for has acked.
        complete: bool,
    },
    /// Dropped and counted.
    Dropped(Dropped),
}

/// Drop counts by reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DropCounts {
    /// Acks of another generation.
    pub other_generation: u64,
    /// Equal repeats.
    pub repeat: u64,
    /// Repeats of forgotten epochs.
    pub forgotten: u64,
}

/// A task that sent `Ended` (R15).
#[derive(Debug, Clone, PartialEq)]
pub struct EndedTask {
    /// Its last ack; `ack.epoch` is the epoch it ended in.
    pub ack: BarrierAck,
    /// The checkpoint epoch whose manifest holds its prepared txns, once one is durable.
    pub prepared_in: Option<EpochId>,
}

#[derive(Debug)]
struct EpochEntry {
    phase: EpochPhase,
    checkpoint: bool,
    /// The tasks the epoch waits for; set at injection.
    waits_for: BTreeSet<TaskId>,
    acks: BTreeMap<TaskId, (BarrierAck, AckKind)>,
}

impl EpochEntry {
    fn complete(&self) -> bool {
        self.phase >= EpochPhase::Injected
            && self.waits_for.iter().all(|t| self.acks.contains_key(t))
    }

    fn finished(&self) -> bool {
        match self.phase {
            EpochPhase::Aligned => !self.checkpoint,
            EpochPhase::Committed => true,
            _ => false,
        }
    }
}

/// The epochs of one coordinator run: their phases, acks and the ended tasks.
#[derive(Debug)]
pub struct EpochTracker {
    generation: u32,
    max_in_flight_checkpoints: u32,
    epochs: BTreeMap<EpochId, EpochEntry>,
    /// Epochs up to this one were finished and forgotten.
    forgotten_through: Option<EpochId>,
    /// The epochs that may open past the one after the newest ([`EpochTracker::allow_gap`]).
    gaps: BTreeSet<EpochId>,
    ended: BTreeMap<TaskId, EndedTask>,
    dropped: DropCounts,
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

impl EpochTracker {
    /// A tracker for `generation` with the `maxInFlightCheckpoints` bound (at least 1).
    #[must_use]
    pub fn new(generation: u32, max_in_flight_checkpoints: u32) -> Self {
        Self {
            generation,
            max_in_flight_checkpoints: max_in_flight_checkpoints.max(1),
            epochs: BTreeMap::new(),
            forgotten_through: None,
            gaps: BTreeSet::new(),
            ended: BTreeMap::new(),
            dropped: DropCounts::default(),
        }
    }

    /// The generation acks must carry.
    #[must_use]
    pub fn generation(&self) -> u32 {
        self.generation
    }

    /// The drop counts so far.
    #[must_use]
    pub fn dropped(&self) -> DropCounts {
        self.dropped
    }

    /// The phase of `epoch`, `None` when it is not kept.
    #[must_use]
    pub fn phase(&self, epoch: EpochId) -> Option<EpochPhase> {
        self.epochs.get(&epoch).map(|e| e.phase)
    }

    /// Whether `epoch` is a checkpoint epoch, `None` when it is not kept.
    #[must_use]
    pub fn is_checkpoint(&self, epoch: EpochId) -> Option<bool> {
        self.epochs.get(&epoch).map(|e| e.checkpoint)
    }

    /// The newest epoch kept or forgotten.
    fn newest(&self) -> Option<EpochId> {
        self.epochs
            .keys()
            .next_back()
            .copied()
            .or(self.forgotten_through)
    }

    /// Lets `to` open although epochs before it are missing: a replay after a fall-back skips the
    /// records of another branch, and the first new epoch is above every name in `epochs/`.
    pub fn allow_gap(&mut self, to: EpochId) {
        self.gaps.insert(to);
    }

    /// Opens `epoch` (its record exists). Epochs open in order, from any first epoch.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when `epoch` is not the one after the newest, nor a later one that
    /// [`EpochTracker::allow_gap`] named.
    pub fn open(&mut self, epoch: EpochId, checkpoint: bool) -> Result<(), KrishivError> {
        let gap = self.gaps.remove(&epoch);
        if let Some(newest) = self.newest()
            && newest.next() != Some(epoch)
            && !(gap && epoch > newest)
        {
            return Err(internal(format!(
                "epoch {} opened after epoch {}",
                epoch.0, newest.0
            )));
        }
        self.epochs.insert(
            epoch,
            EpochEntry {
                phase: EpochPhase::Open,
                checkpoint,
                waits_for: BTreeSet::new(),
                acks: BTreeMap::new(),
            },
        );
        Ok(())
    }

    /// Checkpoint epochs whose barrier was requested and whose manifest is not durable.
    #[must_use]
    pub fn in_flight_checkpoints(&self) -> usize {
        self.epochs
            .values()
            .filter(|e| {
                e.checkpoint && matches!(e.phase, EpochPhase::Injected | EpochPhase::Aligned)
            })
            .count()
    }

    /// Epochs between their barrier request and `Aligned`.
    #[must_use]
    pub fn queued_barriers(&self) -> usize {
        self.epochs
            .values()
            .filter(|e| e.phase == EpochPhase::Injected)
            .count()
    }

    /// Whether the next open epoch's barrier may be requested now (R11's two bounds). `false` also
    /// when no epoch waits for its barrier.
    #[must_use]
    pub fn may_inject(&self) -> bool {
        let Some(next) = self.next_to_inject() else {
            return false;
        };
        let Some(entry) = self.epochs.get(&next) else {
            return false;
        };
        if self.queued_barriers() >= MAX_QUEUED_BARRIERS {
            return false;
        }
        !entry.checkpoint
            || self.in_flight_checkpoints()
                < usize::try_from(self.max_in_flight_checkpoints).unwrap_or(usize::MAX)
    }

    /// The oldest `Open` epoch.
    #[must_use]
    pub fn next_to_inject(&self) -> Option<EpochId> {
        self.epochs
            .iter()
            .find(|(_, e)| e.phase == EpochPhase::Open)
            .map(|(id, _)| *id)
    }

    /// `epoch`'s barrier was requested of `tasks` (every live task). Ended tasks are not waited for.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when `epoch` is not the oldest open epoch or a bound of R11 is reached.
    pub fn inject(
        &mut self,
        epoch: EpochId,
        tasks: impl IntoIterator<Item = TaskId>,
    ) -> Result<(), KrishivError> {
        if self.next_to_inject() != Some(epoch) {
            return Err(internal(format!(
                "epoch {} injected out of order (next open: {:?})",
                epoch.0,
                self.next_to_inject().map(|e| e.0)
            )));
        }
        if !self.may_inject() {
            return Err(internal(format!(
                "epoch {} injected past a bound: {} checkpoints in flight (max {}), {} barriers queued (max {MAX_QUEUED_BARRIERS})",
                epoch.0,
                self.in_flight_checkpoints(),
                self.max_in_flight_checkpoints,
                self.queued_barriers()
            )));
        }
        let ended = &self.ended;
        let waits_for: BTreeSet<TaskId> = tasks
            .into_iter()
            .filter(|t| !ended.contains_key(t))
            .collect();
        if let Some(entry) = self.epochs.get_mut(&epoch) {
            entry.waits_for = waits_for;
            entry.phase = EpochPhase::Injected;
        }
        Ok(())
    }

    /// Takes `ack` (`kind` says whether it followed a barrier or the task's `End`).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a repeat that differs from the ack taken, an ack of an epoch not injected
    /// (but an `Ended` ack of an open epoch: the task ended in it before its barrier),
    /// from a task the epoch does not wait for, or from a task after its `Ended` ack.
    pub fn ack(&mut self, ack: BarrierAck, kind: AckKind) -> Result<AckOutcome, KrishivError> {
        if ack.generation != self.generation {
            self.dropped.other_generation += 1;
            return Ok(AckOutcome::Dropped(Dropped::OtherGeneration));
        }
        let (epoch, task) = (ack.epoch, ack.task);
        let Some(entry) = self.epochs.get(&epoch) else {
            if self.forgotten_through.is_some_and(|f| epoch <= f) {
                // A forgotten epoch had every ack it waited for. An `Ended` of it repeats the
                // end taken, or follows the task's barrier ack of that epoch: two different acks,
                // an error as while the epoch was kept (dropped, the task would stay waited for).
                if kind == AckKind::Ended && self.ended.get(&task).is_none_or(|e| e.ack != ack) {
                    return Err(internal(format!(
                        "task {task:?} ended in epoch {}, forgotten, which it did not end in",
                        epoch.0
                    )));
                }
                self.dropped.forgotten += 1;
                return Ok(AckOutcome::Dropped(Dropped::Forgotten));
            }
            return Err(internal(format!(
                "task {task:?} acked epoch {} that has no record",
                epoch.0
            )));
        };
        if let Some((taken, taken_kind)) = entry.acks.get(&task) {
            if *taken == ack && *taken_kind == kind {
                self.dropped.repeat += 1;
                return Ok(AckOutcome::Dropped(Dropped::Repeat));
            }
            return Err(internal(format!(
                "task {task:?} acked epoch {} twice with different acks ({taken_kind:?}, then {kind:?})",
                epoch.0
            )));
        }
        // A source task ends in the epoch it is in, also one whose barrier was not requested yet
        // (continuous, between two barriers): that `Ended` ack is its ack of the open epoch, and
        // the epoch's injection does not wait for it.
        let open_end = kind == AckKind::Ended && entry.phase == EpochPhase::Open;
        if entry.phase != EpochPhase::Injected && !open_end {
            return Err(internal(format!(
                "task {task:?} acked epoch {} in phase {:?}",
                epoch.0, entry.phase
            )));
        }
        if !open_end && !entry.waits_for.contains(&task) {
            return Err(internal(format!(
                "task {task:?} acked epoch {}, which does not wait for it",
                epoch.0
            )));
        }
        if let Some(ended) = self.ended.get(&task) {
            return Err(internal(format!(
                "task {task:?} acked epoch {} after it ended in epoch {}",
                epoch.0, ended.ack.epoch.0
            )));
        }
        if kind == AckKind::Ended {
            self.ended.insert(
                task,
                EndedTask {
                    ack: ack.clone(),
                    prepared_in: None,
                },
            );
            // Later epochs already injected stop waiting for it.
            for (_, later) in self.epochs.range_mut(epoch..).skip(1) {
                later.waits_for.remove(&task);
            }
        }
        let Some(entry) = self.epochs.get_mut(&epoch) else {
            return Err(internal(format!("epoch {} vanished", epoch.0)));
        };
        entry.acks.insert(task, (ack, kind));
        Ok(AckOutcome::Taken {
            complete: entry.complete(),
        })
    }

    /// Whether every task `epoch` waits for has acked.
    #[must_use]
    pub fn all_acked(&self, epoch: EpochId) -> bool {
        self.epochs.get(&epoch).is_some_and(EpochEntry::complete)
    }

    /// The splits that `task`'s acks of epochs not aligned yet list as ended: they finished, and
    /// only their epoch's alignment retires them, so a later end of the task must not move them.
    pub fn ended_unaligned(&self, task: TaskId) -> BTreeSet<SourceSplit> {
        self.epochs
            .values()
            .filter(|e| e.phase < EpochPhase::Aligned)
            .filter_map(|e| e.acks.get(&task))
            .flat_map(|(ack, _)| ack.ended_splits.iter().cloned())
            .collect()
    }

    /// The acks of `epoch`, by task (the manifest's and the progress report's input).
    pub fn acks(&self, epoch: EpochId) -> impl Iterator<Item = &BarrierAck> {
        self.epochs
            .get(&epoch)
            .into_iter()
            .flat_map(|e| e.acks.values().map(|(ack, _)| ack))
    }

    fn step(
        &mut self,
        epoch: EpochId,
        from: EpochPhase,
        to: EpochPhase,
    ) -> Result<(), KrishivError> {
        let older_behind = self
            .epochs
            .range(..epoch)
            .any(|(_, e)| e.phase < to && (e.checkpoint || to == EpochPhase::Aligned));
        let Some(entry) = self.epochs.get_mut(&epoch) else {
            return Err(internal(format!("epoch {} has no record", epoch.0)));
        };
        if entry.phase != from {
            return Err(internal(format!(
                "epoch {} moved to {to:?} from {:?}",
                epoch.0, entry.phase
            )));
        }
        if older_behind {
            return Err(internal(format!(
                "epoch {} moved to {to:?} before an older epoch",
                epoch.0
            )));
        }
        entry.phase = to;
        Ok(())
    }

    /// `epoch` is aligned: every ack is in and R14's call returned.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when an ack is missing, `epoch` is not `Injected`, or an older epoch is not
    /// aligned.
    pub fn align(&mut self, epoch: EpochId) -> Result<(), KrishivError> {
        if !self.all_acked(epoch) {
            return Err(internal(format!(
                "epoch {} aligned before every ack",
                epoch.0
            )));
        }
        self.step(epoch, EpochPhase::Injected, EpochPhase::Aligned)
    }

    /// `epoch`'s manifest is durable. Ended tasks whose prepared txns had no manifest yet are
    /// marked as held by this one.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when `epoch` is not an aligned checkpoint epoch or an older checkpoint epoch
    /// is not durable.
    pub fn durable(&mut self, epoch: EpochId) -> Result<(), KrishivError> {
        if self.epochs.get(&epoch).is_some_and(|e| !e.checkpoint) {
            return Err(internal(format!(
                "epoch {} is not a checkpoint epoch",
                epoch.0
            )));
        }
        self.step(epoch, EpochPhase::Aligned, EpochPhase::Durable)?;
        for ended in self.ended.values_mut() {
            if ended.prepared_in.is_none() && ended.ack.epoch <= epoch {
                ended.prepared_in = Some(epoch);
            }
        }
        Ok(())
    }

    /// Whether `epoch` ran in this process (a restart's older epochs are not tracked).
    #[must_use]
    pub fn tracks(&self, epoch: EpochId) -> bool {
        self.epochs.contains_key(&epoch)
    }

    /// The lake commit of the group closed by `epoch` landed (and its `commits/<c>` marker): every
    /// durable checkpoint epoch up to `epoch` is `Committed` (S0 §5.3 step 4: a group is the
    /// checkpoint epochs in `(previous c, c]`).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when `epoch` is not durable (its older checkpoint epochs then are, by
    /// [`EpochTracker::durable`]'s order).
    pub fn committed(&mut self, epoch: EpochId) -> Result<(), KrishivError> {
        match self.epochs.get(&epoch).map(|e| e.phase) {
            None => return Err(internal(format!("epoch {} has no record", epoch.0))),
            Some(EpochPhase::Durable) => {}
            Some(phase) => {
                return Err(internal(format!(
                    "epoch {} moved to Committed from {phase:?}",
                    epoch.0
                )));
            }
        }
        for entry in self.epochs.range_mut(..=epoch).map(|(_, e)| e) {
            if entry.checkpoint && entry.phase == EpochPhase::Durable {
                entry.phase = EpochPhase::Committed;
            }
        }
        Ok(())
    }

    /// Drops the finished epochs up to `through`; later repeats of their acks are
    /// [`Dropped::Forgotten`].
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when one of them is not finished, or `through` is past the newest epoch.
    pub fn forget_through(&mut self, through: EpochId) -> Result<(), KrishivError> {
        if self.newest().is_none_or(|newest| through > newest) {
            return Err(internal(format!(
                "epoch {} forgotten before it was opened",
                through.0
            )));
        }
        if let Some((id, _)) = self.epochs.range(..=through).find(|(_, e)| !e.finished()) {
            return Err(internal(format!(
                "epoch {} forgotten before it finished",
                id.0
            )));
        }
        self.epochs = match through.next() {
            Some(after) => self.epochs.split_off(&after),
            None => BTreeMap::new(),
        };
        self.forgotten_through = Some(self.forgotten_through.map_or(through, |f| f.max(through)));
        Ok(())
    }

    /// The tasks that ended, by task: every manifest from their epoch on carries their positions
    /// and state.
    #[must_use]
    pub fn ended(&self) -> &BTreeMap<TaskId, EndedTask> {
        &self.ended
    }

    /// The acks of `epoch` with their kinds: an `Ended` ack is its task's last.
    pub fn acks_with_kind(&self, epoch: EpochId) -> impl Iterator<Item = (&BarrierAck, AckKind)> {
        self.epochs
            .get(&epoch)
            .into_iter()
            .flat_map(|e| e.acks.values().map(|(ack, kind)| (ack, *kind)))
    }

    /// The acks of tasks that ended before `epoch`, carried into `epoch`'s manifest (R15): their
    /// positions (those `keep` holds for the task and split; a split another task reports now is left
    /// out), watermarks and
    /// state. Their prepared txns are in only for the first checkpoint epoch from the end on, so
    /// they go once; a retried write gets the same acks. The epoch's own rows and the splits it
    /// found or ended are not repeated.
    pub fn carried_acks(
        &self,
        epoch: EpochId,
        keep: impl Fn(TaskId, &SourceSplit) -> bool,
    ) -> Vec<BarrierAck> {
        self.ended
            .values()
            .filter(|t| t.ack.epoch < epoch)
            .map(|t| {
                let mut ack = t.ack.clone();
                let task = ack.task;
                ack.source_positions
                    .retain(|(split, _, _)| keep(task, split));
                if !self.holds_prepared(t, epoch) {
                    ack.prepared.clear();
                }
                ack.event_time.clear();
                ack.ended_splits.clear();
                ack.new_splits.clear();
                ack.rows_in = 0;
                ack.rows_out = 0;
                ack.late_rows.clear();
                ack.key_load.clear();
                ack.future_rows.clear();
                ack.bad_records = 0;
                ack.source_gaps.clear();
                ack.source_requests.clear();
                ack
            })
            .collect()
    }

    /// Whether checkpoint `epoch`'s manifest holds `ended`'s prepared txns: a durable one marked
    /// it, or none did yet and `epoch` is the first checkpoint epoch from the end on (an epoch
    /// forgotten is finished, so a checkpoint among them marked it).
    fn holds_prepared(&self, ended: &EndedTask, epoch: EpochId) -> bool {
        match ended.prepared_in {
            Some(held) => held == epoch,
            None => {
                self.is_checkpoint(epoch) == Some(true)
                    && !self
                        .epochs
                        .range(ended.ack.epoch..epoch)
                        .any(|(_, e)| e.checkpoint)
            }
        }
    }

    /// A new generation after a failure: epochs after `durable_through` (the newest durable
    /// manifest, `None` for none) are dropped and reopened by the caller, ended tasks whose `Ended`
    /// ack no durable manifest holds will run again and are dropped, and later acks must carry
    /// `generation`.
    ///
    /// The caller says that the manifest of `durable_through` is in the store, whether or not
    /// this tracker saw it land (the write may have been answered after the loop failed). So the
    /// checkpoint epochs kept up to it that were not `Durable` yet become it, an epoch without a
    /// checkpoint becomes `Aligned`, and the ended tasks they hold are marked as held; otherwise
    /// the next `durable` would wait for one that is never reported.
    pub fn restart(&mut self, generation: u32, durable_through: Option<EpochId>) {
        self.generation = generation;
        match durable_through {
            Some(d) => {
                if let Some(after) = d.next() {
                    let _dropped = self.epochs.split_off(&after);
                }
                if self.epochs.is_empty() {
                    // Kept nothing (a new process, or all forgotten): the next epoch is d + 1.
                    self.forgotten_through = Some(d);
                }
                for entry in self.epochs.values_mut() {
                    let reached = if entry.checkpoint {
                        EpochPhase::Durable
                    } else {
                        EpochPhase::Aligned
                    };
                    entry.phase = entry.phase.max(reached);
                }
                self.ended.retain(|_, t| t.ack.epoch <= d);
                for task in self.ended.values_mut() {
                    if task.prepared_in.is_none() {
                        task.prepared_in = self
                            .epochs
                            .range(task.ack.epoch..)
                            .find(|(_, e)| e.checkpoint)
                            .map(|(&epoch, _)| epoch);
                    }
                }
            }
            None => {
                self.epochs.clear();
                self.forgotten_through = None;
                self.ended.clear();
            }
        }
    }
}

#[cfg(test)]
mod tests;
