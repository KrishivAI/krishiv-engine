// SPDX-License-Identifier: Apache-2.0
//! R16 (b) (S0 §5.5): which checkpoints leave retention, and the release limit, pure.
//!
//! [`Retention`] keeps the newest `krishiv.stream.minEpochsToRetain` usable manifests (a
//! manifest that reads and passes its checksum), plus, while S0 §5.4 step 3a's background `Full`
//! check runs, every manifest retained when the generation started ([`Retention::pin_start`]).
//! An unreadable manifest takes no slot and names nothing: its file stays (its name must stay
//! taken) until the limit passes it. Spark keeps the state of `minBatchesToRetain` batches the same
//! way; Spark 4.2.0 refuses a value below 1 when the query starts, and so does
//! [`min_epochs_to_retain`].
//!
//! **The release limit.** Every checkpoint records the lowest epoch that is kept
//! ([`Retention::stamp`], [`Manifest::kept_from`]). Something is removed only below a limit that
//! stands in a durable checkpoint which another durable one follows ([`Retention::durable`]). So
//! a start that finds the newest checkpoint damaged reads in the one before it how far anything
//! can have been removed, whatever `minEpochsToRetain` the run had, and never falls back to a
//! checkpoint whose state is gone ([`fall_back_limit`]). The limit never falls, not across restarts
//! either: a larger `minEpochsToRetain` counts only checkpoints from the limit on.
//!
//! The continuous loop tells a checkpoint that closes a commit group only after the sinks'
//! commit, so later checkpoints may be told first. Each one's own limit counts then, and the
//! newest checkpoint's never does before another one follows it.
//!
//! A delete that failed is put back with [`Retention::retry`] and returned again with the next
//! change. Only `checkpoint` entries of the log are given to it: the other kinds, and an entry
//! whose header does not read, are never deleted. The newest checkpoint is always retained, so the
//! log's head stays.
//!
//! [`Manifest::kept_from`]: crate::manifest::Manifest::kept_from

use std::collections::{BTreeMap, BTreeSet};

use krishiv_common::config::{ConfigValue, STREAM_MIN_EPOCHS_TO_RETAIN};
use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue};
use krishiv_types::stream::EpochId;

use crate::checkpoint_log::CheckpointLog;
use crate::log_view::LogView;

/// What a start found in a `checkpoint` entry of the log (S0 §5.4 step 3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManifestState {
    /// It reads and passes its checksum.
    Usable,
    /// It does not read or fails its checksum (§5.4 step 3a).
    Unreadable,
}

/// A `checkpoint` entry of the log: the epoch it closes and the slot it stands in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Checkpoint {
    /// The epoch the checkpoint closes. A second entry has the same one when the first was damaged
    /// and a start fell back past it.
    pub epoch: EpochId,
    /// The entry's slot (`log/<slot>.json`).
    pub slot: u64,
}

/// The manifests that left retention with one change.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Leaving {
    /// Usable manifests, oldest first: delete each file, then release its epoch to the tasks.
    pub release: Vec<Checkpoint>,
    /// Unreadable manifests, oldest first: delete the file only (they name nothing).
    pub unreadable: Vec<Checkpoint>,
    /// The newest epoch the tasks may let go of once these files are gone; also given when no
    /// file is left to delete.
    pub through: Option<EpochId>,
}

impl Leaving {
    /// Whether no file is to be deleted.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.release.is_empty() && self.unreadable.is_empty()
    }
}

/// The release limit a run starts with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Inherited {
    /// The lowest epoch that is kept.
    pub kept_from: EpochId,
    /// Whether a checkpoint records it: then what is below it may go with the run's first durable
    /// checkpoint, else only with the second.
    pub recorded: bool,
}

impl Inherited {
    /// A new query's: nothing was removed.
    pub const FRESH: Self = Self {
        kept_from: EpochId(0),
        recorded: true,
    };

    /// The limit in the newest readable checkpoint of `view`, whose entries have all been read. A
    /// checkpoint of a build before the limit was the newest one when its start restored it: it
    /// becomes the limit, and those below it do not count.
    #[must_use]
    pub fn of(view: &LogView) -> Self {
        let mut checkpoints = view.candidates().peekable();
        if checkpoints.peek().is_none() {
            return Self::FRESH;
        }
        match checkpoints.find_map(|c| c.manifest.ok()) {
            Some(newest) => Self {
                kept_from: newest.kept_from.unwrap_or(newest.epoch),
                recorded: newest.kept_from.is_some(),
            },
            None => Self {
                kept_from: EpochId(0),
                recorded: false,
            },
        }
    }
}

/// The lowest epoch a start may fall back to, read from the log.
///
/// # Errors
/// Why the log does not say it. A checkpoint is removed only below a limit that another durable
/// checkpoint follows, so the newest checkpoint alone may be unreadable: what stands in the one
/// before it still holds. `missing` slots above the newest readable checkpoint count as
/// unreadable ones.
pub fn fall_back_limit(view: &LogView, missing: &[u64]) -> Result<EpochId, String> {
    let mut unreadable = 0_usize;
    for c in view.candidates() {
        let Ok(manifest) = c.manifest else {
            unreadable += 1;
            continue;
        };
        unreadable += missing.iter().filter(|slot| **slot > c.slot).count();
        if unreadable > 1 {
            break;
        }
        return manifest.kept_from.ok_or_else(|| {
            format!(
                "checkpoint {} was written by an earlier build, which did not record how far \
                 older state was removed",
                manifest.epoch.0
            )
        });
    }
    Err(
        "more than the newest checkpoint cannot be read, so it is not known how far older state \
         was removed"
            .to_owned(),
    )
}

/// The retention of a run's manifests; see the module docs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Retention {
    keep: usize,
    /// By epoch and slot.
    manifests: BTreeMap<(EpochId, u64), ManifestState>,
    pinned: BTreeSet<EpochId>,
    retry: Leaving,
    /// The newest limit given out.
    limit: EpochId,
    /// The limit the run started with: no start falls back below it.
    inherited: EpochId,
    /// The limits of the checkpoints handed to the write lane that [`Self::durable`] was not told
    /// of yet.
    stamped: BTreeMap<EpochId, EpochId>,
    /// The newest checkpoint of this run that is durable; `None` before the first.
    newest: Option<EpochId>,
    /// The limit in the newest durable checkpoint; `None` when that one records none.
    recorded: Option<EpochId>,
    /// The epoch below which everything may be gone.
    removable_below: EpochId,
    /// The durable checkpoints since `removable_below` last rose.
    still: u64,
}

/// `krishiv.stream.minEpochsToRetain`'s default (Spark's `minBatchesToRetain`): the loops'
/// retention until the driver gives them the run's own.
pub(crate) const DEFAULT_MIN_EPOCHS_TO_RETAIN: u32 = 100;

/// `krishiv.stream.minEpochsToRetain` from a run's fixed confs (absent: 100, Spark's default).
///
/// # Errors
/// `KRISHIV_INVALID_CONFIG_VALUE` when the value does not parse or is below 1 (Spark 4.2.0
/// refuses it at start: "minBatchesToRetain has to be positive").
pub fn min_epochs_to_retain(conf: &BTreeMap<String, String>) -> Result<u32, KrishivError> {
    let entry = &STREAM_MIN_EPOCHS_TO_RETAIN;
    let (raw, value) = match conf.get(entry.key) {
        None => ("", entry.default.as_ref().and_then(ConfigValue::as_int)),
        Some(raw) => (raw.as_str(), entry.parse(entry.key, raw)?.as_int()),
    };
    value
        .and_then(|n| u32::try_from(n).ok())
        .filter(|n| *n >= 1)
        .ok_or_else(|| {
            KrishivInvalidConfigValue {
                value: format!("'{raw}'"),
                key: format!("\"{}\"", entry.key),
                reason: "minEpochsToRetain has to be positive".to_owned(),
            }
            .into()
        })
}

impl Retention {
    /// The retention of a run that keeps `keep` usable manifests (at least 1), starting from the
    /// settled listing's `found` manifests and the limit the run `inherited`. Nothing leaves until
    /// the first [`Self::durable`].
    #[must_use]
    pub fn new(
        keep: u32,
        found: impl IntoIterator<Item = (Checkpoint, ManifestState)>,
        inherited: Inherited,
    ) -> Self {
        Self {
            keep: usize::try_from(keep.max(1)).unwrap_or(usize::MAX),
            manifests: found
                .into_iter()
                .map(|(at, state)| ((at.epoch, at.slot), state))
                .collect(),
            pinned: BTreeSet::new(),
            retry: Leaving::default(),
            limit: inherited.kept_from,
            inherited: inherited.kept_from,
            stamped: BTreeMap::new(),
            newest: None,
            recorded: inherited.recorded.then_some(inherited.kept_from),
            removable_below: EpochId(0),
            still: 0,
        }
    }

    /// The retention of the run whose start entry is in slot `start` of `log`, with every checkpoint
    /// a start may fall back to, whether the listing shows it or not: a sweep reads no checkpoint
    /// below the oldest one known here, so it would delete the state of one that is missing.
    ///
    /// # Errors
    /// As [`CheckpointLog::whole`].
    pub async fn read(log: &CheckpointLog, keep: u32, start: u64) -> Result<Self, KrishivError> {
        Ok(Self::from_log(keep, &log.whole(start).await?))
    }

    /// The retention of a run that restores from the log `view` shows, whose entries have all been
    /// read.
    #[must_use]
    pub fn from_log(keep: u32, view: &LogView) -> Self {
        let found = view.candidates().filter_map(|c| {
            let at = Checkpoint {
                epoch: EpochId(c.header.and_then(|h| h.epoch)?),
                slot: c.slot,
            };
            let state = match c.manifest {
                Ok(_) => ManifestState::Usable,
                Err(_) => ManifestState::Unreadable,
            };
            Some((at, state))
        });
        Self::new(keep, found, Inherited::of(view))
    }

    /// Counts the checkpoints in `slots` as unreadable: the run fell back past them, so no later
    /// start can use one, also when its manifest is whole and only its state is damaged.
    #[must_use]
    pub fn passed_over(mut self, slots: impl IntoIterator<Item = u64>) -> Self {
        let slots: BTreeSet<u64> = slots.into_iter().collect();
        for ((_, slot), state) in &mut self.manifests {
            if slots.contains(slot) {
                *state = ManifestState::Unreadable;
            }
        }
        self
    }

    /// Pins every manifest retained now, for as long as the background `Full` check of
    /// §5.4 step 3a runs (r28).
    pub fn pin_start(&mut self) {
        self.pinned = self.retained().collect();
    }

    /// The background check ended: the pins drop. What they held leaves once the limit passed it.
    pub fn unpin(&mut self) {
        self.pinned.clear();
    }

    /// The limit that checkpoint `epoch` records, taken when it is handed to the write lane. The
    /// checkpoints handed over before it count as kept: this one is created only after they are
    /// durable.
    pub fn stamp(&mut self, epoch: EpochId) -> EpochId {
        let _new = self.stamped.insert(epoch, self.limit);
        if let Some(oldest) = self.oldest_retained() {
            self.limit = self.limit.max(oldest);
        }
        let _older = self.stamped.insert(epoch, self.limit);
        self.limit
    }

    /// The checkpoint entry `at` is durable. A limit holds once a later checkpoint is durable too:
    /// the one in the checkpoint before `at`, or `at`'s own when a later one was told first. What is
    /// below it leaves.
    pub fn durable(&mut self, at: Checkpoint) -> Leaving {
        if self.manifests.contains_key(&(at.epoch, at.slot)) {
            return self.settle(); // Told twice: no other checkpoint follows its limit yet.
        }
        let own = match self.stamped.get(&at.epoch) {
            Some(own) => *own,
            None => self.stamp(at.epoch),
        };
        self.stamped.remove(&at.epoch);
        self.manifests
            .insert((at.epoch, at.slot), ManifestState::Usable);
        let is_newest = self.newest.is_none_or(|newest| at.epoch > newest);
        let holds = if is_newest {
            self.newest = Some(at.epoch);
            self.recorded.replace(own)
        } else {
            Some(own)
        };
        match holds {
            Some(limit) if limit > self.removable_below => {
                self.removable_below = limit;
                self.still = 0;
            }
            _ if is_newest => self.still = self.still.saturating_add(1),
            _ => {}
        }
        self.settle()
    }

    /// The epoch below which everything may be gone: no start falls back to an older one.
    #[must_use]
    pub fn removable_below(&self) -> EpochId {
        self.removable_below
    }

    /// The lowest slot of a checkpoint that has not left and that a start may still fall back to,
    /// whether it counts as retained or not. Below the limit the run started with, an earlier run
    /// may have removed some entries and left others.
    #[must_use]
    pub fn oldest_held_slot(&self) -> Option<u64> {
        let held = self.manifests.range((self.inherited, 0)..);
        held.map(|((_, slot), _)| *slot).min()
    }

    /// How many durable checkpoints in a row did not move the epoch below which older state goes,
    /// although more than the configured number are held; 0 when none is held back. It stays low
    /// unless something keeps older checkpoints: a background check that goes on, or a limit that
    /// cannot rise.
    #[must_use]
    pub fn held_back(&self) -> u64 {
        let usable = self
            .manifests
            .iter()
            .filter(|((e, _), state)| *e >= self.limit && **state == ManifestState::Usable)
            .count();
        // Two more than `keep` are normal: the limit follows two checkpoints later.
        if usable > self.keep.saturating_add(2) {
            self.still
        } else {
            0
        }
    }

    /// A delete of `leaving` failed: its checkpoints are returned again with the next change.
    pub fn retry(&mut self, leaving: Leaving) {
        self.retry.release.extend(leaving.release);
        self.retry.unreadable.extend(leaving.unreadable);
    }

    /// The retained manifests, oldest first: the newest `keep` usable ones from the limit on, those
    /// on their way to the store included, and the pinned ones.
    pub fn retained(&self) -> impl Iterator<Item = EpochId> + '_ {
        let newest: BTreeSet<EpochId> = self
            .manifests
            .iter()
            .filter(|(_, state)| **state == ManifestState::Usable)
            .map(|((epoch, _), _)| *epoch)
            .chain(self.stamped.keys().copied())
            .filter(|epoch| *epoch >= self.limit)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .rev()
            .take(self.keep)
            .collect();
        newest
            .union(&self.pinned)
            .copied()
            .collect::<Vec<_>>()
            .into_iter()
    }

    /// The oldest retained manifest: epoch records, markers and cut files are kept at least
    /// back to it (§5.5).
    #[must_use]
    pub fn oldest_retained(&self) -> Option<EpochId> {
        self.retained().next()
    }

    fn settle(&mut self) -> Leaving {
        let kept = self.manifests.split_off(&(self.removable_below, 0));
        let mut leaving = std::mem::take(&mut self.retry);
        for ((epoch, slot), state) in std::mem::replace(&mut self.manifests, kept) {
            let at = Checkpoint { epoch, slot };
            match state {
                ManifestState::Usable => leaving.release.push(at),
                ManifestState::Unreadable => leaving.unreadable.push(at),
            }
        }
        leaving.release.sort_unstable();
        leaving.release.dedup();
        leaving.unreadable.sort_unstable();
        leaving.unreadable.dedup();
        leaving.through = self.removable_below.0.checked_sub(1).map(EpochId);
        leaving
    }
}

#[cfg(test)]
#[path = "retention/tests.rs"]
mod tests;
