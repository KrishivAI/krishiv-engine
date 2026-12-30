// SPDX-License-Identifier: Apache-2.0
//! R16 (b) (S0 §5.5): which checkpoints leave retention, pure.
//!
//! [`Retention`] keeps the newest `krishiv.stream.minEpochsToRetain` usable manifests (a
//! manifest that reads and passes its checksum), plus, while S0 §5.4 step 3a's background `Full`
//! check runs, every manifest retained when the generation started ([`Retention::pin_start`]).
//! An unreadable manifest takes no slot and names nothing: its file stays (its name must stay
//! taken) until it is older than the oldest retained manifest. Each new `Durable` manifest
//! ([`Retention::durable`]) returns what left: usable manifests the coordinator deletes first and
//! then releases to the tasks, and unreadable ones it only deletes. A delete that failed is put
//! back with [`Retention::retry`] and returned again with the next change. Only `checkpoint`
//! entries of the log are given to it: the other kinds, and an entry whose header does not read,
//! are never deleted. The newest checkpoint is always retained, so the log's head stays. Spark keeps the
//! state of `minBatchesToRetain` batches the same way (its logs keep one entry more, the batch
//! being planned); Spark 4.2.0 refuses a value below 1 when the query starts, and so does
//! [`min_epochs_to_retain`].

use std::collections::{BTreeMap, BTreeSet};

use krishiv_common::config::{ConfigValue, STREAM_MIN_EPOCHS_TO_RETAIN};
use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue};
use krishiv_types::stream::EpochId;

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
    /// The epoch the checkpoint closes, unique among the log's checkpoints.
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
}

impl Leaving {
    /// Whether nothing left.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.release.is_empty() && self.unreadable.is_empty()
    }
}

/// The retention of a run's manifests; see the module docs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Retention {
    keep: usize,
    manifests: BTreeMap<EpochId, (u64, ManifestState)>,
    pinned: BTreeSet<EpochId>,
    retry: Leaving,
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
    /// settled listing's `found` manifests. Nothing leaves until the first [`Self::durable`].
    #[must_use]
    pub fn new(keep: u32, found: impl IntoIterator<Item = (Checkpoint, ManifestState)>) -> Self {
        Self {
            keep: usize::try_from(keep.max(1)).unwrap_or(usize::MAX),
            manifests: found
                .into_iter()
                .map(|(at, state)| (at.epoch, (at.slot, state)))
                .collect(),
            pinned: BTreeSet::new(),
            retry: Leaving::default(),
        }
    }

    /// Pins every manifest retained now, for as long as the background `Full` check of
    /// §5.4 step 3a runs (r28).
    pub fn pin_start(&mut self) {
        self.pinned = self.retained().collect();
    }

    /// The background check ended: the pins drop, and what they held may leave.
    pub fn unpin(&mut self) -> Leaving {
        self.pinned.clear();
        self.settle()
    }

    /// The checkpoint entry `at` became `Durable`: it is retained, and what it pushes out leaves.
    pub fn durable(&mut self, at: Checkpoint) -> Leaving {
        self.manifests
            .insert(at.epoch, (at.slot, ManifestState::Usable));
        self.settle()
    }

    /// A delete of `leaving` failed: its checkpoints are returned again with the next change.
    pub fn retry(&mut self, leaving: Leaving) {
        self.retry.release.extend(leaving.release);
        self.retry.unreadable.extend(leaving.unreadable);
    }

    /// The retained manifests, oldest first: the newest `keep` usable ones and the pinned ones.
    pub fn retained(&self) -> impl Iterator<Item = EpochId> + '_ {
        let newest: BTreeSet<EpochId> = self
            .manifests
            .iter()
            .rev()
            .filter(|(_, (_, state))| *state == ManifestState::Usable)
            .take(self.keep)
            .map(|(epoch, _)| *epoch)
            .collect();
        self.manifests
            .keys()
            .copied()
            .filter(move |e| newest.contains(e) || self.pinned.contains(e))
    }

    /// The oldest retained manifest: epoch records, markers and cut files are kept at least
    /// back to it (§5.5).
    #[must_use]
    pub fn oldest_retained(&self) -> Option<EpochId> {
        self.retained().next()
    }

    fn settle(&mut self) -> Leaving {
        let retained: BTreeSet<EpochId> = self.retained().collect();
        let oldest = retained.first().copied();
        let mut leaving = std::mem::take(&mut self.retry);
        let gone: Vec<(Checkpoint, ManifestState)> = self
            .manifests
            .iter()
            .filter(|(epoch, (_, state))| match state {
                ManifestState::Usable => !retained.contains(epoch),
                ManifestState::Unreadable => oldest.is_some_and(|o| **epoch < o),
            })
            .map(|(&epoch, &(slot, state))| (Checkpoint { epoch, slot }, state))
            .collect();
        for (at, state) in gone {
            self.manifests.remove(&at.epoch);
            match state {
                ManifestState::Usable => leaving.release.push(at),
                ManifestState::Unreadable => leaving.unreadable.push(at),
            }
        }
        leaving.release.sort_unstable();
        leaving.release.dedup();
        leaving.unreadable.sort_unstable();
        leaving.unreadable.dedup();
        leaving
    }
}

#[cfg(test)]
#[path = "retention/tests.rs"]
mod tests;
