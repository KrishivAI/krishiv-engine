// SPDX-License-Identifier: Apache-2.0
//! Which offsets a source is told are committed (S0 §5.4 step 3a (iv), §6.1).
//!
//! The coordinator calls [`CoordinatorIo::source_committed`] once an epoch's commit marker is
//! durable. A source whose cleanup destroys data (`committed_is_destructive`) is held one usable
//! manifest behind when the run may fall back to it ([`LoopConfig::destructive_hold_back`]): what
//! that manifest would read again must still be there.
//!
//! [`CoordinatorIo::source_committed`]: super::io::CoordinatorIo::source_committed
//! [`LoopConfig::destructive_hold_back`]: super::run::LoopConfig::destructive_hold_back

use std::collections::BTreeMap;

use krishiv_types::stream::{EpochId, SourceId};

use super::io::Offsets;

/// The manifests' positions a later commit may still report, and the call a restart repeats.
#[derive(Debug, Default)]
pub(crate) struct SourceCommits {
    /// Per manifest epoch, the positions it holds.
    manifests: BTreeMap<EpochId, Offsets>,
    /// The newest epoch committed before a restart: the attempt before may have ended between
    /// its marker and the call.
    repeat: Option<EpochId>,
}

impl SourceCommits {
    /// What a restart from the manifest of `durable` starts with. A manifest past it is not
    /// used by this run (a fall-back), so neither it nor a marker past it counts.
    pub(crate) fn resume(
        durable: Option<EpochId>,
        committed: Option<EpochId>,
        mut manifests: BTreeMap<EpochId, Offsets>,
    ) -> Self {
        manifests.retain(|epoch, _| Some(*epoch) <= durable);
        Self {
            manifests,
            repeat: committed.filter(|epoch| Some(*epoch) <= durable),
        }
    }

    /// Keeps the positions of `epoch`'s manifest.
    pub(crate) fn note(&mut self, epoch: EpochId, offsets: Offsets) {
        let _replayed = self.manifests.insert(epoch, offsets);
    }

    /// The epoch whose call a restart repeats, once.
    pub(crate) fn take_repeat(&mut self) -> Option<EpochId> {
        self.repeat.take()
    }

    /// What `source` is told once `epoch` is committed: the manifest and its positions of the
    /// source's splits. `None` when there is no such manifest or it holds none of them.
    pub(crate) fn due(
        &self,
        epoch: EpochId,
        source: SourceId,
        held_back: bool,
    ) -> Option<(EpochId, Offsets)> {
        let (manifest, offsets) = if held_back {
            self.manifests.range(..epoch).next_back()?
        } else {
            self.manifests.get_key_value(&epoch)?
        };
        let of_source: Offsets = offsets
            .iter()
            .filter(|(split, _)| split.source == source)
            .map(|(split, at)| (split.clone(), at.clone()))
            .collect();
        (!of_source.is_empty()).then_some((*manifest, of_source))
    }

    /// Every source was told of `epoch`: no later commit reports a manifest below it, and an
    /// older repeat has nothing to add.
    pub(crate) fn told(&mut self, epoch: EpochId) {
        self.manifests = self.manifests.split_off(&epoch);
        self.repeat = self.repeat.filter(|repeat| *repeat > epoch);
    }
}

#[cfg(test)]
mod tests;
