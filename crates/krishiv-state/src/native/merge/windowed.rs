// SPDX-License-Identifier: Apache-2.0
//! Which slots hold windows. Their rows get files of their own: closing a window then drops files whole, and a
//! long-lived state in the same store keeps none of them. This is only about cost: whatever is taken for a window
//! here, the valid parts of the files say which rows count.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use bytes::Bytes;
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_types::stream::EpochId;

use super::super::cuts::stamp;
use super::super::types::{FileEntry, Valid, ValidSlots, Version};
use crate::key::StateSlot;

/// For how many epochs a new file of windows is left alone: it will probably be dropped whole.
pub(crate) const WAIT_EPOCHS: u64 = 64;
/// A file with more slots than this between its bounds is never split.
const MAX_SLOTS: usize = 1024;

/// The slots with windows.
pub(crate) type WindowSlots = Arc<BTreeSet<StateSlot>>;

/// Finds them by their cuts: closing windows cuts from the same key as before up to a higher one. A new process
/// learns it again with the second window that closes.
#[derive(Debug, Default)]
pub(crate) struct Windowed {
    slots: WindowSlots,
    /// The last cut of each slot with an end: where it starts and ends.
    last: BTreeMap<StateSlot, (Bytes, Bytes)>,
    /// The cuts up to this epoch are known.
    seen: Option<EpochId>,
}

impl Windowed {
    /// The slots known so far.
    pub(crate) fn slots(&self) -> WindowSlots {
        Arc::clone(&self.slots)
    }

    /// Looks at the new cuts of `version`, and returns the slots known by then.
    pub(crate) fn learn(&mut self, version: &Version) -> WindowSlots {
        let new = version.cuts.iter().map(|cut| (stamp(cut).epoch, cut));
        let new = new.filter(|(epoch, _)| self.seen.is_none_or(|seen| *epoch > seen));
        let mut epochs: BTreeMap<EpochId, Vec<(StateSlot, &Bytes, &Bytes)>> = BTreeMap::new();
        for (epoch, cut) in new {
            let cuts = epochs.entry(epoch).or_default();
            cuts.extend(cut.to.as_ref().map(|to| (cut.slot, &cut.from, to)));
        }
        for (epoch, mut cuts) in epochs {
            for (slot, from, to) in &cuts {
                let moved_on = |(start, end): &(Bytes, Bytes)| start == *from && end < *to;
                if self.last.get(slot).is_some_and(moved_on) && !self.slots.contains(slot) {
                    Arc::make_mut(&mut self.slots).insert(*slot);
                }
            }
            // Of several cuts the one that starts first counts, and of those the longest.
            cuts.sort_unstable_by(|a, b| (a.0, b.1, a.2).cmp(&(b.0, a.1, b.2)));
            for (slot, from, to) in cuts {
                self.last.insert(slot, (from.clone(), to.clone()));
            }
            self.seen = Some(epoch);
        }
        self.slots()
    }
}

/// What the rows of a run are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// No windows, as far as anybody knows.
    Plain,
    Windows,
    Mixed,
}

/// Whether the bounds of `file` name `slot`.
fn has(file: &FileEntry, slot: StateSlot) -> bool {
    file.rows > 0 && (file.slots.iter()).any(|b| (b.from..=b.to).contains(&slot))
}

/// The slots of `file` that may have a row that counts. `None` if there are too many to tell.
pub(super) fn slots_of(file: &FileEntry) -> Option<Vec<StateSlot>> {
    match &file.valid {
        Valid::Slots(own) => {
            let own = own.iter().map(|(slot, _)| *slot);
            Some(own.filter(|slot| has(file, *slot)).collect())
        }
        Valid::All => {
            let slots = file.slots.iter().flat_map(|b| b.from.0..=b.to.0);
            let slots: Vec<_> = slots.take(MAX_SLOTS + 1).map(StateSlot).collect();
            (slots.len() <= MAX_SLOTS).then_some(slots)
        }
    }
}

/// The kind of the files of a run.
pub(crate) fn kind_of(files: &[Arc<FileEntry>], windows: &WindowSlots) -> Kind {
    if windows.is_empty() {
        return Kind::Plain;
    }
    let (mut some, mut others) = (false, false);
    for file in files {
        let Some(slots) = slots_of(file) else {
            return Kind::Plain;
        };
        for slot in slots {
            let window = windows.contains(&slot);
            some |= window;
            others |= !window;
        }
    }
    match (some, others) {
        (true, true) => Kind::Mixed,
        (true, false) => Kind::Windows,
        _ => Kind::Plain,
    }
}

/// `slots` with all their key groups.
pub(crate) fn whole(slots: impl IntoIterator<Item = StateSlot>) -> ValidSlots {
    let all = |slot| (slot, std::iter::once(0..KEY_GROUPS).collect());
    slots.into_iter().map(all).collect()
}

/// What counts in `file`, as a list: a file in which all counts has only the slots of its rows. `None` if those are
/// too many.
pub(crate) fn listed(file: &FileEntry) -> Option<ValidSlots> {
    match &file.valid {
        Valid::Slots(own) => Some(Arc::clone(own)),
        Valid::All => slots_of(file).map(whole),
    }
}
