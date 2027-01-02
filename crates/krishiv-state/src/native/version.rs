// SPDX-License-Identifier: Apache-2.0
//! How the next [`Version`] follows from the last one (`docs/own-store.md`, section 4): which cuts stay and where they
//! are stored, and which files leave because nothing in them counts any more. Bounds may be too wide, so every
//! question here is answered on the safe side.

use std::ops::Range;
use std::sync::Arc;

use krishiv_kernels::hash::routing::KEY_GROUPS;

use super::buffer::join;
use super::manifest::MAX_CUTS;
use super::types::{Cut, CutStamp, FileEntry, MAX_BOUND_BYTES, SlotBounds, Stamp, Valid};
use crate::key::{StateSlot, key_group_of};

/// The age of a cut outside the files, which always has a fixed one.
fn age(cut: &Cut) -> Stamp {
    match cut.at {
        CutStamp::Fixed(at) => at,
        CutStamp::OfFile { part } => Stamp {
            epoch: krishiv_types::stream::EpochId(0),
            part,
        },
    }
}

/// The key groups from the first to the last key of `file`.
fn group_span(file: &FileEntry) -> Range<u32> {
    let first = key_group_of(&file.first).map_or(0, |g| u32::from(g.get()));
    let last = key_group_of(&file.last.bytes).map_or(KEY_GROUPS, |g| u32::from(g.get()) + 1);
    first..last
}

/// The key groups of `span` in which rows of `slot` count.
fn valid_groups(file: &FileEntry, slot: StateSlot, span: &Range<u32>) -> Vec<Range<u32>> {
    let clip = |g: &Range<u32>| g.start.max(span.start)..g.end.min(span.end);
    match &file.valid {
        Valid::All => vec![span.clone()],
        Valid::Slots(slots) => (slots.iter())
            .filter(|(s, _)| *s == slot)
            .flat_map(|(_, groups)| groups.iter().map(clip))
            .filter(|g| !g.is_empty())
            .collect(),
    }
}

/// Whether `cut` may hide a row of `file`. Their ages are the caller's question.
pub(crate) fn may_overlap(file: &FileEntry, cut: &Cut) -> bool {
    let span = group_span(file);
    file.rows > 0
        && file.slots.iter().any(|s| s.may_overlap(cut))
        && valid_groups(file, cut.slot, &span)
            .iter()
            .any(|g| g.start < cut.groups.end && cut.groups.start < g.end)
}

/// Whether no row of `file` counts any more: all lie outside its valid part or under a cut that is newer. A file with
/// cuts of its own is never hidden, because the entry does not say what those cover.
pub(crate) fn hidden(file: &FileEntry, cuts: &[Cut]) -> bool {
    if file.cuts > 0 {
        return false;
    }
    let span = group_span(file);
    let all_cut = |bounds: &SlotBounds, groups: Range<u32>| {
        let mut covering: Vec<&Range<u32>> = (cuts.iter())
            .filter(|c| age(c) > file.at && bounds.all_hidden_by(c))
            .map(|c| &c.groups)
            .collect();
        covering.sort_unstable_by_key(|g| g.start);
        let mut next = groups.start;
        for g in covering {
            if g.start <= next {
                next = next.max(g.end);
            }
        }
        next >= groups.end
    };
    file.slots.iter().all(|bounds| {
        (bounds.from.0..=bounds.to.0)
            .flat_map(|slot| valid_groups(file, StateSlot(slot), &span))
            .all(|groups| all_cut(bounds, groups))
    })
}

/// Whether `cut` may hide a row of `file` that is still in it. A merge has already left out what the cuts up to
/// [`FileEntry::cuts_applied`] hide.
fn hides(cut: &Cut, file: &FileEntry) -> bool {
    let age = age(cut);
    file.at < age && file.cuts_applied < Some(age.epoch) && may_overlap(file, cut)
}

/// How many cuts before a cut are asked whether they replace it. A cut that stays needlessly costs only its space.
const NEAR: usize = 32;

/// The cuts that are still needed out of `cuts`: joined, without those that a newer one covers whole (as far as it is
/// found), and without those that no file in `files` needs. `files` are all that rows can still be read from, inputs
/// of running merges included.
pub(crate) fn needed(cuts: Vec<Cut>, files: &[Arc<FileEntry>]) -> Vec<Cut> {
    let mut cuts = join(cuts);
    let all = cuts.clone();
    let from_start: Vec<Cut> = cuts.iter().filter(|c| c.from.is_empty()).cloned().collect();
    let replaced = |cut: &Cut| {
        // Sorted by slot and lower bound: those from the start of the slot, and those that start here or just before.
        let first = from_start.partition_point(|c| c.slot < cut.slot);
        let whole = from_start
            .iter()
            .skip(first)
            .take_while(|c| c.slot == cut.slot);
        let end = all.partition_point(|c| (c.slot, &c.from) <= (cut.slot, &cut.from));
        let near = (all.iter().take(end).rev().take(NEAR)).take_while(|c| c.slot == cut.slot);
        (whole.chain(near)).any(|newer| {
            newer != cut
                && age(newer) >= age(cut)
                && newer.groups.start <= cut.groups.start
                && newer.groups.end >= cut.groups.end
                && match (&newer.to, &cut.to) {
                    (None, _) => true,
                    (Some(newer), Some(cut)) => newer >= cut,
                    (Some(_), None) => false,
                }
        })
    };
    cuts.retain(|cut| !replaced(cut) && files.iter().any(|f| hides(cut, f)));
    cuts
}

/// Whether a manifest does not hold `cut`, because of its bounds.
fn is_long(cut: &Cut) -> bool {
    let ends = [Some(&cut.from), cut.to.as_ref()];
    ends.into_iter()
        .flatten()
        .any(|b| b.len() > MAX_BOUND_BYTES)
}

/// Splits `cuts` into those a manifest holds and those that go into the cut block of a data file: every one with a long
/// bound, and the oldest beyond [`MAX_CUTS`].
pub(crate) fn split_for_manifest(cuts: Vec<Cut>) -> (Vec<Cut>, Vec<Cut>) {
    let (mut block, mut short): (Vec<_>, Vec<_>) = cuts.into_iter().partition(is_long);
    if short.len() > MAX_CUTS {
        short.sort_by_key(|c| std::cmp::Reverse(age(c)));
        block.extend(short.drain(MAX_CUTS..));
        short = join(short);
    }
    sort_block(&mut block);
    (short, block)
}

/// Puts `cuts` into the order of a cut block.
pub(crate) fn sort_block(cuts: &mut [Cut]) {
    cuts.sort_by(|a, b| (a.slot, a.groups.start, &a.from).cmp(&(b.slot, b.groups.start, &b.from)));
}

/// Puts `files` into the order of a version: newest first.
pub(crate) fn sort_files(files: &mut [Arc<FileEntry>]) {
    files.sort_by_key(|f| std::cmp::Reverse(f.at));
}

#[cfg(test)]
mod tests;
