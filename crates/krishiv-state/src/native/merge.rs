// SPDX-License-Identifier: Apache-2.0
//! Compaction: which files to merge, and the merge.
//!
//! Files of commits are level 0; a merge of the runs of up to eight stamps writes one run of the next level ([`pick`]
//! has the rules). Runs of one stamp share no key group of a slot. Readers go by the stamp alone, the level only says
//! what to merge next. Files with only cuts are joined by themselves ([`join`]). Rows of slots with windows get files of
//! their own ([`windowed`]).

mod join;
mod pick;
mod spans;
mod windowed;

use std::cmp::Reverse;
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::ops::Range;
use std::sync::Arc;

use super::budget::{Charge, Stop};
use super::cuts::{CutIndex, split, stamp};
use super::files::StoreError;
use super::narrow::{Memory, Rows};
use super::output::{OutputLimits, Outputs};
use super::read::Reader;
use super::rows::{Bounds, Value};
use super::types::{
    Cut, FileEntry, MergeJob, NextName, SlotBounds, Stamp, Valid, ValidSlots, Version,
};
use crate::key::StateSlot;
use windowed::{Kind, kind_of, listed, slots_of};

pub(crate) use pick::{behind, pick};
pub(crate) use windowed::{WindowSlots, Windowed, whole};

/// From this level on a merge without the memory it needs does not move its inputs up.
const TOP: u8 = 32;
/// The area for the cuts of joined files. Half of it is the most a cut file has.
const CUT_SIDE: usize = 2 * pick::CUT_FILE_BYTES as usize;

fn ranges_meet<T: Ord>(a: &Range<T>, b: &Range<T>) -> bool {
    a.start < b.end && b.start < a.end
}

/// The key groups of `slot` whose rows count in `valid`, limited to `groups`; whether there are any.
fn counts_in(valid: &Valid, slots: (StateSlot, StateSlot), groups: &Range<u32>) -> bool {
    match valid {
        Valid::All => true,
        Valid::Slots(own) => own
            .iter()
            .filter(|(slot, _)| (slots.0..=slots.1).contains(slot))
            .any(|(_, own)| own.iter().any(|own| ranges_meet(own, groups))),
    }
}

/// The key groups between the bounds of `file`.
fn groups_of(file: &FileEntry) -> Range<u32> {
    let group = |key: &[u8]| split(key).map(|((group, _), _)| group);
    // Bounds are longer than a head, so they have one unless the file has no rows.
    group(&file.first).unwrap_or(0)..group(&file.last.bytes).map_or(u32::MAX, |g| g + 1)
}

/// Whether both files may have a row of one key. It may say yes too often.
fn overlap(a: &FileEntry, b: &FileEntry) -> bool {
    if a.rows == 0 || b.rows == 0 || a.last.is_before(&b.first) || b.last.is_before(&a.first) {
        return false;
    }
    let meet = |x: &SlotBounds, y: &SlotBounds| {
        x.from <= y.to && y.from <= x.to && x.min <= y.max && y.min <= x.max
    };
    if !(a.slots.iter()).any(|x| b.slots.iter().any(|y| meet(x, y))) {
        return false;
    }
    valid_meet(&a.valid, &b.valid)
}

/// Whether a key group of a slot counts in both.
fn valid_meet(a: &Valid, b: &Valid) -> bool {
    match (a, b) {
        (Valid::Slots(own), Valid::Slots(_)) => (own.iter())
            .any(|(slot, groups)| groups.iter().any(|g| counts_in(b, (*slot, *slot), g))),
        _ => true,
    }
}

/// Whether `cut` may hide a row that is still in `file`.
fn reaches(cut: &Cut, file: &FileEntry) -> bool {
    let at = stamp(cut);
    file.at < at
        && file.cuts_applied < Some(at.epoch)
        && ranges_meet(&groups_of(file), &cut.groups)
        && counts_in(&file.valid, (cut.slot, cut.slot), &cut.groups)
        && file.slots.iter().any(|bounds| bounds.may_overlap(cut))
}

/// What counts in any of `files`, slot by slot. `None` if a file has too many slots to list them.
fn union<'a>(files: impl Iterator<Item = &'a Arc<FileEntry>>) -> Option<ValidSlots> {
    let mut slots: BTreeMap<StateSlot, Vec<Range<u32>>> = BTreeMap::new();
    for file in files {
        for (slot, groups) in listed(file)?.iter() {
            let own = slots.entry(*slot).or_default();
            own.extend(groups.iter().cloned());
        }
    }
    let joined = slots.into_iter().map(|(slot, mut groups)| {
        groups.sort_by_key(|g| g.start);
        let mut all: Vec<Range<u32>> = Vec::with_capacity(groups.len());
        for next in groups {
            match all.last_mut() {
                Some(last) if next.start <= last.end => last.end = last.end.max(next.end),
                _ => all.push(next),
            }
        }
        (slot, all)
    });
    Some(joined.collect())
}

/// The part of an output that counts: what counts in any of its inputs. "All" would claim key groups of another run
/// with the same stamp, so only the newest input may bring it. A file with only cuts ties with nothing.
fn output_valid(inputs: &[Arc<FileEntry>]) -> Valid {
    let with_rows = || inputs.iter().filter(|f| f.rows > 0);
    let newest = with_rows().map(|f| f.at).max();
    if with_rows().all(|f| Some(f.at) != newest || f.valid != Valid::All)
        && newest.is_some()
        && let Some(slots) = union(with_rows())
    {
        return Valid::Slots(slots);
    }
    Valid::All
}

/// The stamp of the output: that of the newest input with rows.
fn output_stamp(inputs: &[Arc<FileEntry>]) -> Option<Stamp> {
    let with_rows = inputs.iter().filter(|f| f.rows > 0).map(|f| f.at).max();
    with_rows.or_else(|| inputs.iter().map(|f| f.at).max())
}

/// The output puts the rows of every input at the age of the newest. So no other file whose age lies between may
/// have a key of an older input: its row would then lose against an older one. And of two files with one stamp only
/// one may claim a key group of a slot, even without a row there.
fn keeps_order(version: &Version, inputs: &[Arc<FileEntry>], names: &HashSet<&Arc<str>>) -> bool {
    let Some(newest) = output_stamp(inputs) else {
        return false;
    };
    let Some(oldest) = inputs.iter().filter(|f| f.rows > 0).map(|f| f.at).min() else {
        return true;
    };
    // Only computed if something ties.
    let mut valid = None;
    (version.files.iter())
        .filter(|x| x.rows > 0 && x.at >= oldest && x.at <= newest && !names.contains(&x.name))
        .all(|x| {
            if x.at == newest
                && valid_meet(valid.get_or_insert_with(|| output_valid(inputs)), &x.valid)
            {
                return false;
            }
            !(inputs.iter()).any(|input| input.rows > 0 && input.at < x.at && overlap(input, x))
        })
}

/// The merge of `inputs`, files of `version`, if it keeps the order of all rows.
pub(crate) fn job(
    version: &Version,
    mut inputs: Vec<Arc<FileEntry>>,
    level: u8,
) -> Option<MergeJob> {
    inputs.sort_by_key(|f| Reverse(f.at));
    let newest = output_stamp(&inputs)?;
    let names: HashSet<&Arc<str>> = inputs.iter().map(|f| &f.name).collect();
    if !keeps_order(version, &inputs, &names) {
        return None;
    }
    let outside = || version.files.iter().filter(|f| !names.contains(&f.name));
    // A cut of an input may reach files that share no key with any input.
    let has_cuts = inputs.iter().any(|f| f.cuts > 0);
    let older = outside()
        .filter(|f| f.rows > 0)
        .filter(|f| has_cuts || (f.at < newest && inputs.iter().any(|input| overlap(input, f))))
        .cloned()
        .collect();
    let cut_files = outside().filter(|f| f.cuts > 0).cloned().collect();
    drop(names);
    Some(MergeJob {
        inputs,
        cuts: Arc::clone(&version.cuts),
        epoch: version.epoch,
        level,
        older,
        cut_files,
    })
}

/// Whether the result of `job` may still take the place of its inputs in `version`.
pub(crate) fn still_allowed(version: &Version, job: &MergeJob) -> bool {
    let names: HashSet<&Arc<str>> = job.inputs.iter().map(|f| &f.name).collect();
    let there = version.files.iter().filter(|f| names.contains(&f.name));
    there.count() == names.len() && keeps_order(version, &job.inputs, &names)
}

/// The files outside a merge that may have an older row of a key, asked for ascending keys.
#[derive(Debug)]
struct Older {
    /// By their first key.
    ahead: VecDeque<Arc<FileEntry>>,
    near: Vec<Arc<FileEntry>>,
}

impl Older {
    fn new(files: &[Arc<FileEntry>]) -> Self {
        let mut ahead = files.to_vec();
        ahead.sort_by(|a, b| a.first.cmp(&b.first));
        Self {
            ahead: ahead.into(),
            near: Vec::new(),
        }
    }

    fn may_hold(&mut self, key: &[u8]) -> bool {
        while let Some(file) = self.ahead.pop_front_if(|f| f.first[..] <= *key) {
            self.near.push(file);
        }
        self.near.retain(|f| !f.last.is_before(key));
        self.near.iter().any(|f| f.may_hold(key))
    }
}

/// Leaves out cuts that a newer one of the same start and key groups includes, joins those of neighbouring key
/// groups, and sorts them as a cut block has them.
fn tidy(mut cuts: Vec<Cut>) -> Vec<Cut> {
    // By the end, open ends last.
    let end = |cut: &Cut| (cut.to.is_none(), cut.to.clone());
    cuts.sort_by_cached_key(|c| {
        (
            c.slot,
            c.groups.start,
            c.groups.end,
            c.from.clone(),
            Reverse(stamp(c)),
            Reverse(end(c)),
        )
    });
    let mut kept: Vec<Cut> = Vec::new();
    for cut in cuts {
        let included = kept.last().is_some_and(|k| {
            k.slot == cut.slot
                && k.groups == cut.groups
                && k.from == cut.from
                && end(k) >= end(&cut)
        });
        if !included {
            kept.push(cut);
        }
    }
    kept.sort_by_cached_key(|c| (c.slot, c.from.clone(), end(c), stamp(c), c.groups.start));
    let mut joined: Vec<Cut> = Vec::new();
    for cut in kept {
        match joined.last_mut() {
            Some(last)
                if last.slot == cut.slot
                    && last.from == cut.from
                    && last.to == cut.to
                    && last.at == cut.at
                    && cut.groups.start <= last.groups.end =>
            {
                last.groups.end = last.groups.end.max(cut.groups.end);
            }
            _ => joined.push(cut),
        }
    }
    joined.sort_by_cached_key(|c| (c.slot, c.groups.start, c.from.clone()));
    joined
}

/// What one pass of a merge writes.
struct Part {
    job: MergeJob,
    /// What counts in its output.
    valid: Valid,
    /// The cuts that older files need are in files already.
    cuts_done: bool,
}

/// The passes of `job` if one is not enough: windows and other rows go to files of their own. Also, an output that
/// does not claim all slots cannot hold every cut of an input that does, and one with older rows none that is newer. The
/// cuts then come first, by themselves.
fn parts_of(job: &MergeJob, windows: &WindowSlots) -> Option<Vec<Part>> {
    let valid = output_valid(&job.inputs);
    let kind = kind_of(&job.inputs, windows);
    let all_slots = |f: &Arc<FileEntry>| f.cuts > 0 && f.valid == Valid::All;
    // No cut may be newer than its file: what asks whether a file needs the cuts of another compares their stamps.
    let at = output_stamp(&job.inputs);
    let newer = |f: &Arc<FileEntry>| f.cuts > 0 && Some(f.at) > at;
    // A file with cuts is never dropped whole, so those of windows have none.
    let apart = (valid != Valid::All && job.inputs.iter().any(all_slots))
        || job.inputs.iter().any(newer)
        || (kind == Kind::Windows && job.inputs.iter().any(|f| f.cuts > 0));
    let slots = if kind == Kind::Mixed {
        union(job.inputs.iter().filter(|f| f.rows > 0))
    } else {
        None
    };
    let Some(slots) = slots else {
        let part = || Part {
            job: job.clone(),
            valid,
            cuts_done: true,
        };
        return apart.then(|| vec![part()]);
    };
    let side = |window: bool| {
        let wanted = |slot: &StateSlot| windows.contains(slot) == window;
        let of = |slots: &ValidSlots| -> ValidSlots {
            let own = slots.iter().filter(|(slot, _)| wanted(slot));
            own.cloned().collect()
        };
        let own = of(&slots);
        let has_rows = |f: &FileEntry| slots_of(f).is_some_and(|s| s.iter().any(wanted));
        if !job.inputs.iter().any(|f| has_rows(f)) {
            return None;
        }
        let limited = |f: &Arc<FileEntry>| {
            let valid = match &f.valid {
                // Its cuts may hide rows of slots that it has no rows of.
                Valid::All if f.cuts > 0 => whole(own.iter().map(|(slot, _)| *slot)),
                Valid::All => whole(slots_of(f)?.into_iter().filter(wanted)),
                Valid::Slots(slots) => of(slots),
            };
            (!valid.is_empty()).then(|| {
                Arc::new(FileEntry {
                    valid: Valid::Slots(valid),
                    ..FileEntry::clone(f)
                })
            })
        };
        Some(Part {
            job: MergeJob {
                inputs: job.inputs.iter().filter_map(limited).collect(),
                ..job.clone()
            },
            valid: Valid::Slots(own),
            cuts_done: true,
        })
    };
    Some([false, true].into_iter().filter_map(side).collect())
}

/// Runs `job` ([`DataFiles::merge`](super::types::DataFiles::merge)). A job that takes one run up only gives its files
/// the new level: they keep their names and valid parts, and nothing is read. So does one that goes up and whose cuts
/// the pool has no memory for, because a seal may wait for the level to get empty. Any other goes through its keys in
/// [`spans`] then. One merge of a store runs at a time.
pub(crate) async fn merge(
    reader: &Reader,
    job: MergeJob,
    windows: &WindowSlots,
    names: &NextName,
    limits: OutputLimits,
) -> Result<Vec<FileEntry>, StoreError> {
    let Some(at) = output_stamp(&job.inputs) else {
        return Ok(Vec::new());
    };
    let cut_limits = OutputLimits {
        side: CUT_SIDE,
        ..limits
    };
    if job.inputs.iter().all(|f| f.rows == 0) {
        return join::join(reader, &job, at, names, cut_limits).await;
    }
    let goes_up = (job.inputs.iter()).all(|f| f.rows > 0 && f.level < job.level);
    if goes_up && job.inputs.iter().all(|f| f.at == at) {
        return Ok(moved_up(&job));
    }
    let Some(parts) = parts_of(&job, windows) else {
        let part = Part {
            valid: output_valid(&job.inputs),
            job,
            cuts_done: false,
        };
        return match rewrite(reader, &part, at, names, limits).await {
            Err(Stop::Memory(_)) if goes_up && part.job.level < TOP => Ok(moved_up(&part.job)),
            Err(Stop::Memory(_)) => spans::rewrite(reader, &part, at, names, limits).await,
            Err(Stop::Store(e)) => Err(e),
            Ok(files) => Ok(files),
        };
    };
    let mut files = Vec::new();
    if job.inputs.iter().any(|f| f.cuts > 0) {
        let _reserve = reader.budget().merge().await;
        files = join::write(reader, &job, names, cut_limits).await?;
    }
    for part in &parts {
        files.extend(match rewrite(reader, part, at, names, limits).await {
            Ok(files) => files,
            Err(Stop::Memory(_)) => spans::rewrite(reader, part, at, names, limits).await?,
            Err(Stop::Store(e)) => return Err(e),
        });
    }
    Ok(files)
}

fn moved_up(job: &MergeJob) -> Vec<FileEntry> {
    let moved = |f: &Arc<FileEntry>| FileEntry {
        level: job.level,
        ..FileEntry::clone(f)
    };
    job.inputs.iter().map(moved).collect()
}

/// Writes what is left of the inputs of `part`. Nothing of it is written yet when it stops for memory.
async fn rewrite(
    reader: &Reader,
    part: &Part,
    at: Stamp,
    names: &NextName,
    mut limits: OutputLimits,
) -> Result<Vec<FileEntry>, Stop> {
    let job = &part.job;
    let budget = reader.budget();
    let _reserve = budget.merge().await;
    let with_cuts = job.inputs.iter().filter(|f| f.cuts > 0).cloned();
    let (own, _own_charge) = reader.cuts(with_cuts.collect(), |_, _| true).await?;
    let wanted = |slots: (StateSlot, StateSlot), groups: &Range<u32>| {
        (job.inputs.iter()).any(|f| {
            f.rows > 0
                && ranges_meet(&groups_of(f), groups)
                && f.slots.iter().any(|b| b.from <= slots.1 && slots.0 <= b.to)
        })
    };
    let (mut cuts, cut_charge) = reader.cuts(job.cut_files.clone(), wanted).await?;
    cuts.extend(job.cuts.iter().cloned());

    let needed = own
        .iter()
        .filter(|_| !part.cuts_done)
        .filter(|c| job.older.iter().any(|f| reaches(c, f)));
    let needed = tidy(needed.cloned().collect());
    cuts.extend(own);

    // The cuts come first: without memory for them there is no merge like this.
    let bytes = |n: u64| usize::try_from(n).unwrap_or(usize::MAX);
    let mut more = budget.charge();
    let extra = limits.merged_rows.saturating_sub(limits.rows);
    if more.grow(bytes(extra)).is_ok() {
        limits.rows = limits.merged_rows.max(limits.rows);
    }

    let bounds = Bounds::merge(CutIndex::new(tidy(cuts)));
    let inputs = job.inputs.clone();
    let mut older = Older::new(&job.older);
    // The area of the output has the room for a row that is decoded; a larger one is copied.
    let memory = Memory {
        large: Charge::fixed(usize::MAX),
        cuts: cut_charge,
    };
    let charge = Charge::fixed(budget.sizes.inputs);
    let mut rows = Box::pin(Rows::new(reader.clone(), inputs, bounds, charge, memory)).await?;
    let mut out = Outputs::new(reader.files(), names, at, job.level, limits);
    let written = async {
        for cut in &needed {
            out.cut(cut).await?;
        }
        write_rows(reader, &mut rows, &mut older, &mut out).await?;
        out.finish().await
    };
    let written: Result<(), StoreError> = written.await;
    if let Err(e) = written {
        out.give_up().await;
        return Err(e.into());
    }
    Ok(finished(out, part))
}

/// Writes `rows` without the delete marks that no older file needs.
async fn write_rows(
    reader: &Reader,
    rows: &mut Rows,
    older: &mut Older,
    out: &mut Outputs<'_>,
) -> Result<(), StoreError> {
    while let Some(value) = rows.next().await? {
        if let Value::Large(row) = &value {
            if row.is_plain() {
                // It has a value, for no key is that long.
                out.copy_row(reader, rows.key(), row).await?;
                continue;
            }
            out.room_for(row.bytes()).await?;
        }
        let value = rows.value(value).await?;
        if value.is_some() || older.may_hold(rows.key()) {
            out.row(rows.key(), value.as_ref()).await?;
        }
    }
    Ok(())
}

/// The files of `out` with what the inputs of `part` say about them.
fn finished(out: Outputs<'_>, part: &Part) -> Vec<FileEntry> {
    let mut files = out.into_files();
    for file in &mut files {
        // A file with only cuts ties with nothing.
        file.valid = if file.rows > 0 {
            part.valid.clone()
        } else {
            Valid::All
        };
        file.cuts_applied = Some(part.job.epoch);
    }
    files
}

#[cfg(test)]
mod tests;
