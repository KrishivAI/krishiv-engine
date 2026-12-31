// SPDX-License-Identifier: Apache-2.0
//! Compaction: which files to merge, and the merge.
//!
//! Files of commits are level 0; a merge of the runs of up to eight stamps writes one run of the next level. A run is
//! the files of one write. Runs of one stamp share no key group of a slot, so a merge takes all files of a stamp
//! together, at the highest level of any of them (after a restore from two manifests they can differ). Once windowed
//! slots get files of their own, their runs must be told apart by the valid parts. Readers go by the stamp alone, the
//! level only says what to merge next.

use std::cmp::Reverse;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::ops::Range;
use std::sync::Arc;

use super::budget::{Charge, Stop};
use super::cuts::{CutIndex, split, stamp};
use super::files::StoreError;
use super::narrow::{Memory, Rows};
use super::output::{OutputLimits, Outputs};
use super::read::Reader;
use super::rows::{Bounds, Value};
use super::types::{Cut, FileEntry, MergeJob, NextName, SlotBounds, Stamp, Valid, Version};
use crate::key::StateSlot;

/// The most runs one job takes, and how many it waits for.
const RUNS: usize = 8;
/// With more runs than this in a level, two are enough for a job.
const HURRY: usize = 32;
/// With more than this, a run that fits with no other goes to the next level alone.
const PRESSED: usize = 64;
/// How many windows of runs are tried in a level.
const TRIED: usize = 16;
/// The most files with only cuts that a job takes along.
const CUT_FILES: usize = 64;
/// From this level on a merge without the memory it needs fails instead of moving its inputs up.
const TOP: u8 = 32;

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
    match (&a.valid, &b.valid) {
        (Valid::Slots(own), Valid::Slots(_)) => (own.iter()).any(|(slot, groups)| {
            groups
                .iter()
                .any(|g| counts_in(&b.valid, (*slot, *slot), g))
        }),
        _ => true,
    }
}

/// Whether `cut` hides, or once may have hidden, a row of `file`.
fn reaches(cut: &Cut, file: &FileEntry) -> bool {
    file.at < stamp(cut)
        && ranges_meet(&groups_of(file), &cut.groups)
        && counts_in(&file.valid, (cut.slot, cut.slot), &cut.groups)
        && file.slots.iter().any(|bounds| bounds.may_overlap(cut))
}

/// The part of an output that counts: what counts in any of its inputs. "All" would claim key groups of another run
/// with the same stamp. A file with only cuts ties with nothing.
fn output_valid(inputs: &[Arc<FileEntry>]) -> Valid {
    let mut slots: BTreeMap<StateSlot, Vec<Range<u32>>> = BTreeMap::new();
    for file in inputs {
        match &file.valid {
            Valid::All => return Valid::All,
            Valid::Slots(own) => {
                for (slot, groups) in own.iter() {
                    slots
                        .entry(*slot)
                        .or_default()
                        .extend(groups.iter().cloned());
                }
            }
        }
    }
    if inputs.iter().all(|f| f.rows == 0) {
        return Valid::All;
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
    Valid::Slots(joined.collect())
}

/// The stamp of the output: that of the newest input with rows.
fn output_stamp(inputs: &[Arc<FileEntry>]) -> Option<Stamp> {
    let with_rows = inputs.iter().filter(|f| f.rows > 0).map(|f| f.at).max();
    with_rows.or_else(|| inputs.iter().map(|f| f.at).max())
}

/// The output puts the rows of every input at the age of the newest. So no other file whose age lies between may
/// have a key of an older input: its row would then lose against an older one.
fn keeps_order(version: &Version, inputs: &[Arc<FileEntry>], names: &HashSet<&Arc<str>>) -> bool {
    let Some(newest) = output_stamp(inputs) else {
        return false;
    };
    let Some(oldest) = inputs.iter().filter(|f| f.rows > 0).map(|f| f.at).min() else {
        return true;
    };
    (version.files.iter())
        .filter(|x| x.at > oldest && x.at <= newest && !names.contains(&x.name))
        .all(|x| {
            !inputs
                .iter()
                .any(|input| input.at < x.at && overlap(input, x))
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

/// All files of one stamp, and whether a merge has one of them already.
type Run = (Vec<Arc<FileEntry>>, bool);

/// The merge `version` needs most, without the files in `busy`.
pub(crate) fn pick(version: &Version, busy: &HashSet<Arc<str>>) -> Option<MergeJob> {
    let mut run_level: HashMap<Stamp, u8> = HashMap::new();
    for file in version.files.iter().filter(|f| f.rows > 0) {
        let level = run_level.entry(file.at).or_default();
        *level = file.level.max(*level);
    }
    // Per level the runs, oldest first, each with whether a merge has it already.
    let mut levels: BTreeMap<u8, BTreeMap<Stamp, Run>> = BTreeMap::new();
    let mut only_cuts = Vec::new();
    for file in &version.files {
        let taken = busy.contains(&file.name);
        if file.rows > 0 {
            let runs = levels
                .entry(run_level.get(&file.at).copied().unwrap_or(file.level))
                .or_default();
            let run = runs.entry(file.at).or_default();
            run.0.push(Arc::clone(file));
            run.1 |= taken;
        } else if !taken && file.cuts > 0 {
            only_cuts.push(Arc::clone(file));
        }
    }
    let least = |runs: usize| match runs {
        0..=HURRY => RUNS,
        n if n <= PRESSED => 2,
        _ => 1,
    };
    // The oldest cuts reach the fewest files, so they go first.
    only_cuts.reverse();
    let many_cuts = only_cuts.len() >= least(only_cuts.len()).max(2);
    only_cuts.truncate(CUT_FILES);

    let mut order: Vec<_> = levels
        .iter()
        .map(|(l, r)| (least(r.len()), *l, r))
        .collect();
    order.sort_by_key(|(least, level, _)| (*least, *level));
    for (least, level, runs) in order {
        let runs: Vec<_> = runs.values().collect();
        let windows = (0..runs.len()).take_while(|start| runs.len() - start >= least);
        for start in windows.take(TRIED) {
            let free = runs.get(start..).unwrap_or_default().iter();
            let free: Vec<_> = free.take(RUNS).take_while(|(_, taken)| !taken).collect();
            for len in (least..=free.len()).rev() {
                let window = free.get(..len).unwrap_or_default().iter();
                let mut inputs: Vec<_> = window.flat_map(|(files, _)| files).cloned().collect();
                // One run alone only moves up, without being read.
                if len > 1 && level == 0 {
                    inputs.extend(only_cuts.iter().cloned());
                }
                if let Some(job) = job(version, inputs, level.saturating_add(1)) {
                    return Some(job);
                }
            }
        }
    }
    if many_cuts {
        return job(version, only_cuts, 0);
    }
    None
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

/// Runs `job` ([`DataFiles::merge`](super::types::DataFiles::merge)). A job of one run only gives its files the new
/// level: they keep their names and valid parts, and nothing is read. So does one whose cuts or largest row the pool
/// has no memory for, because a seal may wait for the level to get empty. One merge of a store runs at a time.
pub(crate) async fn merge(
    reader: &Reader,
    job: MergeJob,
    names: &NextName,
    limits: OutputLimits,
) -> Result<Vec<FileEntry>, StoreError> {
    let Some(at) = output_stamp(&job.inputs) else {
        return Ok(Vec::new());
    };
    if job.inputs.iter().all(|f| f.at == at && f.rows > 0) {
        return Ok(moved_up(&job));
    }
    match rewrite(reader, &job, at, names, limits).await {
        Ok(files) => Ok(files),
        Err(Stop::Memory(_)) if job.level < TOP && job.inputs.iter().any(|f| f.rows > 0) => {
            Ok(moved_up(&job))
        }
        Err(e) => Err(e.into()),
    }
}

fn moved_up(job: &MergeJob) -> Vec<FileEntry> {
    let moved = |f: &Arc<FileEntry>| FileEntry {
        level: job.level,
        ..FileEntry::clone(f)
    };
    job.inputs.iter().map(moved).collect()
}

/// Writes what is left of the inputs of `job`. Nothing is written yet when it stops for memory.
async fn rewrite(
    reader: &Reader,
    job: &MergeJob,
    at: Stamp,
    names: &NextName,
    mut limits: OutputLimits,
) -> Result<Vec<FileEntry>, Stop> {
    let budget = reader.budget();
    let _reserve = budget.merge().await;
    let bytes = |n: u64| usize::try_from(n).unwrap_or(usize::MAX);
    let mut more = budget.charge();
    let extra = limits.merged_rows.saturating_sub(limits.rows);
    if more.grow(bytes(extra)).is_ok() {
        limits.rows = limits.merged_rows.max(limits.rows);
    }
    // A row larger than the area is alone in it.
    let largest = job.inputs.iter().map(|f| f.largest_block).max();
    let mut largest_row = budget.must(bytes(limits.rows));
    largest_row.grow(bytes(largest.unwrap_or_default().into()))?;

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

    let mut out = Outputs::new(reader.files(), names, at, job.level, limits);
    let needed = own
        .iter()
        .filter(|c| job.older.iter().any(|f| reaches(c, f)));
    for cut in tidy(needed.cloned().collect()) {
        out.cut(&cut).await?;
    }
    cuts.extend(own);

    let bounds = Bounds::merge(CutIndex::new(tidy(cuts)));
    let inputs = job.inputs.clone();
    let mut older = Older::new(&job.older);
    // The area of the output has the room for a large row.
    let memory = Memory {
        large: Charge::fixed(usize::MAX),
        cuts: cut_charge,
    };
    let charge = Charge::fixed(budget.sizes.inputs);
    let mut rows = Box::pin(Rows::new(reader.clone(), inputs, bounds, charge, memory)).await?;
    while let Some(value) = rows.next().await? {
        if let Value::Large(row) = &value {
            out.room_for(row.bytes()).await?;
        }
        let value = rows.value(value).await?;
        if value.is_some() || older.may_hold(rows.key()) {
            out.row(rows.key(), value.as_ref()).await?;
        }
    }
    let valid = output_valid(&job.inputs);
    let mut files = out.finish().await?;
    for file in &mut files {
        file.valid = valid.clone();
    }
    Ok(files)
}

#[cfg(test)]
mod tests;
