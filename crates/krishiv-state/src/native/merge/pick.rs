// SPDX-License-Identifier: Apache-2.0
//! Which files to merge next.
//!
//! A **place** is one stamp. The **runs** of a place are its files with rows, told apart by their valid parts: files
//! that share a key group of a slot, directly or through others, are one run. Runs that tie come from a rescale. A
//! job takes whole runs. Files with only cuts tie with nothing and have jobs of their own. Runs of windows are joined
//! only with each other, and not before they are old: most are dropped whole by then.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use super::job;
use super::windowed::{Kind, WAIT_EPOCHS, WindowSlots, kind_of};
use crate::native::types::{FileEntry, MergeJob, Stamp, Valid, Version};

/// The most places one job takes, and how many it waits for.
pub(super) const PLACES: usize = 8;
/// With more files than this at level 0, two places are enough for a job.
pub(super) const HURRY: usize = 32;
/// With more than this at level 0, a run that fits with no other goes to level 1 alone; and a seal waits.
pub(super) const PRESSED: usize = 64;
/// With more runs than this in a higher level that has no other job, the next places of any level are joined.
pub(super) const STUCK: usize = 16;
/// How many windows of places are tried in a level.
const TRIED: usize = 16;

/// How many small cut files a join waits for, and the most it takes.
const JOINED: usize = 8;
/// The largest cut file.
pub(super) const CUT_FILE_BYTES: u32 = 16 << 20;
/// What a cut file has for its cuts; the rest is for the header, the footer and the fixed parts of the index.
pub(super) const CUT_ROOM: u64 = CUT_FILE_BYTES as u64 - (64 << 10);
/// Cuts are applied to the older files once those that such a file still needs take more than this, and more than a
/// tenth of those files.
const APPLIED_FROM: u64 = 64 << 20;
const APPLIED_PART: u64 = 10;
/// The most files of a job that applies cuts to more than one place. Together those after the first take at most
/// [`APPLIED_FROM`]. So many because thousands of spills may leave a file each, and every job reads all the cuts.
pub(super) const APPLIED_FILES: usize = 1_024;
/// A seal waits once the cuts take this many times as much.
pub(super) const APPLIED_LATE: u64 = 4;

struct Run {
    files: Vec<Arc<FileEntry>>,
    level: u8,
    /// Whether a merge has one of its files already.
    busy: bool,
    kind: Kind,
    /// It has windows and is too new for a merge.
    waits: bool,
}

/// The end of the chain that `n` is on.
fn find(root: &mut [usize], mut n: usize) -> usize {
    while let Some(up) = root.get(n).copied().filter(|up| *up != n) {
        let above = root.get(up).copied().unwrap_or(up);
        if let Some(own) = root.get_mut(n) {
            *own = above;
        }
        n = above;
    }
    n
}

/// The runs of files with one stamp.
fn runs_of(files: Vec<Arc<FileEntry>>, busy: &HashSet<Arc<str>>) -> Vec<Run> {
    // The first file of the run of each file; a chain that leads to itself.
    let mut root: Vec<usize> = (0..files.len()).collect();
    let mut join = |a: usize, b: usize| {
        let (a, b) = (find(&mut root, a), find(&mut root, b));
        if let Some(up) = root.get_mut(a.max(b)) {
            *up = a.min(b);
        }
    };
    if files.iter().any(|f| f.valid == Valid::All) {
        (1..files.len()).for_each(|n| join(0, n));
    } else {
        let mut ranges = Vec::new();
        for (n, file) in files.iter().enumerate() {
            if let Valid::Slots(slots) = &file.valid {
                for (slot, groups) in slots.iter() {
                    ranges.extend(groups.iter().map(|g| (*slot, g.start, g.end, n)));
                }
            }
        }
        ranges.sort_unstable();
        // The slot, the furthest end in it so far, and a file that is there.
        let mut last = None;
        for (slot, start, end, n) in ranges {
            last = match last {
                Some((of, furthest, m)) if of == slot && start < furthest => {
                    join(m, n);
                    Some((slot, end.max(furthest), n))
                }
                _ => Some((slot, end, n)),
            };
        }
    }
    let mut runs: BTreeMap<usize, Run> = BTreeMap::new();
    for (n, file) in files.into_iter().enumerate() {
        let run = runs.entry(find(&mut root, n)).or_insert(Run {
            files: Vec::new(),
            level: 0,
            busy: false,
            kind: Kind::Plain,
            waits: false,
        });
        run.level = run.level.max(file.level);
        run.busy |= busy.contains(&file.name);
        run.files.push(file);
    }
    runs.into_values().collect()
}

/// What the cuts of a cut file take at most in a file that a join writes: there a cut stands once for each separate
/// range of key groups that counts.
pub(super) fn cut_size(file: &FileEntry) -> u64 {
    let times = match &file.valid {
        Valid::All => 1,
        Valid::Slots(slots) => slots.iter().map(|(_, g)| g.len()).max().unwrap_or(0),
    };
    file.cut_bytes.saturating_mul(times as u64)
}

fn is_small(file: &FileEntry) -> bool {
    cut_size(file) < CUT_ROOM / 2
}

/// Whether `cuts` may have a cut that hides rows of `file`.
fn needs(file: &FileEntry, cuts: &FileEntry) -> bool {
    file.at < cuts.at && file.cuts_applied < Some(cuts.at.epoch)
}

/// What the cuts in the files of `version` take, without those that no older file needs.
fn needed_cut_bytes(version: &Version) -> u64 {
    let mut rows: Vec<_> = (version.files.iter())
        .filter(|f| f.rows > 0)
        .map(|f| (f.at, f.cuts_applied))
        .collect();
    rows.sort_unstable();
    // From here on the epoch is that of the file, or of an older one, that had cuts applied the longest time ago.
    let mut least = None;
    for (_, applied) in &mut rows {
        let own = *applied;
        *applied = least.map_or(own, |least| own.min(least));
        least = Some(*applied);
    }
    let needed = version.files.iter().filter(|c| {
        let older = rows.partition_point(|(at, _)| *at < c.at);
        let last = older.checked_sub(1).and_then(|n| rows.get(n));
        c.cuts > 0 && last.is_some_and(|(_, applied)| *applied < Some(c.at.epoch))
    });
    needed.map(|c| cut_size(c)).sum()
}

/// What a version has, sorted for the questions here.
struct Overview {
    /// Oldest first.
    places: Vec<(Stamp, Vec<Run>)>,
    /// How many runs each level has.
    runs: BTreeMap<u8, usize>,
    /// The files of level 0 without those that wait.
    fresh_files: usize,
    /// The files with only cuts, oldest first.
    cut_files: Vec<Arc<FileEntry>>,
    small: usize,
    /// The newest file with cuts, with or without rows.
    newest_cuts: Option<Arc<FileEntry>>,
    /// What the cuts take that an older file may still need, also those in files with rows.
    cut_bytes: u64,
    /// The bytes of the files that may need a cut of another one.
    needing_bytes: u64,
}

impl Overview {
    fn new(version: &Version, busy: &HashSet<Arc<str>>, windows: &WindowSlots) -> Self {
        let mut places: BTreeMap<Stamp, Vec<Arc<FileEntry>>> = BTreeMap::new();
        let mut cut_files = Vec::new();
        for file in &version.files {
            if file.rows > 0 {
                places.entry(file.at).or_default().push(Arc::clone(file));
            } else {
                cut_files.push(Arc::clone(file));
            }
        }
        cut_files.sort_by_key(|f| f.at);
        let newest_cuts = version.files.iter().filter(|f| f.cuts > 0);
        let newest_cuts = newest_cuts.max_by_key(|f| f.at).cloned();
        // A file that needs any cuts needs the newest.
        let needing = (version.files.iter()).filter(|f| f.rows > 0);
        let needing = needing.filter(|f| newest_cuts.as_ref().is_some_and(|c| needs(f, c)));
        let needing_bytes = needing.map(|f| f.size).sum();
        let places: Vec<_> = (places.into_iter())
            .map(|(at, files)| {
                let mut runs = runs_of(files, busy);
                for run in &mut runs {
                    run.kind = kind_of(&run.files, windows);
                    run.waits = run.kind == Kind::Windows
                        && run.level == 0
                        && version.epoch.0 < at.epoch.0.saturating_add(WAIT_EPOCHS);
                }
                (at, runs)
            })
            .collect();
        let (mut runs, mut fresh_files) = (BTreeMap::new(), 0);
        for run in places.iter().flat_map(|(_, runs)| runs) {
            *runs.entry(run.level).or_insert(0) += 1;
            if run.level == 0 && !run.waits {
                fresh_files += run.files.len();
            }
        }
        Self {
            places,
            runs,
            fresh_files,
            small: cut_files.iter().filter(|f| is_small(f)).count(),
            cut_bytes: needed_cut_bytes(version),
            newest_cuts,
            cut_files,
            needing_bytes,
        }
    }

    /// Whether the cuts take more than `times` what they may.
    fn many_cut_bytes(&self, times: u64) -> bool {
        self.needing_bytes > 0
            && self.cut_bytes > times * APPLIED_FROM
            && self.cut_bytes / times > self.needing_bytes / APPLIED_PART
    }
}

/// Whether the next seal must wait for merges. If it must and no merge runs, [`pick`] has one.
pub(crate) fn behind(version: &Version, windows: &WindowSlots) -> bool {
    let all = Overview::new(version, &HashSet::new(), windows);
    all.fresh_files > PRESSED || all.small > PRESSED || all.many_cut_bytes(APPLIED_LATE)
}

/// The merge `version` needs most, without the files in `busy`.
pub(crate) fn pick(
    version: &Version,
    busy: &HashSet<Arc<str>>,
    windows: &WindowSlots,
) -> Option<MergeJob> {
    let all = Overview::new(version, busy, windows);
    let picker = Picker {
        version,
        busy,
        all: &all,
    };
    let fresh = all.fresh_files;
    let needed = picker
        .cuts_without_use()
        .or_else(|| (fresh > PRESSED).then(|| picker.level(0, 1)).flatten())
        .or_else(|| (all.small > PRESSED).then(|| picker.join()).flatten())
        .or_else(|| {
            all.many_cut_bytes(APPLIED_LATE)
                .then(|| picker.apply())
                .flatten()
        })
        .or_else(|| (fresh > HURRY).then(|| picker.level(0, 2)).flatten());
    needed
        .or_else(|| {
            all.runs.iter().find_map(|(level, runs)| {
                let stuck = *level > 0 && *runs > STUCK;
                picker
                    .level(*level, PLACES)
                    .or_else(|| stuck.then(|| picker.any_level(*level)).flatten())
            })
        })
        .or_else(|| picker.split())
        .or_else(|| (all.small >= JOINED).then(|| picker.join()).flatten())
        .or_else(|| all.many_cut_bytes(1).then(|| picker.apply()).flatten())
}

struct Picker<'a> {
    version: &'a Version,
    busy: &'a HashSet<Arc<str>>,
    all: &'a Overview,
}

impl Picker<'_> {
    /// Joins runs of `level` from at least `least` and at most eight places that follow each other in the level: those
    /// of windows only if there is nothing else to join.
    fn level(&self, level: u8, least: usize) -> Option<MergeJob> {
        self.level_of(level, least, |run| run.kind != Kind::Windows)
            .or_else(|| self.level_of(level, least, |run| run.kind == Kind::Windows && !run.waits))
    }

    fn level_of(&self, level: u8, least: usize, wanted: impl Fn(&Run) -> bool) -> Option<MergeJob> {
        // Each with its files, `None` if a merge has some of them.
        let places: Vec<Option<Vec<Arc<FileEntry>>>> = (self.all.places.iter())
            .filter_map(|(_, runs)| {
                let own = || runs.iter().filter(|run| run.level == level && wanted(run));
                own().next()?;
                let files = || own().flat_map(|run| run.files.iter().cloned()).collect();
                Some((!own().any(|run| run.busy)).then(files))
            })
            .collect();
        let starts = (0..places.len()).filter(|start| {
            let window = places.get(*start..start + least);
            window.is_some_and(|window| window.iter().all(Option::is_some))
        });
        for start in starts.take(TRIED) {
            let free = places.get(start..).unwrap_or_default().iter();
            let free: Vec<_> = free.take(PLACES).map_while(Option::as_ref).collect();
            for len in (least..=free.len()).rev() {
                let window = free.get(..len).unwrap_or_default().iter();
                let inputs = window.flat_map(|files| files.iter().cloned()).collect();
                if let Some(job) = job(self.version, inputs, level.saturating_add(1)) {
                    return Some(job);
                }
            }
        }
        None
    }

    /// Joins everything in up to eight places from the oldest run of `level` on. No run outside lies between them or
    /// ties with one of them, so the order rule always allows it.
    fn any_level(&self, level: u8) -> Option<MergeJob> {
        let mut places = self.all.places.iter();
        let from = places.position(|(_, runs)| runs.iter().any(|r| r.level == level))?;
        let places = self.all.places.get(from..).unwrap_or_default().iter();
        let free = places.take_while(|(_, runs)| !runs.iter().any(|run| run.busy));
        let free: Vec<_> = free.take(PLACES).collect();
        let runs: Vec<&Run> = free.iter().flat_map(|(_, runs)| runs).collect();
        // One place may keep two runs for ever, one with windows and one without.
        if runs.len() < 2 || (free.len() == 1 && runs.len() == 2) {
            return None;
        }
        let highest = runs.iter().map(|run| run.level).max()?;
        let inputs = runs.iter().flat_map(|run| run.files.iter().cloned());
        job(self.version, inputs.collect(), highest)
    }

    /// Gives the windows of a run with other rows files of their own.
    fn split(&self) -> Option<MergeJob> {
        let runs = self.all.places.iter().flat_map(|(_, runs)| runs);
        let mixed = runs.filter(|run| run.kind == Kind::Mixed && !run.busy);
        let run = mixed.min_by_key(|run| run.level)?;
        job(self.version, run.files.clone(), run.level)
    }

    /// Takes out the cut files that no file needs any more.
    fn cuts_without_use(&self) -> Option<MergeJob> {
        let runs = self.all.places.iter().flat_map(|(_, runs)| runs);
        let rows: Vec<_> = runs.flat_map(|run| &run.files).collect();
        let free = (self.all.cut_files.iter())
            .filter(|c| !self.busy.contains(&c.name) && !rows.iter().any(|f| needs(f, c)));
        let free: Vec<_> = free.cloned().collect();
        (!free.is_empty()).then(|| job(self.version, free, 0))?
    }

    /// Joins the smallest of the small cut files.
    fn join(&self) -> Option<MergeJob> {
        let free = self.all.cut_files.iter();
        let mut free: Vec<_> = free
            .filter(|f| is_small(f) && !self.busy.contains(&f.name))
            .collect();
        free.sort_by_key(|f| cut_size(f));
        let mut room = CUT_ROOM;
        let fits = free.into_iter().take(JOINED).take_while(|f| {
            let left = room.checked_sub(cut_size(f));
            room = left.unwrap_or(0);
            left.is_some()
        });
        let inputs: Vec<_> = fits.cloned().collect();
        (inputs.len() > 1).then(|| job(self.version, inputs, 0))?
    }

    /// Rewrites the place whose cuts were applied the longest time ago. Each such job reads all the cuts, so small
    /// places right after it go with it. No run outside lies between them or ties with one of them.
    fn apply(&self) -> Option<MergeJob> {
        let newest = self.all.newest_cuts.as_ref()?;
        let needing = |runs: &[Run]| {
            let files = runs.iter().flat_map(|run| &run.files);
            files
                .filter(|f| needs(f, newest))
                .map(|f| f.cuts_applied)
                .min()
        };
        let busy = |runs: &[Run]| runs.iter().any(|run| run.busy);
        let (_, first) = (self.all.places.iter().enumerate())
            .filter(|(_, (_, runs))| !busy(runs))
            .filter_map(|(n, (_, runs))| Some((needing(runs)?, n)))
            .min()?;
        let mut places = self.all.places.get(first..)?.iter().map(|(_, runs)| runs);
        let mut runs: Vec<&Run> = places.next()?.iter().collect();
        // Files of windows are dropped whole later if they stay apart.
        let windows = |runs: &[Run]| runs.iter().any(|run| run.kind == Kind::Windows);
        let (mut files, mut bytes) = (runs.iter().map(|run| run.files.len()).sum::<usize>(), 0);
        if !runs.iter().any(|run| run.kind == Kind::Windows) {
            for next in places {
                let own = || next.iter().flat_map(|run| &run.files);
                files += own().count();
                bytes += own().map(|f| f.size).sum::<u64>();
                let fits = files <= APPLIED_FILES && bytes <= APPLIED_FROM;
                if !fits || busy(next) || windows(next) || needing(next).is_none() {
                    break;
                }
                runs.extend(next);
            }
        }
        let level = runs.iter().map(|run| run.level).max()?;
        let inputs = runs.iter().flat_map(|run| run.files.iter().cloned());
        job(self.version, inputs.collect(), level)
    }
}
