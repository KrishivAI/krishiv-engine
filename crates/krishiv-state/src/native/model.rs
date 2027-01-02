// SPDX-License-Identifier: Apache-2.0
//! The file side against a plain map: random parts, cuts, merges that end late, and rescales, then every key and
//! every scan compared.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use bytes::Bytes;
use futures::stream::TryStreamExt;
use krishiv_memory::{MemoryConfig, TreePool};
use krishiv_types::stream::EpochId;
use proptest::prelude::*;

use super::budget::{Budget, RESERVED, Sizes};
use super::cache::Cache;
use super::cuts::{split, stamp};
use super::data::Data;
use super::file::reader::{DataFile, read};
use super::merge;
use super::output::OutputLimits;
use super::testing::{MemFiles, block_on};
use super::types::{
    Cut, CutStamp, DataFiles, FileEntry, Fragment, LAST_PART, MergeJob, NextName, Stamp, Valid,
    Version,
};
use crate::key::{StateSlot, encode_key};
use crate::snapshot::KeyGroup;

const GROUPS: u32 = 4;
const SLOTS: u16 = 3;

/// The user keys, sorted: short ones, and long ones that differ only behind the bounds of a manifest.
fn users() -> Vec<Bytes> {
    let mut users: Vec<Vec<u8>> = vec![vec![], vec![0], b"a".to_vec(), b"a\0".to_vec()];
    users.extend((0..6u8).map(|i| vec![b'b', i]));
    users.extend((0..4u8).map(|i| [&[b'c'; 90][..], &[i]].concat()));
    users.extend([vec![b'd'; 8], vec![b'd'; 9], vec![0xff; 12]]);
    users.sort();
    users.into_iter().map(Bytes::from).collect()
}

fn full(group: u32, slot: u16, user: &[u8]) -> Bytes {
    encode_key(KeyGroup::new(group).unwrap(), StateSlot(slot), user)
}

/// A cut by numbers: slot, key groups, first and last user key, and whether it goes into a file.
type CutSpec = (u16, Range<u32>, usize, Option<usize>, bool);

#[derive(Debug, Clone)]
enum Step {
    /// One part: the cuts come before the rows. Rows are group, slot, user key and the size of the value.
    Part {
        ends_epoch: bool,
        cuts: Vec<CutSpec>,
        rows: Vec<(u32, u16, usize, Option<usize>)>,
    },
    /// Picks the files with a set bit for a merge, which ends at the next `Finish`.
    Start(u64),
    Finish,
    /// Merges all files.
    All,
    /// One worker becomes two with the key groups below and from this, or two become one.
    Rescale(u32),
}

fn step() -> impl Strategy<Value = Step> {
    let users = users().len();
    let cut = (
        0..SLOTS,
        (0..GROUPS, 1..=GROUPS).prop_map(|(from, len)| from..(from + len).min(GROUPS)),
        prop_oneof![Just(0), 0..users],
        proptest::option::of(0..users),
        any::<bool>(),
    );
    let size = prop_oneof![4 => 0usize..40, 2 => Just(6_000), 1 => Just(20_000)];
    let row = (
        0..GROUPS,
        0..SLOTS,
        0..users,
        proptest::option::weighted(0.75, size),
    );
    let part = (
        any::<bool>(),
        proptest::collection::vec(cut, 0..3),
        proptest::collection::vec(row, 0..25),
    )
        .prop_map(|(ends_epoch, cuts, rows)| Step::Part {
            ends_epoch,
            cuts,
            rows,
        });
    prop_oneof![
        8 => part,
        4 => any::<u64>().prop_map(Step::Start),
        4 => Just(Step::Finish),
        1 => Just(Step::All),
        2 => (1..GROUPS).prop_map(Step::Rescale),
    ]
}

#[derive(Debug, Clone)]
struct Worker {
    groups: Range<u32>,
    version: Version,
    running: Option<MergeJob>,
}

struct World {
    files: Arc<MemFiles>,
    data: Data,
    cache: Arc<Cache>,
    names: NextName,
    workers: Vec<Worker>,
    rows: BTreeMap<Bytes, Bytes>,
    epoch: u64,
    part: u32,
    fill: u8,
    merges: usize,
    /// Keys of a lookup: with a full pool their values must have room.
    lookup: usize,
}

fn meet(a: &Range<u32>, b: &Range<u32>) -> Range<u32> {
    let start = a.start.max(b.start);
    start..a.end.min(b.end).max(start)
}

/// The groups of each slot that count.
fn groups_of(valid: &Valid) -> Vec<BTreeSet<u32>> {
    let counts = |slot| (0..GROUPS).filter(move |g| valid.contains(*g, StateSlot(slot)));
    (0..SLOTS).map(|slot| counts(slot).collect()).collect()
}

fn valid_of(slots: &[BTreeSet<u32>]) -> Valid {
    let mut out = Vec::new();
    for (slot, groups) in (0u16..).zip(slots) {
        let mut ranges: Vec<Range<u32>> = Vec::new();
        for group in groups {
            match ranges.last_mut() {
                Some(last) if last.end == *group => last.end += 1,
                _ => ranges.push(*group..group + 1),
            }
        }
        if !ranges.is_empty() {
            out.push((StateSlot(slot), ranges));
        }
    }
    Valid::Slots(out.into())
}

impl World {
    fn new() -> Self {
        Self::with(1 << 30, Sizes::default(), usize::MAX)
    }

    /// With room for a few files and one or two large rows besides the reserves.
    fn tight() -> Self {
        let sizes = Sizes {
            batch: 3_000,
            inputs: 12_000,
            cuts: 2_000,
        };
        Self::with(RESERVED + 60_000, sizes, 2)
    }

    fn with(pool_bytes: usize, sizes: Sizes, lookup: usize) -> Self {
        let files = Arc::new(MemFiles::default());
        let pool = TreePool::new(&MemoryConfig {
            limit: Some(pool_bytes),
            quantum: 1,
            spill_scratch_reserve: 0,
            ..MemoryConfig::default()
        });
        let cache = Arc::new(Cache::new(pool, 300_000));
        let limits = OutputLimits {
            rows: 25_000,
            side: 3_000,
            merged_rows: 25_000,
        };
        let next = AtomicU32::new(0);
        let names: NextName =
            Arc::new(move || Arc::from(format!("d/{}", next.fetch_add(1, Ordering::Relaxed))));
        let version = Version {
            epoch: EpochId(0),
            files: Vec::new(),
            cuts: Arc::from([]),
        };
        Self {
            data: Data::new(
                Arc::<MemFiles>::clone(&files),
                Budget::with_sizes(Arc::clone(&cache), sizes).unwrap(),
                limits,
            ),
            files,
            cache,
            names,
            workers: vec![Worker {
                groups: 0..GROUPS,
                version,
                running: None,
            }],
            rows: BTreeMap::new(),
            epoch: 1,
            part: 0,
            fill: 0,
            merges: 0,
            lookup,
        }
    }

    fn run(&mut self, step: &Step) {
        match step {
            Step::Part {
                ends_epoch,
                cuts,
                rows,
            } => self.part(*ends_epoch, cuts, rows),
            Step::Start(bits) => {
                for worker in &mut self.workers {
                    let files = worker.version.files.iter().enumerate();
                    let some = files.filter(|(i, _)| bits >> (i % 64) & 1 == 1);
                    let some: Vec<_> = some.map(|(_, f)| Arc::clone(f)).collect();
                    if worker.running.is_none() {
                        worker.running = merge::job(&worker.version, some, 1);
                    }
                }
            }
            Step::Finish => self.finish(),
            Step::All => {
                for worker in &mut self.workers {
                    let all = worker.version.files.clone();
                    worker.running = merge::job(&worker.version, all, 2);
                }
                self.finish();
            }
            Step::Rescale(at) => self.rescale(*at),
        }
    }

    fn part(
        &mut self,
        ends_epoch: bool,
        cuts: &[CutSpec],
        rows: &[(u32, u16, usize, Option<usize>)],
    ) {
        let users = users();
        let part = if ends_epoch { LAST_PART } else { self.part };
        let at = Stamp {
            epoch: EpochId(self.epoch),
            part,
        };
        let cuts: Vec<(Cut, bool)> = (cuts.iter())
            .map(|(slot, groups, from, to, in_file)| {
                let cut = Cut {
                    slot: StateSlot(*slot),
                    groups: groups.clone(),
                    from: users[*from].clone(),
                    to: to.map(|to| users[to].clone()),
                    at: if *in_file {
                        CutStamp::OfFile { part }
                    } else {
                        CutStamp::Fixed(at)
                    },
                };
                (cut, *in_file)
            })
            .filter(|(cut, _)| cut.to.as_ref().is_none_or(|to| cut.from < *to))
            .collect();
        let mut new: BTreeMap<Bytes, Option<Bytes>> = BTreeMap::new();
        for (group, slot, user, size) in rows {
            self.fill = self.fill.wrapping_add(1);
            let value = size.map(|size| Bytes::from(vec![self.fill; size]));
            new.insert(full(*group, *slot, &users[*user]), value);
        }
        (self.rows).retain(|key, _| !cuts.iter().any(|(cut, _)| cut.covers(key)));
        for (key, value) in &new {
            match value {
                Some(value) => drop(self.rows.insert(key.clone(), value.clone())),
                None => drop(self.rows.remove(key)),
            }
        }

        for worker in &mut self.workers {
            let own = |key: &Bytes| worker.groups.contains(&split(key).unwrap().0.0);
            let limited = |in_file: bool| {
                (cuts.iter())
                    .filter(move |(_, f)| *f == in_file)
                    .map(|(cut, _)| Cut {
                        groups: meet(&cut.groups, &worker.groups),
                        ..cut.clone()
                    })
                    .filter(|cut| !cut.groups.is_empty())
            };
            let mut in_file: Vec<Cut> = limited(true).collect();
            in_file.sort_by_key(|c| (c.slot, c.groups.start, c.from.clone()));
            let fragment = Fragment {
                rows: new
                    .iter()
                    .filter(|(k, _)| own(k))
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
                cuts: in_file,
            };
            // The seal decides on the epoch after the files were written.
            let early = Stamp {
                epoch: EpochId(0),
                part,
            };
            let written = self.data.write(
                early,
                fragment,
                Arc::<dyn Fn() -> Arc<str> + Send + Sync>::clone(&self.names),
            );
            let written = block_on(written).unwrap();
            let version = &mut worker.version;
            for mut entry in written {
                entry.at = at;
                version.files.insert(0, Arc::new(entry));
            }
            version.cuts = version.cuts.iter().cloned().chain(limited(false)).collect();
            // The last epoch that can get no more cuts.
            version.epoch = EpochId(if ends_epoch {
                self.epoch
            } else {
                self.epoch - 1
            });
            // Every seal asks, and the store learns which slots have windows.
            self.data.behind(version);
        }
        if ends_epoch {
            self.epoch += 1;
            self.part = 0;
        } else {
            self.part += 1;
        }
    }

    fn finish(&mut self) {
        for worker in &mut self.workers {
            let Some(job) = worker.running.take() else {
                continue;
            };
            let names = Arc::<dyn Fn() -> Arc<str> + Send + Sync>::clone(&self.names);
            let merged = block_on(self.data.merge(job.clone(), names)).unwrap();
            assert!(merged.iter().all(|f| f.level == job.level));
            for entry in merged.iter().filter(|f| f.cuts > 0) {
                let file = block_on(DataFile::open(&*self.files, entry)).unwrap();
                for place in file.cuts_at(|_, _| true) {
                    let stored = block_on(read(&*self.files, &entry.name, place)).unwrap();
                    let cuts = file.cuts(entry, &stored).unwrap();
                    assert!(cuts.iter().all(|cut| stamp(cut) <= entry.at));
                }
            }
            if merge::still_allowed(&worker.version, &job) {
                self.merges += 1;
                let gone: HashSet<_> = job.inputs.iter().map(|f| Arc::clone(&f.name)).collect();
                let files = &mut worker.version.files;
                files.retain(|f| !gone.contains(&f.name));
                files.extend(merged.into_iter().map(Arc::new));
                files.sort_by_key(|f| std::cmp::Reverse(f.at));
            }
            // As the commit side does: a cut goes when no file is older.
            let version = &mut worker.version;
            let oldest = version.files.iter().map(|f| f.at).min();
            let needed = |cut: &&Cut| oldest.is_some_and(|oldest| oldest < stamp(cut));
            version.cuts = version.cuts.iter().filter(needed).cloned().collect();
        }
    }

    fn rescale(&mut self, at: u32) {
        let mut files: BTreeMap<Arc<str>, (FileEntry, Vec<BTreeSet<u32>>)> = BTreeMap::new();
        let mut cuts = Vec::new();
        for worker in &self.workers {
            for file in &worker.version.files {
                let own = groups_of(&file.valid).into_iter();
                let own = own.map(|slot| slot.into_iter().filter(|g| worker.groups.contains(g)));
                let known = files
                    .entry(Arc::clone(&file.name))
                    .or_insert_with(|| (FileEntry::clone(file), vec![BTreeSet::new(); 3]));
                known.1.iter_mut().zip(own).for_each(|(k, o)| k.extend(o));
            }
            cuts.extend(worker.version.cuts.iter().cloned());
        }
        let new = if self.workers.len() == 1 {
            vec![0..at, at..GROUPS]
        } else {
            std::iter::once(0..GROUPS).collect()
        };
        self.workers = (new.into_iter())
            .map(|groups| {
                let mut own: Vec<Arc<FileEntry>> = Vec::new();
                for (entry, slots) in files.values() {
                    let slots = slots.iter();
                    let slots = slots.map(|s| s.iter().copied().filter(|g| groups.contains(g)));
                    let slots: Vec<BTreeSet<u32>> = slots.map(Iterator::collect).collect();
                    if slots.iter().any(|s| !s.is_empty()) {
                        own.push(Arc::new(FileEntry {
                            valid: valid_of(&slots),
                            ..entry.clone()
                        }));
                    }
                }
                own.sort_by_key(|f| std::cmp::Reverse(f.at));
                let cuts = cuts.iter().map(|cut: &Cut| Cut {
                    groups: meet(&cut.groups, &groups),
                    ..cut.clone()
                });
                let version = Version {
                    epoch: EpochId(self.epoch - 1),
                    files: own,
                    cuts: cuts.filter(|cut| !cut.groups.is_empty()).collect(),
                };
                Worker {
                    groups,
                    version,
                    running: None,
                }
            })
            .collect();
    }

    fn check(&self) {
        // New files are in the cache: every second time the answers must come from the storage.
        if self.epoch.is_multiple_of(2) {
            self.cache.clear();
        }
        let users = users();
        for worker in &self.workers {
            let groups = || worker.groups.clone();
            let slots = || groups().flat_map(|g| (0..SLOTS).map(move |s| (g, s)));
            let keys: Vec<Bytes> = slots()
                .flat_map(|(g, s)| users.iter().map(move |u| full(g, s, u)))
                .collect();
            for step in [1, 7] {
                let mut keys: Vec<&[u8]> = keys.iter().step_by(step).map(|k| &k[..]).collect();
                // The order of the keys must not matter.
                if step > 1 {
                    keys.reverse();
                }
                for keys in keys.chunks(self.lookup.min(keys.len())) {
                    let found = block_on(self.data.get(&worker.version, keys)).unwrap();
                    for (key, found) in keys.iter().zip(&found) {
                        assert_eq!(found.as_ref(), self.rows.get(*key), "{key:?}");
                    }
                }
            }
            for (group, slot) in slots() {
                let start = full(group, slot, b"");
                let end = full(group, slot + 1, b"");
                let (low, high) = (full(group, slot, b"a\0"), full(group, slot, &users[12]));
                for range in [
                    start.clone()..end.clone(),
                    low.clone()..high.clone(),
                    start..low,
                    high..end,
                ] {
                    let expected: Vec<_> = (self.rows.range(range.clone()))
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
                    let version = Arc::new(worker.version.clone());
                    let found = block_on(self.data.scan(version, range).try_collect::<Vec<_>>());
                    assert!(found.unwrap() == expected, "scan of {group} {slot}");
                }
            }
        }
    }

    /// Reads every byte of every live file.
    fn check_files(&self) {
        for file in self.workers.iter().flat_map(|w| &w.version.files) {
            let files = &*self.files;
            let open = block_on(DataFile::open(files, file)).unwrap();
            block_on(open.check(files, file)).unwrap();
        }
    }
}

/// Runs `steps`, comparing all answers after each.
fn compare(mut world: World, steps: &[Step]) -> Result<(), TestCaseError> {
    for step in steps {
        world.run(step);
        world.check();
    }
    // A run alone only moves up; what several runs become holds nothing that was replaced or deleted.
    let runs = |w: &Worker| {
        w.version
            .files
            .iter()
            .map(|f| f.at)
            .collect::<BTreeSet<_>>()
            .len()
    };
    let merged: Vec<bool> = world.workers.iter().map(|w| runs(w) > 1).collect();
    world.run(&Step::All);
    world.check();
    world.check_files();
    for (worker, _) in world
        .workers
        .iter()
        .zip(merged)
        .filter(|(_, merged)| *merged)
    {
        let own = |key: &&Bytes| worker.groups.contains(&split(key).unwrap().0.0);
        let stored: u64 = worker.version.files.iter().map(|f| f.rows).sum();
        prop_assert_eq!(stored, world.rows.keys().filter(own).count() as u64);
        prop_assert!(worker.version.files.iter().all(|f| f.cuts == 0));
    }
    Ok(())
}

proptest! {
    #[test]
    fn files_answer_like_a_map(steps in proptest::collection::vec(step(), 1..24)) {
        compare(World::new(), &steps)?;
    }

    #[test]
    fn files_answer_like_a_map_with_a_full_pool(steps in proptest::collection::vec(step(), 1..24)) {
        compare(World::tight(), &steps)?;
    }
}

/// Many small epochs with a merge now and then: the number of files stays small and nothing is lost.
#[test]
fn picked_merges_keep_the_files_few() {
    let mut world = World::new();
    let users = users().len();
    let (mut most, mut waits) = (0, 0);
    for i in 0..600usize {
        let rows = (0..6).map(|j| {
            let n = i * 31 + j * 17;
            let size = (n % 5 != 0).then_some(n % 90);
            let group = u32::try_from(n % 4).unwrap();
            (group, u16::from(n % 3 == 0), n % users, size)
        });
        let cuts = if i % 9 == 0 {
            vec![(0, 0..2, 0, Some(i % users), i % 2 == 0)]
        } else {
            Vec::new()
        };
        world.run(&Step::Part {
            ends_epoch: true,
            cuts,
            rows: rows.collect(),
        });
        let worker = &mut world.workers[0];
        worker.running = world.data.pick(&worker.version, &HashSet::new());
        world.finish();
        waits += usize::from(world.data.behind(&world.workers[0].version));
        most = most.max(world.workers[0].version.files.len());
        if i % 20 == 0 {
            world.check();
        }
    }
    world.check();
    world.check_files();
    assert!(world.merges > 60, "{}", world.merges);
    // Up to 64 of windows wait, each epoch has one more file, and some have cuts.
    assert!(most < 130, "{most}");
    assert_eq!(waits, 0);
}
