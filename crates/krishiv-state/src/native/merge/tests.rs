// SPDX-License-Identifier: Apache-2.0
//! The rules of a merge one by one: what it may take, what it keeps, and what it need not read.

use std::sync::atomic::{AtomicU32, Ordering};

use bytes::Bytes;
use futures::stream::TryStreamExt;
use krishiv_memory::{MemoryConfig, TreePool};
use krishiv_types::stream::EpochId;

use super::super::budget::{Budget, RESERVED};
use super::super::cache::Cache;
use super::super::data::Data;
use super::super::file::reader::{DataFile, read};
use super::super::testing::{MemFiles, block_on};
use super::super::types::{CutStamp, DataFiles, Fragment, LAST_PART};
use super::pick::{APPLIED_FILES, APPLIED_LATE, CUT_ROOM, HURRY, PLACES, PRESSED, STUCK, cut_size};
use super::*;
use crate::key::encode_key;
use crate::snapshot::KeyGroup;

mod limits;

struct Store {
    files: Arc<MemFiles>,
    data: Data,
    names: NextName,
}

fn key(group: u32, user: &str) -> Bytes {
    encode_key(KeyGroup::new(group).unwrap(), StateSlot(0), user.as_bytes())
}

fn at(epoch: u64, part: u32) -> Stamp {
    Stamp {
        epoch: EpochId(epoch),
        part,
    }
}

/// A cut of slot 0 in all key groups.
fn cut(from: &'static str, to: Option<&'static str>, at: CutStamp) -> Cut {
    Cut {
        slot: StateSlot(0),
        groups: 0..8,
        from: Bytes::from_static(from.as_bytes()),
        to: to.map(|to| Bytes::from_static(to.as_bytes())),
        at,
    }
}

fn version(mut files: Vec<Arc<FileEntry>>, cuts: Vec<Cut>) -> Version {
    files.sort_by_key(|f| Reverse(f.at));
    Version {
        epoch: EpochId(100),
        files,
        cuts: cuts.into(),
    }
}

impl Store {
    fn new() -> Self {
        let files = Arc::new(MemFiles::default());
        let next = AtomicU32::new(0);
        Self {
            data: Self::data(&files, 1 << 30),
            files,
            names: Arc::new(move || {
                Arc::from(format!("d/{}", next.fetch_add(1, Ordering::Relaxed)))
            }),
        }
    }

    /// The store over `files` in a pool of `limit` bytes.
    fn data(files: &Arc<MemFiles>, limit: usize) -> Data {
        let pool = TreePool::new(&MemoryConfig {
            limit: Some(limit),
            quantum: 1,
            spill_scratch_reserve: 0,
            ..MemoryConfig::default()
        });
        Data::new(
            Arc::<MemFiles>::clone(files),
            Budget::new(Arc::new(Cache::new(pool, 8 << 20))).unwrap(),
            OutputLimits::default(),
        )
    }

    fn names(&self) -> NextName {
        Arc::<dyn Fn() -> Arc<str> + Send + Sync>::clone(&self.names)
    }

    /// One file with rows of key group 0: user key and value, `None` for a delete mark.
    fn file(&self, at: Stamp, rows: &[(&str, Option<&str>)], cuts: Vec<Cut>) -> Arc<FileEntry> {
        let value = |v: &str| Bytes::copy_from_slice(v.as_bytes());
        let rows = rows.iter().map(|(k, v)| (key(0, k), v.map(value)));
        self.write(at, rows.collect(), cuts)
    }

    fn write(
        &self,
        at: Stamp,
        rows: Vec<(Bytes, Option<Bytes>)>,
        cuts: Vec<Cut>,
    ) -> Arc<FileEntry> {
        let written = self.data.write(at, Fragment { rows, cuts }, self.names());
        let [file] = <[_; 1]>::try_from(block_on(written).unwrap()).unwrap();
        Arc::new(file)
    }

    fn merge(&self, version: &Version, inputs: &[&Arc<FileEntry>]) -> Version {
        let inputs = inputs.iter().map(|f| Arc::clone(f)).collect();
        self.run(version, job(version, inputs, 1).unwrap())
    }

    /// Runs the job and puts its result into the version.
    fn run(&self, old: &Version, job: MergeJob) -> Version {
        assert!(still_allowed(old, &job));
        let gone: HashSet<_> = job.inputs.iter().map(|f| Arc::clone(&f.name)).collect();
        let merged = block_on(self.data.merge(job, self.names())).unwrap();
        let kept = old.files.iter().filter(|f| !gone.contains(&f.name));
        let files = kept.cloned().chain(merged.into_iter().map(Arc::new));
        version(files.collect(), old.cuts.to_vec())
    }

    /// Merges until nothing is left to do, and checks the promises about the end.
    fn settle(&self, mut version: Version) -> Version {
        let mut jobs = 0;
        while let Some(job) = self.data.pick(&version, &HashSet::new()) {
            version = self.run(&version, job);
            jobs += 1;
            assert!(jobs < 500, "it goes on for ever");
        }
        assert!(!self.data.behind(&version));
        let mut levels: BTreeMap<u8, usize> = BTreeMap::new();
        for file in version.files.iter().filter(|f| f.rows > 0) {
            *levels.entry(file.level).or_default() += 1;
        }
        for (level, files) in levels {
            let most = if level == 0 { PRESSED } else { STUCK };
            assert!(files <= most, "{files} files in level {level}");
        }
        version
    }

    /// The cuts in the files of `version`.
    fn cuts(&self, version: &Version) -> Vec<Cut> {
        let mut cuts = Vec::new();
        for entry in &version.files {
            let file = block_on(DataFile::open(&*self.files, entry)).unwrap();
            for at in file.cuts_at(|_, _| true) {
                let stored = block_on(read(&*self.files, &entry.name, at)).unwrap();
                cuts.extend(file.cuts(entry, &stored).unwrap());
            }
        }
        cuts
    }

    fn get(&self, version: &Version, user: &str) -> Option<Bytes> {
        let key = key(0, user);
        block_on(self.data.get(version, &[&key])).unwrap().remove(0)
    }

    fn scan(&self, version: &Version) -> Vec<(Bytes, Bytes)> {
        let version = Arc::new(version.clone());
        let end = encode_key(KeyGroup::new(0).unwrap(), StateSlot(1), b"");
        block_on(self.data.scan(version, key(0, "")..end).try_collect()).unwrap()
    }

    /// The bytes read of `name` since the last call, which forgets the reads of all files.
    fn bytes_read(&self, name: &str) -> u64 {
        let reads = std::mem::take(&mut *self.files.reads.lock().unwrap());
        let reads = reads.iter().filter(|(read, _)| read == name);
        reads.map(|(_, range)| range.end - range.start).sum()
    }
}

fn rows(version: &Version) -> u64 {
    version.files.iter().map(|f| f.rows).sum()
}

#[test]
fn a_file_between_the_inputs_stops_the_merge_only_when_it_shares_keys() {
    let store = Store::new();
    let old = store.file(at(1, 0), &[("b", Some("1")), ("d", Some("1"))], vec![]);
    let new = store.file(at(3, 0), &[("b", Some("3"))], vec![]);
    let inputs = || vec![Arc::clone(&old), Arc::clone(&new)];

    let shares = store.file(at(2, 0), &[("c", Some("2"))], vec![]);
    let with = version([inputs(), vec![shares]].concat(), vec![]);
    assert!(job(&with, inputs(), 1).is_none());

    let apart = store.file(at(2, 0), &[("x", Some("2"))], vec![]);
    let with = version([inputs(), vec![apart]].concat(), vec![]);
    let merged = store.merge(&with, &[&old, &new]);
    assert_eq!(merged.files.len(), 2);
    assert_eq!(store.get(&merged, "b").unwrap(), "3");
    assert_eq!(store.get(&merged, "x").unwrap(), "2");
}

#[test]
fn the_order_holds_for_the_parts_of_one_epoch_too() {
    let store = Store::new();
    let parts = [0, 1, LAST_PART].map(|p| store.file(at(1, p), &[("k", Some("v"))], vec![]));
    let all = version(parts.to_vec(), vec![]);
    let [first, second, last] = &parts;
    let of = |files: &[&Arc<FileEntry>]| {
        job(&all, files.iter().map(|f| Arc::clone(f)).collect(), 1).is_some()
    };
    assert!(!of(&[first, last]));
    assert!(of(&[first, second]));
    assert!(of(&[second, last]));
}

#[test]
fn a_finished_merge_goes_in_only_where_it_still_fits() {
    let store = Store::new();
    let old = store.file(at(1, 0), &[("k", Some("1"))], vec![]);
    let new = store.file(at(3, 0), &[("k", Some("3"))], vec![]);
    let inputs = vec![Arc::clone(&old), Arc::clone(&new)];
    let started = job(&version(inputs.clone(), vec![]), inputs.clone(), 1).unwrap();
    assert!(still_allowed(&version(inputs.clone(), vec![]), &started));

    let newer = store.file(at(4, 0), &[("k", Some("4"))], vec![]);
    let with = version([inputs.clone(), vec![newer]].concat(), vec![]);
    assert!(still_allowed(&with, &started));
    assert!(!still_allowed(&version(vec![old], vec![]), &started));
    let between = store.file(at(2, 0), &[("k", Some("2"))], vec![]);
    let with = version([inputs, vec![between]].concat(), vec![]);
    assert!(!still_allowed(&with, &started));
}

#[test]
fn a_delete_mark_stays_while_an_older_file_may_have_the_key() {
    let store = Store::new();
    let old = store.file(at(1, 0), &[("k", Some("1"))], vec![]);
    let mark = store.file(at(2, 0), &[("k", None), ("m", None)], vec![]);
    let new = store.file(at(3, 0), &[("z", Some("3"))], vec![]);
    let all = version(vec![old, mark, new], vec![]);
    let [new, mark, old] = &all.files[..] else {
        panic!("three files")
    };

    let some = store.merge(&all, &[mark, new]);
    // The mark of `m`, which no older file has, is gone.
    assert_eq!(rows(&some), 3);
    assert_eq!(store.get(&some, "k"), None);
    assert_eq!(store.scan(&some).len(), 1);

    let every = store.merge(&all, &[old, mark, new]);
    assert_eq!(rows(&every), 1);
}

#[test]
fn a_cut_stays_while_it_reaches_an_older_file() {
    let store = Store::new();
    // No key of the inputs is near `k`: the cut alone keeps it away.
    let old = store.file(at(1, 0), &[("k", Some("1"))], vec![]);
    let own = cut("a", None, CutStamp::OfFile { part: 0 });
    let cuts = store.file(at(2, 0), &[("x", Some("2"))], vec![own]);
    let new = store.file(at(3, 0), &[("z", Some("3"))], vec![]);
    let all = version(
        vec![Arc::clone(&old), Arc::clone(&cuts), Arc::clone(&new)],
        vec![],
    );

    let some = store.merge(&all, &[&cuts, &new]);
    assert_eq!(some.files.iter().map(|f| f.cuts).sum::<u32>(), 1);
    assert_eq!(store.get(&some, "k"), None);
    assert_eq!(store.get(&some, "x").unwrap(), "2");
    assert_eq!(store.scan(&some).len(), 2);

    let every = store.merge(&all, &[&old, &cuts, &new]);
    assert_eq!(every.files.iter().map(|f| f.cuts).sum::<u32>(), 0);
    assert_eq!(rows(&every), 2);
}

#[test]
fn a_merge_applies_the_cuts_of_the_whole_version() {
    let store = Store::new();
    let one = store.file(at(1, 0), &[("b", Some("1")), ("p", Some("1"))], vec![]);
    let two = store.file(at(3, 0), &[("c", Some("3")), ("q", Some("3"))], vec![]);
    // In a file that is no input: hides `b` and `c`. In the manifest: hides `p`, but not the newer `q`.
    let own = cut("a", Some("d"), CutStamp::OfFile { part: 0 });
    let outside = store.file(at(4, 0), &[("y", Some("4"))], vec![own]);
    let manifest = cut("p", Some("r"), CutStamp::Fixed(at(2, 0)));
    let all = version(
        vec![Arc::clone(&one), Arc::clone(&two), outside],
        vec![manifest],
    );
    let before = store.scan(&all);
    assert_eq!(before.len(), 2);

    let merged = store.merge(&all, &[&one, &two]);
    assert_eq!(rows(&merged), 2, "`q` and `y`");
    assert_eq!(store.scan(&merged), before);
}

#[test]
fn rows_outside_the_valid_part_of_an_input_are_left_out() {
    let store = Store::new();
    let both = [0, 1].map(|g| (key(g, "k"), Some(Bytes::from_static(b"1"))));
    let old = store.write(at(1, 0), both.to_vec(), vec![]);
    let old = Arc::new(FileEntry {
        valid: Valid::Slots(vec![(StateSlot(0), std::iter::once(1..2).collect())].into()),
        ..FileEntry::clone(&old)
    });
    let new = store.file(at(2, 0), &[("z", Some("2"))], vec![]);
    let all = version(vec![Arc::clone(&old), Arc::clone(&new)], vec![]);
    assert_eq!(store.get(&all, "k"), None);

    let merged = store.merge(&all, &[&old, &new]);
    assert_eq!(rows(&merged), 2);
    assert!(merged.files.iter().all(|f| matches!(f.valid, Valid::All)));
    assert_eq!(store.get(&merged, "k"), None);
    let other = key(1, "k");
    let found = block_on(store.data.get(&merged, &[&other])).unwrap();
    assert_eq!(found, [Some(Bytes::from_static(b"1"))]);
}

/// `file` with only the key groups `from..to` of each pair valid.
fn limited(file: &Arc<FileEntry>, groups: &[(u32, u32)]) -> Arc<FileEntry> {
    let groups = groups.iter().map(|(from, to)| *from..*to).collect();
    Arc::new(FileEntry {
        valid: Valid::Slots(Arc::from([(StateSlot(0), groups)])),
        ..FileEntry::clone(file)
    })
}

/// T6: after a rescale two runs tie, one with key groups 0 and 2 and one with group 1.
#[test]
fn an_output_claims_no_key_group_of_a_run_it_ties_with() {
    let store = Store::new();
    let one = Bytes::from_static(b"1");
    let write = |stamp, groups: &[u32]| {
        let rows = groups.iter().map(|g| (key(*g, "k"), Some(one.clone())));
        store.write(stamp, rows.collect(), vec![])
    };
    let old = limited(&write(at(1, 0), &[0]), &[(0, 1)]);
    let outer = limited(&write(at(5, 0), &[0, 1, 2]), &[(0, 1), (2, 3)]);
    let inner = limited(&write(at(5, 0), &[0, 1, 2]), &[(1, 2)]);
    let all = version(
        vec![Arc::clone(&old), Arc::clone(&outer), Arc::clone(&inner)],
        vec![],
    );
    let read = |version: &Version| {
        let keys = [0, 1, 2].map(|g| key(g, "k"));
        let keys = keys.each_ref().map(|k| &k[..]);
        block_on(store.data.get(version, &keys)).unwrap()
    };
    let three = vec![Some(one.clone()); 3];
    assert_eq!(read(&all), three);

    let first = store.merge(&all, &[&old, &outer]);
    let merged = first.files.iter().find(|f| f.name != inner.name).unwrap();
    assert_eq!(merged.valid, outer.valid);
    assert_eq!((merged.rows, merged.at), (2, at(5, 0)));
    assert!(!overlap(merged, &inner));
    assert_eq!(read(&first), three);

    // Of one stamp now, so of one run, whose level is the highest of its files.
    let newer = write(at(6, 0), &[2]);
    let next = version(first.files.iter().cloned().chain([newer]).collect(), vec![]);
    let inputs: Vec<_> = next.files.iter().collect();
    let last = store.merge(&next, &inputs);
    assert!(matches!(&last.files[..], [f] if f.valid == Valid::All && f.rows == 3));
    assert_eq!(read(&last), three);
    let both: Vec<_> = first.files.iter().collect();
    let moved = store.merge(&first, &both);
    assert_eq!(read(&moved), three);
}

#[test]
fn files_of_one_stamp_are_one_run_at_their_highest_level() {
    let store = Store::new();
    let low = store.file(at(1, 0), &[("a", Some("1"))], vec![]);
    let high = store.file(at(1, 0), &[("b", Some("1"))], vec![]);
    let high = Arc::new(FileEntry {
        level: 1,
        ..FileEntry::clone(&high)
    });
    let mut files = vec![low, high];
    files.extend((2..9).map(|e| store.file(at(e, 0), &[("a", Some("2"))], vec![])));
    // Seven runs at level 0 and one at level 1: neither level has eight.
    assert!(
        pick(
            &version(files.clone(), vec![]),
            &HashSet::new(),
            &Arc::default()
        )
        .is_none()
    );
    files.push(store.file(at(9, 0), &[("a", Some("3"))], vec![]));
    let job = pick(&version(files, vec![]), &HashSet::new(), &Arc::default()).unwrap();
    assert_eq!((job.inputs.len(), job.older.len()), (8, 1));
}

#[test]
fn one_run_alone_moves_up_unread() {
    let store = Store::new();
    let file = store.file(at(1, 0), &[("k", Some("1"))], vec![]);
    let merged = store.merge(&version(vec![Arc::clone(&file)], vec![]), &[&file]);
    let [moved] = &merged.files[..] else {
        panic!("one file")
    };
    assert_eq!((&moved.name, moved.level), (&file.name, 1));
    assert!(store.files.reads.lock().unwrap().is_empty());
}

#[test]
fn of_the_files_of_a_merge_only_what_every_read_needs_is_kept() {
    let store = Store::new();
    let rows = [("k1", Some("1")), ("k3", Some("3"))];
    let files = [1, 2].map(|epoch| store.file(at(epoch, 0), &rows, vec![]));
    let old = version(files.to_vec(), vec![]);
    assert_eq!(store.scan(&old).len(), 2);
    assert!(store.files.reads.lock().unwrap().is_empty());
    let new = store.merge(&old, &files.each_ref());
    store.files.reads.lock().unwrap().clear();
    // Its index and its filter are there, the block is not.
    assert_eq!(store.get(&new, "k2"), None);
    assert!(store.files.reads.lock().unwrap().is_empty());
    assert_eq!(store.get(&new, "k3"), Some(Bytes::from_static(b"3")));
    assert_eq!(store.files.reads.lock().unwrap().len(), 1);
}

#[test]
fn a_file_that_is_cut_completely_is_not_opened() {
    let store = Store::new();
    let old = store.file(at(1, 0), &[("k", Some("1"))], vec![]);
    let new = store.file(at(3, 0), &[("k2", Some("3"))], vec![]);
    let all = cut("", None, CutStamp::Fixed(at(2, 0)));
    let version = version(vec![Arc::clone(&old), new], vec![all]);
    assert_eq!(store.scan(&version).len(), 1);
    assert_eq!(store.get(&version, "k"), None);
    assert_eq!(store.bytes_read(&old.name), 0);
}

#[test]
fn a_large_row_that_was_replaced_is_not_read() {
    const LARGE: usize = 3 << 20;
    let store = Store::new();
    // Bytes that LZ4 cannot shorten.
    let mut state = 1u32;
    let mut noise = || {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        state.to_le_bytes()[1]
    };
    let large = Bytes::from((0..LARGE).map(|_| noise()).collect::<Vec<_>>());
    let small = Bytes::from_static(b"1");
    let rows_of_old = vec![
        (key(0, "a"), Some(small)),
        (key(0, "b"), Some(large.clone())),
        (key(0, "c"), Some(large.clone())),
    ];
    let old = store.write(at(1, 0), rows_of_old, vec![]);
    let new = store.file(at(2, 0), &[("b", Some("2")), ("c", None)], vec![]);
    let all = version(vec![Arc::clone(&old), Arc::clone(&new)], vec![]);

    assert_eq!(store.scan(&all).len(), 2);
    assert!(store.bytes_read(&old.name) < 200_000);
    let merged = store.merge(&all, &[&old, &new]);
    assert_eq!(rows(&merged), 2);
    assert!(store.bytes_read(&old.name) < 200_000);
    // Where nothing replaces it, it is read whole.
    let alone = version(vec![old], vec![]);
    assert_eq!(store.get(&alone, "c"), Some(large));
}

#[test]
fn picking_ends_with_few_runs_whatever_the_order_rule_forbids() {
    let store = Store::new();
    let users: Vec<String> = (0..40).map(|i| format!("{i:02}")).collect();
    let files = (0..150usize).map(|i| {
        // Every third file spans all keys, the others have one key.
        let own = &users[i * 7 % 40][..];
        let value = i.to_string();
        let row = |k| (k, Some(&value[..]));
        let rows = if i % 3 == 0 {
            vec![row("00"), row("39")]
        } else {
            vec![row(own)]
        };
        store.file(at(i as u64 + 1, LAST_PART), &rows, vec![])
    });
    let mut version = version(files.collect(), vec![]);
    let before = store.scan(&version);
    version = store.settle(version);
    assert!(version.files.len() < 3 * PLACES, "{}", version.files.len());
    assert_eq!(store.scan(&version), before);
}

#[test]
fn a_busy_file_is_not_picked() {
    let store = Store::new();
    let files: Vec<_> = (1..=20)
        .map(|e| store.file(at(e, LAST_PART), &[("k", Some("v"))], vec![]))
        .collect();
    let version = version(files, vec![]);
    let first = pick(&version, &HashSet::new(), &Arc::default()).unwrap();
    let busy: HashSet<_> = first.inputs.iter().map(|f| Arc::clone(&f.name)).collect();
    let second = pick(&version, &busy, &Arc::default()).unwrap();
    assert!(second.inputs.iter().all(|f| !busy.contains(&f.name)));
}

/// `file` as if its cuts took `bytes`.
fn charged(file: &Arc<FileEntry>, bytes: u64) -> Arc<FileEntry> {
    Arc::new(FileEntry {
        cut_bytes: bytes,
        ..FileEntry::clone(file)
    })
}

fn users(from: u32, to: u32) -> impl Iterator<Item = Bytes> {
    (from..to).map(|n| Bytes::from(format!("{n:06}")))
}

/// A file with a cut of each single key `from..to` in key group 0.
fn cuts_of(store: &Store, stamp: Stamp, from: u32, to: u32) -> Arc<FileEntry> {
    let part = stamp.part;
    let cuts = users(from, to)
        .zip(users(from + 1, to + 1))
        .map(|(from, to)| Cut {
            groups: 0..1,
            from,
            to: Some(to),
            ..cut("", None, CutStamp::OfFile { part })
        });
    store.write(stamp, vec![], cuts.collect())
}

#[test]
fn cut_files_have_jobs_of_their_own_and_keep_the_age_of_each_cut() {
    let store = Store::new();
    let rows = users(0, 4_000).map(|u| (key(0, std::str::from_utf8(&u).unwrap()), Some(u)));
    let rows: Vec<_> = rows.collect();
    let mut files = vec![store.write(at(1, 0), rows.clone(), vec![])];
    for n in 0..8 {
        files.push(cuts_of(
            &store,
            at(2 + 2 * u64::from(n), 0),
            n * 400,
            n * 400 + 390,
        ));
    }
    // Newer than some cuts, older than others.
    files.push(store.write(at(9, 0), rows[..2_000].to_vec(), vec![]));
    let all = version(files, vec![]);
    let before = store.scan(&all);
    assert_eq!(before.len(), 4_000 - 4 * 390);

    let job = pick(&all, &HashSet::new(), &Arc::default()).unwrap();
    assert_eq!((job.inputs.len(), job.older.len()), (8, 2));
    assert!(job.inputs.iter().all(|f| f.rows == 0));
    let joined = store.run(&all, job);
    assert_eq!(joined.files.len(), 3);
    let file = joined.files.iter().find(|f| f.rows == 0).unwrap();
    assert_eq!(
        (file.cuts, file.level, &file.valid),
        (8 * 390, 0, &Valid::All)
    );
    assert_eq!(file.at, at(16, 0));
    assert_eq!(store.scan(&joined), before);
    let ages = store
        .cuts(&joined)
        .iter()
        .map(stamp)
        .collect::<HashSet<_>>();
    assert_eq!(ages.len(), 8);
    assert!(pick(&joined, &HashSet::new(), &Arc::default()).is_none());
}

/// A job with a cut file that is newer than all its rows skips a file between the two.
#[test]
fn cuts_newer_than_the_rows_of_a_job_still_reach_the_files_between() {
    let store = Store::new();
    let of_file = CutStamp::OfFile { part: 2 };
    let old = store.file(at(1, 0), &[("a", Some("old"))], vec![]);
    let between = store.file(at(1, 1), &[("b", Some("cut"))], vec![]);
    let cuts = store.write(at(1, 2), vec![], vec![cut("b", Some("c"), of_file)]);
    // Once with a limited output, which cannot hold the cuts, and once with one that can.
    for old in [limited(&old, &[(0, 1)]), old] {
        let all = version([&old, &between, &cuts].map(Arc::clone).to_vec(), vec![]);
        let merged = store.merge(&all, &[&old, &cuts]);
        assert_eq!(store.get(&merged, "b"), None);
        assert_eq!(store.scan(&merged).len(), 1);
        let file = merged.files.iter().find(|f| f.cuts > 0).unwrap();
        assert_eq!((file.rows, file.at), (0, at(1, 2)));
        assert!(store.cuts(&merged).iter().all(|c| stamp(c) == at(1, 2)));

        // The cuts are found again by all that compares stamps of files.
        let newer = store.write(at(1, 3), vec![], vec![cut("x", None, of_file)]);
        let files = [merged.files.clone(), vec![Arc::clone(&newer)]].concat();
        let joined = store.merge(&version(files, vec![]), &[file, &newer]);
        assert_eq!(store.get(&joined, "b"), None);
        let settled = store.settle(joined);
        assert_eq!(store.get(&settled, "b"), None);
        assert!(store.get(&settled, "a").is_some());
    }
}

#[test]
fn a_cut_of_epoch_0_reaches_the_rows_spilled_before_it() {
    let store = Store::new();
    let first = store.file(at(0, 0), &[("a", Some("1")), ("m", Some("1"))], vec![]);
    let cuts = vec![cut("m", Some("n"), CutStamp::OfFile { part: 1 })];
    let second = store.file(at(0, 1), &[("q", Some("2"))], cuts);
    let other = store.file(at(0, 2), &[("z", Some("3"))], vec![]);
    let of_epoch_0 = |files| Version {
        epoch: EpochId(0),
        ..version(files, vec![])
    };
    let files = [&first, &second, &other].map(Arc::clone);
    let all = of_epoch_0(files.to_vec());
    let before = store.scan(&all);
    assert_eq!(before.len(), 3);

    // A merge without the first file keeps the cut for it.
    let merged = of_epoch_0(store.merge(&all, &[&second, &other]).files);
    assert_eq!(store.cuts(&merged).len(), 1);
    assert_eq!(store.scan(&merged), before);
    // One of the first file alone applies it, and then it goes.
    let job = job(&merged, vec![Arc::clone(&first)], 0).unwrap();
    let applied = of_epoch_0(store.run(&merged, job).files);
    let file = applied.files.iter().find(|f| f.at == at(0, 0)).unwrap();
    assert_eq!((file.rows, file.cuts_applied), (1, Some(EpochId(0))));
    let rest: Vec<_> = applied.files.iter().filter(|f| f.cuts > 0).collect();
    let without = store.merge(&applied, &rest);
    assert!(store.cuts(&without).is_empty());
    assert_eq!(store.scan(&without), before);
}

#[test]
fn a_join_leaves_out_what_no_file_needs_and_what_a_wider_cut_covers() {
    let store = Store::new();
    let old = store.file(
        at(1, 0),
        &[("000100", Some("1")), ("000300", Some("1"))],
        vec![],
    );
    let of_file = CutStamp::OfFile { part: 0 };
    let wide = store.write(
        at(3, 0),
        vec![],
        vec![cut("000099", Some("000200"), of_file)],
    );
    // Under the wide one; needed; behind the last row.
    let narrow = cuts_of(&store, at(2, 0), 100, 110);
    let needed = cuts_of(&store, at(4, 0), 300, 301);
    let useless = cuts_of(&store, at(5, 0), 500, 900);
    // The part that does not count has cuts too.
    let other = store.write(at(6, 0), vec![], vec![cut("", None, of_file)]);
    let other = limited(&other, &[(5, 6)]);
    let inputs = [&wide, &narrow, &needed, &useless, &other];
    let files = [vec![Arc::clone(&old)], inputs.map(Arc::clone).to_vec()].concat();
    let all = version(files, vec![]);
    let joined = store.merge(&all, &inputs);
    let cuts = store.cuts(&joined);
    assert_eq!(
        cuts.iter().map(stamp).collect::<Vec<_>>(),
        [at(3, 0), at(4, 0)]
    );
    assert!(store.scan(&joined).is_empty());

    // One of the manifest covers all.
    let whole = cut("", None, CutStamp::Fixed(at(7, 0)));
    let all = version(all.files, vec![whole]);
    let joined = store.merge(&all, &inputs);
    assert_eq!(joined.files.len(), 1);
}

#[test]
fn cuts_of_neighbouring_key_groups_become_one() {
    let store = Store::new();
    let old = store.write(
        at(1, 0),
        (0..8).map(|g| (key(g, "k"), Some(Bytes::new()))).collect(),
        vec![],
    );
    let one = |groups| Cut {
        groups,
        ..cut("a", Some("x"), CutStamp::OfFile { part: 0 })
    };
    let parts = [0..2, 2..3, 3..6, 7..8].map(|g| store.write(at(2, 0), vec![], vec![one(g)]));
    let all = version([vec![old], parts.to_vec()].concat(), vec![]);
    let joined = store.merge(&all, &parts.each_ref());
    let groups: Vec<_> = store.cuts(&joined).into_iter().map(|c| c.groups).collect();
    assert_eq!(groups, [0..6, 7..8]);
}

#[test]
fn cut_files_without_use_go_unread() {
    let store = Store::new();
    let cuts = cuts_of(&store, at(3, 0), 0, 9);
    let needing = store.file(at(2, 0), &[("a", Some("1"))], vec![]);
    let newer = store.file(at(4, 0), &[("a", Some("1"))], vec![]);
    let applied = Arc::new(FileEntry {
        cuts_applied: Some(EpochId(3)),
        ..FileEntry::clone(&needing)
    });
    let none = HashSet::new();
    let needed = version(vec![Arc::clone(&cuts), needing, Arc::clone(&newer)], vec![]);
    assert!(pick(&needed, &none, &Arc::default()).is_none());
    let all = version(vec![Arc::clone(&cuts), applied, newer], vec![]);
    assert!(
        pick(
            &all,
            &HashSet::from([Arc::clone(&cuts.name)]),
            &Arc::default()
        )
        .is_none()
    );
    let job = pick(&all, &none, &Arc::default()).unwrap();
    assert_eq!(job.inputs, [cuts]);
    let without = store.run(&all, job);
    assert!(without.files.iter().all(|f| f.rows > 0));
    assert!(store.files.reads.lock().unwrap().is_empty());
}

#[test]
fn small_cut_files_are_joined_as_far_as_they_fit() {
    let store = Store::new();
    let old = store.file(at(1, 0), &[("000000", Some("1"))], vec![]);
    let small = cuts_of(&store, at(2, 0), 0, 1);
    let with = |sizes: &[u64]| {
        let cut_files = sizes.iter().zip(2..).map(|(bytes, epoch)| {
            let mut file = FileEntry::clone(&charged(&small, *bytes));
            (file.at, file.name) = (at(epoch, 0), Arc::from(format!("c/{epoch}")));
            Arc::new(file)
        });
        version(
            std::iter::once(Arc::clone(&old)).chain(cut_files).collect(),
            vec![],
        )
    };
    let sizes = |version: &Version| {
        let job = pick(version, &HashSet::new(), &Arc::default())?;
        let mut sizes: Vec<_> = job.inputs.iter().map(|f| f.cut_bytes).collect();
        sizes.sort_unstable();
        Some(sizes)
    };
    assert_eq!(sizes(&with(&[1; 7])), None);
    assert_eq!(
        sizes(&with(&[1, 2, 3, 4, 5, 6, 7, 8, 9])).unwrap(),
        [1, 2, 3, 4, 5, 6, 7, 8]
    );
    // 70 just under the limit for small ones: two at a time, although no level has a job.
    let just = CUT_ROOM / 2 - 1;
    let many = with(&[just; 70]);
    assert!(behind(&many, &Arc::default()));
    assert_eq!(sizes(&many).unwrap().len(), 2);
    // At the limit they are not small.
    let few = with(&[CUT_ROOM / 2; 7]);
    assert!(!behind(&few, &Arc::default()));

    // Every separate range of key groups that counts may take a cut of its own.
    let parts: Vec<_> = (0..20).map(|n| (2 * n, 2 * n + 1)).collect();
    let split = limited(&charged(&small, 1_000), &parts);
    assert_eq!(cut_size(&split), 20_000);
}

#[test]
fn many_cuts_are_applied_to_one_large_place_after_the_other_and_to_small_ones_at_once() {
    let store = Store::new();
    let rows = |n: u64| {
        [
            ("000000", Some("1")),
            ("b", Some(if n == 1 { "x" } else { "y" })),
        ]
    };
    let mut files: Vec<_> = (1..=3)
        .map(|n| store.file(at(n, 0), &rows(n), vec![]))
        .collect();
    for (n, file) in files.iter_mut().enumerate() {
        *file = Arc::new(FileEntry {
            level: if n == 1 { 3 } else { 0 },
            size: 65 << 20,
            ..FileEntry::clone(file)
        });
    }
    let full = (0..5).map(|n| {
        let file = cuts_of(&store, at(10 + u64::from(n), 0), n, n + 1);
        charged(&file, CUT_ROOM)
    });
    files.extend(full);
    let mut all = version(files, vec![]);
    let before = store.scan(&all);
    assert!(!behind(&all, &Arc::default()));
    for (n, level) in [(1, 0), (2, 3), (3, 0)] {
        let job = pick(&all, &HashSet::new(), &Arc::default()).unwrap();
        assert_eq!(
            (job.inputs.len(), job.inputs[0].at, job.level),
            (1, at(n, 0), level)
        );
        all = store.run(&all, job);
        let file = all.files.iter().find(|f| f.at == at(n, 0)).unwrap();
        assert_eq!(
            (file.rows, file.level, file.cuts_applied),
            (1, level, Some(all.epoch))
        );
    }
    // Now nobody needs them.
    let job = pick(&all, &HashSet::new(), &Arc::default()).unwrap();
    assert_eq!(job.inputs.len(), 5);
    all = store.run(&all, job);
    assert_eq!(all.files.len(), 3);
    assert_eq!(store.scan(&all), before);
    let late = APPLIED_LATE * 64 / 16 + 1;
    let late = (0..late).map(|n| charged(&cuts_of(&store, at(20 + n, 0), 0, 1), CUT_ROOM + 9_999));
    let all = version(all.files.iter().cloned().chain(late).collect(), vec![]);
    assert!(
        !behind(&all, &Arc::default()),
        "those of this version are applied"
    );
    let mut all = all;
    for file in &mut all.files {
        *file = Arc::new(FileEntry {
            cuts_applied: None,
            ..FileEntry::clone(file)
        });
    }
    assert!(behind(&all, &Arc::default()));
    // They are small now.
    let before = store.scan(&all);
    let job = pick(&all, &HashSet::new(), &Arc::default()).unwrap();
    let places: Vec<_> = job.inputs.iter().map(|f| f.at).collect();
    assert_eq!((places, job.level), (vec![at(3, 0), at(2, 0), at(1, 0)], 3));
    all = store.run(&all, job);
    assert!(!behind(&all, &Arc::default()));
    assert_eq!(store.scan(&all), before);
}

#[test]
fn cuts_are_applied_to_a_limited_number_of_places_that_follow_each_other() {
    let store = Store::new();
    let count = APPLIED_FILES as u64 + 8;
    let places = (1..=count).map(|n| {
        let user = format!("{n:06}");
        let file = store.file(at(n, 0), &[(&user, Some("1")), ("b", Some("1"))], vec![]);
        Arc::new(FileEntry {
            level: 1,
            ..FileEntry::clone(&file)
        })
    });
    let places: Vec<_> = places.collect();
    // So many that this comes before the merges of a level.
    let cuts = (1..=5).map(|n| {
        let file = cuts_of(&store, at(count + n, 0), 3, 4);
        charged(&file, CUT_ROOM * APPLIED_LATE)
    });
    let all = version(places.iter().cloned().chain(cuts).collect(), vec![]);
    let of = |busy: &HashSet<Arc<str>>| {
        let job = pick(&all, busy, &Arc::default()).unwrap();
        (job.inputs.iter().rev())
            .map(|f| f.at.epoch.0)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        of(&HashSet::new()),
        (1..=APPLIED_FILES as u64).collect::<Vec<_>>()
    );
    // A file that another merge has ends the row: without it the order would be lost.
    let busy = HashSet::from([Arc::clone(&places[4].name)]);
    assert_eq!(of(&busy), [1, 2, 3, 4]);
    let before = store.scan(&all);
    let job = pick(&all, &HashSet::new(), &Arc::default()).unwrap();
    assert_eq!(store.scan(&store.run(&all, job)), before);
}

#[test]
fn cuts_in_files_with_rows_are_applied_too() {
    let store = Store::new();
    let old = store.file(at(1, 0), &[("a", Some("1")), ("b", Some("1"))], vec![]);
    let of = |n: u64, bytes| {
        let cuts = vec![cut("b", Some("c"), CutStamp::OfFile { part: 0 })];
        let user = format!("x{n}");
        charged(&store.file(at(n, 0), &[(&user, Some("2"))], cuts), bytes)
    };
    let with = |files: u64, bytes| {
        let newer = (2..2 + files).map(|n| of(n, bytes));
        version(newer.chain([Arc::clone(&old)]).collect(), vec![])
    };
    // Too few places for a merge of a level, and too few cuts.
    assert!(
        pick(
            &with(4, CUT_ROOM / 2),
            &HashSet::new(),
            &WindowSlots::default()
        )
        .is_none()
    );
    let late = with(5, CUT_ROOM * APPLIED_LATE);
    assert!(behind(&late, &WindowSlots::default()));

    let mut all = with(5, CUT_ROOM);
    let before = store.scan(&all);
    assert!(!behind(&all, &WindowSlots::default()));
    let job = pick(&all, &HashSet::new(), &WindowSlots::default()).unwrap();
    // All but the newest, which has no newer cuts.
    assert_eq!((job.inputs.len(), job.inputs[4].at), (5, at(1, 0)));
    all = store.run(&all, job);
    let file = all.files.iter().find(|f| f.at == at(5, 0)).unwrap();
    assert_eq!(
        (file.rows, file.cuts, file.cuts_applied),
        (5, 0, Some(all.epoch))
    );
    assert_eq!(store.scan(&all), before);
    assert!(pick(&all, &HashSet::new(), &WindowSlots::default()).is_none());
}

#[test]
fn tied_runs_are_told_apart_by_what_counts() {
    let store = Store::new();
    let place = |epoch, groups: &[(u32, u32)], level| {
        let file = store.write(
            at(epoch, 0),
            (0..8).map(|g| (key(g, "k"), Some(Bytes::new()))).collect(),
            vec![],
        );
        let mut file = FileEntry::clone(&limited(&file, groups));
        file.level = level;
        Arc::new(file)
    };
    // The first two share group 1 through the third: one run, of level 2. The fourth is another run.
    let mut files = vec![
        place(1, &[(0, 1), (4, 5)], 0),
        place(1, &[(1, 2)], 0),
        place(1, &[(0, 2)], 2),
        place(1, &[(2, 4)], 0),
    ];
    let fourth = Arc::clone(&files[3]);
    files.extend((2..9).map(|e| place(e, &[(2, 3)], 0)));
    let job = pick(&version(files, vec![]), &HashSet::new(), &Arc::default()).unwrap();
    assert_eq!(job.inputs.len(), 8);
    assert!(job.inputs.contains(&fourth));
    assert_eq!(job.inputs.iter().filter(|f| f.at == at(1, 0)).count(), 1);
}

#[test]
fn an_output_with_rows_ties_with_no_run_that_has_its_key_groups() {
    let store = Store::new();
    let of = |epoch, group, groups: &[(u32, u32)]| {
        let row = (key(group, "k"), Some(Bytes::new()));
        limited(&store.write(at(epoch, 0), vec![row], vec![]), groups)
    };
    // No key is in two files, but the old one claims group 1, which belongs to the other run of the last epoch.
    let old = of(1, 0, &[(0, 2)]);
    let one = of(2, 0, &[(0, 1)]);
    let two = of(2, 1, &[(1, 2)]);
    let files = vec![Arc::clone(&old), Arc::clone(&one), Arc::clone(&two)];
    let all = version(files, vec![]);
    assert!(job(&all, vec![Arc::clone(&old), Arc::clone(&one)], 1).is_none());
    assert!(job(&all, vec![old, one, two], 1).is_some());
}

#[test]
fn more_than_the_limit_of_files_always_has_a_job() {
    let store = Store::new();
    // The files of each two neighbours share a key with a file of another level in between, so none may be joined.
    let blocked = |count: u64, level: u8| {
        let mut files = Vec::new();
        for n in 0..count {
            let file = |at, level, user: &str| {
                let file = store.file(at, &[(user, Some("v"))], vec![]);
                Arc::new(FileEntry {
                    level,
                    ..FileEntry::clone(&file)
                })
            };
            files.push(file(at(2 * n + 1, 0), level, "k"));
            files.push(file(
                at(2 * n + 2, 0),
                level + 1 + u8::try_from(n % 2).unwrap(),
                "k",
            ));
        }
        version(files, vec![])
    };
    let many = blocked(PRESSED as u64 + 1, 0);
    assert!(behind(&many, &Arc::default()));
    let job = pick(&many, &HashSet::new(), &Arc::default()).unwrap();
    assert_eq!((job.inputs.len(), job.level), (1, 1));
    let hurry = blocked(HURRY as u64 + 1, 0);
    assert!(!behind(&hurry, &Arc::default()));

    let stuck = blocked(STUCK as u64 + 1, 1);
    let before = store.scan(&stuck);
    let job = pick(&stuck, &HashSet::new(), &Arc::default()).unwrap();
    assert_eq!((job.inputs.len(), job.level), (PLACES, 3));
    let busy = job.inputs.iter().map(|f| Arc::clone(&f.name)).collect();
    assert!(pick(&stuck, &busy, &Arc::default()).is_none_or(|other| other.level != 3));
    let settled = store.settle(stuck);
    assert_eq!(store.scan(&settled), before);
    store.settle(many);
    store.settle(hurry);
}

#[test]
fn a_merge_that_gets_no_memory_for_its_cuts_still_applies_them() {
    let mut store = Store::new();
    let rows = |users: std::ops::Range<u32>, value: &'static str| {
        users.map(move |n| {
            (
                key(0, &format!("{n:06}")),
                Some(Bytes::from_static(value.as_bytes())),
            )
        })
    };
    let oldest = store.write(at(1, 0), rows(0..40_000, "1").collect(), vec![]);
    // Every second key is cut by a file outside, and some by the cuts of the input itself.
    let own = users(0, 2_000).map(|from| Cut {
        groups: 0..1,
        to: Some(Bytes::from([&from[..], b"x"].concat())),
        from,
        ..cut("", None, CutStamp::OfFile { part: 0 })
    });
    let input = store.write(at(2, 0), rows(1_000..40_000, "2").collect(), own.collect());
    let every_second = (0..20_000).map(|n| Cut {
        groups: 0..1,
        from: Bytes::from(format!("{:06}", 2 * n)),
        to: Some(Bytes::from(format!("{:06}", 2 * n + 1))),
        ..cut("", None, CutStamp::OfFile { part: 0 })
    });
    let outside = store.write(at(3, 0), vec![], every_second.collect());
    let all = version(vec![oldest, Arc::clone(&input), outside], vec![]);
    let before = store.scan(&all);
    assert_eq!(before.len(), 19_500);

    // Its level stays, so its inputs cannot move up instead.
    let job = job(&all, vec![Arc::clone(&input)], 0).unwrap();
    let roomy = std::mem::replace(&mut store.data, Store::data(&store.files, RESERVED));
    let merged = store.run(&all, job);
    store.data = roomy;
    let with_rows: Vec<_> = (merged.files.iter())
        .filter(|f| f.rows > 0 && f.at == at(2, 0))
        .collect();
    assert_eq!(with_rows.iter().map(|f| f.rows).sum::<u64>(), 19_500);
    assert!(
        with_rows
            .iter()
            .all(|f| f.cuts == 0 && f.cuts_applied == Some(all.epoch))
    );
    // The older file still needs those of the input.
    let cuts = store.cuts(&merged);
    assert_eq!(cuts.iter().filter(|c| stamp(c) == at(2, 0)).count(), 2_000);
    assert_eq!(store.scan(&merged), before);
}

fn slot_key(slot: u16, user: &str) -> Bytes {
    encode_key(KeyGroup::new(0).unwrap(), StateSlot(slot), user.as_bytes())
}

/// Rows of key group 0: slot, user key and value.
fn slot_rows(rows: &[(u16, &str, &'static str)]) -> Vec<(Bytes, Option<Bytes>)> {
    let row = |(slot, user, value): &(u16, &str, &'static str)| {
        (
            slot_key(*slot, user),
            Some(Bytes::from_static(value.as_bytes())),
        )
    };
    rows.iter().map(row).collect()
}

fn read_slots(store: &Store, version: &Version, keys: &[(u16, &str)]) -> Vec<Option<Bytes>> {
    let keys: Vec<Bytes> = keys
        .iter()
        .map(|(slot, user)| slot_key(*slot, user))
        .collect();
    let keys: Vec<&[u8]> = keys.iter().map(|k| &k[..]).collect();
    block_on(store.data.get(version, &keys)).unwrap()
}

/// Two cuts that show that slot 0 has windows. They hide no key from "b" on.
fn closed_windows() -> Vec<Cut> {
    vec![
        cut("", Some("a"), CutStamp::Fixed(at(90, LAST_PART))),
        cut("", Some("b"), CutStamp::Fixed(at(91, LAST_PART))),
    ]
}

#[test]
fn a_slot_has_windows_once_a_later_cut_from_the_same_key_reaches_further() {
    let learn = |cuts: Vec<Cut>| {
        let slots = Windowed::default().learn(&version(vec![], cuts));
        slots.iter().map(|slot| slot.0).collect::<Vec<_>>()
    };
    let fixed = |epoch| CutStamp::Fixed(at(epoch, LAST_PART));
    assert_eq!(learn(closed_windows()), [0]);
    assert!(learn(closed_windows().split_off(1)).is_empty());
    assert!(
        learn(vec![
            cut("", Some("a"), fixed(1)),
            cut("a", Some("b"), fixed(2))
        ])
        .is_empty()
    );
    assert!(
        learn(vec![
            cut("", Some("a"), fixed(1)),
            cut("", Some("b"), fixed(1))
        ])
        .is_empty()
    );
    assert!(
        learn(vec![
            cut("", Some("b"), fixed(1)),
            cut("", Some("a"), fixed(2))
        ])
        .is_empty()
    );
    assert!(learn(vec![cut("", Some("a"), fixed(1)), cut("", None, fixed(2))]).is_empty());

    // The older cut may be gone by the time of the newer one, and what is known stays.
    let mut windowed = Windowed::default();
    let [first, second] = <[Cut; 2]>::try_from(closed_windows()).unwrap();
    assert!(windowed.learn(&version(vec![], vec![first])).is_empty());
    assert_eq!(windowed.learn(&version(vec![], vec![second])).len(), 1);
    assert_eq!(windowed.learn(&version(vec![], vec![])).len(), 1);
}

#[test]
fn a_slot_that_becomes_windowed_between_two_merges_gets_files_of_its_own() {
    let store = Store::new();
    let write = |epoch, value| {
        let rows = slot_rows(&[(0, "w", value), (1, "s", value)]);
        store.write(at(epoch, 0), rows, vec![])
    };
    let (one, two) = (write(1, "1"), write(2, "2"));
    let merged = store.merge(
        &version(vec![Arc::clone(&one), Arc::clone(&two)], vec![]),
        &[&one, &two],
    );
    assert_eq!(merged.files.len(), 1, "nothing is known yet");

    let known = version(merged.files, closed_windows());
    let job = store.data.pick(&known, &HashSet::new()).unwrap();
    assert_eq!((job.inputs.len(), job.level), (1, 1));
    let split = store.run(&known, job);
    let [a, b] = &split.files[..] else {
        panic!("{} files", split.files.len())
    };
    assert_eq!((a.at, b.at, a.level, b.level), (at(2, 0), at(2, 0), 1, 1));
    assert!(!valid_meet(&a.valid, &b.valid));
    let keys = [(0, "w"), (1, "s")];
    let two = Some(Bytes::from_static(b"2"));
    assert_eq!(read_slots(&store, &split, &keys), [two.clone(), two]);
    assert!(store.data.pick(&split, &HashSet::new()).is_none());

    // New rows are kept apart from the start, and the cuts from both.
    let part = Fragment {
        rows: slot_rows(&[(0, "w", "3"), (1, "s", "3")]),
        cuts: vec![cut("", Some("c"), CutStamp::OfFile { part: 0 })],
    };
    let written = block_on(store.data.write(at(92, 0), part, store.names())).unwrap();
    let shape: Vec<_> = written.iter().map(|f| (f.rows, f.cuts)).collect();
    assert_eq!(shape, [(0, 1), (1, 0), (1, 0)]);
    let all = split
        .files
        .iter()
        .cloned()
        .chain(written.into_iter().map(Arc::new));
    let all = version(all.collect(), closed_windows());
    let three = Some(Bytes::from_static(b"3"));
    assert_eq!(read_slots(&store, &all, &keys), [three.clone(), three]);

    // A cut of all windows drops their files, and only theirs.
    let closed = [cut("", None, CutStamp::Fixed(at(95, LAST_PART)))];
    let hidden = |f: &&Arc<FileEntry>| super::super::version::hidden(f, &closed);
    assert_eq!(all.files.iter().filter(hidden).count(), 2);
}

#[test]
fn cuts_of_slots_without_rows_outlive_a_split_and_a_merge_with_a_limited_file() {
    let store = Store::new();
    let old = [(0, "w", "1"), (1, "s", "1"), (2, "t", "1"), (2, "u", "1")];
    let old = store.write(at(1, 0), slot_rows(&old), vec![]);
    let of_slot = |slot, to| Cut {
        slot: StateSlot(slot),
        ..cut("", to, CutStamp::OfFile { part: 0 })
    };
    let cuts = vec![of_slot(0, None), of_slot(2, Some("u"))];
    let mixed = store.write(at(5, 0), slot_rows(&[(0, "x", "5"), (1, "x", "5")]), cuts);
    let newer = store.write(at(6, 0), slot_rows(&[(1, "y", "6")]), vec![]);
    let newer = limited_to(&newer, 1);
    let keys = [
        (0, "w"),
        (0, "x"),
        (1, "s"),
        (1, "x"),
        (1, "y"),
        (2, "t"),
        (2, "u"),
    ];
    let value = |v: &'static str| Some(Bytes::from_static(v.as_bytes()));
    let expected = [
        None,
        value("5"),
        value("1"),
        value("5"),
        value("6"),
        None,
        value("1"),
    ];

    for windows in [vec![], closed_windows()] {
        // Slot 0 is known by the cuts of the version, which hide nothing.
        let files = vec![Arc::clone(&old), Arc::clone(&mixed), Arc::clone(&newer)];
        let all = version(files, windows);
        store.data.behind(&all);
        assert_eq!(read_slots(&store, &all, &keys), expected);
        let alone = store.run(&all, job(&all, vec![Arc::clone(&mixed)], 0).unwrap());
        assert_eq!(read_slots(&store, &alone, &keys), expected);
        let both = store.merge(&all, &[&mixed, &newer]);
        assert_eq!(read_slots(&store, &both, &keys), expected);
        let last: Vec<_> = both.files.iter().collect();
        let last = store.merge(&both, &last[..last.len()]);
        assert_eq!(read_slots(&store, &last, &keys), expected);
    }
}

fn limited_to(file: &Arc<FileEntry>, slot: u16) -> Arc<FileEntry> {
    Arc::new(FileEntry {
        valid: Valid::Slots(whole([StateSlot(slot)])),
        ..FileEntry::clone(file)
    })
}

#[test]
fn files_of_windows_wait_and_are_then_joined_with_each_other() {
    let store = Store::new();
    let mut files = Vec::new();
    for epoch in 1..=70 {
        files.push(store.write(at(epoch, 0), slot_rows(&[(0, "w", "1")]), vec![]));
    }
    let known = |epoch| {
        let mut cuts = closed_windows();
        for (cut, epoch) in cuts.iter_mut().zip([1, 2]) {
            cut.at = CutStamp::Fixed(at(epoch, LAST_PART));
        }
        Version {
            epoch: EpochId(epoch),
            ..version(files.clone(), cuts)
        }
    };
    assert!(behind(&known(70), &Arc::default()));
    // Six of them are old enough by now.
    assert!(!store.data.behind(&known(70)));
    assert!(store.data.pick(&known(70), &HashSet::new()).is_none());
    let job = store.data.pick(&known(72), &HashSet::new()).unwrap();
    let ages: Vec<_> = job.inputs.iter().map(|f| f.at.epoch.0).collect();
    assert_eq!(ages, [8, 7, 6, 5, 4, 3, 2, 1]);
}
