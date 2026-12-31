// SPDX-License-Identifier: Apache-2.0
//! The rules of a merge one by one: what it may take, what it keeps, and what it need not read.

use std::sync::atomic::{AtomicU32, Ordering};

use bytes::Bytes;
use futures::executor::block_on;
use futures::stream::TryStreamExt;
use krishiv_memory::{MemoryConfig, TreePool};
use krishiv_types::stream::EpochId;

use super::super::budget::Budget;
use super::super::cache::Cache;
use super::super::data::Data;
use super::super::testing::MemFiles;
use super::super::types::{CutStamp, DataFiles, Fragment, LAST_PART};
use super::*;
use crate::key::encode_key;
use crate::snapshot::KeyGroup;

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
        let pool = TreePool::new(&MemoryConfig {
            limit: Some(1 << 30),
            ..MemoryConfig::default()
        });
        let next = AtomicU32::new(0);
        Self {
            data: Data::new(
                Arc::<MemFiles>::clone(&files),
                Budget::new(Arc::new(Cache::new(pool, 8 << 20))).unwrap(),
                OutputLimits::default(),
            ),
            files,
            names: Arc::new(move || {
                Arc::from(format!("d/{}", next.fetch_add(1, Ordering::Relaxed)))
            }),
        }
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
    assert!(pick(&version(files.clone(), vec![]), &HashSet::new()).is_none());
    files.push(store.file(at(9, 0), &[("a", Some("3"))], vec![]));
    let job = pick(&version(files, vec![]), &HashSet::new()).unwrap();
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
    let mut jobs = 0;
    while let Some(job) = store.data.pick(&version, &HashSet::new()) {
        version = store.run(&version, job);
        jobs += 1;
        assert!(jobs < 200, "it goes on for ever");
    }
    assert!(version.files.len() < 3 * RUNS, "{}", version.files.len());
    assert_eq!(store.scan(&version), before);
}

#[test]
fn a_busy_file_is_not_picked() {
    let store = Store::new();
    let files: Vec<_> = (1..=20)
        .map(|e| store.file(at(e, LAST_PART), &[("k", Some("v"))], vec![]))
        .collect();
    let version = version(files, vec![]);
    let first = pick(&version, &HashSet::new()).unwrap();
    let busy: HashSet<_> = first.inputs.iter().map(|f| Arc::clone(&f.name)).collect();
    let second = pick(&version, &busy).unwrap();
    assert!(second.inputs.iter().all(|f| !busy.contains(&f.name)));
}
