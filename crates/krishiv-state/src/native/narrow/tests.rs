// SPDX-License-Identifier: Apache-2.0
//! Reads, merges and checks with a pool that has little or nothing left besides the reserves of the store.

use std::sync::atomic::{AtomicU32, Ordering};

use futures::executor::block_on;
use futures::stream::{StreamExt, TryStreamExt};
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};
use krishiv_types::stream::EpochId;

use super::super::budget::{Budget, RESERVED};
use super::super::cache::Cache;
use super::super::data::Data;
use super::super::merge::job;
use super::super::output::OutputLimits;
use super::super::testing::MemFiles;
use super::super::types::{DataFiles, Fragment, LAST_PART, NextName, Stamp, Version};
use super::*;
use crate::key::{MAX_KEY_BYTES, StateSlot, encode_key};
use crate::snapshot::KeyGroup;
use crate::verify::VerifyDepth;

const MIB: usize = 1 << 20;

struct Store {
    pool: Arc<TreePool>,
    reader: Reader,
    data: Data,
    names: NextName,
}

fn key(user: &[u8]) -> Bytes {
    encode_key(KeyGroup::new(0).unwrap(), StateSlot(0), user)
}

fn number(n: usize) -> Bytes {
    key(format!("{n:06}").as_bytes())
}

fn all() -> std::ops::Range<Bytes> {
    key(b"")..encode_key(KeyGroup::new(0).unwrap(), StateSlot(1), b"")
}

/// Takes all of the pool but `left` bytes until it is dropped.
fn fill(pool: &Arc<TreePool>, limit: usize, left: usize) -> Reservation {
    let shared: Arc<dyn MemoryPool> = Arc::<TreePool>::clone(pool);
    let consumer = shared.register("filler", None);
    let mut filler = Reservation::new(shared, consumer).unguarded();
    filler.try_grow(limit - pool.reserved() - left).unwrap();
    filler
}

impl Store {
    /// A pool with `spare` bytes besides the reserves. The cache takes at most 64 KiB.
    fn new(spare: usize) -> Self {
        let pool = TreePool::new(&MemoryConfig {
            limit: Some(RESERVED + spare),
            quantum: 1,
            spill_scratch_reserve: 0,
            ..MemoryConfig::default()
        });
        let files = Arc::new(MemFiles::default());
        let cache = Arc::new(Cache::new(Arc::<TreePool>::clone(&pool), 64 << 10));
        let budget = Budget::new(cache).unwrap();
        let next = AtomicU32::new(0);
        Self {
            pool,
            reader: Reader::new(Arc::<MemFiles>::clone(&files), Arc::clone(&budget)),
            data: Data::new(files, budget, OutputLimits::default()),
            names: Arc::new(move || {
                Arc::from(format!("d/{}", next.fetch_add(1, Ordering::Relaxed)))
            }),
        }
    }

    fn names(&self) -> NextName {
        Arc::<dyn Fn() -> Arc<str> + Send + Sync>::clone(&self.names)
    }

    /// The files of one epoch, whose rows are sorted.
    fn write(&self, epoch: u64, rows: Vec<(Bytes, Option<Bytes>)>) -> Vec<Arc<FileEntry>> {
        let at = Stamp {
            epoch: EpochId(epoch),
            part: LAST_PART,
        };
        let cuts = Vec::new();
        let written = self.data.write(at, Fragment { rows, cuts }, self.names());
        block_on(written)
            .unwrap()
            .into_iter()
            .map(Arc::new)
            .collect()
    }

    /// `files` files, newest first, that share all their key range, and what they hold.
    fn overlapping(&self, files: usize) -> (Arc<Version>, BTreeMap<Bytes, Bytes>) {
        let mut model = BTreeMap::new();
        let mut all = Vec::new();
        for f in 0..files {
            // Every third key is written by all files, the others by one.
            let rows: Vec<_> = (0..90)
                .map(|i| {
                    let n = if i % 3 == 0 { i * files } else { i * files + f };
                    let value = Bytes::from(format!("{f}-{i}-{}", "v".repeat(80)));
                    (number(n), ((i + f) % 11 != 0).then_some(value))
                })
                .collect();
            for (key, value) in &rows {
                match value {
                    Some(value) => drop(model.insert(key.clone(), value.clone())),
                    None => drop(model.remove(key)),
                }
            }
            let written = self.write(f as u64 + 1, rows);
            all.splice(0..0, written);
        }
        (version(all), model)
    }

    fn scan(&self, version: &Arc<Version>) -> Result<Vec<(Bytes, Bytes)>, StoreError> {
        block_on(self.data.scan(Arc::clone(version), all()).try_collect())
    }

    /// What is reserved beside the reserves and the cache.
    fn asked(&self) -> usize {
        let cache = self.reader.budget().cache();
        while cache.give_back(1) {}
        self.pool.reserved() - RESERVED
    }
}

fn version(files: Vec<Arc<FileEntry>>) -> Arc<Version> {
    Arc::new(Version {
        epoch: EpochId(1_000),
        files,
        cuts: Arc::from([]),
    })
}

fn pairs(model: &BTreeMap<Bytes, Bytes>) -> Vec<(Bytes, Bytes)> {
    model.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
}

#[test]
fn many_overlapping_files_are_read_with_a_full_pool() {
    let store = Store::new(0);
    let (version, model) = store.overlapping(200);
    let rows = block_on(store.reader.scan(&version, all())).unwrap();
    assert!(matches!(rows.state, State::Narrow(_)));
    drop(rows);
    assert!(store.scan(&version).unwrap() == pairs(&model));

    let keys: Vec<Bytes> = (0..90 * 200).step_by(41).map(number).collect();
    let keys: Vec<&[u8]> = keys.iter().map(|k| &k[..]).collect();
    let found = block_on(store.data.get(&version, &keys)).unwrap();
    for (key, found) in keys.iter().zip(&found) {
        assert_eq!(found.as_ref(), model.get(*key));
    }
    for depth in [VerifyDepth::Structure, VerifyDepth::Full] {
        block_on(store.data.verify(version.files.iter().cloned(), depth)).unwrap();
    }

    let job = job(&version, version.files.clone(), 1).unwrap();
    let merged = block_on(store.data.merge(job, store.names())).unwrap();
    assert_eq!(
        merged.iter().map(|f| f.rows).sum::<u64>(),
        model.len() as u64
    );
    let merged = self::version(merged.into_iter().map(Arc::new).collect());
    assert!(store.scan(&merged).unwrap() == pairs(&model));
    assert_eq!(store.asked(), 0);
}

#[test]
fn a_scan_goes_on_when_the_pool_fills_up_under_it() {
    let spare = 32 * MIB;
    let store = Store::new(spare);
    let (version, model) = store.overlapping(60);
    let expected = pairs(&model);
    for before in [0, 1, 700, expected.len() - 1] {
        let mut scan = store.data.scan(Arc::clone(&version), all());
        let mut found = Vec::new();
        block_on(async {
            for _ in 0..before {
                found.push(scan.next().await.unwrap().unwrap());
            }
            let _filler = fill(&store.pool, RESERVED + spare, 0);
            while let Some(row) = scan.next().await {
                found.push(row.unwrap());
            }
        });
        assert!(found == expected, "after {before}");
    }
    assert_eq!(store.asked(), 0);
}

#[test]
fn two_scans_of_one_task_do_not_wait_for_each_other() {
    let store = Store::new(0);
    let (version, model) = store.overlapping(40);
    let scan = || store.data.scan(Arc::clone(&version), all());
    let both: Vec<_> = block_on(scan().zip(scan()).collect());
    assert_eq!(both.len(), model.len());
    for ((a, b), expected) in both.into_iter().zip(pairs(&model)) {
        assert!(a.unwrap() == expected && b.unwrap() == expected);
    }
}

#[test]
fn a_row_of_20_mib_is_read_and_merged_if_it_has_room_and_else_refused() {
    let large = Bytes::from(vec![7u8; 20 * MIB]);
    let rows = |fill: u8| {
        let small = Some(Bytes::from(vec![fill; 100]));
        vec![
            (number(1), small.clone()),
            (number(5), Some(large.clone())),
            (number(9), small),
        ]
    };
    let limit = 64 * MIB;
    let store = Store::new(limit);
    let mut files = store.write(2, rows(2));
    files.extend(store.write(1, rows(1)));
    let version = version(files);
    let expected: Vec<_> = rows(2).into_iter().map(|(k, v)| (k, v.unwrap())).collect();
    let (one, five) = (number(1), number(5));

    let filler = fill(&store.pool, RESERVED + limit, 21 * MIB);
    assert!(store.scan(&version).unwrap() == expected);
    let found = block_on(store.data.get(&version, &[&one, &five])).unwrap();
    assert!(found[1].as_ref() == Some(&large));
    let entries = || version.files.iter().cloned();
    block_on(store.data.verify(entries(), VerifyDepth::Full)).unwrap();
    let to = |level| job(&version, version.files.clone(), level).unwrap();
    let merged = block_on(store.data.merge(to(1), store.names())).unwrap();
    assert_eq!(merged.iter().map(|f| f.rows).sum::<u64>(), 3);
    let merged = self::version(merged.into_iter().map(Arc::new).collect());
    assert!(store.scan(&merged).unwrap() == expected);
    drop(filler);

    // The row has no room: its readers fail, all others go on.
    let _filler = fill(&store.pool, RESERVED + limit, MIB);
    let refused = block_on(store.data.get(&version, &[&one, &five]));
    assert!(matches!(refused, Err(StoreError::Store(_))), "{refused:?}");
    let found = block_on(store.data.get(&version, &[&one])).unwrap();
    assert_eq!(found[0].as_ref(), Some(&expected[0].1));
    let mut scan = store.data.scan(Arc::clone(&version), all());
    assert!(block_on(scan.next()).unwrap().unwrap() == expected[0]);
    assert!(block_on(scan.next()).unwrap().is_err());

    // A merge moves its inputs up instead, as long as there is a level above.
    let moved = block_on(store.data.merge(to(1), store.names())).unwrap();
    let names = |files: &[Arc<FileEntry>]| {
        files
            .iter()
            .map(|f| Arc::<str>::clone(&f.name))
            .collect::<Vec<_>>()
    };
    let moved: Vec<_> = moved.into_iter().map(Arc::new).collect();
    assert_eq!(names(&moved), names(&version.files));
    assert!(moved.iter().all(|f| f.level == 1));
    assert!(block_on(store.data.merge(to(40), store.names())).is_err());
}

#[test]
fn the_longest_keys_come_back_with_a_full_pool() {
    let store = Store::new(0);
    let user = MAX_KEY_BYTES - key(b"").len();
    let long = |n: usize| {
        let mut user = vec![b'k'; user];
        let digits = format!("{n:04}");
        let at = user.len() - digits.len();
        user[at..].copy_from_slice(digits.as_bytes());
        key(&user)
    };
    assert_eq!(long(0).len(), MAX_KEY_BYTES);
    let mut model = BTreeMap::new();
    let mut files = Vec::new();
    for (f, digit) in b"012".iter().copied().enumerate() {
        let rows: Vec<_> = (f..150)
            .step_by(f + 1)
            .map(|n| (long(n), (n % 7 != f).then(|| Bytes::from(vec![digit; 50]))))
            .collect();
        for (key, value) in &rows {
            match value {
                Some(value) => drop(model.insert(key.clone(), value.clone())),
                None => drop(model.remove(key)),
            }
        }
        files.splice(0..0, store.write(f as u64 + 1, rows));
    }
    let version = version(files);
    assert!(store.scan(&version).unwrap() == pairs(&model));
    let keys: Vec<Bytes> = (0..150).map(long).collect();
    let keys: Vec<&[u8]> = keys.iter().map(|k| &k[..]).collect();
    let found = block_on(store.data.get(&version, &keys)).unwrap();
    for (key, found) in keys.iter().zip(&found) {
        assert_eq!(found.as_ref(), model.get(*key));
    }
    let job = job(&version, version.files.clone(), 1).unwrap();
    let merged = block_on(store.data.merge(job, store.names())).unwrap();
    let merged = self::version(merged.into_iter().map(Arc::new).collect());
    assert!(store.scan(&merged).unwrap() == pairs(&model));
}

#[test]
fn all_memory_goes_back_with_the_store() {
    let store = Store::new(8 * MIB);
    let (version, _) = store.overlapping(20);
    let mut scan = store.data.scan(Arc::clone(&version), all());
    block_on(scan.next()).unwrap().unwrap();
    assert!(store.pool.reserved() > RESERVED);
    drop(scan);
    assert_eq!(store.asked(), 0);
    let pool = Arc::clone(&store.pool);
    drop(store);
    assert_eq!(pool.reserved(), 0);
}
