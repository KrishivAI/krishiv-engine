// SPDX-License-Identifier: Apache-2.0
//! Reads, merges and checks with a pool that has little or nothing left besides the reserves of the store.

use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, Ordering};

use futures::future::join_all;
use futures::stream::{StreamExt, TryStreamExt};
use krishiv_memory::{MemoryConfig, MemoryError, MemoryPool, Reservation, TreePool};
use krishiv_types::stream::EpochId;
use tokio::sync::Semaphore;

use super::super::budget::{Budget, RESERVED};
use super::super::cache::Cache;
use super::super::cuts::clip;
use super::super::data::Data;
use super::super::file::reader::DataFile;
use super::super::merge::job;
use super::super::output::{OutputLimits, write};
use super::super::read::{ASK_BYTES, keep};
use super::super::testing::{MemFiles, block_on};
use super::super::types::{
    Cut, CutStamp, DataFiles, Fragment, LAST_PART, NextName, Stamp, Valid, Version,
};
use super::*;
use crate::key::{MAX_KEY_BYTES, StateSlot, encode_key};
use crate::snapshot::KeyGroup;
use crate::verify::VerifyDepth;

const MIB: usize = 1 << 20;

struct Store {
    pool: Arc<TreePool>,
    files: Arc<MemFiles>,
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
        Self::over(Arc::new(MemFiles::default()), spare)
    }

    fn over(files: Arc<MemFiles>, spare: usize) -> Self {
        let pool = TreePool::new(&MemoryConfig {
            limit: Some(RESERVED + spare),
            quantum: 1,
            spill_scratch_reserve: 0,
            ..MemoryConfig::default()
        });
        let cache = Arc::new(Cache::new(Arc::<TreePool>::clone(&pool), 64 << 10));
        let budget = Budget::new(cache).unwrap();
        let next = AtomicU32::new(0);
        Self {
            pool,
            reader: Reader::new(Arc::<MemFiles>::clone(&files), Arc::clone(&budget)),
            data: Data::new(
                Arc::<MemFiles>::clone(&files),
                budget,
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
    // In any order, and some twice.
    let mixed: Vec<&[u8]> = keys.iter().rev().chain(&keys[..9]).copied().collect();
    let found = block_on(store.data.get(&version, &mixed)).unwrap();
    assert_eq!(found.len(), mixed.len());
    for (key, found) in mixed.iter().zip(&found) {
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
fn the_key_lists_of_a_lookup_are_charged() {
    let (files, spare) = (200, 64 * MIB);
    let written = Store::new(0);
    let (version, model) = written.overlapping(files);
    let keys: Vec<Bytes> = (0..89 * files).step_by(41).map(number).collect();
    let keys: Vec<&[u8]> = keys.iter().map(|k| &k[..]).collect();
    let store = Store::over(Arc::clone(&written.files), spare);
    let look = || {
        let found = block_on(store.reader.get(&version, &keys)).unwrap();
        for (key, found) in keys.iter().zip(&found) {
            assert_eq!(found.as_ref(), model.get(*key));
        }
    };
    look();
    // Every key lies between the first and the last one of every file.
    let lists = files * keys.len() * ASK_BYTES;
    let peak = store.pool.peak_reserved() - RESERVED;
    assert!(peak >= lists, "{peak} of {lists}");
    // Room for the open files, but not for the lists: file by file.
    let filler = fill(&store.pool, RESERVED + spare, lists / 2);
    look();
    drop(filler);
    assert_eq!(store.asked(), 0);
}

#[test]
fn cuts_over_many_valid_ranges_are_refused_before_they_are_all_made() {
    let store = Store::new(MIB);
    let mut entry = FileEntry::clone(&store.write(1, vec![(number(0), None)])[0]);
    let ranges = (0..10_000).map(|n| n * 3..n * 3 + 1).collect();
    entry.valid = Valid::Slots(Arc::from([(StateSlot(0), ranges)]));
    let cut = Cut {
        slot: StateSlot(0),
        groups: 0..30_000,
        from: Bytes::new(),
        to: None,
        at: CutStamp::Fixed(entry.at),
    };
    let (mut made, mut out) = (0, Vec::new());
    let charge = Mutex::new(store.reader.budget().cuts());
    // A thousand cuts would make ten million pieces.
    let cuts = (0..1_000).flat_map(|_| clip(&cut, &entry));
    let kept = keep(cuts.inspect(|_| made += 1), &charge, &mut out);
    assert!(matches!(kept, Err(MemoryError::Exhausted { .. })));
    assert!(made == out.len() + 1 && made < 10_000, "{made}");
    drop(charge);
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
    let filler = fill(&store.pool, RESERVED + limit, MIB);
    let refused = block_on(store.data.get(&version, &[&one, &five]));
    assert!(matches!(refused, Err(StoreError::Store(_))), "{refused:?}");
    let found = block_on(store.data.get(&version, &[&one])).unwrap();
    assert_eq!(found[0].as_ref(), Some(&expected[0].1));
    let mut scan = store.data.scan(Arc::clone(&version), all());
    assert!(block_on(scan.next()).unwrap().unwrap() == expected[0]);
    assert!(block_on(scan.next()).unwrap().is_err());

    // A merge copies it in pieces, for which it needs nothing from the pool.
    let merged = block_on(store.data.merge(to(40), store.names())).unwrap();
    assert_eq!(merged.iter().map(|f| f.rows).sum::<u64>(), 3);
    drop(filler);
    let merged = self::version(merged.into_iter().map(Arc::new).collect());
    assert!(store.scan(&merged).unwrap() == expected);
}

/// Bytes that nothing compresses.
fn noise(seed: usize, len: usize) -> Bytes {
    let mut x = seed as u64 | 1;
    let next = std::iter::repeat_with(|| {
        x = x.wrapping_mul(0x9E37_79B9_7F4A_7C15).rotate_left(23) ^ 0x5bd1;
        x.to_le_bytes()
    });
    next.flatten().take(len).collect()
}

#[test]
fn copied_rows_make_the_file_that_written_rows_would_have_made() {
    // Lengths around the one from which rows are copied, and around the ends of pieces.
    let lengths = ((MIB - 40)..MIB + 4).step_by(4);
    let lengths = lengths.chain(((2 * MIB - 60)..2 * MIB + 4).step_by(4));
    let lengths = lengths.chain([10, 20 * MIB, 70_000, 10, 0]);
    let rows: Vec<_> = (lengths.enumerate())
        .map(|(n, len)| (number(n), Some(noise(n, len))))
        .collect();
    let store = Store::new(0);
    let (mut old, mut new) = (Vec::new(), Vec::new());
    for (n, row) in rows.iter().enumerate() {
        if n % 2 == 0 { &mut old } else { &mut new }.push(row.clone());
    }
    // One large row is replaced and one is deleted.
    old.insert(1, (rows[1].0.clone(), Some(noise(99, 3 * MIB))));
    old.push((number(900), Some(noise(98, 3 * MIB))));
    new.push((number(900), None));
    let mut files = store.write(2, new);
    files.extend(store.write(1, old));
    let version = version(files);
    let before = store.files.objects.lock().unwrap().len();
    let job = job(&version, version.files.clone(), 1).unwrap();
    let merged = block_on(store.data.merge(job, store.names())).unwrap();
    assert_eq!(store.files.objects.lock().unwrap().len(), before + 1);
    assert_eq!(store.files.uploads.load(Ordering::Relaxed), 0);

    let limits = OutputLimits {
        rows: 1 << 30,
        ..OutputLimits::default()
    };
    let part = Fragment {
        rows,
        cuts: Vec::new(),
    };
    let names = store.names();
    let windows = Arc::default();
    let builds = Arc::new(Semaphore::new(1));
    let at = merged[0].at;
    let written = write(&store.reader, &names, at, part, &windows, limits, &builds);
    let written = block_on(written).unwrap();
    let bytes = |f: &FileEntry| store.files.objects.lock().unwrap()[&*f.name].clone();
    let ([a], [b]) = (&merged[..], &written[..]) else {
        panic!("{} and {} files", merged.len(), written.len());
    };
    // Only the footer has the name.
    let (x, y) = (bytes(a), bytes(b));
    assert_eq!(a.size, x.len() as u64);
    assert!(x[..x.len() - 1024] == y[..y.len() - 1024]);
    let named = FileEntry {
        name: Arc::clone(&a.name),
        footer_crc: a.footer_crc,
        level: a.level,
        cuts_applied: Some(version.epoch),
        ..b.clone()
    };
    assert_eq!(*a, named);
    let merged: Vec<_> = merged.into_iter().map(Arc::new).collect();
    // The check reads a large block whole, so it needs room for one.
    let roomy = Store::over(Arc::clone(&store.files), 32 * MIB);
    block_on(roomy.data.verify(merged, VerifyDepth::Full)).unwrap();
}

#[test]
fn an_upload_ends_at_its_limit_and_takes_small_rows_too() {
    let store = Store::new(0);
    let rows: Vec<_> = (0..30)
        .map(|n| {
            (
                number(n),
                Some(noise(n, if n % 3 == 0 { 5 * MIB } else { 90_000 })),
            )
        })
        .collect();
    let mut files = store.write(2, rows[15..].to_vec());
    files.extend(store.write(1, rows[..15].to_vec()));
    let version = version(files);
    let limits = OutputLimits {
        rows: 4 << 20,
        merged_rows: 16 << 20,
        ..OutputLimits::default()
    };
    let job = job(&version, version.files.clone(), 1).unwrap();
    let (windows, names) = (Arc::default(), store.names());
    let merged = super::super::merge::merge(&store.reader, job, &windows, &names, limits);
    let merged = block_on(merged).unwrap();
    // The fourth large row passes the limit.
    let counts: Vec<_> = merged.iter().map(|f| f.rows).collect();
    assert_eq!(counts, [10, 12, 8]);
    let merged = self::version(merged.into_iter().map(Arc::new).collect());
    let expected: Vec<_> = rows.into_iter().map(|(k, v)| (k, v.unwrap())).collect();
    // A reader needs room for one large row.
    let reader = Store::over(Arc::clone(&store.files), 8 * MIB);
    assert!(reader.scan(&merged).unwrap() == expected);
}

#[test]
fn damage_in_a_copied_row_or_a_failed_upload_leaves_no_file() {
    let store = Store::new(0);
    let row = |n, len| vec![(number(n), Some(noise(n, len)))];
    let mut files = store.write(2, row(2, 100));
    files.extend(store.write(1, row(1, 20 * MIB)));
    let version = version(files);
    let large = Arc::clone(&version.files[1]);
    let good = store.files.objects.lock().unwrap()[&*large.name].clone();
    let fails = |why: &str| {
        let before = store.files.objects.lock().unwrap().len();
        let job = job(&version, version.files.clone(), 1).unwrap();
        let result = block_on(store.data.merge(job, store.names()));
        assert!(
            matches!(result, Err(StoreError::Damaged { .. })),
            "{why}: {result:?}"
        );
        assert_eq!(store.files.uploads.load(Ordering::Relaxed), 0, "{why}");
        assert_eq!(store.files.objects.lock().unwrap().len(), before, "{why}");
    };
    let file = block_on(DataFile::open(&*store.files, &large)).unwrap();
    let block = file.block_at(0).unwrap();
    let (from, to) = (
        usize::try_from(block.start).unwrap(),
        usize::try_from(block.end).unwrap(),
    );
    let head = [from, from + 1, from + 2, from + 6, from + 100];
    let tail = [17, 13, 9, 8, 4, 1].map(|n| to - n);
    let middle = [from + MIB - 1, from + MIB, from + 10 * MIB];
    for at in head.into_iter().chain(middle).chain(tail) {
        let mut bad = good.to_vec();
        bad[at] ^= 1;
        store.files.put(&large.name, bad.into());
        fails(&format!("byte {} of the block", at - from));
    }
    store.files.put(&large.name, good);
    // Two whole parts, the rest, and the end.
    for step in 1..=4 {
        store.files.fail_upload.store(step, Ordering::Relaxed);
        fails(&format!("step {step}"));
    }
    let job = job(&version, version.files.clone(), 1).unwrap();
    let merged = block_on(store.data.merge(job, store.names())).unwrap();
    assert_eq!(merged.iter().map(|f| f.rows).sum::<u64>(), 2);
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

#[test]
fn equal_reads_at_the_same_time_ask_for_every_part_once() {
    // The cache has no room for most parts.
    let store = Store::new(64 * MIB);
    let (version, model) = store.overlapping(6);
    let keys: Vec<&[u8]> = model.keys().map(|k| &k[..]).collect();
    let values: Vec<_> = model.values().cloned().map(Some).collect();
    store.files.slow_read.store(3, Ordering::Relaxed);
    let asked = || {
        store.reader.cache().clear();
        let mut reads = std::mem::take(&mut *store.files.reads.lock().unwrap());
        reads.sort_by_key(|(name, at)| (name.clone(), at.start, at.end));
        reads
    };
    asked();

    assert!(block_on(store.reader.get(&version, &keys)).unwrap() == values);
    let once = asked();
    let gets = (0..20).map(|_| store.reader.get(&version, &keys));
    for got in block_on(join_all(gets)) {
        assert!(got.unwrap() == values);
    }
    assert_eq!(asked(), once);

    let rows = pairs(&model);
    assert!(store.scan(&version).unwrap() == rows);
    let once = asked();
    let scan = || store.data.scan(Arc::clone(&version), all());
    let scans = (0..20).map(|_| scan().try_collect::<Vec<_>>());
    for got in block_on(join_all(scans)) {
        assert!(got.unwrap() == rows);
    }
    assert_eq!(asked(), once);
}
