// SPDX-License-Identifier: Apache-2.0

use bytes::Bytes;
use futures::executor::block_on;
use krishiv_common::checksum::crc32c;
use krishiv_memory::{MemoryConfig, TreePool};
use krishiv_types::stream::EpochId;

use super::*;
use crate::key::{StateSlot, encode_key};
use crate::native::budget::Budget;
use crate::native::cache::Cache;
use crate::native::file::reader::DataFile;
use crate::native::file::writer::FileWriter;
use crate::native::testing::MemFiles;
use crate::native::types::{Stamp, Valid};
use crate::snapshot::KeyGroup;

/// A file `name` with `rows` rows of `value` bytes.
fn file(files: &MemFiles, name: &str, rows: u32, value: usize) -> Arc<FileEntry> {
    file_of(files, name, rows, &vec![7; value])
}

/// A file `name` with `rows` rows of the value `value`.
fn file_of(files: &MemFiles, name: &str, rows: u32, value: &[u8]) -> Arc<FileEntry> {
    let mut writer = FileWriter::new();
    for i in 0..rows {
        let key = encode_key(KeyGroup::new(1).unwrap(), StateSlot(2), &i.to_be_bytes());
        writer
            .add_row(&key, Some(&Bytes::copy_from_slice(value)))
            .unwrap();
    }
    let built = writer.finish(Arc::from(name)).unwrap();
    files.put(name, Bytes::from(built.chunks.concat()));
    let at = Stamp {
        epoch: EpochId(4),
        part: 0,
    };
    Arc::new(built.entry(at, 0))
}

fn reader(files: &Arc<MemFiles>) -> Reader {
    let pool = TreePool::new(&MemoryConfig {
        limit: Some(1 << 30),
        ..MemoryConfig::default()
    });
    let cache = Arc::new(Cache::new(pool, 16 << 20));
    Reader::new(Arc::<MemFiles>::clone(files), Budget::new(cache).unwrap())
}

fn check(
    reader: &Reader,
    entries: &[Arc<FileEntry>],
    depth: VerifyDepth,
) -> Result<(), StoreError> {
    block_on(verify(reader, entries.iter().cloned(), depth))
}

fn change(files: &MemFiles, name: &str, change: impl Fn(&mut Vec<u8>)) {
    let mut bytes = files.objects.lock().unwrap()[name].to_vec();
    change(&mut bytes);
    files.put(name, Bytes::from(bytes));
}

const BOTH: [VerifyDepth; 2] = [VerifyDepth::Structure, VerifyDepth::Full];

#[test]
fn a_file_of_many_manifests_is_read_once_and_its_index_stays() {
    let files = Arc::new(MemFiles::default());
    let a = file(&files, "a", 900, 40);
    let b = file(&files, "b", 900, 40);
    // Another manifest has the file a level higher and only a part of it.
    let part = Valid::Slots(Arc::from([(StateSlot(2), std::iter::once(1..2).collect())]));
    let moved = Arc::new(FileEntry {
        level: 3,
        valid: part,
        ..(*a).clone()
    });
    let reader = reader(&files);
    let named = [Arc::clone(&a), b, moved, Arc::clone(&a)];
    check(&reader, &named, VerifyDepth::Structure).unwrap();
    assert_eq!(files.reads.lock().unwrap().len(), 2);
    block_on(reader.open(&a)).unwrap();
    assert_eq!(files.reads.lock().unwrap().len(), 2);
}

#[test]
fn a_full_check_reads_every_byte_with_few_requests() {
    let files = Arc::new(MemFiles::default());
    let entry = file(&files, "a", 3_000, 1_000);
    check(&reader(&files), &[Arc::clone(&entry)], VerifyDepth::Full).unwrap();
    let mut reads: Vec<_> = (files.reads.lock().unwrap().iter())
        .map(|(_, range)| range.clone())
        .collect();
    assert!(reads.len() < 10, "{reads:?}");
    reads.sort_by_key(|r| r.start);
    let covered = reads.iter().fold(0, |to, r| {
        assert!(r.start <= to, "nobody read {to}..{}", r.start);
        to.max(r.end)
    });
    assert_eq!(covered, entry.size);
}

#[test]
fn missing_and_damaged_files_are_named() {
    for depth in BOTH {
        let files = Arc::new(MemFiles::default());
        let all = ["a", "b", "c"].map(|name| file(&files, name, 900, 40));
        let reader = reader(&files);
        check(&reader, &all, depth).unwrap();
        // The storage counts, not what the cache still has.
        let good = files.objects.lock().unwrap().remove("b").unwrap();
        let missing = check(&reader, &all, depth).unwrap_err();
        assert!(matches!(&missing, StoreError::Missing { file } if &**file == "b"));
        assert!(matches!(missing.into(), VerifyError::Missing { file } if file == "b"));

        for longer in [false, true] {
            files.put("b", good.clone());
            change(&files, "b", |bytes| {
                bytes.resize(bytes.len() + usize::from(longer) * 2 - 1, 0);
            });
            let damaged = check(&reader, &all, depth).unwrap_err();
            assert!(matches!(damaged.into(), VerifyError::Damaged { file, .. } if file == "b"));
        }
    }
}

#[test]
fn only_a_full_check_finds_a_damaged_block() {
    // The second one has rows above the size from which files are checked one by one.
    for (rows, value) in [(900, 40), (3, 2 << 20)] {
        let files = Arc::new(MemFiles::default());
        let all = ["a", "b"].map(|name| file(&files, name, rows, value));
        let reader = reader(&files);
        check(&reader, &all, VerifyDepth::Full).unwrap();
        change(&files, "b", |bytes| bytes[100] ^= 1);
        check(&reader, &all, VerifyDepth::Structure).unwrap();
        let damaged = check(&reader, &all, VerifyDepth::Full).unwrap_err();
        assert!(matches!(damaged.into(), VerifyError::Damaged { file, .. } if file == "b"));
    }
}

/// T13: every part of the other file is intact, and it has the same keys and the same size: rows this large are not
/// compressed.
#[test]
fn a_whole_valid_file_in_the_place_of_another_is_damage() {
    let files = Arc::new(MemFiles::default());
    let a = file_of(&files, "a", 3, &vec![7; 2 << 20]);
    let bytes = |name: &str| files.objects.lock().unwrap()[name].clone();
    let good = bytes("a");
    let refused = |entry: &Arc<FileEntry>, depth| {
        let found = check(&reader(&files), &[Arc::clone(entry)], depth);
        matches!(found, Err(StoreError::Damaged { file, .. }) if file == entry.name)
    };

    // Other values under the same name, as another run of the query would write them.
    let other = file_of(&files, "a", 3, &vec![8; 2 << 20]);
    let swapped = bytes("a");
    assert_eq!((other.size, &other.name), (a.size, &a.name));
    assert!(BOTH.into_iter().all(|depth| refused(&a, depth)));

    // The same rows under another name, with a manifest that has the footer of those bytes.
    files.put("b", good.clone());
    let b = Arc::new(FileEntry {
        name: Arc::from("b"),
        ..(*a).clone()
    });
    assert!(BOTH.into_iter().all(|depth| refused(&b, depth)));

    // The right end behind the blocks of the other file: only reading them can tell.
    let first_block = |bytes: &Bytes, entry| {
        files.put("a", bytes.clone());
        let file = block_on(DataFile::open(&*files, entry)).unwrap();
        file.block_at(0).unwrap()
    };
    let first = first_block(&swapped, &other);
    assert_eq!(first, first_block(&good, &a));
    let end = usize::try_from(first.end).unwrap();
    assert_ne!(swapped[..end], good[..end]);
    files.put("a", Bytes::from([&swapped[..end], &good[end..]].concat()));
    check(&reader(&files), &[Arc::clone(&a)], VerifyDepth::Structure).unwrap();
    assert!(refused(&a, VerifyDepth::Full));
}

#[test]
fn manifests_that_disagree_about_a_file_are_damage() {
    let files = Arc::new(MemFiles::default());
    let entry = file(&files, "a", 900, 40);
    let mut other = (*entry).clone();
    other.at.epoch = EpochId(5);
    for depth in BOTH {
        let both = [Arc::clone(&entry), Arc::new(other.clone())];
        let found = check(&reader(&files), &both, depth);
        assert!(matches!(found, Err(StoreError::Damaged { .. })));
    }
}

/// Gives the file `name` a version or a required feature of a later build, with a checksum that fits.
/// `from_end`: where the last 18 bytes have the version (14) and the lowest byte of the required features (12).
fn make_newer(files: &MemFiles, name: &str, from_end: usize) {
    change(files, name, |bytes| {
        let end = bytes.len();
        bytes[end - from_end] = 9;
        let len: [u8; 4] = bytes[end - 18..end - 14].try_into().unwrap();
        let footer = end - 18 - u32::from_le_bytes(len) as usize;
        let crc = crc32c(&bytes[footer..end - 8]);
        bytes[end - 8..end - 4].copy_from_slice(&crc.to_le_bytes());
    });
}

/// Large files are checked after the small ones, and the answer is still the first error in the order of the entries.
#[test]
fn a_later_error_does_not_hide_a_newer_version() {
    let files = Arc::new(MemFiles::default());
    let sound = file(&files, "sound", 900, 40);
    let large = file(&files, "large", 3, 2 << 20);
    let small = file(&files, "small", 900, 40);
    make_newer(&files, "large", 14);
    change(&files, "small", |bytes| bytes[100] ^= 1);
    let reader = reader(&files);
    let found = |entries: &[&Arc<FileEntry>]| {
        let entries: Vec<_> = entries.iter().map(|e| Arc::clone(e)).collect();
        check(&reader, &entries, VerifyDepth::Full).unwrap_err()
    };
    let newer = |e: &StoreError| matches!(e, StoreError::Version { .. });
    let damaged = |e: &StoreError, name: &str| matches!(e, StoreError::Damaged { file, .. } if &**file == name);

    let first = found(&[&sound, &large, &small]);
    assert!(newer(&first), "{first:?}");
    let first = found(&[&sound, &small, &large]);
    assert!(damaged(&first, "small"), "{first:?}");

    // The same for two manifests that disagree about a file after it.
    let mut other = (*sound).clone();
    other.at.epoch = EpochId(5);
    let other = Arc::new(other);
    let first = found(&[&sound, &large, &other]);
    assert!(newer(&first), "{first:?}");
    let first = found(&[&sound, &other, &large]);
    assert!(damaged(&first, "sound"), "{first:?}");
}

/// T7: such a file is intact, so the start has to fail and must not fall back to an older checkpoint.
#[test]
fn a_newer_version_or_feature_is_never_damage() {
    for from_end in [14, 12] {
        let files = Arc::new(MemFiles::default());
        let entry = file(&files, "a", 900, 40);
        make_newer(&files, "a", from_end);
        for depth in BOTH {
            let newer = check(&reader(&files), &[Arc::clone(&entry)], depth).unwrap_err();
            assert!(matches!(newer, StoreError::Version { .. }), "{newer:?}");
            let VerifyError::Store(e) = newer.into() else {
                panic!("not an error of the store");
            };
            assert!(e.to_string().contains("UNEXPECTED_VERSION"), "{e}");
        }
    }
}

#[test]
fn a_file_stays_pinned_until_its_last_user_is_done() {
    let pins = Pins::default();
    let [a, b]: [Arc<str>; 2] = [Arc::from("a"), Arc::from("b")];
    let check = pins.pin([Arc::clone(&a), b]);
    let scan = pins.pin([a]);
    assert!(pins.has("a") && pins.has("b") && !pins.has("c"));
    drop(check);
    assert!(pins.has("a") && !pins.has("b"));
    drop(scan);
    assert!(!pins.has("a"));
}
