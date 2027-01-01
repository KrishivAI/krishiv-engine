// SPDX-License-Identifier: Apache-2.0
//! Stores that reach the limits of the design: many files, many cuts, large rows, and other users with the rest of the
//! pool. `KRISHIV_STATE_FULL=1` runs them at full size, which takes many minutes and up to 3 GiB.

use tokio::sync::Semaphore;

use super::*;
use crate::native::files::StateFiles;
use crate::native::output::write;
use crate::native::testing::reader;

fn full() -> bool {
    std::env::var_os("KRISHIV_STATE_FULL").is_some()
}

/// Bytes that LZ4 cannot shorten.
fn noise(bytes: usize) -> Bytes {
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let words = (0..bytes.div_ceil(8)).flat_map(|_| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state.to_le_bytes()
    });
    Bytes::from(words.collect::<Vec<_>>()).slice(..bytes)
}

/// A store whose pool has nothing beyond the store's own reserves.
fn pressed() -> Store {
    let mut store = Store::new();
    store.data = Store::data(&store.files, RESERVED);
    store
}

/// The rows of `version`, read with memory to spare: a read holds the list of the cuts it needs, and a full pool may
/// refuse that. Only the merges must get on without.
fn scan_with_room(store: &Store, version: &Version) -> Vec<(Bytes, Bytes)> {
    let roomy = Store {
        data: Store::data(&store.files, 1 << 30),
        files: Arc::clone(&store.files),
        names: store.names(),
    };
    roomy.scan(version)
}

/// `files` as the version of `epoch`.
fn of_epoch(epoch: u64, files: Vec<Arc<FileEntry>>) -> Version {
    Version {
        epoch: EpochId(epoch),
        ..version(files, vec![])
    }
}

/// Merges until nothing is left to do, deletes what the merges replace, and returns the levels of the jobs' inputs. No
/// file without rows may be larger than a cut file.
fn catch_up(store: &Store, version: &mut Version) -> Vec<u8> {
    let mut levels = Vec::new();
    while let Some(job) = store.data.pick(version, &HashSet::new()) {
        levels.extend(job.inputs.iter().map(|f| f.level).max());
        let next = store.run(version, job);
        let kept: HashSet<_> = next.files.iter().map(|f| &f.name).collect();
        let gone = version.files.iter().filter(|f| !kept.contains(&f.name));
        for file in gone {
            block_on(store.files.delete(&file.name)).unwrap();
        }
        let cut_files = next.files.iter().filter(|f| f.rows == 0);
        for file in cut_files {
            assert!(file.size <= CUT_ROOM + (64 << 10), "{} bytes", file.size);
        }
        *version = Version {
            epoch: version.epoch,
            ..next
        };
        assert!(levels.len() < 2_000, "it goes on for ever");
    }
    assert!(!store.data.behind(version));
    levels
}

/// Two rows around all cuts of [`separate_cuts`]: these reach the file and hide none of its rows.
fn old_rows() -> Vec<(Bytes, Option<Bytes>)> {
    let one = || Some(Bytes::from_static(b"1"));
    vec![(key(0, "!"), one()), (key(0, "~"), one())]
}

/// A cut file of about `size` bytes: cuts that lie apart from each other and from those of other epochs, with bounds
/// of `bound` bytes out of `noise`.
fn separate_cuts(
    store: &Store,
    stamp: Stamp,
    (bound, size): (usize, u64),
    groups: Range<u32>,
    noise: &Bytes,
) -> Arc<FileEntry> {
    // What a cut takes beyond its bounds.
    const FIXED: usize = 60;
    let count = usize::try_from(size).unwrap() / (2 * bound + FIXED);
    let text = |n: usize, end: u8| {
        let head = format!("0{:06}{n:08}", stamp.epoch.0);
        let from = (n * 7_919 + usize::from(end)) % (noise.len() - bound);
        let rest = noise.slice(from..from + bound - head.len() - 1);
        Bytes::from([head.as_bytes(), &[end], &rest[..]].concat())
    };
    let cuts = (0..count).map(|n| Cut {
        groups: groups.clone(),
        from: text(n, b'a'),
        to: Some(text(n, b'b')),
        ..cut("", None, CutStamp::OfFile { part: stamp.part })
    });
    let part = Fragment {
        rows: vec![],
        cuts: cuts.collect(),
    };
    // One file, as a join writes it; a seal ends a file at 4 MiB of cuts.
    let limits = OutputLimits {
        side: CUT_SIDE,
        ..OutputLimits::default()
    };
    let (names, windows) = (store.names(), Arc::default());
    let reader = reader(&store.files);
    let builds = Arc::new(Semaphore::new(1));
    let written = write(&reader, &names, stamp, part, &windows, limits, &builds);
    let [file] = <[_; 1]>::try_from(block_on(written).unwrap()).unwrap();
    Arc::new(file)
}

#[test]
fn seventy_cut_files_just_under_the_limit_for_small_ones() {
    let noise = noise(1 << 20);
    // Few cuts with the longest bounds, and many short ones: of these the short run has fewer files.
    for (bound, count) in [(65_500, 70), (24, if full() { 70 } else { 9 })] {
        let store = pressed();
        let mut files = vec![store.write(at(1, 0), old_rows(), vec![])];
        // The cuts hide no row. All of them at once, before any merge, are too many for one read.
        let before = store.scan(&of_epoch(1, files.clone()));
        assert_eq!(before.len(), 2);
        for epoch in 2..2 + count {
            let shape = (bound, CUT_ROOM / 2 - (256 << 10));
            let file = separate_cuts(&store, at(epoch, 0), shape, 0..1, &noise);
            assert!(cut_size(&file) < CUT_ROOM / 2);
            assert!(cut_size(&file) > CUT_ROOM / 4, "{}", file.cut_bytes);
            files.push(file);
        }
        let stored: u64 = files.iter().map(|f| f.size).sum();
        let mut version = of_epoch(100, files);
        assert_eq!(store.data.behind(&version), count > PRESSED as u64);
        store.files.reads.lock().unwrap().clear();
        assert!(!catch_up(&store, &mut version).is_empty());
        // However many spans of keys the merges need, they do not read all cuts for each.
        let reads = std::mem::take(&mut *store.files.reads.lock().unwrap());
        let read: u64 = reads.iter().map(|(_, at)| at.end - at.start).sum();
        println!("read {read} bytes of {stored} in {} requests", reads.len());
        assert!(read < 6 * stored, "{read} bytes of {stored}");
        assert_eq!(scan_with_room(&store, &version), before);
    }
}

#[test]
fn many_large_cut_files_in_a_full_pool() {
    let noise = noise(1 << 20);
    let store = pressed();
    let mut version = of_epoch(1, vec![store.write(at(1, 0), old_rows(), vec![])]);
    let before = scan_with_room(&store, &version);
    let count = if full() { 65 } else { 10 };
    let mut epoch = 1;
    // Large ones, small ones, and small ones that a rescale left with 20 separate ranges of key groups.
    for (size, apart) in [(15 << 20, false), (7 << 20, false), (7 << 20, true)] {
        let mut files = version.files.clone();
        for _ in 0..count {
            epoch += 1;
            let groups = if apart { 0..40 } else { 0..1 };
            let file = separate_cuts(&store, at(epoch, 0), (65_500, size), groups, &noise);
            let ranges: Vec<_> = (0..20).map(|n| (2 * n, 2 * n + 1)).collect();
            files.push(if apart { limited(&file, &ranges) } else { file });
        }
        version = of_epoch(epoch, files);
        // A read cannot hold so many cuts, and says why. The merges that end this state go on.
        let all = key(0, "")..key(0, "~~");
        let scan = store.data.scan(Arc::new(version.clone()), all);
        let refused = block_on(scan.try_collect::<Vec<_>>()).unwrap_err();
        let refused = refused.to_string();
        assert!(refused.contains("UNABLE_TO_ACQUIRE_MEMORY"), "{refused}");
        assert!(!catch_up(&store, &mut version).is_empty());
        assert_eq!(scan_with_room(&store, &version), before);
    }
}

#[test]
fn epochs_that_only_delete_leave_few_files() {
    let store = pressed();
    let noise = noise(1 << 20);
    let mut version = of_epoch(1, vec![store.write(at(1, 0), old_rows(), vec![])]);
    let before = scan_with_room(&store, &version);
    // In both sizes the cuts pass what a store may keep of them.
    let (epochs, bound) = if full() {
        (100_000, 1_000)
    } else {
        (1_500, 30_000)
    };
    let mut most = 0;
    for epoch in 2..2 + epochs {
        let shape = (bound, 2 * bound as u64 + 100);
        let mut files = version.files.clone();
        files.push(separate_cuts(&store, at(epoch, 0), shape, 0..1, &noise));
        version = of_epoch(epoch, files);
        catch_up(&store, &mut version);
        most = most.max(version.files.len());
    }
    assert!(most <= PRESSED, "{most} files");
    assert_eq!(scan_with_room(&store, &version), before);
}

/// The cuts come in files with rows. With a full pool these move up as far as [`TOP`], and the old file is far above
/// that, so that only the job that applies cuts may take it.
#[test]
fn epochs_with_a_row_and_cuts_rewrite_the_old_file_below_them() {
    const BOUND: usize = 50_000;
    const OLD: u8 = 200;
    let store = pressed();
    let noise = noise(1 << 20);
    let old = FileEntry {
        level: OLD,
        ..FileEntry::clone(&store.write(at(1, 0), old_rows(), vec![]))
    };
    let mut version = of_epoch(1, vec![Arc::new(old)]);
    let mut expected = old_rows();
    let (mut most, mut written, mut written_cuts) = (0, 0, 0);
    for epoch in 2..2 + if full() { 1_500 } else { 500 } {
        let row = (
            key(0, &format!("1{epoch:06}")),
            Some(Bytes::from_static(b"2")),
        );
        expected.push(row.clone());
        let text = |end: u8| {
            let head = [format!("0{epoch:06}").as_bytes(), &[end]].concat();
            let from = (written_cuts * 7_919) % (noise.len() - BOUND);
            written_cuts += 1;
            Bytes::from([&head[..], &noise[from..from + BOUND - head.len()]].concat())
        };
        let bounds = b"abcdefgh".map(text);
        let own = bounds.chunks(2).map(|pair| Cut {
            groups: 0..1,
            from: pair[0].clone(),
            to: Some(pair[1].clone()),
            ..cut("", None, CutStamp::OfFile { part: 0 })
        });
        let file = store.write(at(epoch, 0), vec![row], own.collect());
        written += file.size;
        let files = version.files.iter().cloned().chain([file]).collect();
        version = of_epoch(epoch, files);
        catch_up(&store, &mut version);
        most = most.max(version.files.iter().map(|f| f.size).sum::<u64>());
        store.files.reads.lock().unwrap().clear();
    }
    println!("at most {most} bytes of {written}");
    assert!(written > 180 << 20, "{written} bytes");
    assert!(most < 140 << 20, "{most} bytes");
    expected.sort();
    let expected: Vec<_> = expected.into_iter().map(|(k, v)| (k, v.unwrap())).collect();
    assert_eq!(scan_with_room(&store, &version), expected);
    let files: Vec<_> = (version.files.iter())
        .map(|f| (f.at, f.level, f.rows, f.cuts, f.size, f.cuts_applied))
        .collect();
    // The small files right after the old one went with it, so it is newer now, and still one file.
    let old: Vec<_> = version.files.iter().filter(|f| f.level == OLD).collect();
    assert_eq!(old.len(), 1, "{files:#?}");
    assert!(old[0].at > at(1, 0) && old[0].rows > 2, "{files:#?}");
    assert!(old[0].cuts_applied.is_some(), "{files:#?}");
}

#[test]
fn large_rows_written_again_and_again() {
    const LARGE: usize = 20 << 20;
    let (keys, times) = if full() { (20, 300) } else { (2, 24) };
    let mut store = pressed();
    let noise = noise(LARGE + 1_000);
    let value = |k: usize, time: usize| noise.slice((k + 3 * time)..(k + 3 * time + LARGE));
    let mut version = of_epoch(0, vec![]);
    let mut levels = Vec::new();
    for time in 0..times {
        let rows = (0..keys).map(|k| (key(0, &format!("{k:02}")), Some(value(k, time))));
        let part = Fragment {
            rows: rows.collect(),
            cuts: vec![],
        };
        let epoch = time as u64 + 1;
        let written = block_on(store.data.write(at(epoch, LAST_PART), part, store.names()));
        let mut files = version.files;
        files.extend(written.unwrap().into_iter().map(Arc::new));
        version = of_epoch(epoch, files);
        levels.extend(catch_up(&store, &mut version));
        assert!(version.files.len() <= 100, "{} files", version.files.len());
        // Nothing in memory may grow with the epochs.
        store.files.reads.lock().unwrap().clear();
    }
    // The run with few epochs has too few for the levels above.
    assert_eq!(levels.iter().any(|level| *level > 0), times >= 64);
    // The caller of a read holds the row, so the read needs room for it.
    store.data = Store::data(&store.files, 1 << 30);
    for k in 0..keys {
        let read = store.get(&version, &format!("{k:02}")).unwrap();
        assert!(read == value(k, times - 1), "key {k}");
    }
}

#[test]
fn a_write_of_several_files_is_merged_as_one_run_also_after_a_restore() {
    const PART: usize = 6 << 20;
    let store = Store::new();
    let noise = noise(PART + 100);
    // Eight epochs, each with four rows in key groups of their own and too large for one file.
    let mut files = Vec::new();
    for epoch in 1..=8 {
        let value = noise.slice(epoch..epoch + PART);
        let rows = (0..4).map(|g| (key(g, "k"), Some(value.clone())));
        let part = Fragment {
            rows: rows.collect(),
            cuts: vec![],
        };
        let written = store.data.write(at(epoch as u64, 0), part, store.names());
        let written = block_on(written).unwrap();
        assert!(written.len() > 1);
        files.extend(written.into_iter().map(Arc::new));
    }
    let read = |version: &Version| {
        let keys = [0, 1, 2, 3].map(|g| key(g, "k"));
        let keys = keys.each_ref().map(|k| &k[..]);
        block_on(store.data.get(version, &keys)).unwrap()
    };
    let expected = vec![Some(noise.slice(8..8 + PART)); 4];
    let check = |version: &Version| {
        assert_eq!(read(version), expected);
        let job = pick(version, &HashSet::new(), &Arc::default()).unwrap();
        assert_eq!(job.inputs.len(), version.files.len(), "a file is left out");
        let merged = store.run(version, job);
        assert_eq!(rows(&merged), 4);
        assert_eq!(read(&merged), expected);
    };
    check(&version(files.clone(), vec![]));

    // The newer manifest, of key groups 0 and 1, has dropped the last file of the oldest run and has the others a level
    // higher; the older one, of key groups 2 and 3, has all of them. Together they name each file once.
    let of_oldest: Vec<_> = files.iter().filter(|f| f.at == at(1, 0)).cloned().collect();
    let last = Arc::clone(&of_oldest.last().unwrap().name);
    let restored = files.iter().map(|file| {
        if file.at != at(1, 0) {
            Arc::clone(file)
        } else if file.name == last {
            limited(file, &[(2, 4)])
        } else {
            Arc::new(FileEntry {
                level: 1,
                ..FileEntry::clone(file)
            })
        }
    });
    let restored: Vec<_> = restored.collect();
    let newer = store.write(
        at(9, 0),
        vec![(key(0, "k"), Some(noise.slice(8..8 + PART)))],
        vec![],
    );
    let all = version(restored.into_iter().chain([newer]).collect(), vec![]);
    assert_eq!(read(&all), expected);
    // The oldest run is at level 1 as a whole, so the eight newer ones are joined without any of its files.
    let job = pick(&all, &HashSet::new(), &Arc::default()).unwrap();
    assert_eq!(job.inputs.len(), all.files.len() - of_oldest.len());
    assert!(job.inputs.iter().all(|f| f.at != at(1, 0)));
    let merged = store.run(&all, job);
    assert_eq!(read(&merged), expected);
    let inputs: Vec<_> = merged.files.iter().collect();
    let merged = store.merge(&merged, &inputs);
    assert_eq!((rows(&merged), read(&merged)), (4, expected));
}

#[test]
fn an_old_file_and_seventy_newer_ones_after_a_rescale() {
    let store = pressed();
    let row = |group, value: &str| {
        (
            key(group, "k"),
            Some(Bytes::copy_from_slice(value.as_bytes())),
        )
    };
    let old = store.write(at(1, 0), vec![row(0, "old"), row(4, "not valid")], vec![]);
    let other = store.write(at(2, 0), vec![row(0, "not valid"), row(4, "old")], vec![]);
    let other = Arc::new(FileEntry {
        level: 1,
        ..FileEntry::clone(&other)
    });
    let mut files = vec![limited(&old, &[(0, 4)]), limited(&other, &[(4, 8)])];
    files.extend((3..73).map(|epoch| {
        let value = epoch.to_string();
        store.write(at(epoch, 0), vec![row(0, &value), row(4, &value)], vec![])
    }));
    let mut version = of_epoch(73, files);
    assert!(store.data.behind(&version));
    catch_up(&store, &mut version);
    let keys = [key(0, "k"), key(4, "k")];
    let keys = keys.each_ref().map(|k| &k[..]);
    let read = block_on(store.data.get(&version, &keys)).unwrap();
    assert_eq!(read, vec![Some(Bytes::from_static(b"72")); 2]);
}
