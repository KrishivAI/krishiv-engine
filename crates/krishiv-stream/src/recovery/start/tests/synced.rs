// SPDX-License-Identifier: Apache-2.0
//! On a disk whose files can be in place and still be lost: a start syncs what it found before it
//! writes, and a run syncs what another process added since.

use std::collections::VecDeque;
use std::sync::atomic::Ordering;

use super::operator::{Written, entry, on_disk};
use super::*;
use crate::checkpoint_level::SYNCED_LEVEL;
use crate::checkpoint_log::hint_path;

/// `ran(&[1])` by a build of `level`.
async fn ran_at(level: u16) -> Arc<InMemory> {
    let mut m = manifest(1, 0);
    if level == 1 {
        m.kept_from = None;
    }
    let (store, _) = ran_with(vec![m]).await;
    let record = GenerationStart {
        checkpoint_level: level,
        ..gen_start(1)
    };
    let body = EntryBody::Start(StartBody {
        update_id: None,
        expected_checkpoint: None,
        checkpoint_level: level,
    });
    let entry = encode_entry(&headers(&[1])[0], &body, W).unwrap();
    put_raw(&store, &entry_path(0), entry).await;
    let bytes = record.encode(W).unwrap();
    put_raw(&store, &GenerationStart::path(0), bytes).await;
    store
}

/// The names in the root's directories, and the root's own.
const DIRS: [&str; 4] = ["q/", "q/epochs/", "q/generations/", "q/log/"];

#[tokio::test]
async fn a_start_syncs_the_directories_it_found_files_in() {
    let store = ran_at(CHECKPOINT_LEVEL).await;
    put_raw(&store, "sources/0/0", b"x".to_vec()).await;
    put_raw(&store, "state/g0/SST", b"x".to_vec()).await;
    put_raw(&store, "lost+found/x", b"x".to_vec()).await;
    let (synced, log) = on_disk(&store);
    let s = start(&log, &config(), &Fake::default()).await.unwrap();
    assert_eq!((s.generation, s.start_slot), (1, 2));
    let mut want = DIRS.to_vec();
    want.push("q/sources/0/");
    assert_eq!(synced.take(), want, "each once, and no file");
}

#[tokio::test]
async fn files_of_a_build_that_did_not_sync_them_are_synced_and_read_again() {
    for level in 1..SYNCED_LEVEL {
        let store = ran_at(level).await;
        let (synced, log) = on_disk(&store);
        start(&log, &config(), &Fake::default()).await.unwrap();
        let got = synced.take();
        let names = got.iter().position(|f| f == DIRS[0]).unwrap();
        let (files, after) = got.split_at(names);
        assert_eq!(
            after[..DIRS.len()],
            DIRS,
            "level {level}: names after bytes"
        );
        for file in [&entry(0), &entry(1), "q/metadata", "q/generations/0"] {
            assert!(files.iter().any(|f| f == file), "{file}: {files:?}");
        }
        // The old build may still have been writing after that start, so the next one syncs again.
        let (synced, log) = on_disk(&store);
        start(&log, &config(), &Fake::default()).await.unwrap();
        assert!(synced.take().len() > DIRS.len(), "level {level}");
    }
}

/// The record of epoch 2, by the run that started at `start_slot`.
fn record_2(start_slot: u64) -> Vec<u8> {
    let header = RecordHeader::new(start_slot, Some(EpochId(1)));
    encode_record(&one_source_record(2), &header, W).unwrap()
}

/// A run of an older build takes the slot and writes a record after the start has read the log. The
/// start goes round again, and has to sync the bytes although it has synced the names before.
#[tokio::test]
async fn a_run_of_an_older_build_that_starts_meanwhile_is_noticed() {
    let record = record_path(EpochId(2));
    // `there`: a record of this name was there before, and the older build writes it again.
    for there in [false, true] {
        let store = ran_at(CHECKPOINT_LEVEL).await;
        if there {
            put_raw(&store, &record, record_2(0)).await;
        }
        let header = EntryHeader::start(headers(&[1]).last(), None, 1);
        let body = EntryBody::Start(StartBody {
            update_id: None,
            expected_checkpoint: None,
            checkpoint_level: SYNCED_LEVEL - 1,
        });
        let checks = Fake {
            store: Some(Arc::clone(&store)),
            meanwhile: Mutex::new(VecDeque::from([vec![
                (entry_path(2), encode_entry(&header, &body, W).unwrap()),
                (record.clone(), record_2(2)),
            ]])),
            ..Fake::default()
        };
        let (synced, log) = on_disk(&store);
        let s = start(&log, &config(), &checks).await.unwrap();
        assert_eq!((s.generation, s.start_slot), (2, 3), "there {there}");
        let got = synced.take();
        for file in [entry(2), format!("q/{record}")] {
            assert!(got.contains(&file), "there {there}, {file}: {got:?}");
        }
    }
}

/// The files of one checkpoint by the live run that started at slot 0: the source's entry, the epoch's
/// record, the log entry of `slot` with the checkpoint of the epoch of that number, the commit marker
/// and the hint.
fn live_checkpoint(store: &Arc<InMemory>, slot: u64) -> Vec<Written> {
    let epochs: Vec<u64> = (1..=slot).collect();
    let body = EntryBody::Checkpoint(Box::new(manifest(slot, 0)));
    let entry = encode_entry(headers(&epochs).last().unwrap(), &body, W).unwrap();
    let marker = crate::marker::encode_marker(EpochId(slot), W).unwrap();
    let file = |rel: String, bytes| (Arc::clone(store), rel, bytes);
    vec![
        file(format!("sources/0/{slot}"), b"x".to_vec()),
        live_record(store, slot),
        file(entry_path(slot), entry),
        file(format!("commits/{slot}"), marker),
        file(hint_path(slot), Vec::new()),
    ]
}

fn live_record(store: &Arc<InMemory>, epoch: u64) -> Written {
    let header = RecordHeader::new(0, Some(EpochId(epoch - 1)));
    let record = encode_record(&one_source_record(epoch), &header, W).unwrap();
    (Arc::clone(store), record_path(EpochId(epoch)), record)
}

/// A live run of an older build that writes a checkpoint in the time it takes to sync the five files of
/// one: the start syncs them all once, and then, until it has the slot, only what its entry rests on.
#[tokio::test]
async fn a_live_run_of_an_older_build_does_not_hold_the_start_up() {
    let store = ran_at(SYNCED_LEVEL - 1).await;
    let (synced, log) = on_disk(&store);
    for slot in 2..=6 {
        let files = live_checkpoint(&store, slot);
        synced.live.lock().unwrap().push_back(files);
    }
    let s = start(&log, &config(), &Fake::default()).await.unwrap();
    assert_eq!((s.generation, s.start_slot), (1, 3));
    assert_eq!(s.restored.map(|m| m.epoch), Some(EpochId(2)));
    // The rest is not forgotten.
    let got = synced.take();
    for rel in [
        entry_path(2),
        record_path(EpochId(2)),
        "sources/0/2".to_owned(),
        "commits/2".to_owned(),
        hint_path(2),
    ] {
        assert!(got.contains(&format!("q/{rel}")), "{rel}: {got:?}");
    }
}

/// As above, but with so many files that the entry rests on that each sync of a checkpoint's lets the next
/// one come: the start gives up with an error and has written nothing. Once that run has stopped, it
/// gets its slot.
#[tokio::test]
async fn a_live_run_that_outruns_the_syncs_is_an_error_and_not_an_endless_start() {
    // More than it can write before the start gives up.
    const LAST: u64 = 200;
    let store = ran_at(SYNCED_LEVEL - 1).await;
    let (synced, log) = on_disk(&store);
    for slot in 2..=LAST {
        // A checkpoint of two epochs: two records and two source entries.
        let mut files = live_checkpoint(&store, slot);
        for rel in [format!("sources/0/x{slot}"), format!("epochs/x{slot}")] {
            files.insert(0, (Arc::clone(&store), rel, b"x".to_vec()));
        }
        synced.live.lock().unwrap().push_back(files);
    }
    let e = start(&log, &config(), &Fake::default()).await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::ConcurrentStreamLogUpdate);
    assert!(chain(&e).contains("Stop that run"), "{e}");
    let left = synced.live.lock().unwrap().len() as u64;
    assert!(left > 0, "the live run still writes");
    let slots: Vec<u64> = (0..=LAST - left).collect();
    wrote_nothing(&log, &slots, 0).await;

    synced.live.lock().unwrap().clear();
    let s = start(&log, &config(), &Fake::default()).await.unwrap();
    assert_eq!((s.generation, s.start_slot), (1, LAST + 1 - left));
    assert_eq!(s.restored.map(|m| m.epoch), Some(EpochId(LAST - left)));
}

/// A live run whose checkpoint comes in each look, after the start has read the log: the sync before the
/// entry takes all its files, so the next attempt finds none to sync, and its slot is lost as well.
#[tokio::test]
async fn a_live_run_that_takes_each_slot_is_an_error_and_not_an_endless_start() {
    let store = ran_at(SYNCED_LEVEL - 1).await;
    let (_, log) = on_disk(&store);
    let files = |slot| {
        let written = live_checkpoint(&store, slot).into_iter();
        written.map(|(_, rel, bytes)| (rel, bytes)).collect()
    };
    let checks = Fake {
        store: Some(Arc::clone(&store)),
        meanwhile: Mutex::new((2..=100).map(files).collect()),
        ..Fake::default()
    };
    let e = start(&log, &config(), &checks).await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::ConcurrentStreamLogUpdate);
    assert!(chain(&e).contains("Stop that run"), "{e}");
    let left = checks.meanwhile.lock().unwrap().len() as u64;
    assert!(left > 0, "the live run still writes");
    let newest = entry_path(100 - left);
    assert!(chain(&e).contains(&newest), "{newest}: {e}");
    let slots: Vec<u64> = (0..=100 - left).collect();
    wrote_nothing(&log, &slots, 0).await;
}

/// A checkpoint and the record after it that come while the start syncs the files added before: the
/// start does not read the checkpoint's own record nor its sources' entries, and still the run after it
/// rests on them.
#[tokio::test]
async fn files_that_the_start_does_not_read_are_synced_before_its_entry() {
    let store = ran_at(SYNCED_LEVEL - 1).await;
    let (synced, log) = on_disk(&store);
    // Enough files that syncing them leaves the time for the next checkpoint.
    let mut first = live_checkpoint(&store, 2);
    for n in 0..3 {
        first.push((Arc::clone(&store), format!("epochs/x{n}"), b"x".to_vec()));
    }
    let mut second = live_checkpoint(&store, 3);
    second.push(live_record(&store, 4));
    synced.live.lock().unwrap().extend([first, second]);
    *synced.entry.lock().unwrap() = Some((Arc::clone(&store), entry(4)));
    let s = start(&log, &config(), &Fake::default()).await.unwrap();
    assert_eq!((s.generation, s.start_slot), (1, 4));
    assert_eq!(s.restored.map(|m| m.epoch), Some(EpochId(3)));
    let got = synced.take();
    for epoch in [3, 4] {
        let file = format!("q/{}", record_path(EpochId(epoch)));
        let times = got.iter().filter(|f| **f == file).count();
        assert_eq!(times, 1, "{file}: {got:?}");
    }
    for slot in [2, 3] {
        let file = format!("q/sources/0/{slot}");
        assert!(got.contains(&file), "{file}: {got:?}");
    }
    // In time: a file the entry rests on, synced after it, could be lost while the entry stays.
    let mut late = synced.after_entry.lock().unwrap().clone();
    late.sort_unstable();
    let want = ["commits/2", "commits/3"]
        .map(str::to_owned)
        .into_iter()
        .chain([hint_path(2), hint_path(3)]);
    let want: Vec<String> = want.map(|rel| format!("q/{rel}")).collect();
    assert_eq!(late, want);
}

/// A live run that writes an entry between any two listings of the log: the first look has no end of its
/// own, and the start gives up in it.
#[tokio::test]
async fn a_live_run_that_outruns_the_listings_is_an_error_and_not_an_endless_start() {
    let (root, outrun) = crate::checkpoint_root::tests::root_that_grows_when_listed();
    let log = CheckpointLog::new(root.clone(), W);
    root.create("metadata", b"{}".to_vec()).await.unwrap();
    append(&log, 0, &headers(&[])[0], &start_body()).await;
    // It pauses in time: the list settles.
    outrun(5);
    assert_eq!(log.slots(None).await.unwrap(), [0, 1, 2, 3, 4, 5]);
    outrun(usize::MAX);
    let e = start(&log, &config(), &Fake::default()).await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::ConcurrentStreamLogUpdate);
    assert!(chain(&e).contains("Stop that run"), "{e}");
    outrun(0);
    assert!(log.newest_generation().await.unwrap().is_none());
}

/// A run of this build and its checkpoint, then a run of an older one that died before its first: only
/// that run's level says that its files were not synced.
#[tokio::test]
async fn a_run_of_an_older_build_after_a_newer_one_is_noticed() {
    let start_at = |level| {
        EntryBody::Start(StartBody {
            update_id: None,
            expected_checkpoint: None,
            checkpoint_level: level,
        })
    };
    let header = EntryHeader::start(headers(&[1]).last(), None, 1);
    // With its generation record, without it, and with neither that nor a body that reads.
    for (level, recorded, damaged) in [
        (SYNCED_LEVEL, true, false),
        (SYNCED_LEVEL, false, false),
        (SYNCED_LEVEL, false, true),
        (SYNCED_LEVEL - 1, true, false),
        (SYNCED_LEVEL - 1, false, false),
    ] {
        let store = ran_at(CHECKPOINT_LEVEL).await;
        let mut bytes = encode_entry(&header, &start_at(level), W).unwrap();
        if damaged {
            let at = bytes.len() - 2;
            bytes[at] ^= 1;
        }
        put_raw(&store, &entry_path(2), bytes).await;
        if recorded {
            let record = GenerationStart {
                checkpoint_level: level,
                ..gen_start(1)
            };
            let bytes = record.encode(W).unwrap();
            put_raw(&store, &GenerationStart::path(1), bytes).await;
        }
        put_raw(&store, &record_path(EpochId(2)), record_2(2)).await;
        let (synced, log) = on_disk(&store);
        let s = start(&log, &config(), &Fake::default()).await.unwrap();
        assert_eq!(s.generation, 2);
        let record = format!("q/{}", record_path(EpochId(2)));
        assert_eq!(
            synced.take().contains(&record),
            level < SYNCED_LEVEL || damaged,
            "level {level}, recorded {recorded}, damaged {damaged}"
        );
    }
}

#[tokio::test]
async fn a_failed_sync_fails_the_start_and_writes_nothing() {
    for level in [1, CHECKPOINT_LEVEL] {
        let store = ran_at(level).await;
        let (synced, log) = on_disk(&store);
        synced.fails.store(true, Ordering::Relaxed);
        let e = start(&log, &config(), &Fake::default()).await.unwrap_err();
        assert!(chain(&e).contains("injected"), "{e}");
        wrote_nothing(&log, &[0, 1], 0).await;
    }
}

#[tokio::test]
async fn a_file_added_after_the_start_is_synced_once_when_it_is_read() {
    let store = ran_at(CHECKPOINT_LEVEL).await;
    let (synced, log) = on_disk(&store);
    start(&log, &config(), &Fake::default()).await.unwrap();
    synced.take();
    // What the start found, what it wrote and what is not there need no sync.
    assert!(log.has_metadata().await.unwrap());
    assert!(log.restore(1).await.is_ok());
    assert!(log.marker(EpochId(1)).await.is_ok());
    assert_eq!(synced.take(), [""; 0]);

    let marker = crate::marker::encode_marker(EpochId(1), W).unwrap();
    put_raw(&store, "commits/1", marker).await;
    synced.fails.store(true, Ordering::Relaxed);
    assert!(log.marker(EpochId(1)).await.is_err());
    for want in [&["q/commits/1"][..], &[]] {
        assert!(log.marker(EpochId(1)).await.is_ok());
        assert_eq!(synced.take(), want);
    }
}

#[tokio::test]
async fn a_file_that_is_deleted_before_its_sync_is_not_there() {
    let store = ran_at(CHECKPOINT_LEVEL).await;
    let (synced, log) = on_disk(&store);
    start(&log, &config(), &Fake::default()).await.unwrap();
    let marker = crate::marker::encode_marker(EpochId(1), W).unwrap();
    put_raw(&store, "commits/1", marker).await;
    synced.gone.store(true, Ordering::Relaxed);
    assert!(log.marker(EpochId(1)).await.unwrap().is_none());
}

#[tokio::test]
async fn before_a_start_and_on_an_object_store_a_read_syncs_nothing() {
    let store = ran_at(1).await;
    let (synced, log) = on_disk(&store);
    assert!(log.has_metadata().await.unwrap());
    assert_eq!(synced.take(), [""; 0]);
    let root = CheckpointRoot::new(Arc::clone(&store) as _, Path::from("q"));
    let found = root.found().await.unwrap();
    assert!(found.is_empty());
    assert!(!root.sync_all_found(found, true).await.unwrap());
}

/// A power failure left the files of generation 1 without its log entry: the start takes the next number
/// and does not take the run's own for a second one.
#[tokio::test]
async fn a_generation_without_its_log_entry_is_passed_over() {
    for restored in [false, true] {
        let store = ran_at(CHECKPOINT_LEVEL).await;
        let (_, log) = on_disk(&store);
        log.create_start(1, &gen_start(1)).await.unwrap();
        if restored {
            log.create_restore(1, &fresh_restore()).await.unwrap();
        }
        let s = start(&log, &config(), &Fake::default()).await.unwrap();
        assert_eq!((s.generation, s.start_slot), (2, 2), "restored {restored}");
        assert_eq!(s.start_header.max_generation, Some(2));
        assert_eq!(s.restored.map(|m| m.epoch), Some(EpochId(1)));
    }
}
