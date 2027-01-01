// SPDX-License-Identifier: Apache-2.0
//! On a disk whose files can be in place and still be lost: a start syncs what it found before it
//! writes, and a run syncs what another process added since.

use std::sync::atomic::Ordering;

use super::operator::{entry, on_disk};
use super::*;
use crate::checkpoint_level::SYNCED_LEVEL;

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
        let (files, dirs) = got.split_at(got.len() - DIRS.len());
        assert_eq!(dirs, DIRS, "level {level}: the names after the bytes");
        for file in [&entry(0), &entry(1), "q/metadata", "q/generations/0"] {
            assert!(files.iter().any(|f| f == file), "{file}: {files:?}");
        }
        // The old build may still have been writing after that start, so the next one syncs again.
        let (synced, log) = on_disk(&store);
        start(&log, &config(), &Fake::default()).await.unwrap();
        assert!(synced.take().len() > DIRS.len(), "level {level}");
    }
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
        put_record(&store, 2, Some(1)).await;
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
async fn before_a_start_and_on_an_object_store_a_read_syncs_nothing() {
    let store = ran_at(1).await;
    let (synced, log) = on_disk(&store);
    assert!(log.has_metadata().await.unwrap());
    assert_eq!(synced.take(), [""; 0]);
    let root = CheckpointRoot::new(Arc::clone(&store) as _, Path::from("q"));
    assert!(!root.sync_all_found(true).await.unwrap());
}
