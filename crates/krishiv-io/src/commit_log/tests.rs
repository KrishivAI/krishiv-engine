// SPDX-License-Identifier: Apache-2.0
//! The commit log over an in-memory store.

use std::sync::Arc;

use krishiv_common::error::ErrorClass;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};

use super::*;
use crate::io::{IoConfig, IoScheduler};

struct Setup {
    io: IoContext,
    store: StoreId,
    inner: Arc<InMemory>,
}

fn setup() -> Setup {
    let inner = Arc::new(InMemory::new());
    let sched = IoScheduler::new(IoConfig::default());
    let store = StoreId::new("memory://log");
    sched.register_store(store.clone(), Arc::clone(&inner) as Arc<dyn ObjectStore>);
    Setup {
        io: sched.context(),
        store,
        inner,
    }
}

fn log(s: &Setup) -> CommitLog<'_> {
    CommitLog::new(
        &s.io,
        s.store.clone(),
        Path::from("t"),
        "memory://log/t".to_owned(),
    )
}

fn file(name: &str) -> AddedFile {
    AddedFile {
        path: name.to_owned(),
        size: 10,
        rows: 2,
        partition: vec![
            ("year".to_owned(), Some("2020".to_owned())),
            ("r".to_owned(), None),
        ],
    }
}

fn entry(write: &str, mode: CommitMode, add: &[&str], remove: &[&str]) -> LogEntry {
    LogEntry {
        query_id: "q".to_owned(),
        write_id: write.to_owned(),
        job_uuid: "job".to_owned(),
        mode,
        add: add.iter().map(|n| file(n)).collect(),
        remove: remove.iter().map(|r| (*r).to_owned()).collect(),
        idempotency_key: None,
    }
}

fn names(s: &Snapshot) -> Vec<&str> {
    s.files.keys().map(String::as_str).collect()
}

#[tokio::test]
async fn an_empty_directory_has_no_log() {
    let s = setup();
    assert!(!log(&s).exists().await.unwrap());
    assert_eq!(log(&s).snapshot().await.unwrap(), Snapshot::default());
}

#[tokio::test]
async fn commits_replay_in_order_with_removals() {
    let s = setup();
    let l = log(&s);
    assert_eq!(
        l.commit(None, &entry("a", CommitMode::Append, &["f1", "f2"], &[]))
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        l.commit(
            Some(0),
            &entry("b", CommitMode::Overwrite, &["f3"], &["f1", "f2"])
        )
        .await
        .unwrap(),
        1
    );
    assert!(l.exists().await.unwrap());
    let snap = l.snapshot().await.unwrap();
    assert_eq!(snap.version, Some(1));
    assert_eq!(names(&snap), ["f3"]);
    assert_eq!(snap.files["f3"], file("f3"));
}

#[tokio::test]
async fn an_append_that_loses_the_race_takes_the_next_version() {
    let s = setup();
    let l = log(&s);
    l.commit(None, &entry("a", CommitMode::Append, &["f1"], &[]))
        .await
        .unwrap();
    // Both writers read version 0.
    let v1 = l
        .commit(Some(0), &entry("b", CommitMode::Append, &["f2"], &[]))
        .await
        .unwrap();
    let v2 = l
        .commit(Some(0), &entry("c", CommitMode::Append, &["f3"], &[]))
        .await
        .unwrap();
    assert_eq!((v1, v2), (1, 2));
    assert_eq!(names(&l.snapshot().await.unwrap()), ["f1", "f2", "f3"]);
}

/// An append overtaken by more commits than `MAX_RACES` still lands, on the version after the
/// newest, and `snapshot_if_exists` agrees with `exists` + `snapshot`.
#[tokio::test]
async fn an_append_overtaken_by_many_commits_takes_the_newest_version() {
    let s = setup();
    let l = log(&s);
    assert!(l.snapshot_if_exists().await.unwrap().is_none());
    let first = l
        .commit(None, &entry("a", CommitMode::Append, &["f0"], &[]))
        .await
        .unwrap();
    assert_eq!(first, 0);
    let mut last = 0;
    for i in 1..=40u64 {
        let name = format!("g{i}");
        last = l
            .commit(Some(last), &entry("w", CommitMode::Append, &[&name], &[]))
            .await
            .unwrap();
    }
    assert_eq!(last, 40);
    // Read at version 0, written after 40 other commits.
    let v = l
        .commit(Some(0), &entry("late", CommitMode::Append, &["late"], &[]))
        .await
        .unwrap();
    assert_eq!(v, 41);
    let snap = l.snapshot_if_exists().await.unwrap().unwrap();
    assert_eq!(snap.version, Some(41));
    assert_eq!(snap.files.len(), 42);
    assert_eq!(snap.files, l.snapshot().await.unwrap().files);
}

#[tokio::test]
async fn an_overwrite_conflicts_with_a_later_commit() {
    let s = setup();
    let l = log(&s);
    l.commit(None, &entry("a", CommitMode::Append, &["f1"], &[]))
        .await
        .unwrap();
    l.commit(Some(0), &entry("b", CommitMode::Append, &["f2"], &[]))
        .await
        .unwrap();
    let e = l
        .commit(
            Some(0),
            &entry("c", CommitMode::Overwrite, &["f3"], &["f1"]),
        )
        .await
        .unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivConcurrentCommit);
    assert_eq!(names(&l.snapshot().await.unwrap()), ["f1", "f2"]);
}

#[tokio::test]
async fn a_snapshot_at_a_version_is_that_version_not_the_newest() {
    let s = setup();
    let l = log(&s);
    l.commit(None, &entry("a", CommitMode::Append, &["f1", "f2"], &[]))
        .await
        .unwrap();
    l.commit(
        Some(0),
        &entry("b", CommitMode::Overwrite, &["f3"], &["f1", "f2"]),
    )
    .await
    .unwrap();
    l.commit(Some(1), &entry("c", CommitMode::Append, &["f4"], &[]))
        .await
        .unwrap();
    let at0 = l.snapshot_at(0).await.unwrap();
    assert_eq!((at0.version, names(&at0)), (Some(0), vec!["f1", "f2"]));
    let at1 = l.snapshot_at(1).await.unwrap();
    assert_eq!((at1.version, names(&at1)), (Some(1), vec!["f3"]));
    // The newest is the path read.
    assert_eq!(l.snapshot_at(2).await.unwrap(), l.snapshot().await.unwrap());
    assert_eq!(names(&l.snapshot().await.unwrap()), ["f3", "f4"]);
}

#[tokio::test]
async fn a_snapshot_at_a_version_the_log_does_not_reach_is_corruption_not_the_newest() {
    let s = setup();
    let l = log(&s);
    // No log at all.
    let e = l.snapshot_at(0).await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCommitLogCorrupt);
    l.commit(None, &entry("a", CommitMode::Append, &["f1"], &[]))
        .await
        .unwrap();
    assert!(l.snapshot_at(0).await.is_ok());
    // A catalog entry that pins a version the log never wrote must not silently read an older one.
    let e = l.snapshot_at(1).await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCommitLogCorrupt);
    assert!(e.to_string().contains("version 1 does not exist"), "{e}");
    assert_eq!(
        l.snapshot_at(u64::MAX).await.unwrap_err().error_class(),
        ErrorClass::KrishivCommitLogCorrupt
    );
}

#[tokio::test]
async fn a_snapshot_at_a_version_after_a_checkpoint_uses_it_and_one_before_replays_the_entries() {
    let s = setup();
    let l = log(&s);
    let mut base = None;
    for i in 0..(CHECKPOINT_EVERY + 5) {
        let v = l
            .commit(
                base,
                &entry(
                    &format!("w{i}"),
                    CommitMode::Append,
                    &[&format!("f{i:03}")],
                    &[],
                ),
            )
            .await
            .unwrap();
        base = Some(v);
    }
    let before = CHECKPOINT_EVERY - 3;
    let after = CHECKPOINT_EVERY + 2;
    let at_before = l.snapshot_at(before).await.unwrap();
    assert_eq!(at_before.files.len(), usize::try_from(before + 1).unwrap());
    let at_after = l.snapshot_at(after).await.unwrap();
    assert_eq!(at_after.files.len(), usize::try_from(after + 1).unwrap());
    // With the entries the checkpoint covers gone, a version after it still reads, and one before it is corrupt.
    for v in 0..CHECKPOINT_EVERY {
        s.inner
            .delete(&Path::from(format!("t/_krishiv_log/{v:020}.json")))
            .await
            .unwrap();
    }
    assert_eq!(l.snapshot_at(after).await.unwrap(), at_after);
    assert_eq!(
        l.snapshot_at(before).await.unwrap_err().error_class(),
        ErrorClass::KrishivCommitLogCorrupt
    );
}

/// A version between two checkpoints is read from the older one, not reported corrupt because the newest is past it.
#[tokio::test]
async fn a_snapshot_at_a_version_between_two_checkpoints_starts_from_the_older_one() {
    let s = setup();
    let l = log(&s);
    let mut base = None;
    for i in 0..(2 * CHECKPOINT_EVERY + 3) {
        let v = l
            .commit(
                base,
                &entry(
                    &format!("w{i}"),
                    CommitMode::Append,
                    &[&format!("f{i:03}")],
                    &[],
                ),
            )
            .await
            .unwrap();
        base = Some(v);
    }
    let between = CHECKPOINT_EVERY + 4;
    let expected = l.snapshot_at(between).await.unwrap();
    // The entries the older checkpoint covers are pruned, as a retention job would.
    for v in 0..CHECKPOINT_EVERY {
        s.inner
            .delete(&Path::from(format!("t/_krishiv_log/{v:020}.json")))
            .await
            .unwrap();
    }
    assert_eq!(l.snapshot_at(between).await.unwrap(), expected);
}

#[tokio::test]
async fn a_checkpoint_bounds_replay_and_equals_the_full_replay() {
    let s = setup();
    let l = log(&s);
    let mut base = None;
    for i in 0..(CHECKPOINT_EVERY + 5) {
        let v = l
            .commit(
                base,
                &entry(
                    &format!("w{i}"),
                    CommitMode::Append,
                    &[&format!("f{i:03}")],
                    &[],
                ),
            )
            .await
            .unwrap();
        base = Some(v);
    }
    assert!(
        s.inner
            .head(&Path::from(format!(
                "t/_krishiv_log/{:020}.checkpoint.json",
                CHECKPOINT_EVERY - 1
            )))
            .await
            .is_ok()
    );
    let with_checkpoint = l.snapshot().await.unwrap();
    assert_eq!(
        with_checkpoint.files.len(),
        usize::try_from(CHECKPOINT_EVERY + 5).unwrap()
    );
    // Dropping the entries the checkpoint covers does not change the result.
    for v in 0..CHECKPOINT_EVERY {
        s.inner
            .delete(&Path::from(format!("t/_krishiv_log/{v:020}.json")))
            .await
            .unwrap();
    }
    assert_eq!(l.snapshot().await.unwrap(), with_checkpoint);
}

#[tokio::test]
async fn a_checkpoint_of_a_newer_format_is_refused() {
    let s = setup();
    let l = log(&s);
    let mut base = None;
    for i in 0..CHECKPOINT_EVERY {
        base = Some(
            l.commit(
                base,
                &entry(
                    &format!("w{i}"),
                    CommitMode::Append,
                    &[&format!("f{i:03}")],
                    &[],
                ),
            )
            .await
            .unwrap(),
        );
    }
    let at = Path::from(format!(
        "t/_krishiv_log/{:020}.checkpoint.json",
        CHECKPOINT_EVERY - 1
    ));
    let body = s.inner.get(&at).await.unwrap().bytes().await.unwrap();
    let mut v: serde_json::Value = serde_json::from_slice(&body).unwrap();
    v["format"] = serde_json::json!(FORMAT + 1);
    s.inner
        .put(&at, serde_json::to_vec(&v).unwrap().into())
        .await
        .unwrap();
    let e = l.snapshot().await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCommitLogCorrupt);
    assert!(e.to_string().contains("newer"), "{e}");
}

#[tokio::test]
async fn a_gap_is_corruption() {
    let s = setup();
    let l = log(&s);
    l.commit(None, &entry("a", CommitMode::Append, &["f1"], &[]))
        .await
        .unwrap();
    l.commit(Some(0), &entry("b", CommitMode::Append, &["f2"], &[]))
        .await
        .unwrap();
    s.inner
        .delete(&Path::from(format!("t/_krishiv_log/{:020}.json", 0)))
        .await
        .unwrap();
    let e = l.snapshot().await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCommitLogCorrupt);
}

#[tokio::test]
async fn an_entry_from_a_newer_format_is_refused() {
    let s = setup();
    s.inner
        .put(
            &Path::from("t/_krishiv_log/00000000000000000000.json"),
            br#"{"format":2}"#.to_vec().into(),
        )
        .await
        .unwrap();
    let e = log(&s).snapshot().await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCommitLogCorrupt);
}

#[test]
fn entries_round_trip() {
    let e = entry("w", CommitMode::Overwrite, &["a/b.parquet"], &["old"]);
    assert_eq!(decode_entry(&encode_entry(&e)).unwrap(), e);
}

#[tokio::test]
async fn the_probe_passes_on_a_store_with_put_if_absent_and_leaves_no_log() {
    let s = setup();
    let l = log(&s);
    assert!(l.supports_put_if_absent("p1").await.unwrap());
    assert!(!l.exists().await.unwrap());
    assert_eq!(l.snapshot().await.unwrap(), Snapshot::default());
}

#[tokio::test(start_paused = true)]
async fn a_commit_whose_response_was_lost_is_recognised_by_its_bytes() {
    use crate::io::FaultStore;
    let inner = Arc::new(InMemory::new());
    let fault = FaultStore::new(Arc::clone(&inner) as Arc<dyn ObjectStore>);
    let sched = IoScheduler::new(IoConfig::default());
    let store = StoreId::new("memory://lost");
    sched.register_store(store.clone(), Arc::clone(&fault) as Arc<dyn ObjectStore>);
    let io = sched.context();
    let l = CommitLog::new(&io, store, Path::from("t"), "memory://lost/t".to_owned());
    let e = entry("w", CommitMode::Append, &["f1"], &[]);
    // The first attempt landed but its answer was lost (the next put fails
    // transiently, as the retry's first try would): the object is ours.
    inner
        .put(
            &Path::from("t/_krishiv_log/00000000000000000000.json"),
            encode_entry(&e).into(),
        )
        .await
        .unwrap();
    fault.fail_next_puts(1);
    assert_eq!(l.commit(None, &e).await.unwrap(), 0);
    // Another writer's entry at the version is a lost race, not ours.
    let other = entry("other", CommitMode::Append, &["f2"], &[]);
    fault.fail_next_puts(1);
    assert_eq!(l.commit(None, &other).await.unwrap(), 1);
    assert_eq!(names(&l.snapshot().await.unwrap()), ["f1", "f2"]);
}

#[tokio::test(start_paused = true)]
async fn a_lost_answer_on_the_last_attempt_is_still_a_success() {
    use crate::io::FaultStore;
    let inner = Arc::new(InMemory::new());
    let fault = FaultStore::new(Arc::clone(&inner) as Arc<dyn ObjectStore>);
    let sched = IoScheduler::new(IoConfig {
        max_retries: 0,
        ..IoConfig::default()
    });
    let store = StoreId::new("memory://last");
    sched.register_store(store.clone(), Arc::clone(&fault) as Arc<dyn ObjectStore>);
    let io = sched.context();
    let l = CommitLog::new(&io, store, Path::from("t"), "memory://last/t".to_owned());
    let e = entry("w", CommitMode::Append, &["f1"], &[]);
    // The entry landed, its answer was lost, and no retry is allowed: the read-back finds our bytes.
    inner
        .put(
            &Path::from("t/_krishiv_log/00000000000000000000.json"),
            encode_entry(&e).into(),
        )
        .await
        .unwrap();
    fault.fail_next_puts(1);
    assert_eq!(l.commit(None, &e).await.unwrap(), 0);
}

#[tokio::test]
async fn initialization_creates_version_zero_only() {
    let s = setup();
    let l = log(&s);
    assert!(
        l.initialize(&entry("a", CommitMode::Append, &["f1"], &[]))
            .await
            .unwrap()
    );
    // The loser neither retries on version 1 nor adds its listing.
    assert!(
        !l.initialize(&entry("b", CommitMode::Append, &["f2"], &[]))
            .await
            .unwrap()
    );
    let snap = l.snapshot().await.unwrap();
    assert_eq!(snap.version, Some(0));
    assert_eq!(names(&snap), ["f1"]);
}

/// A log that crosses `CHECKPOINT_EVERY` replays from the checkpoint: `snapshot_if_exists` and the
/// full replay agree, the version is the newest, and a checkpoint-only listing still reads.
#[tokio::test]
async fn snapshot_if_exists_replays_from_a_checkpoint() {
    let s = setup();
    let l = log(&s);
    let mut base = None;
    for i in 0..70u64 {
        let name = format!("f{i}");
        base = Some(
            l.commit(base, &entry("w", CommitMode::Append, &[&name], &[]))
                .await
                .unwrap(),
        );
    }
    // Exactly the 70 files committed, `f0` through `f69` (keys sort as text).
    let expected: std::collections::BTreeSet<String> =
        (0..70u64).map(|i| format!("f{i}")).collect();
    let keys = |snap: &Snapshot| {
        snap.files
            .keys()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>()
    };
    let snap = l.snapshot_if_exists().await.unwrap().unwrap();
    assert_eq!(snap.version, Some(69));
    assert_eq!(keys(&snap), expected);
    assert_eq!(snap.files, l.snapshot().await.unwrap().files);
    // Only the checkpoint (version 63) and the entries after it remain: drop the earlier entries.
    for v in 0..=63u64 {
        s.inner.delete(&l.entry_path(v)).await.unwrap();
    }
    let snap = l.snapshot_if_exists().await.unwrap().unwrap();
    assert_eq!(snap.version, Some(69));
    assert_eq!(keys(&snap), expected);
    assert_eq!(keys(&l.snapshot().await.unwrap()), expected);
}

mod keyed;
mod prune;
