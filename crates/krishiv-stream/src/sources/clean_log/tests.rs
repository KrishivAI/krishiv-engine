// SPDX-License-Identifier: Apache-2.0
use std::sync::Arc;

use object_store::memory::InMemory;
use object_store::path::Path;

use super::*;

const DAY: i64 = 86_400_000;

fn root() -> CheckpointRoot {
    CheckpointRoot::new(Arc::new(InMemory::new()), Path::from("cp"))
}

async fn open(root: &CheckpointRoot) -> Result<CleanLog> {
    CleanLog::open(root.clone(), SourceId(0), WriterId::random()).await
}

#[tokio::test]
async fn an_entry_is_due_once_its_retention_has_passed_since_the_commit() -> Result<()> {
    let mut log = open(&root()).await?;
    assert_eq!(log.due(u64::MAX, 0, 0).await?, 0..0);
    log.committed(0, DAY).await?;
    log.committed(1, 3 * DAY).await?;
    assert_eq!(log.due(u64::MAX, 8 * DAY - 1, 7 * DAY).await?, 0..0);
    assert_eq!(log.due(u64::MAX, 8 * DAY, 7 * DAY).await?, 0..1);
    assert_eq!(log.due(u64::MAX, 10 * DAY, 7 * DAY).await?, 0..2);
    // A clock that went back never makes an entry due.
    assert_eq!(log.due(u64::MAX, 0, 7 * DAY).await?, 0..0);
    Ok(())
}

#[tokio::test]
async fn a_restart_keeps_the_commit_times_and_what_is_left_to_clean() -> Result<()> {
    let root = root();
    let mut log = open(&root).await?;
    for n in 0..4u32 {
        log.committed(n.into(), i64::from(n) * DAY).await?;
    }
    log.cleaned_through(1).await?;

    let mut log = open(&root).await?;
    assert_eq!(log.due(u64::MAX, 100 * DAY, 7 * DAY).await?, 2..4);
    // The restart repeats the last commit call: the first time stays.
    log.committed(3, 50 * DAY).await?;
    log.committed(1, 50 * DAY).await?;
    assert_eq!(log.due(u64::MAX, 10 * DAY, 7 * DAY).await?, 2..4);
    log.cleaned_through(3).await?;
    log.cleaned_through(2).await?;
    assert_eq!(open(&root).await?.due(u64::MAX, 100 * DAY, 0).await?, 4..4);
    Ok(())
}

/// Entries 0 to 2 have no time of their own: committed with `cleanSource` off, or lost to a crash.
#[tokio::test]
async fn an_entry_without_a_time_takes_the_next_later_one() -> Result<()> {
    let root = root();
    let mut log = open(&root).await?;
    assert_eq!(log.due(u64::MAX, 100 * DAY, 0).await?, 0..0);
    log.committed(3, 5 * DAY).await?;
    assert_eq!(log.due(u64::MAX, 12 * DAY - 1, 7 * DAY).await?, 0..0);
    assert_eq!(
        open(&root).await?.due(u64::MAX, 12 * DAY, 7 * DAY).await?,
        0..4
    );
    Ok(())
}

#[tokio::test]
async fn a_second_writer_is_refused() -> Result<()> {
    let root = root();
    let (mut a, mut b) = (open(&root).await?, open(&root).await?);
    a.committed(0, 1).await?;
    for refused in [b.committed(0, 1).await, {
        a.cleaned_through(0).await?;
        b.cleaned_through(0).await
    }] {
        let class = refused.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(class.contains("CONCURRENT_STREAM_LOG_UPDATE"), "{class}");
    }
    Ok(())
}

#[tokio::test]
async fn a_damaged_commit_time_is_an_error_and_other_names_are_ignored() -> Result<()> {
    let root = root();
    root.create("sources/0/0", b"entry".to_vec()).await?;
    root.create("sources/0/07.cleaned", b"x".to_vec()).await?;
    root.create("sources/0/0.committed", b"torn".to_vec())
        .await?;
    let mut log = open(&root).await?;
    let e = log.due(u64::MAX, DAY, 0).await.err().map(|e| e.to_string());
    assert!(e.is_some_and(|e| e.contains("sources/0/0.committed")));
    Ok(())
}

/// The record says which files are done with, so its name alone is not trusted.
#[tokio::test]
async fn a_damaged_cleaned_record_fails_the_open() -> Result<()> {
    let root = root();
    root.create("sources/0/3.cleaned", b"torn".to_vec()).await?;
    let e = open(&root).await.err().map(|e| e.to_string());
    assert!(e.is_some_and(|e| e.contains("sources/0/3.cleaned")));
    Ok(())
}

/// After a start from an earlier checkpoint the later entries have old times and are read again.
#[tokio::test]
async fn an_entry_above_the_newest_committed_one_is_not_due() -> Result<()> {
    let root = root();
    let mut log = open(&root).await?;
    for n in 0..4 {
        log.committed(n, 0).await?;
    }
    let mut log = open(&root).await?;
    assert_eq!(log.due(1, 100 * DAY, 7 * DAY).await?, 0..2);
    assert_eq!(log.due(3, 100 * DAY, 7 * DAY).await?, 0..4);
    Ok(())
}
