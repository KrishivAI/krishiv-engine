// SPDX-License-Identifier: Apache-2.0
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, MutexGuard, PoisonError};

use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_common::error::InternalError;
use krishiv_types::stream::SourceId;
use object_store::memory::InMemory;
use object_store::path::Path;

use super::*;
use crate::checkpoint_file::WriterId;
use crate::checkpoint_root::CheckpointRoot;

const DAY: i64 = 86_400_000;

type Failure = Box<dyn std::error::Error>;

/// Files by path, as (size, modification time); a delete or move of a `stuck` one fails.
#[derive(Debug, Default)]
struct Files {
    files: Mutex<BTreeMap<String, (u64, i64)>>,
    stuck: Mutex<BTreeSet<String>>,
    /// Files whose bytes are not all zero, and the byte they repeat.
    fill: Mutex<BTreeMap<String, u8>>,
}

fn locked<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Files {
    fn put(&self, path: &str, size: u64, modified_ms: i64) {
        locked(&self.files).insert(path.to_owned(), (size, modified_ms));
    }

    fn paths(&self) -> Vec<String> {
        locked(&self.files).keys().cloned().collect()
    }

    fn take(&self, path: &str) -> Result<(u64, i64)> {
        let failed = |what: &str| InternalError {
            message: format!("{path}: {what}"),
        };
        if locked(&self.stuck).contains(path) {
            return Err(failed("access denied").into());
        }
        let file = locked(&self.files).remove(path);
        file.ok_or_else(|| failed("not found").into())
    }
}

impl FileStore for Files {
    fn list(&self) -> BoxFuture<'_, Result<Vec<FileEntry>>> {
        ready(Ok(Vec::new())).boxed()
    }

    fn is_dir<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<bool>> {
        ready(Ok(false)).boxed()
    }

    fn read<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Vec<u8>>> {
        let fill = locked(&self.fill).get(path).copied().unwrap_or(0);
        let size = locked(&self.files).get(path).map_or(0, |f| f.0);
        ready(Ok((0..size).map(|_| fill).collect())).boxed()
    }

    fn stat<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<FileEntry>>> {
        let found = locked(&self.files).get(path).copied();
        ready(Ok(found.map(|(size, modified_ms)| FileEntry {
            path: path.to_owned(),
            size,
            modified_ms,
        })))
        .boxed()
    }

    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<()>> {
        ready(self.take(path).map(drop)).boxed()
    }

    fn rename<'a>(&'a self, path: &'a str, to: &'a str) -> BoxFuture<'a, Result<()>> {
        ready(self.take(path).map(|(size, at)| self.put(to, size, at))).boxed()
    }
}

fn root() -> CheckpointRoot {
    CheckpointRoot::new(Arc::new(InMemory::new()), Path::from("cp"))
}

/// Entry `n` holds the one file `/in/<n>`, of `n` bytes, written at time 0.
fn entry(n: u64) -> Vec<FileEntry> {
    vec![FileEntry {
        path: format!("/in/{n}"),
        size: n,
        modified_ms: 0,
    }]
}

fn store(entries: u64) -> Arc<Files> {
    let store = Arc::new(Files::default());
    for file in (0..entries).flat_map(entry) {
        store.put(&file.path, file.size, file.modified_ms);
    }
    store
}

/// A start of the source.
async fn start(root: &CheckpointRoot, store: &Arc<Files>, mode: &str) -> Result<Cleaner, Failure> {
    let (retention, to) = match mode {
        "MOVE" => ("1 day", Some("/old")),
        _ => ("8 days", None),
    };
    let policy = CleanPolicy::parse("/in", Some(mode), Some(retention), to)?.ok_or("no policy")?;
    let log = CleanLog::open(root.clone(), SourceId(0), WriterId::random()).await?;
    Ok(Cleaner::new(policy, Arc::<Files>::clone(store) as _, log))
}

#[tokio::test]
async fn a_file_goes_once_its_retention_has_passed() -> Result<(), Failure> {
    let (root, store) = (root(), store(3));
    let mut cleaner = start(&root, &store, "DELETE").await?;
    cleaner.committed(0, 0, entry).await?;
    cleaner.committed(1, 8 * DAY - 1, entry).await?;
    assert_eq!(store.paths(), ["/in/0", "/in/1", "/in/2"]);
    cleaner.committed(2, 8 * DAY, entry).await?;
    assert_eq!(store.paths(), ["/in/1", "/in/2"]);
    Ok(())
}

#[tokio::test]
async fn a_file_written_again_since_its_batch_stays() -> Result<(), Failure> {
    let (root, store) = (root(), store(4));
    store.put("/in/0", 0, 5);
    store.put("/in/1", 9, 0);
    let mut cleaner = start(&root, &store, "DELETE").await?;
    for n in 0..4 {
        cleaner.committed(n, 0, entry).await?;
    }
    cleaner.committed(4, 8 * DAY, entry).await?;
    assert_eq!(store.paths(), ["/in/0", "/in/1"]);
    Ok(())
}

/// The files went, the record of it did not: the next start does the entry again.
#[tokio::test]
async fn a_crash_before_the_record_repeats_the_entry() -> Result<(), Failure> {
    let (root, store) = (root(), store(2));
    let mut cleaner = start(&root, &store, "DELETE").await?;
    cleaner.committed(0, 0, entry).await?;
    drop(cleaner);
    store.delete("/in/0").await?;

    let mut cleaner = start(&root, &store, "DELETE").await?;
    cleaner.committed(1, 8 * DAY, entry).await?;
    assert_eq!(store.paths(), ["/in/1"]);
    let mut log = CleanLog::open(root, SourceId(0), WriterId::random()).await?;
    assert_eq!(log.due(u64::MAX, 100 * DAY, 0).await?, 1..2);
    Ok(())
}

#[tokio::test]
async fn a_file_that_cannot_be_cleaned_is_tried_at_the_next_start() -> Result<(), Failure> {
    let (root, store) = (root(), store(4));
    locked(&store.stuck).insert("/in/1".to_owned());
    let mut cleaner = start(&root, &store, "DELETE").await?;
    for n in 0..3 {
        cleaner.committed(n, 0, entry).await?;
    }
    cleaner.committed(3, 8 * DAY, entry).await?;
    assert_eq!(store.paths(), ["/in/1", "/in/3"]);

    locked(&store.stuck).clear();
    let mut cleaner = start(&root, &store, "DELETE").await?;
    cleaner.committed(4, 8 * DAY, entry).await?;
    assert_eq!(store.paths(), ["/in/3"]);
    Ok(())
}

#[tokio::test]
async fn a_move_never_replaces_another_file() -> Result<(), Failure> {
    let (root, store) = (root(), store(4));
    // Entry 1: another file. Entry 2: the copy of a move that was cut short.
    store.put("/old/1", 7, 0);
    store.put("/old/2", 2, 0);
    // Entry 3: another file that happens to have the same size.
    store.put("/old/3", 3, 0);
    locked(&store.fill).insert("/old/3".to_owned(), 1);
    let mut cleaner = start(&root, &store, "MOVE").await?;
    for n in 0..4 {
        cleaner.committed(n, 0, entry).await?;
    }
    cleaner.committed(4, DAY, entry).await?;
    assert_eq!(
        store.paths(),
        ["/in/1", "/in/3", "/old/0", "/old/1", "/old/2", "/old/3"]
    );
    assert_eq!(locked(&store.files).get("/old/1"), Some(&(7, 0)));
    Ok(())
}
