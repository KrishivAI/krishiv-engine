// SPDX-License-Identifier: Apache-2.0
//! Commits against an in-memory store. A hook runs just before a chosen create, as another writer would.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, PoisonError};

use krishiv_common::error::InternalError;
use krishiv_types::stream::{EpochId, QueryId, SinkId};

use super::*;

const BASE: &str = "file:///t";
const QUERY: QueryId = QueryId(7);

type Hook = Box<dyn FnOnce(&MemStore) + Send>;

#[derive(Default)]
struct MemStore {
    files: Mutex<BTreeMap<String, (Bytes, i64)>>,
    data: Mutex<BTreeSet<String>>,
    /// Runs before the create of this name.
    hooks: Mutex<BTreeMap<String, Hook>>,
    /// Creates that store the file and then fail.
    unanswered: Mutex<BTreeSet<String>>,
    no_create: bool,
    no_delete: bool,
}

impl fmt::Debug for MemStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("MemStore")
    }
}

fn failure(message: &str) -> KrishivError {
    KrishivError::from(InternalError {
        message: message.into(),
    })
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl MemStore {
    fn put(&self, name: &str, entries: &[LogEntry]) {
        let bytes = Bytes::from(serialize(entries).unwrap());
        lock(&self.files).insert(name.to_owned(), (bytes, 0));
    }

    fn remove(&self, name: &str) {
        lock(&self.files).remove(name);
    }

    fn before(&self, name: &str, hook: impl FnOnce(&MemStore) + Send + 'static) {
        lock(&self.hooks).insert(name.to_owned(), Box::new(hook));
    }

    /// The log files, without the config file.
    fn names(&self) -> Vec<String> {
        let files = lock(&self.files);
        files
            .keys()
            .filter(|n| *n != CONFIG_FILE)
            .cloned()
            .collect()
    }

    fn entries(&self, name: &str) -> Vec<LogEntry> {
        parse(&lock(&self.files)[name].0).unwrap()
    }

    /// The data files a reader of the log sees, in log order.
    fn visible(&self) -> Vec<String> {
        let names = self.names();
        let listing = LogListing::new(names.iter().map(String::as_str), 3).unwrap();
        let files = listing.state_files().unwrap();
        files
            .iter()
            .flat_map(|n| self.entries(n))
            .filter(|e| !e.is_dir)
            .map(|e| e.path)
            .collect()
    }
}

impl FileLogStore for MemStore {
    fn list(&self) -> BoxFuture<'_, Result<Vec<LogFile>>> {
        Box::pin(async {
            let files = lock(&self.files);
            let file = |(name, (_, time)): (&String, &(Bytes, i64))| LogFile {
                name: name.clone(),
                modified_ms: *time,
            };
            Ok(files.iter().map(file).collect())
        })
    }

    fn read<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Option<Bytes>>> {
        Box::pin(async move { Ok(lock(&self.files).get(name).map(|f| f.0.clone())) })
    }

    fn create<'a>(&'a self, name: &'a str, bytes: Bytes) -> BoxFuture<'a, Result<Create>> {
        Box::pin(async move {
            if self.no_create {
                return Ok(Create::Unsupported);
            }
            let hook = lock(&self.hooks).remove(name);
            if let Some(hook) = hook {
                hook(self);
            }
            let mut files = lock(&self.files);
            if files.contains_key(name) {
                return Ok(Create::Exists);
            }
            files.insert(name.to_owned(), (bytes, 0));
            if lock(&self.unanswered).remove(name) {
                return Err(failure("no answer"));
            }
            Ok(Create::Created)
        })
    }

    fn delete<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if self.no_delete {
                return Err(failure("no delete"));
            }
            self.remove(name);
            Ok(())
        })
    }

    fn data_file_exists<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move { Ok(lock(&self.data).contains(path)) })
    }
}

fn writer(generation: u32) -> MarkWriter {
    MarkWriter {
        cluster_id: None,
        incarnation: 0,
        generation,
    }
}

fn sink(name: &str) -> SinkId {
    SinkId::parse(name).unwrap()
}

fn file(name: &str) -> LogEntry {
    LogEntry::add(format!("{BASE}/{name}"), 10, 0)
}

fn paths(names: &[&str]) -> Vec<String> {
    names.iter().map(|n| format!("{BASE}/{n}")).collect()
}

/// A mark that another query's commit left.
fn other(commit: u64) -> LogEntry {
    let mark = CommitMark {
        query: QueryId(8),
        sink: sink("0"),
        commit,
        writer: writer(1),
    };
    mark.to_entry(BASE, 0).unwrap()
}

fn options() -> FileCommitOptions {
    FileCommitOptions {
        compact_interval: 3,
        ..FileCommitOptions::default()
    }
}

fn committer(store: &Arc<MemStore>, generation: u32, options: FileCommitOptions) -> FileCommitter {
    let ancestors = (1..generation).map(writer).collect();
    let store = Arc::clone(store) as Arc<dyn FileLogStore>;
    FileCommitter::new(
        store,
        BASE.to_owned(),
        writer(generation),
        ancestors,
        options,
    )
}

fn fresh(c: u64, through: Option<u64>) -> StreamCommit {
    StreamCommit {
        query_id: QUERY,
        sink_id: sink("0"),
        c: EpochId(c),
        committed_through: through.map(EpochId),
        recovered: false,
        recovered_set_has_files: false,
    }
}

fn recovered(c: u64, through: Option<u64>) -> StreamCommit {
    StreamCommit {
        recovered: true,
        recovered_set_has_files: true,
        ..fresh(c, through)
    }
}

async fn ok(c: &FileCommitter, key: &StreamCommit, files: &[LogEntry]) -> StreamCommitOutcome {
    let done = c.commit(key, files, 0).await.unwrap();
    assert!(done.cleanup_error.is_none());
    done.outcome
}

use StreamCommitOutcome::{Committed, NoOp, SkippedEmpty};

#[tokio::test]
async fn commits_and_compacts() {
    let store = Arc::new(MemStore::default());
    let c = committer(&store, 1, options());
    for i in 0..4_u64 {
        let through = i.checked_sub(1);
        let files = [file(&format!("f{i}"))];
        assert_eq!(ok(&c, &fresh(i, through), &files).await, Committed);
    }
    assert_eq!(store.names(), ["0", "1", "2.compact", "3"]);
    assert_eq!(store.visible(), paths(&["f0", "f1", "f2", "f3"]));
    // The compaction keeps only the newest mark.
    let mark = CommitMark {
        query: QUERY,
        sink: sink("0"),
        commit: 2,
        writer: writer(1),
    };
    let mark = mark.to_entry(BASE, 0).unwrap();
    assert_eq!(
        store.entries("2.compact"),
        [file("f0"), file("f1"), file("f2"), mark]
    );
}

#[tokio::test]
async fn a_group_lands_once() {
    let store = Arc::new(MemStore::default());
    let c = committer(&store, 1, options());
    assert_eq!(ok(&c, &fresh(4, None), &[file("a")]).await, Committed);
    assert_eq!(ok(&c, &fresh(4, None), &[file("a")]).await, NoOp);
    assert_eq!(ok(&c, &fresh(3, None), &[file("b")]).await, NoOp);
    assert_eq!(store.names(), ["0"]);
}

#[tokio::test]
async fn an_unanswered_create_is_found_again() {
    let store = Arc::new(MemStore::default());
    lock(&store.unanswered).insert("0".to_owned());
    let c = committer(&store, 1, options());
    let key = fresh(0, None);
    let failed = c.commit(&key, &[file("a")], 0).await;
    assert!(matches!(failed, Err(FileCommitError::Store(_))));
    // The next run sees the mark of the one before.
    let next = committer(&store, 2, options());
    assert_eq!(ok(&next, &recovered(0, None), &[file("a")]).await, NoOp);
    assert_eq!(store.visible(), paths(&["a"]));
}

#[tokio::test]
async fn an_empty_group_writes_nothing() {
    let store = Arc::new(MemStore::default());
    let c = committer(&store, 1, options());
    assert_eq!(ok(&c, &fresh(0, None), &[]).await, SkippedEmpty);
    assert!(store.names().is_empty());
}

#[tokio::test]
async fn a_lost_race_takes_the_next_id() {
    let store = Arc::new(MemStore::default());
    store.before("0", |s| s.put("0", &[file("x"), other(0)]));
    store.before("1", |s| s.put("1", &[file("y"), other(1)]));
    let c = committer(&store, 1, options());
    // The third attempt is the compaction, and carries what the other query committed.
    assert_eq!(ok(&c, &fresh(0, None), &[file("a")]).await, Committed);
    assert_eq!(store.names(), ["0", "1", "2.compact"]);
    assert_eq!(store.visible(), paths(&["x", "y", "a"]));
    assert!(store.entries("2.compact").contains(&other(1)));
}

#[tokio::test]
async fn a_lost_race_for_a_compaction() {
    let store = Arc::new(MemStore::default());
    store.put("0", &[file("x"), other(0)]);
    store.put("1", &[file("y"), other(1)]);
    store.before("2.compact", |s| {
        s.put("2.compact", &[file("x"), file("y"), file("z"), other(2)]);
    });
    let c = committer(&store, 1, options());
    assert_eq!(ok(&c, &fresh(0, None), &[file("a")]).await, Committed);
    assert_eq!(store.names(), ["0", "1", "2.compact", "3"]);
    assert_eq!(store.visible(), paths(&["x", "y", "z", "a"]));
}

#[tokio::test]
async fn a_writer_that_slept_commits_again() {
    let store = Arc::new(MemStore::default());
    // Before this writer's create of 0 arrives, others commit 0 to 3 and delete the files before the compaction.
    store.before("0", |s| {
        s.put("2.compact", &[file("x"), other(2)]);
        s.put("3", &[file("y"), other(3)]);
    });
    let c = committer(&store, 1, options());
    assert_eq!(ok(&c, &fresh(0, None), &[file("a")]).await, Committed);
    assert_eq!(store.names(), ["2.compact", "3", "4"]);
    assert_eq!(store.visible(), paths(&["x", "y", "a"]));
}

#[tokio::test]
async fn a_compaction_that_took_the_commit_in_is_enough() {
    let store = Arc::new(MemStore::default());
    let c = committer(&store, 1, options());
    assert_eq!(ok(&c, &fresh(0, None), &[file("a")]).await, Committed);
    let mut all = store.entries("0");
    all.push(other(2));
    store.put("2.compact", &all);
    let names = store.names();
    let listing = LogListing::new(names.iter().map(String::as_str), 3).unwrap();
    assert!(c.landed(&listing, 0, &fresh(0, None)).await.unwrap());
    assert!(!c.landed(&listing, 0, &fresh(1, None)).await.unwrap());
}

#[tokio::test]
async fn another_runs_mark_stops_the_query() {
    let store = Arc::new(MemStore::default());
    let newer = committer(&store, 5, options());
    assert_eq!(ok(&newer, &fresh(3, None), &[file("a")]).await, Committed);
    // Also for a group that the mark covers.
    for c in [3, 4] {
        let old = committer(&store, 4, options());
        let result = old.commit(&fresh(c, None), &[file("b")], 0).await;
        assert!(matches!(result, Err(FileCommitError::ForeignWriter(m)) if m.writer == writer(5)));
    }
    assert_eq!(store.names(), ["0"]);
}

#[tokio::test]
async fn a_run_accepts_its_own_earlier_generations() {
    let store = Arc::new(MemStore::default());
    let first = committer(&store, 1, options());
    assert_eq!(ok(&first, &fresh(0, None), &[file("a")]).await, Committed);
    let later = FileCommitter::new(
        Arc::clone(&store) as Arc<dyn FileLogStore>,
        BASE.to_owned(),
        writer(3),
        Vec::new(),
        options(),
    );
    assert_eq!(
        ok(&later, &fresh(1, Some(0)), &[file("b")]).await,
        Committed
    );
}

#[tokio::test]
async fn a_run_accepts_every_ancestors_mark() {
    let store = Arc::new(MemStore::default());
    let first = committer(&store, 1, options());
    assert_eq!(ok(&first, &fresh(0, None), &[file("a")]).await, Committed);
    // Run 2 committed nothing.
    let third = committer(&store, 3, options());
    assert_eq!(
        ok(&third, &fresh(1, Some(0)), &[file("b")]).await,
        Committed
    );
}

#[tokio::test]
async fn lost_mark_policies() {
    for (policy, visible) in [
        (OnLostMark::Commit, vec!["a", "b"]),
        (OnLostMark::Skip, vec!["a"]),
    ] {
        let store = Arc::new(MemStore::default());
        // "a" landed, but its mark is gone.
        store.put("0", &[file("a")]);
        lock(&store.data).extend(paths(&["a", "b"]));
        let key = recovered(1, Some(0));
        let files = [file("a"), file("b")];

        let failing = committer(&store, 2, options());
        let result = failing.commit(&key, &files, 0).await;
        assert!(matches!(
            result,
            Err(FileCommitError::MarkLost {
                stored: None,
                expected: 0
            })
        ));
        assert_eq!(store.names(), ["0"]);

        let on_lost_mark = policy;
        let c = committer(
            &store,
            2,
            FileCommitOptions {
                on_lost_mark,
                ..options()
            },
        );
        assert_eq!(ok(&c, &key, &files).await, Committed);
        assert_eq!(store.visible(), paths(&visible));
        assert_eq!(ok(&c, &key, &files).await, NoOp);
    }
}

#[tokio::test]
async fn a_lost_mark_is_written_again() {
    // By a fresh group, and by a recovered set without files.
    let empty = StreamCommit {
        recovered_set_has_files: false,
        ..recovered(5, Some(4))
    };
    for key in [fresh(5, Some(4)), empty] {
        let store = Arc::new(MemStore::default());
        let c = committer(&store, 2, options());
        assert_eq!(ok(&c, &key, &[]).await, Committed);
        assert_eq!(store.names(), ["0"]);
        assert_eq!(ok(&c, &key, &[]).await, NoOp);
    }
}

#[tokio::test]
async fn a_recovered_group_leaves_out_files_in_the_log() {
    let store = Arc::new(MemStore::default());
    let c = committer(&store, 1, options());
    assert_eq!(ok(&c, &fresh(0, None), &[file("a")]).await, Committed);
    // The mark is not lost, and all files are named: only the mark moves.
    assert_eq!(
        ok(&c, &recovered(1, Some(0)), &[file("a")]).await,
        Committed
    );
    assert_eq!(store.visible(), paths(&["a"]));
    assert_eq!(ok(&c, &recovered(1, Some(0)), &[file("a")]).await, NoOp);
}

#[tokio::test]
async fn a_recovered_groups_files_must_exist() {
    let store = Arc::new(MemStore::default());
    let c = committer(&store, 1, options());
    let result = c.commit(&recovered(0, None), &[file("a")], 0).await;
    assert!(matches!(result, Err(FileCommitError::StagedFileMissing(p)) if p == "file:///t/a"));
    assert!(store.names().is_empty());
    lock(&store.data).extend(paths(&["a"]));
    assert_eq!(ok(&c, &recovered(0, None), &[file("a")]).await, Committed);
}

#[tokio::test]
async fn expired_files_are_deleted() {
    for (now_ms, no_delete, delete_expired) in [
        (100, false, true),
        (99, false, true),
        (100, true, true),
        (100, false, false),
    ] {
        let store = Arc::new(MemStore {
            no_delete,
            ..MemStore::default()
        });
        let options = FileCommitOptions {
            cleanup_delay_ms: 100,
            min_batches_to_retain: 1,
            delete_expired,
            ..options()
        };
        let c = committer(&store, 1, options);
        let mut failed = false;
        for i in 0..4 {
            let key = fresh(i, i.checked_sub(1));
            let done = c
                .commit(&key, &[file(&format!("f{i}"))], now_ms)
                .await
                .unwrap();
            assert_eq!(done.outcome, Committed);
            failed |= done.cleanup_error.is_some();
        }
        assert_eq!(failed, no_delete);
        let deleted = now_ms == 100 && !no_delete && delete_expired;
        let kept: &[&str] = if deleted {
            &["2.compact", "3"]
        } else {
            &["0", "1", "2.compact", "3"]
        };
        assert_eq!(store.names(), kept);
        assert_eq!(store.visible(), paths(&["f0", "f1", "f2", "f3"]));
    }
}

#[tokio::test]
async fn the_interval_of_the_directory_wins() {
    let store = Arc::new(MemStore::default());
    // Another writer creates the config file first.
    store.before(CONFIG_FILE, |s| {
        let config = LogConfig {
            compact_interval: 2,
        };
        let bytes = Bytes::from(config.serialize().unwrap());
        lock(&s.files).insert(CONFIG_FILE.to_owned(), (bytes, 0));
    });
    let c = committer(&store, 1, options());
    for i in 0..2 {
        let files = [file(&format!("f{i}"))];
        assert_eq!(ok(&c, &fresh(i, i.checked_sub(1)), &files).await, Committed);
    }
    assert_eq!(store.names(), ["0", "1.compact"]);
}

#[tokio::test]
async fn a_log_without_a_config_file_records_the_interval_of_its_compaction_files() {
    // As Spark leaves a directory: compaction files and no config file.
    let store = Arc::new(MemStore::default());
    store.put("9.compact", &[file("a")]);
    let c = committer(&store, 1, options());
    assert_eq!(ok(&c, &fresh(0, None), &[file("b")]).await, Committed);
    let config = lock(&store.files)[CONFIG_FILE].0.clone();
    // Spark's `deriveCompactInterval(3, 9)` is 5, not the configured 3.
    assert_eq!(LogConfig::parse(&config).unwrap().compact_interval, 5);
    assert_eq!(store.names(), ["10", "9.compact"]);
}

#[tokio::test]
async fn a_compaction_file_that_a_newer_one_overtook_is_deleted() {
    let store = Arc::new(MemStore::default());
    let c = committer(&store, 1, options());
    for i in 0..2 {
        let files = [file(&format!("f{i}"))];
        assert_eq!(ok(&c, &fresh(i, i.checked_sub(1)), &files).await, Committed);
    }
    // Before the writer's compaction file lands, the log has moved two compactions on.
    store.before("2.compact", |s| {
        let mut entries = s.entries("0");
        entries.extend(s.entries("1"));
        s.put("5.compact", &entries);
        s.remove("0");
        s.remove("1");
    });
    assert_eq!(ok(&c, &fresh(2, Some(1)), &[file("f2")]).await, Committed);
    assert_eq!(store.names(), ["5.compact", "6"]);
    assert_eq!(store.visible(), paths(&["f0", "f1", "f2"]));
}

#[tokio::test]
async fn a_log_that_does_not_advance_is_an_error() {
    // File 0 is gone, and nobody deletes it as part of a cleanup.
    let store = Arc::new(MemStore::default());
    store.put("1", &[file("a")]);
    let c = committer(&store, 1, options());
    let result = c.commit(&fresh(0, None), &[file("b")], 0).await;
    assert!(matches!(result, Err(FileCommitError::Log(FileLogError::MissingFile(n))) if n == "0"));
    assert_eq!(store.names(), ["1"]);
}

#[tokio::test]
async fn a_store_without_create_if_absent() {
    let store = Arc::new(MemStore {
        no_create: true,
        ..MemStore::default()
    });
    let c = committer(&store, 1, options());
    let result = c.commit(&fresh(0, None), &[file("a")], 0).await;
    assert!(matches!(result, Err(FileCommitError::Unsupported)));
}
