// SPDX-License-Identifier: Apache-2.0
//! The content fingerprint of the file source: `krishiv.fileSource.skipDuplicateContent`.
//!
//! The option is Krishiv's own, so there is no Spark golden and no documented behaviour to compare
//! with: the expected behaviour is that of the design, "a copy is skipped, and in doubt a file is
//! loaded".

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};

use arrow_schema::Schema;
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::Result as ExecResult;
use krishiv_stream::checkpoint_file;
use krishiv_stream::checkpoint_root::CheckpointRoot;
use krishiv_stream::sources::cloud_files::CloudFilesOptions;
use krishiv_stream::sources::file::{
    FileDecoder, FileEntry, FileSource, FileSourceOptions, FileStore,
};
use krishiv_stream::sources::fingerprint::ContentDigest;
use krishiv_stream::{ReadLimit, StreamSource, WriterId};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use object_store::path::Path;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type Offsets = BTreeMap<SplitId, SourceOffset>;

const ID: SourceId = SourceId(3);
const ON: (&str, &str) = ("krishiv.fileSource.skipDuplicateContent", "true");
const DAY_MS: i64 = 86_400_000;

fn now<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    loop {
        if let Poll::Ready(out) = future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            return out;
        }
    }
}

#[derive(Debug, Default)]
struct Content {
    files: BTreeMap<String, (Vec<u8>, i64)>,
    /// The paths read, in order.
    reads: Vec<String>,
    /// The paths whose reads fail.
    broken: BTreeSet<String>,
}

/// An input directory whose files have content; it counts the reads.
#[derive(Debug, Default)]
struct Dir(Mutex<Content>);

impl Dir {
    fn lock(&self) -> MutexGuard<'_, Content> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
    fn put(&self, name: &str, bytes: &[u8], modified_ms: i64) {
        let file = (bytes.to_vec(), modified_ms);
        self.lock().files.insert(format!("in/{name}"), file);
    }
    fn remove(&self, name: &str) {
        self.lock().files.remove(&format!("in/{name}"));
    }
    fn break_reads(&self, name: &str) {
        self.lock().broken.insert(format!("in/{name}"));
    }
    fn mend_reads(&self) {
        self.lock().broken.clear();
    }
    /// The names read since the last call, sorted.
    fn take_reads(&self) -> Vec<String> {
        let mut reads = std::mem::take(&mut self.lock().reads);
        reads.sort();
        let name = |p: String| p.trim_start_matches("in/").to_owned();
        reads.into_iter().map(name).collect()
    }
    fn names(&self) -> Vec<String> {
        self.lock().files.keys().cloned().collect()
    }
}

fn entry(path: &str, (bytes, modified_ms): &(Vec<u8>, i64)) -> FileEntry {
    FileEntry {
        path: path.to_owned(),
        size: bytes.len() as u64,
        modified_ms: *modified_ms,
    }
}

impl FileStore for Dir {
    fn is_dir<'a>(&'a self, _: &'a str) -> BoxFuture<'a, ExecResult<bool>> {
        ready(Ok(false)).boxed()
    }

    fn list(&self) -> BoxFuture<'_, ExecResult<Vec<FileEntry>>> {
        let content = self.lock();
        let input = content.files.iter().filter(|(p, _)| p.starts_with("in/"));
        ready(Ok(input.map(|(p, f)| entry(p, f)).collect())).boxed()
    }
    fn read<'a>(&'a self, path: &'a str) -> BoxFuture<'a, ExecResult<Vec<u8>>> {
        let mut content = self.lock();
        content.reads.push(path.to_owned());
        let found = content.files.get(path).map(|(bytes, _)| bytes.clone());
        let found = found.filter(|_| !content.broken.contains(path));
        let failed = || -> KrishivError {
            let message = format!("cannot read {path}");
            InternalError { message }.into()
        };
        ready(found.ok_or_else(failed)).boxed()
    }
    fn stat<'a>(&'a self, path: &'a str) -> BoxFuture<'a, ExecResult<Option<FileEntry>>> {
        let found = self.lock().files.get(path).map(|f| entry(path, f));
        ready(Ok(found)).boxed()
    }
    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, ExecResult<()>> {
        self.lock().files.remove(path);
        ready(Ok(())).boxed()
    }
    fn rename<'a>(&'a self, path: &'a str, to: &'a str) -> BoxFuture<'a, ExecResult<()>> {
        let mut content = self.lock();
        if let Some(file) = content.files.remove(path) {
            content.files.insert(to.to_owned(), file);
        }
        ready(Ok(())).boxed()
    }
}

fn map(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    let owned = |(k, v): &(&str, &str)| ((*k).to_owned(), (*v).to_owned());
    pairs.iter().map(owned).collect()
}

fn cloud(pairs: &[(&str, &str)]) -> ExecResult<FileSourceOptions> {
    let mut options = map(pairs);
    options.insert("cloudFiles.format".to_owned(), "json".to_owned());
    CloudFilesOptions::parse("in", &options).map(|o| o.source)
}

/// One query's input directory and checkpoint, which outlive its source.
struct Query {
    dir: Arc<Dir>,
    store: Arc<InMemory>,
    clock: Arc<AtomicI64>,
}

impl Query {
    fn new() -> Self {
        Self {
            dir: Arc::default(),
            store: Arc::new(InMemory::new()),
            clock: Arc::default(),
        }
    }

    fn start(&self, options: FileSourceOptions, position: i64) -> ExecResult<Running> {
        let schema = Arc::new(Schema::empty());
        let empty = Arc::clone(&schema);
        let decoder: FileDecoder = Arc::new(move |_: &str, _: &[u8]| {
            let rows = arrow_array::RecordBatch::new_empty(Arc::clone(&empty));
            Ok(Batch::new(rows))
        });
        let store = Arc::clone(&self.dir) as Arc<dyn FileStore>;
        let root = CheckpointRoot::new(Arc::clone(&self.store) as _, Path::from("cp"));
        let clock = Arc::clone(&self.clock);
        let source = FileSource::new(ID, schema, store, decoder, options, "in")?
            .with_log(root, WriterId::random())
            .with_clock(Arc::new(move || clock.load(Ordering::SeqCst)));
        now(source.open(position))?;
        let at = now(source.initial_offset(SplitId::new("0"), true))?;
        let mut run = Running {
            source,
            at: Offsets::from([(SplitId::new("0"), at)]),
        };
        if position >= 0 {
            // A restart goes on from the batches that exist; this selects nothing new.
            run.cut()?;
        }
        Ok(run)
    }

    /// The names of the files of hashes.
    fn hash_files(&self) -> TestResult<Vec<Path>> {
        let listed = now(object_store::ObjectStore::list_with_delimiter(
            self.store.as_ref(),
            Some(&Path::from("cp/sources/3")),
        ))?;
        let paths = listed.objects.into_iter().map(|o| o.location);
        Ok(paths.filter(|p| p.as_ref().ends_with(".hashes")).collect())
    }

    fn lose_hashes(&self) -> TestResult {
        for path in self.hash_files()? {
            now(self.store.delete(&path))?;
        }
        Ok(())
    }
}

struct Running {
    source: FileSource,
    at: Offsets,
}

impl Running {
    /// Cuts a batch from everything there is.
    fn cut(&mut self) -> ExecResult<()> {
        self.at = now(self.source.latest_offset(&self.at, &ReadLimit::All))?;
        Ok(())
    }
    fn commit(&self) -> ExecResult<()> {
        now(self.source.committed(&self.at))
    }
    /// The names loaded, by batch.
    fn loaded(&self) -> Vec<Vec<String>> {
        let name = |f: &FileEntry| f.path.trim_start_matches("in/").to_owned();
        let log = self.source.log();
        log.iter().map(|b| b.iter().map(name).collect()).collect()
    }
    /// The copies skipped, each with the file it copies.
    fn skipped(&self) -> Vec<(String, String)> {
        let name = |p: &str| p.trim_start_matches("in/").to_owned();
        let copies = self.source.skipped_copies().into_iter();
        copies
            .map(|s| (name(&s.file.path), name(&s.copy_of)))
            .collect()
    }
}

fn pair(copy: &str, of: &str) -> (String, String) {
    (copy.to_owned(), of.to_owned())
}

#[test]
fn the_digest_is_sha_256() {
    // FIPS 180-2, appendix B.1.
    let abc = ContentDigest::of(b"abc");
    let expected = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
    assert_eq!((abc.size, abc.sha256.as_str()), (3, expected));
}

#[test]
fn a_copy_under_a_new_name_is_skipped_and_other_bytes_of_its_size_are_loaded() -> TestResult {
    let query = Query::new();
    query.dir.put("a", b"one", 1);
    let mut run = query.start(cloud(&[ON])?, -1)?;
    run.cut()?;
    // A size not seen before costs no read.
    assert!(query.dir.take_reads().is_empty());

    query.dir.put("copy", b"one", 2);
    query.dir.put("other", b"two", 3);
    query.dir.put("longer", b"three", 4);
    run.cut()?;
    assert_eq!(run.loaded(), [vec!["a"], vec!["other", "longer"]]);
    assert_eq!(run.skipped(), [pair("copy", "a")]);
    assert_eq!(query.dir.take_reads(), ["a", "copy", "other"]);

    // With the original's hash known only the new file is read, and it copies the original.
    query.dir.put("copy2", b"one", 5);
    run.cut()?;
    assert_eq!(query.dir.take_reads(), ["copy2"]);
    assert_eq!(run.skipped(), [pair("copy", "a"), pair("copy2", "a")]);
    // The batch of a copy alone is there, without files.
    assert_eq!(run.loaded().get(2), Some(&Vec::new()));

    // A skipped file is seen: it is not looked at again.
    let end = run.at.clone();
    run.cut()?;
    assert_eq!(run.at, end);
    assert!(query.dir.take_reads().is_empty());
    Ok(())
}

#[test]
fn copies_within_one_batch_are_skipped() -> TestResult {
    let query = Query::new();
    for (name, bytes, at) in [("x", b"one", 1), ("y", b"one", 2), ("z", b"two", 3)] {
        query.dir.put(name, bytes, at);
    }
    let mut run = query.start(cloud(&[ON])?, -1)?;
    run.cut()?;
    assert_eq!(run.loaded(), [["x", "z"]]);
    assert_eq!(run.skipped(), [pair("y", "x")]);
    Ok(())
}

#[test]
fn the_same_bytes_in_another_partition_are_loaded() -> TestResult {
    let query = Query::new();
    query.dir.put("day=1/a", b"one", 1);
    let mut run = query.start(cloud(&[ON])?, -1)?;
    run.cut()?;
    query.dir.put("day=2/a", b"one", 2);
    run.cut()?;
    assert_eq!(run.loaded(), [["day=1/a"], ["day=2/a"]]);
    assert!(query.dir.take_reads().is_empty());

    // A directory that is no partition does not matter.
    query.dir.put("day=1/again/a", b"one", 3);
    run.cut()?;
    assert_eq!(run.skipped(), [pair("day=1/again/a", "day=1/a")]);
    Ok(())
}

#[test]
fn without_the_option_copies_are_loaded_and_nothing_is_read() -> TestResult {
    let query = Query::new();
    query.dir.put("a", b"one", 1);
    query.dir.put("b", b"one", 2);
    let mut run = query.start(cloud(&[])?, -1)?;
    run.cut()?;
    assert_eq!(run.loaded(), [["a", "b"]]);
    assert!(query.dir.take_reads().is_empty());

    // Files read while the option was off are not hashed once it is on.
    let mut run = query.start(cloud(&[ON])?, 0)?;
    query.dir.put("c", b"one", 3);
    run.cut()?;
    assert_eq!(run.loaded(), [vec!["a", "b"], vec!["c"]]);
    assert!(query.dir.take_reads().is_empty());
    Ok(())
}

#[test]
fn a_restart_keeps_the_decision_and_the_hashes() -> TestResult {
    let query = Query::new();
    query.dir.put("a", b"one", 1);
    let mut run = query.start(cloud(&[ON])?, -1)?;
    run.cut()?;
    query.dir.put("copy", b"one", 2);
    run.cut()?;
    drop(run);
    assert_eq!(query.hash_files()?.len(), 1);
    query.dir.take_reads();

    // The original is gone; its hash is not.
    query.dir.remove("a");
    query.dir.put("copy2", b"one", 3);
    // Position 0: batch 1 is replayed as it was cut, also when the option is off by then.
    let mut run = query.start(cloud(&[])?, 0)?;
    assert_eq!(run.loaded(), [vec!["a"], vec![]]);
    assert_eq!(run.skipped(), [pair("copy", "a")]);
    run = query.start(cloud(&[ON])?, 1)?;
    run.cut()?;
    assert_eq!(run.skipped(), [pair("copy", "a"), pair("copy2", "a")]);
    assert_eq!(query.dir.take_reads(), ["copy2"]);
    Ok(())
}

#[test]
fn a_crash_before_the_hashes_are_stored_still_skips_the_copy() -> TestResult {
    let query = Query::new();
    query.dir.put("a", b"one", 1);
    let mut run = query.start(cloud(&[ON])?, -1)?;
    run.cut()?;
    query.dir.put("copy", b"one", 2);
    run.cut()?;
    drop(run);
    query.lose_hashes()?;
    query.dir.take_reads();

    let mut run = query.start(cloud(&[ON])?, 1)?;
    query.dir.put("copy2", b"one", 3);
    run.cut()?;
    assert_eq!(run.skipped(), [pair("copy", "a"), pair("copy2", "a")]);
    assert_eq!(query.dir.take_reads(), ["a", "copy2"]);
    Ok(())
}

#[test]
fn in_doubt_the_file_is_loaded() -> TestResult {
    // The original is gone, or was replaced, before it was hashed.
    for replaced in [false, true] {
        let query = Query::new();
        query.dir.put("a", b"one", 1);
        let mut run = query.start(cloud(&[ON])?, -1)?;
        run.cut()?;
        query.dir.remove("a");
        if replaced {
            query.dir.put("a", b"one", 9);
        }
        query.dir.put("copy", b"one", 2);
        run.cut()?;
        assert_eq!(run.loaded(), [["a"], ["copy"]], "{replaced}");
        // The file loaded in its place is an original from now on.
        query.dir.put("copy2", b"one", 3);
        run.cut()?;
        assert_eq!(run.skipped(), [pair("copy2", "copy")], "{replaced}");
    }

    // The original cannot be read now; at the next copy it can.
    let query = Query::new();
    query.dir.put("a", b"one", 1);
    let mut run = query.start(cloud(&[ON])?, -1)?;
    run.cut()?;
    query.dir.break_reads("a");
    query.dir.put("copy", b"one", 2);
    run.cut()?;
    assert_eq!(run.loaded(), [["a"], ["copy"]]);
    query.dir.mend_reads();
    query.dir.put("copy2", b"one", 3);
    run.cut()?;
    assert_eq!(run.skipped(), [pair("copy2", "a")]);
    Ok(())
}

#[test]
fn files_that_were_only_named_have_no_copies() -> TestResult {
    let query = Query::new();
    query.dir.put("old", b"one", 1);
    let options = [ON, ("cloudFiles.includeExistingFiles", "false")];
    let mut run = query.start(cloud(&options)?, -1)?;
    run.cut()?;
    query.dir.put("new", b"one", 2);
    run.cut()?;
    assert!(run.skipped().is_empty());
    let named = run.source.log();
    assert!(named.iter().flatten().any(|f| f.path == "in/new"));
    Ok(())
}

#[test]
fn a_file_is_hashed_before_it_is_cleaned_and_a_copy_is_left_alone() -> TestResult {
    let query = Query::new();
    query.clock.store(DAY_MS, Ordering::SeqCst);
    query.dir.put("a", b"one", 1);
    query.dir.put("copy", b"one", 2);
    query.dir.put("b", b"three", 3);
    let options = [
        ON,
        ("cloudFiles.cleanSource", "MOVE"),
        ("cloudFiles.cleanSource.moveDestination", "done"),
        ("cloudFiles.cleanSource.retentionDuration", "1 day"),
    ];
    let mut run = query.start(cloud(&options)?, -1)?;
    run.cut()?;
    run.commit()?;
    query.dir.take_reads();
    query.clock.store(3 * DAY_MS, Ordering::SeqCst);
    query.dir.put("c", b"four", 4);
    run.cut()?;
    run.commit()?;
    // Only `b` had no hash yet.
    assert_eq!(query.dir.take_reads(), ["b"]);
    let left = query.dir.names();
    assert!(!left.contains(&"in/a".to_owned()) && !left.contains(&"in/b".to_owned()));
    assert!(left.contains(&"in/copy".to_owned()));
    drop(run);

    // The file is gone; its hash is in the checkpoint.
    let mut run = query.start(cloud(&options)?, 1)?;
    query.dir.put("copy-of-b", b"three", 5);
    run.cut()?;
    assert_eq!(run.skipped(), [pair("copy", "a"), pair("copy-of-b", "b")]);
    Ok(())
}

#[test]
fn the_generic_clean_source_hashes_first_too() -> TestResult {
    let query = Query::new();
    query.dir.put("a", b"one", 1);
    let options = FileSourceOptions::parse(&map(&[ON, ("cleanSource", "delete")]))?;
    let mut run = query.start(options, -1)?;
    run.cut()?;
    // A commit cleans the batches that an earlier commit covered.
    run.commit()?;
    query.dir.put("b", b"three", 2);
    run.cut()?;
    run.commit()?;
    assert_eq!(query.dir.names(), ["in/b"]);
    query.dir.put("copy", b"one", 3);
    run.cut()?;
    assert_eq!(run.skipped(), [pair("copy", "a")]);
    Ok(())
}

#[test]
fn the_option_is_checked() -> TestResult {
    assert!(!cloud(&[])?.skip_duplicate_content);
    assert!(cloud(&[("KRISHIV.filesource.skipduplicatecontent", "TRUE")])?.skip_duplicate_content);
    assert!(!cloud(&[(ON.0, "false")])?.skip_duplicate_content);
    let refused: [&[(&str, &str)]; 3] = [
        &[(ON.0, "yes")],
        &[ON, ("ignoreMissingFiles", "true")],
        &[ON, ("ignorecorruptfiles", "true")],
    ];
    for pairs in refused {
        for result in [cloud(pairs), FileSourceOptions::parse(&map(pairs))] {
            let error = result.err().map(|e| e.to_string()).unwrap_or_default();
            assert!(error.contains(ON.0), "{pairs:?}: {error}");
        }
    }
    // Without the option, or with the others off, nothing is refused here.
    FileSourceOptions::parse(&map(&[ON, ("ignoreMissingFiles", "false")]))?;
    FileSourceOptions::parse(&map(&[(ON.0, "false"), ("ignoreMissingFiles", "true")]))?;
    Ok(())
}

#[test]
fn a_damaged_or_newer_file_of_hashes_stops_the_start() -> TestResult {
    let query = Query::new();
    query.dir.put("a", b"one", 1);
    query.dir.put("copy", b"one", 2);
    let mut run = query.start(cloud(&[ON])?, -1)?;
    run.cut()?;
    run.commit()?;
    drop(run);
    let files = query.hash_files()?;
    let path = files.first().ok_or("no file of hashes")?;
    let good = now(now(query.store.get(path))?.bytes())?;

    let newer = checkpoint_file::encode("source_hashes", 2, WriterId::random(), &"later")?;
    let cut_short = good.slice(..good.len() - 2).to_vec();
    for (bytes, expected) in [
        (newer, "INVALID_LOG_VERSION.MAX_SUPPORTED_VERSION"),
        (cut_short, "cannot be read"),
    ] {
        now(query.store.put(path, bytes.into()))?;
        let error = query.start(cloud(&[ON])?, 0).err();
        let error = error.map(|e| e.to_string()).unwrap_or_default();
        assert!(error.contains(expected), "{expected}: {error}");
    }
    now(query.store.put(path, good.into()))?;
    query.start(cloud(&[ON])?, 0)?;
    Ok(())
}
