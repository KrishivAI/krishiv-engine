// SPDX-License-Identifier: Apache-2.0
//! The `cloudFiles` options and the durable source log (CF-PARITY PR 0, part A).
//!
//! `cloudFiles` is not in Apache Spark, so there is no Spark golden to compare with: the expected
//! behaviour is the one docs.databricks.com documents for the `cloudFiles` options (read 2026-12-23).

use std::collections::BTreeMap;
use std::error::Error;
use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use arrow_schema::Schema;
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::Result as ExecResult;
use krishiv_stream::checkpoint_file;
use krishiv_stream::checkpoint_root::CheckpointRoot;
use krishiv_stream::sources::cloud_files::CloudFilesOptions;
use krishiv_stream::sources::file::{
    FileDecoder, FileEntry, FileSource, FileSourceOptions, FileStore,
};
use krishiv_stream::sources::source_log::{SourceLog, SourceLogEntry};
use krishiv_stream::{ReadLimit, StreamSource, WriterId};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};
use object_store::memory::InMemory;
use object_store::path::Path;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type Offsets = BTreeMap<SplitId, SourceOffset>;

const ID: SourceId = SourceId(3);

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

fn parse_at(path: &str, pairs: &[(&str, &str)]) -> ExecResult<CloudFilesOptions> {
    let mut options: BTreeMap<String, String> = pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    options
        .entry("cloudFiles.format".to_owned())
        .or_insert_with(|| "json".to_owned());
    CloudFilesOptions::parse(path, &options)
}

fn parse(pairs: &[(&str, &str)]) -> ExecResult<CloudFilesOptions> {
    parse_at("in", pairs)
}

/// The files of the input directory.
#[derive(Debug, Default)]
struct Dir(Mutex<Vec<FileEntry>>, AtomicBool);

impl Dir {
    fn put(&self, name: &str, size: u64, modified_ms: i64) {
        if let Ok(mut files) = self.0.lock() {
            files.push(FileEntry {
                path: format!("in/{name}"),
                size,
                modified_ms,
            });
        }
    }
}

impl FileStore for Dir {
    fn list(&self) -> BoxFuture<'_, ExecResult<Vec<FileEntry>>> {
        ready(Ok(self.0.lock().map(|f| f.clone()).unwrap_or_default())).boxed()
    }
    fn is_dir<'a>(&'a self, _: &'a str) -> BoxFuture<'a, ExecResult<bool>> {
        ready(Ok(false)).boxed()
    }
    fn read<'a>(&'a self, _: &'a str) -> BoxFuture<'a, ExecResult<Vec<u8>>> {
        ready(Ok(Vec::new())).boxed()
    }
    fn stat<'a>(&'a self, path: &'a str) -> BoxFuture<'a, ExecResult<Option<FileEntry>>> {
        let found = |f: &Vec<FileEntry>| f.iter().find(|e| e.path == path).cloned();
        ready(Ok(self.0.lock().ok().and_then(|f| found(&f)))).boxed()
    }
    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, ExecResult<()>> {
        if self.1.swap(false, Ordering::Relaxed) {
            return futures::future::pending().boxed();
        }
        if let Ok(mut files) = self.0.lock() {
            files.retain(|e| e.path != path);
        }
        ready(Ok(())).boxed()
    }
    fn rename<'a>(&'a self, path: &'a str, to: &'a str) -> BoxFuture<'a, ExecResult<()>> {
        if let Ok(mut files) = self.0.lock() {
            for file in files.iter_mut().filter(|e| e.path == path) {
                to.clone_into(&mut file.path);
            }
        }
        ready(Ok(())).boxed()
    }
}

fn root() -> CheckpointRoot {
    CheckpointRoot::new(Arc::new(InMemory::new()), Path::from("cp"))
}

fn raw_source(dir: &Arc<Dir>, options: FileSourceOptions, path: &str) -> ExecResult<FileSource> {
    let schema = Arc::new(Schema::empty());
    let empty = Arc::clone(&schema);
    let decoder: FileDecoder = Arc::new(move |_: &str, _: &[u8]| {
        Ok(Batch::new(arrow_array::RecordBatch::new_empty(Arc::clone(
            &empty,
        ))))
    });
    let store = Arc::clone(dir) as Arc<dyn FileStore>;
    FileSource::new(ID, schema, store, decoder, options, path)
}

/// A started source: its log opened at `position`.
fn start(
    dir: &Arc<Dir>,
    root: &CheckpointRoot,
    options: FileSourceOptions,
    position: i64,
) -> ExecResult<FileSource> {
    let source = raw_source(dir, options, "in")?.with_log(root.clone(), WriterId::random());
    now(source.open(position))?;
    Ok(source)
}

fn offsets(at: SourceOffset) -> Offsets {
    Offsets::from([(SplitId::new("0"), at)])
}

fn first(source: &FileSource) -> ExecResult<Offsets> {
    Ok(offsets(
        now(source.initial_offset(SplitId::new("0"), true))?,
    ))
}

/// The number of files the next batch from `from` reads, and the offsets after it.
fn cut(source: &FileSource, from: &Offsets) -> TestResult<(usize, Offsets)> {
    let split = SplitId::new("0");
    let end = now(source.latest_offset(from, &ReadLimit::SourceDefault))?;
    let units = now(source.read_units(
        split.clone(),
        from[&split].clone(),
        Some(end[&split].clone()),
    ))?;
    Ok((units.len(), end))
}

fn names(files: &[FileEntry]) -> Vec<&str> {
    files
        .iter()
        .map(|f| f.path.trim_start_matches("in/"))
        .collect()
}

fn log_names(source: &FileSource) -> Vec<Vec<String>> {
    source
        .log()
        .iter()
        .map(|b| names(b).into_iter().map(str::to_owned).collect())
        .collect()
}

fn class<T>(result: ExecResult<T>) -> Option<ErrorClass> {
    result.err().map(|e: KrishivError| e.error_class())
}

#[test]
fn defaults_are_the_documented_ones() -> TestResult {
    let parsed = parse(&[("path", "in"), ("multiLine", "true")])?;
    assert_eq!(parsed.format, "json");
    assert_eq!(parsed.source.max_files, Some(1000));
    assert_eq!(parsed.source.max_bytes, None);
    assert_eq!(parsed.source.max_file_age_ms, None);
    assert_eq!(parsed.source.include_existing_files, Some(true));
    assert!(!parsed.source.latest_first);
    let passed: Vec<_> = parsed.format_options.iter().collect();
    assert_eq!(passed, [(&"multiLine".to_owned(), &"true".to_owned())]);
    Ok(())
}

#[test]
fn option_names_ignore_case_and_values_parse() -> TestResult {
    let parsed = parse(&[
        ("CLOUDFILES.maxfilespertrigger", "7"),
        ("cloudFiles.maxBytesPerTrigger", "10g"),
        ("cloudFiles.maxFileAge", "14 days"),
        ("cloudFiles.includeExistingFiles", "FALSE"),
    ])?;
    assert_eq!(parsed.source.max_files, Some(7));
    assert_eq!(parsed.source.max_bytes, Some(10 << 30));
    assert_eq!(parsed.source.max_file_age_ms, Some(14 * 86_400_000));
    assert_eq!(parsed.source.include_existing_files, Some(false));

    for (text, bytes) in [("5", 5), ("5b", 5), ("2 KB", 2048), ("3m", 3 << 20)] {
        let parsed = parse(&[("cloudFiles.maxBytesPerTrigger", text)])?;
        assert_eq!(parsed.source.max_bytes, Some(bytes), "{text}");
    }
    for (text, ms) in [
        ("36h", 129_600_000),
        ("interval 1 day 12 hours", 129_600_000),
        ("2 weeks", 1_209_600_000),
    ] {
        let parsed = parse(&[("cloudFiles.maxFileAge", text)])?;
        assert_eq!(parsed.source.max_file_age_ms, Some(ms), "{text}");
    }
    Ok(())
}

#[test]
fn values_that_ask_for_what_is_done_already_are_accepted() -> TestResult {
    let defaults = parse(&[])?;
    for (name, value) in [
        ("cloudFiles.allowOverwrites", "false"),
        ("cloudFiles.useNotifications", "false"),
        ("cloudFiles.useManagedFileEvents", "false"),
        ("cloudFiles.useIncrementalListing", "false"),
        ("cloudFiles.validateOptions", "true"),
        ("cloudFiles.cleanSource", "off"),
    ] {
        assert_eq!(parse(&[(name, value)])?, defaults, "{name}");
    }
    // Strict globbing leaves the wildcards to the store: the source adds no
    // matcher of its own, which a path without wildcards never had.
    let strict = [("cloudFiles.useStrictGlobber", "true")];
    assert_eq!(parse(&strict)?, defaults);
    assert!(parse_at("in/*.json", &[])?.source.path_glob.is_some());
    assert!(parse_at("in/*.json", &strict)?.source.path_glob.is_none());
    Ok(())
}

#[test]
fn unsupported_unknown_and_bad_options_are_refused_by_name() -> TestResult {
    for (name, value) in [
        ("cloudFiles.format", ""),
        ("cloudFiles.maxFilesPerTrigger", "0"),
        ("cloudFiles.maxBytesPerTrigger", "10x"),
        ("cloudFiles.maxBytesPerTrigger", "99999999999p"),
        ("cloudFiles.maxFileAge", "1 month"),
        ("cloudFiles.maxFileAge", "days"),
        ("cloudFiles.includeExistingFiles", "yes"),
        ("cloudFiles.allowOverwrites", "maybe"),
        ("cloudFiles.useNotifications", "true"),
        ("cloudFiles.useManagedFileEvents", "true"),
        ("cloudFiles.useIncrementalListing", "auto"),
        ("cloudFiles.validateOptions", "false"),
        ("cloudFiles.cleanSource", "KEEP"),
        ("cloudFiles.schemaLocation", "s3://b/schema"),
        ("cloudFiles.schemaEvolutionMode", "rescue"),
        ("cloudFiles.rescuedDataColumn", "_rescued_data"),
        ("cloudFiles.noSuchOption", "1"),
        ("maxFilesPerTrigger", "5"),
        ("pathGlobFilter", "*.json"),
        ("modifiedAfter", "2026-01-01"),
        ("rescuedDataColumn", "_rescued_data"),
    ] {
        let error = parse(&[(name, value)]).err().ok_or(name)?;
        assert_eq!(
            error.error_class(),
            ErrorClass::KrishivInvalidFormatOptionValue,
            "{name}"
        );
        let text = error.to_string();
        assert!(
            text.contains(name) && text.contains("cloudFiles"),
            "{name}: {text}"
        );
    }
    assert!(parse_at("in/[a", &[]).is_err());
    assert!(CloudFilesOptions::parse("in", &BTreeMap::new()).is_err());
    Ok(())
}

#[test]
fn the_byte_limit_is_soft_and_works_with_the_file_limit() -> TestResult {
    let sizes = |pairs: &[(&str, &str)]| -> TestResult<Vec<usize>> {
        let dir = Arc::new(Dir::default());
        for i in 0..6 {
            dir.put(&format!("f{i}"), 100, i);
        }
        let source = start(&dir, &root(), parse(pairs)?.source, -1)?;
        let (mut at, mut out) = (first(&source)?, Vec::new());
        loop {
            let (files, end) = cut(&source, &at)?;
            if end == at {
                return Ok(out);
            }
            out.push(files);
            at = end;
        }
    };
    // 250 bytes: the third file crosses the limit and is still taken.
    assert_eq!(sizes(&[("cloudFiles.maxBytesPerTrigger", "250")])?, [3, 3]);
    assert_eq!(
        sizes(&[("cloudFiles.maxBytesPerTrigger", "200")])?,
        [2, 2, 2]
    );
    // Whichever limit is reached first.
    let both = [
        ("cloudFiles.maxBytesPerTrigger", "250"),
        ("cloudFiles.maxFilesPerTrigger", "2"),
    ];
    assert_eq!(sizes(&both)?, [2, 2, 2]);
    Ok(())
}

#[test]
fn existing_files_are_left_out_for_the_life_of_the_log() -> TestResult {
    let (dir, root) = (Arc::new(Dir::default()), root());
    dir.put("old1", 1, 1);
    dir.put("old2", 1, 2);
    dir.put("_hidden", 1, 2);
    // The limit does not apply to the files that are only remembered.
    let without = parse(&[
        ("cloudFiles.includeExistingFiles", "false"),
        ("cloudFiles.maxFilesPerTrigger", "1"),
    ])?
    .source;
    let source = start(&dir, &root, without, -1)?;
    let (files, at) = cut(&source, &first(&source)?)?;
    assert_eq!(files, 0);
    assert_eq!(log_names(&source), [["old1", "old2"]]);

    dir.put("new", 1, 3);
    assert_eq!(cut(&source, &at)?.0, 1);

    // A restart with the other value changes nothing: the log's own value holds.
    let restarted = start(&dir, &root, parse(&[])?.source, -1)?;
    let (files, _) = cut(&restarted, &first(&restarted)?)?;
    assert_eq!(files, 1);
    assert_eq!(log_names(&restarted), [vec!["old1", "old2"], vec!["new"]]);
    Ok(())
}

#[test]
fn an_empty_directory_still_fixes_the_first_entry() -> TestResult {
    let (dir, root) = (Arc::new(Dir::default()), root());
    let source = start(&dir, &root, parse(&[])?.source, -1)?;
    let (files, at) = cut(&source, &first(&source)?)?;
    assert_eq!((files, source.log().len()), (0, 1));
    // Later cuts without new files add nothing.
    assert_eq!(cut(&source, &at)?, (0, at.clone()));

    // The file is new since the first start, so `false` now must not leave it out.
    dir.put("a", 1, 1);
    let without = parse(&[("cloudFiles.includeExistingFiles", "false")])?.source;
    let restarted = start(&dir, &root, without, 0)?;
    assert_eq!(cut(&restarted, &at)?.0, 1);
    Ok(())
}

#[test]
fn an_entry_left_by_a_crash_is_adopted() -> TestResult {
    let (dir, root) = (Arc::new(Dir::default()), root());
    dir.put("a", 1, 1);
    let options = parse(&[])?.source;
    let crashed = start(&dir, &root, options.clone(), -1)?;
    cut(&crashed, &first(&crashed)?)?;
    drop(crashed);

    dir.put("b", 1, 2);
    let restarted = start(&dir, &root, options, -1)?;
    let (files, at) = cut(&restarted, &first(&restarted)?)?;
    assert_eq!((files, log_names(&restarted)), (1, vec![vec!["a".into()]]));
    assert_eq!(cut(&restarted, &at)?.0, 1);
    assert_eq!(log_names(&restarted), [["a"], ["b"]]);
    Ok(())
}

#[test]
fn an_uncovered_entry_of_other_options_is_refused() -> TestResult {
    let (dir, root) = (Arc::new(Dir::default()), root());
    dir.put("a", 1, 1);
    let options = parse(&[])?.source;
    let source = start(&dir, &root, options.clone(), -1)?;
    cut(&source, &first(&source)?)?;

    let moved = |path: &str, position: i64| {
        let source =
            raw_source(&dir, options.clone(), path)?.with_log(root.clone(), WriterId::random());
        now(source.open(position))
    };
    let refused = moved("other", -1).err().ok_or("not refused")?;
    assert_eq!(
        refused.error_class(),
        ErrorClass::KrishivStreamSourceOptionsChanged
    );
    assert!(refused.to_string().contains("sources/3/0"), "{refused}");
    // A checkpoint covers the entry: nothing of it is read again.
    moved("other", 0)?;
    // The same directory, and options that do not decide which files belong.
    moved("in/", -1)?;
    let limited = parse(&[("cloudFiles.maxFilesPerTrigger", "1")])?.source;
    start(&dir, &root, limited, -1)?;
    Ok(())
}

#[test]
fn a_voided_entry_is_not_read_and_its_files_are_new_again() -> TestResult {
    let (dir, root) = (Arc::new(Dir::default()), root());
    dir.put("a", 1, 1);
    let log = SourceLog::new(root.clone(), ID, WriterId::random());
    let entry = |names: &[&str], voids: Vec<u64>| SourceLogEntry {
        files: names
            .iter()
            .map(|n| FileEntry {
                path: format!("in/{n}"),
                size: 1,
                modified_ms: 1,
            })
            .collect(),
        options_hash: "crc32c:other".to_owned(),
        voids,
        ..SourceLogEntry::default()
    };
    now(log.create(0, &entry(&["z"], vec![])))?;
    now(log.create(1, &entry(&["a"], vec![])))?;
    now(log.create(2, &entry(&[], vec![1])))?;

    // Entry 1 has another hash too, but it is voided; entry 2 is not, so the start covers it.
    let options = parse(&[])?.source;
    let refused = start(&dir, &root, options.clone(), 1);
    assert_eq!(
        class(refused),
        Some(ErrorClass::KrishivStreamSourceOptionsChanged)
    );
    let source = start(&dir, &root, options, 2)?;
    let split = SplitId::new("0");
    let (_, end) = cut(&source, &first(&source)?)?;
    let all = now(source.read_units(
        split.clone(),
        first(&source)?[&split].clone(),
        Some(end[&split].clone()),
    ))?;
    assert_eq!(all.len(), 1, "only z");
    assert_eq!(cut(&source, &end)?.0, 1, "a is new again");
    Ok(())
}

#[test]
fn a_damaged_log_stops_the_start() -> TestResult {
    let writer = WriterId::random();
    let open = |root: &CheckpointRoot| {
        class(now(
            SourceLog::new(root.clone(), ID, WriterId::random()).read_all()
        ))
    };
    let empty = SourceLogEntry::default();

    let gap = root();
    let log = SourceLog::new(gap.clone(), ID, writer);
    now(log.create(0, &empty))?;
    now(log.create(2, &empty))?;
    assert_eq!(open(&gap), Some(ErrorClass::InternalError));

    let garbage = root();
    now(garbage.create("sources/3/0", b"not a log entry".to_vec()))?;
    assert_eq!(open(&garbage), Some(ErrorClass::InternalError));

    let voids_itself = root();
    let log = SourceLog::new(voids_itself.clone(), ID, writer);
    let bad = SourceLogEntry {
        voids: vec![0],
        ..SourceLogEntry::default()
    };
    now(log.create(0, &bad))?;
    assert_eq!(open(&voids_itself), Some(ErrorClass::InternalError));

    let newer = root();
    let bytes = checkpoint_file::encode("source_log", 2, writer, &empty)?;
    now(newer.create("sources/3/0", bytes))?;
    assert_eq!(
        open(&newer),
        Some(ErrorClass::InvalidLogVersionMaxSupportedVersion)
    );

    // Files beside the entries are not entries.
    let beside = root();
    let log = SourceLog::new(beside.clone(), ID, writer);
    now(log.create(0, &empty))?;
    now(beside.create("sources/3/00", Vec::new()))?;
    now(beside.create("sources/3/0.index", Vec::new()))?;
    assert_eq!(now(log.read_all())?, [empty]);

    // A position the log does not reach.
    let dir = Arc::new(Dir::default());
    assert!(start(&dir, &beside, parse(&[])?.source, 1).is_err());
    Ok(())
}

#[test]
fn a_second_writer_is_stopped_at_its_first_entry() -> TestResult {
    let (dir, root) = (Arc::new(Dir::default()), root());
    let options = parse(&[])?.source;
    let one = start(&dir, &root, options.clone(), -1)?;
    let two = start(&dir, &root, options, -1)?;
    cut(&one, &first(&one)?)?;
    let conflict = now(two.latest_offset(&first(&two)?, &ReadLimit::All));
    assert_eq!(class(conflict), Some(ErrorClass::ConcurrentStreamLogUpdate));
    assert!(two.log().is_empty());
    Ok(())
}

const DAY: i64 = 86_400_000;

/// A source as [`start`] makes it, for any input path, with a clock the test sets.
fn start_at(
    dir: &Arc<Dir>,
    root: &CheckpointRoot,
    path: &str,
    pairs: &[(&str, &str)],
    position: i64,
    clock: &Arc<AtomicI64>,
) -> TestResult<FileSource> {
    let clock = Arc::clone(clock);
    let source = raw_source(dir, parse_at(path, pairs)?.source, path)?
        .with_log(root.clone(), WriterId::random())
        .with_clock(Arc::new(move || clock.load(Ordering::Relaxed)));
    now(source.open(position))?;
    Ok(source)
}

fn paths(dir: &Dir) -> Vec<String> {
    let files = dir.0.lock().map(|f| f.clone()).unwrap_or_default();
    files.into_iter().map(|f| f.path).collect()
}

/// Adds the file `name`, cuts the batch that reads it and commits that batch.
fn read_one(dir: &Dir, source: &FileSource, at: &Offsets, name: &str) -> TestResult<Offsets> {
    dir.put(name, 1, 1);
    let (files, end) = cut(source, at)?;
    assert_eq!(files, 1, "{name}");
    now(source.committed(&end))?;
    Ok(end)
}

#[test]
fn clean_source_options_are_checked_together() -> TestResult {
    let refused = |pairs: &[(&str, &str)], option: &str| -> TestResult {
        let error = parse(pairs).err().ok_or(option.to_owned())?;
        assert_eq!(
            error.error_class(),
            ErrorClass::KrishivInvalidFormatOptionValue
        );
        assert!(error.to_string().contains(option), "{error}");
        Ok(())
    };
    let destination = "cloudFiles.cleanSource.moveDestination";
    let retention = "cloudFiles.cleanSource.retentionDuration";
    refused(&[("cloudFiles.cleanSource", "MOVE")], destination)?;
    refused(
        &[("cloudFiles.cleanSource", "DELETE"), (retention, "7 days")],
        retention,
    )?;
    parse(&[("CLOUDFILES.CLEANSOURCE", "move"), (destination, "done")])?;
    // Not looked at while the option is off.
    parse(&[("cloudFiles.cleanSource", "OFF"), (retention, "x")])?;
    Ok(())
}

#[test]
fn a_file_is_deleted_once_its_commit_is_old_enough() -> TestResult {
    let (dir, root, clock) = (
        Arc::new(Dir::default()),
        root(),
        Arc::new(AtomicI64::new(0)),
    );
    let pairs = [("cloudFiles.cleanSource", "DELETE")];
    let source = start_at(&dir, &root, "in", &pairs, -1, &clock)?;
    assert!(source.committed_is_destructive());
    let at = read_one(&dir, &source, &first(&source)?, "a")?;
    clock.store(20 * DAY, Ordering::Relaxed);
    let at = read_one(&dir, &source, &at, "b")?;
    assert_eq!(paths(&dir), ["in/a", "in/b"]);
    drop(source);

    // The commit times outlive the run.
    clock.store(30 * DAY, Ordering::Relaxed);
    let source = start_at(&dir, &root, "in", &pairs, 1, &clock)?;
    let at = read_one(&dir, &source, &at, "c")?;
    assert_eq!(paths(&dir), ["in/b", "in/c"]);
    clock.store(50 * DAY, Ordering::Relaxed);
    read_one(&dir, &source, &at, "d")?;
    assert_eq!(paths(&dir), ["in/c", "in/d"]);
    Ok(())
}

#[test]
fn files_to_read_again_after_a_fall_back_are_kept() -> TestResult {
    let (dir, root, clock) = (
        Arc::new(Dir::default()),
        root(),
        Arc::new(AtomicI64::new(0)),
    );
    let pairs = [("cloudFiles.cleanSource", "DELETE")];
    let source = start_at(&dir, &root, "in", &pairs, -1, &clock)?;
    let at0 = read_one(&dir, &source, &first(&source)?, "a")?;
    let at = read_one(&dir, &source, &at0, "b")?;
    read_one(&dir, &source, &at, "c")?;
    drop(source);

    clock.store(100 * DAY, Ordering::Relaxed);
    let source = start_at(&dir, &root, "in", &pairs, 0, &clock)?;
    now(source.committed(&at0))?;
    assert_eq!(paths(&dir), ["in/b", "in/c"]);
    Ok(())
}

#[test]
fn a_cancelled_commit_leaves_the_cleaner_for_the_next_one() -> TestResult {
    let (dir, clock) = (Arc::new(Dir::default()), Arc::new(AtomicI64::new(0)));
    let pairs = [("cloudFiles.cleanSource", "DELETE")];
    let root = root();
    let source = start_at(&dir, &root, "in", &pairs, -1, &clock)?;
    let at0 = read_one(&dir, &source, &first(&source)?, "a")?;
    let at = read_one(&dir, &source, &at0, "b")?;
    read_one(&dir, &source, &at, "c")?;
    drop(source);

    clock.store(100 * DAY, Ordering::Relaxed);
    let source = start_at(&dir, &root, "in", &pairs, 0, &clock)?;
    dir.1.store(true, Ordering::Relaxed);
    assert!(source.committed(&at0).now_or_never().is_none());
    now(source.committed(&at0))?;
    Ok(())
}

#[test]
fn a_file_is_moved_with_its_path_below_the_input() -> TestResult {
    let (dir, clock) = (Arc::new(Dir::default()), Arc::new(AtomicI64::new(0)));
    let pairs = [
        ("cloudFiles.cleanSource", "MOVE"),
        ("cloudFiles.cleanSource.moveDestination", "done"),
        ("cloudFiles.cleanSource.retentionDuration", "1 day"),
    ];
    let source = start_at(&dir, &root(), "in/*.json", &pairs, -1, &clock)?;
    let at = read_one(&dir, &source, &first(&source)?, "x/a.json")?;
    clock.store(DAY, Ordering::Relaxed);
    read_one(&dir, &source, &at, "b.json")?;
    assert_eq!(paths(&dir), ["done/x/a.json", "in/b.json"]);
    Ok(())
}

#[test]
fn clean_source_without_an_open_log_fails_before_anything_is_read() -> TestResult {
    let dir = Arc::new(Dir::default());
    dir.put("a", 1, 1);
    let options = parse(&[("cloudFiles.cleanSource", "DELETE")])?.source;
    let source = raw_source(&dir, options, "in")?.with_log(root(), WriterId::random());
    let outcome = first(&source)
        .map_err(Into::into)
        .and_then(|at| cut(&source, &at));
    assert!(outcome.is_err());
    assert_eq!(paths(&dir), ["in/a"]);
    Ok(())
}

/// Which of `files` a source on `path` reads.
fn matched(path: &str, files: &[&str]) -> TestResult<Vec<String>> {
    let dir = Arc::new(Dir::default());
    if let Ok(mut listed) = dir.0.lock() {
        listed.extend(files.iter().map(|path| FileEntry {
            path: (*path).to_owned(),
            size: 1,
            modified_ms: 1,
        }));
    }
    let clock = Arc::new(AtomicI64::new(0));
    let source = start_at(&dir, &root(), path, &[], -1, &clock)?;
    cut(&source, &first(&source)?)?;
    let mut read: Vec<String> = source.log().concat().into_iter().map(|f| f.path).collect();
    read.sort();
    Ok(read)
}

#[test]
fn a_path_with_wildcards_selects_by_the_loose_rules() -> TestResult {
    let files = ["in/a.json", "in/x/b.json", "in/c.csv", "in/_tmp/d.json"];
    // `*` crosses directories; hidden names below the fixed part stay out.
    assert_eq!(matched("in/*.json", &files)?, ["in/a.json", "in/x/b.json"]);
    assert_eq!(matched("*.csv", &files)?, ["in/c.csv"]);
    // The fixed part may be hidden itself, and the scheme may be written another way.
    assert_eq!(
        matched(
            "s3a://b/_in/*.json",
            &["s3://b/_in/a.json", "s3://b/_in/.c.json"]
        )?,
        ["s3://b/_in/a.json"]
    );
    assert_eq!(matched("/in/{a,b}*", &["/in/a1", "/in/c1"])?, ["/in/a1"]);
    // An escaped wildcard is the character itself.
    assert_eq!(
        matched(r"in/a\*b", &["in/a*b/f", "in/axb/f", "in/other/f"])?,
        ["in/a*b/f"]
    );
    Ok(())
}

#[test]
fn the_directory_to_list_ends_before_the_first_wildcard() -> TestResult {
    for (path, dir) in [
        ("in", "in"),
        ("s3://b/in/", "s3://b/in/"),
        ("s3://b/in/2026-*/x", "s3://b/in/"),
        ("in/a\\*b/*.json", "in/"),
        ("*.json", ""),
    ] {
        assert_eq!(parse_at(path, &[])?.input_dir, dir, "{path}");
    }
    Ok(())
}

#[test]
fn an_overwritten_file_is_read_again_only_when_asked_for() -> TestResult {
    for (allow, again) in [("false", 0), ("true", 1)] {
        let (dir, root) = (Arc::new(Dir::default()), root());
        let options = parse(&[("cloudFiles.allowOverwrites", allow)])?.source;
        dir.put("a", 1, 1);
        let source = start(&dir, &root, options.clone(), -1)?;
        let (_, at) = cut(&source, &first(&source)?)?;
        assert_eq!(cut(&source, &at)?.0, 0);
        drop(source);
        if let Ok(mut files) = dir.0.lock() {
            files[0].modified_ms = 2;
        }
        let source = start(&dir, &root, options, 0)?;
        let (files, at) = cut(&source, &at)?;
        assert_eq!(files, again, "{allow}");
        assert_eq!(cut(&source, &at)?.0, 0);
    }
    Ok(())
}
