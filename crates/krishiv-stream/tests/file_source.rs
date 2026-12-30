// SPDX-License-Identifier: Apache-2.0
//! The file directory source against the Spark 4.2.0 goldens in `tests/spark-golden/streaming/file-source/`
//! (S10b, P4-T022).

use std::collections::BTreeMap;
use std::error::Error;
use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_common::error::{ErrorClass, InternalError, KrishivError};
use krishiv_exec::Result as ExecResult;
use krishiv_io::uri_path;
use krishiv_stream::sources::file::{
    FileDecoder, FileEntry, FileSource, FileSourceOptions, FileStore,
};
use krishiv_stream::{ReadLimit, SplitEvent, StreamSource};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};
use serde_json::Value;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type Offsets = BTreeMap<SplitId, SourceOffset>;

const GOLDEN: &str =
    include_str!("../../../tests/spark-golden/streaming/file-source/spark-4.2.0.json");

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

fn observed(id: &str) -> TestResult<Value> {
    let golden: Value = serde_json::from_str(GOLDEN)?;
    let cases = golden["cases"].as_array().ok_or("no cases")?;
    let case = cases.iter().find(|c| c["id"] == id).ok_or("no such case")?;
    Ok(case["observed"].clone())
}

/// The rows of every batch the golden shows, in order, over all runs.
fn golden_batches(id: &str) -> TestResult<Vec<Vec<i64>>> {
    let observed = observed(id)?;
    let calls: Vec<Value> = match observed["runs"].as_array() {
        Some(runs) => runs
            .iter()
            .flat_map(|r| r["calls"].as_array().cloned().unwrap_or_default())
            .collect(),
        None => observed["calls"].as_array().cloned().unwrap_or_default(),
    };
    calls
        .iter()
        .map(|c| {
            c["rows"]
                .as_array()
                .ok_or("no rows")?
                .iter()
                .map(|v| v.as_i64().ok_or_else(|| "not an int".into()))
                .collect()
        })
        .collect()
}

fn golden_message(id: &str) -> TestResult<String> {
    Ok(observed(id)?["error"]["parameters"]["message"]
        .as_str()
        .ok_or("no error")?
        .to_owned())
}

/// A read of a file that is gone, which fails as in a real store.
fn missing(path: &str) -> KrishivError {
    InternalError {
        message: format!("no file {path}"),
    }
    .into()
}

#[derive(Debug, Default)]
struct MemStore {
    /// path -> (size, modified ms, value).
    files: Mutex<BTreeMap<String, (u64, i64, i64)>>,
    archived: Mutex<Vec<String>>,
    /// The bytes of the files that are not rows: the sink log's.
    texts: Mutex<BTreeMap<String, String>>,
}

impl MemStore {
    fn put(&self, path: &str, size: u64, modified_ms: i64, value: i64) {
        if let Ok(mut f) = self.files.lock() {
            f.insert(path.to_owned(), (size, modified_ms, value));
        }
    }
    fn put_text(&self, path: &str, text: &str) {
        self.put(path, 1, 0, 0);
        if let Ok(mut t) = self.texts.lock() {
            t.insert(path.to_owned(), text.to_owned());
        }
    }
    fn left(&self) -> Vec<String> {
        self.files
            .lock()
            .map(|f| f.keys().cloned().collect())
            .unwrap_or_default()
    }
    fn archived(&self) -> Vec<String> {
        self.archived.lock().map(|a| a.clone()).unwrap_or_default()
    }
}

impl FileStore for MemStore {
    fn list(&self) -> BoxFuture<'_, ExecResult<Vec<FileEntry>>> {
        let all = self.files.lock().map(|f| {
            f.iter()
                .map(|(p, (size, ms, _))| FileEntry {
                    path: p.clone(),
                    size: *size,
                    modified_ms: *ms,
                })
                .collect()
        });
        ready(Ok(all.unwrap_or_default())).boxed()
    }
    fn is_dir<'a>(&'a self, path: &'a str) -> BoxFuture<'a, ExecResult<bool>> {
        // A text key ending in `/` marks an empty directory.
        let prefix = format!("{path}/");
        let found = self
            .texts
            .lock()
            .is_ok_and(|t| t.keys().any(|k| k.starts_with(&prefix)));
        ready(Ok(found)).boxed()
    }
    fn read<'a>(&'a self, path: &'a str) -> BoxFuture<'a, ExecResult<Vec<u8>>> {
        if let Some(text) = self.texts.lock().ok().and_then(|t| t.get(path).cloned()) {
            return ready(Ok(text.into_bytes())).boxed();
        }
        let value = self
            .files
            .lock()
            .ok()
            .and_then(|f| f.get(path).map(|v| v.2));
        ready(match value {
            Some(v) => Ok(v.to_string().into_bytes()),
            None => Err(missing(path)),
        })
        .boxed()
    }
    fn stat<'a>(&'a self, path: &'a str) -> BoxFuture<'a, ExecResult<Option<FileEntry>>> {
        let found = self.files.lock().ok().and_then(|f| f.get(path).copied());
        ready(Ok(found.map(|(size, modified_ms, _)| FileEntry {
            path: path.to_owned(),
            size,
            modified_ms,
        })))
        .boxed()
    }
    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, ExecResult<()>> {
        if let Ok(mut f) = self.files.lock() {
            f.remove(path);
        }
        ready(Ok(())).boxed()
    }
    fn rename<'a>(&'a self, path: &'a str, to: &'a str) -> BoxFuture<'a, ExecResult<()>> {
        if let Ok(mut f) = self.files.lock() {
            f.remove(path);
        }
        if let Ok(mut a) = self.archived.lock() {
            a.push(to.to_owned());
        }
        ready(Ok(())).boxed()
    }
}

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]))
}

fn options(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn source(store: &Arc<MemStore>, pairs: &[(&str, &str)]) -> ExecResult<FileSource> {
    source_at(store, pairs, "in")
}

fn source_at(store: &Arc<MemStore>, pairs: &[(&str, &str)], input: &str) -> ExecResult<FileSource> {
    let schema = schema();
    let into = Arc::clone(&schema);
    let decoder: FileDecoder = Arc::new(move |_: &str, bytes: &[u8]| {
        let value: i64 = String::from_utf8_lossy(bytes).parse().unwrap_or(-1);
        let batch = RecordBatch::try_new(
            Arc::clone(&into),
            vec![Arc::new(Int64Array::from(vec![value]))],
        )
        .map_err(|e| {
            krishiv_common::error::KrishivError::from(krishiv_common::error::InternalError {
                message: e.to_string(),
            })
        })?;
        Ok(Batch::new(batch))
    });
    let dir: Arc<dyn FileStore> = Arc::clone(store) as Arc<dyn FileStore>;
    FileSource::new(
        SourceId(0),
        schema,
        dir,
        decoder,
        FileSourceOptions::parse(&options(pairs))?,
        input,
    )
}

struct Run {
    source: FileSource,
    offsets: Offsets,
}

impl Run {
    fn new(source: FileSource) -> TestResult<Self> {
        let split = SplitId::new("0");
        let first = now(source.initial_offset(split.clone(), true))?;
        Ok(Self {
            source,
            offsets: Offsets::from([(split, first)]),
        })
    }

    /// One epoch: cut, read, commit. `None` when the cut holds no new batch.
    fn epoch(&mut self) -> TestResult<Option<Vec<i64>>> {
        let split = SplitId::new("0");
        let end = now(self
            .source
            .latest_offset(&self.offsets, &ReadLimit::SourceDefault))?;
        let (from, to) = (self.offsets[&split].clone(), end[&split].clone());
        if from == to {
            return Ok(None);
        }
        let mut rows = Vec::new();
        for unit in now(self.source.read_units(split, from, Some(to)))? {
            let mut reader = now(self.source.reader(unit))?;
            loop {
                match now(reader.next())? {
                    SplitEvent::Data(batch) => {
                        let col = batch
                            .data()
                            .column(0)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .ok_or("type")?;
                        rows.extend((0..col.len()).map(|i| col.value(i)));
                    }
                    SplitEvent::End => break,
                    _ => {}
                }
            }
        }
        rows.sort_unstable();
        now(self.source.committed(&end))?;
        self.offsets = end;
        Ok(Some(rows))
    }

    fn drain(&mut self) -> TestResult<Vec<Vec<i64>>> {
        let mut out = Vec::new();
        while let Some(rows) = self.epoch()? {
            out.push(rows);
        }
        Ok(out)
    }
}

fn four_files(store: &MemStore) {
    for i in 0..4 {
        store.put(&format!("in/f{i}.json"), 100, 1000 + i, i);
    }
}

#[test]
fn max_bytes_cases_match_spark() -> TestResult {
    for (id, limit) in [
        ("max-bytes-one-file-each", "100"),
        ("max-bytes-between-files", "250"),
        ("max-bytes-below-one-file", "1"),
    ] {
        let store = Arc::new(MemStore::default());
        four_files(&store);
        let mut run = Run::new(source(&store, &[("maxBytesPerTrigger", limit)])?)?;
        assert_eq!(run.drain()?, golden_batches(id)?, "{id}");
    }
    Ok(())
}

#[test]
fn option_errors_carry_spark_messages() -> TestResult {
    for (id, pairs) in [
        ("max-bytes-zero", vec![("maxBytesPerTrigger", "0")]),
        ("max-bytes-text", vec![("maxBytesPerTrigger", "abc")]),
        (
            "max-bytes-with-max-files",
            vec![("maxBytesPerTrigger", "10"), ("maxFilesPerTrigger", "1")],
        ),
        ("max-file-age-text", vec![("maxFileAge", "abc")]),
        ("file-name-only-text", vec![("fileNameOnly", "yes")]),
        ("latest-first-text", vec![("latestFirst", "yes")]),
        (
            "clean-source-archive-without-dir",
            vec![("cleanSource", "archive")],
        ),
        ("clean-source-unknown", vec![("cleanSource", "purge")]),
    ] {
        let err = FileSourceOptions::parse(&options(&pairs)).err().ok_or(id)?;
        let text = err.to_string();
        assert!(text.contains(&golden_message(id)?), "{id}: {text}");
    }
    Ok(())
}

/// Spark 4.2.0 `FileStreamOptions.scala`: the accepted values and the two messages.
#[test]
fn the_cache_options_are_checked_and_change_nothing() -> TestResult {
    for (name, value) in [
        ("maxCachedFiles", "0"),
        ("MAXCACHEDFILES", "10000"),
        ("discardCachedInputRatio", "0"),
        ("discardCachedInputRatio", "1.0"),
    ] {
        FileSourceOptions::parse(&options(&[(name, value)]))?;
    }
    for (name, value, rule) in [
        (
            "maxCachedFiles",
            "-1",
            "an integer greater than or equal to 0",
        ),
        (
            "maxCachedFiles",
            "many",
            "an integer greater than or equal to 0",
        ),
        (
            "discardCachedInputRatio",
            "1.5",
            "a positive float between 0 and 1",
        ),
        (
            "discardCachedInputRatio",
            "NaN",
            "a positive float between 0 and 1",
        ),
    ] {
        let err = FileSourceOptions::parse(&options(&[(name, value)]))
            .err()
            .ok_or(value)?
            .to_string();
        let message = format!("Invalid value '{value}' for option '{name}', must be {rule}");
        assert!(err.contains(&message), "{err}");
    }
    Ok(())
}

#[test]
fn a_negative_max_file_age_is_refused_where_it_is_used() {
    let unused = [("latestFirst", "true"), ("maxFilesPerTrigger", "1")];
    for used in [&[][..], &unused[..1], &unused[1..]] {
        let pairs = [used, &[("maxFileAge", "-1s")]].concat();
        let err = FileSourceOptions::parse(&options(&pairs)).expect_err("negative");
        assert!(err.to_string().contains("must not be negative"), "{err}");
    }
    let pairs = [&unused[..], &[("maxFileAge", "-1s")]].concat();
    assert!(FileSourceOptions::parse(&options(&pairs)).is_ok());
}

#[test]
fn max_file_age_is_open_on_the_first_batch_and_follows_the_newest_file_later() -> TestResult {
    let hour = 3_600_000;
    let store = Arc::new(MemStore::default());
    store.put("in/old.json", 10, 0, 1);
    store.put("in/new.json", 10, 10 * hour, 2);
    let mut run = Run::new(source(&store, &[("maxFileAge", "1h")])?)?;
    assert_eq!(
        run.drain()?,
        vec![golden_batches("max-file-age-first-run")?.concat()]
    );

    let store = Arc::new(MemStore::default());
    store.put("in/a.json", 10, 10 * hour, 2);
    let mut run = Run::new(source(&store, &[("maxFileAge", "1h")])?)?;
    let mut got = run.drain()?;
    store.put("in/late.json", 10, 0, 99);
    store.put("in/b.json", 10, 10 * hour + 1, 3);
    got.extend(run.drain()?);
    assert_eq!(got, golden_batches("max-file-age-later-run")?);
    Ok(())
}

#[test]
fn a_seen_file_is_not_read_again_and_file_name_only_widens_the_identity() -> TestResult {
    let store = Arc::new(MemStore::default());
    store.put("in/a.json", 10, 1, 1);
    let mut run = Run::new(source(&store, &[])?)?;
    let mut got = run.drain()?;
    store.put("in/a.json", 10, 99, 7);
    got.extend(run.drain()?);
    assert_eq!(got, golden_batches("same-path-rewritten")?);

    for (id, name_only) in [
        ("file-name-only-true", "true"),
        ("file-name-only-false", "false"),
    ] {
        let store = Arc::new(MemStore::default());
        store.put("d1/a.json", 10, 1, 1);
        let mut run = Run::new(source(&store, &[("fileNameOnly", name_only)])?)?;
        let mut got = run.drain()?;
        store.put("d2/a.json", 10, 2, 2);
        got.extend(run.drain()?);
        assert_eq!(got, golden_batches(id)?, "{id}");
    }
    Ok(())
}

#[test]
fn hidden_files_are_skipped() -> TestResult {
    let store = Arc::new(MemStore::default());
    store.put("in/.hidden.json", 10, 1, 8);
    store.put("in/_meta.json", 10, 2, 9);
    store.put("in/f0.json", 10, 3, 0);
    let mut run = Run::new(source(&store, &[])?)?;
    assert_eq!(run.drain()?, golden_batches("hidden-files")?);
    Ok(())
}

/// Every part of the path is tested; `_k=1` is a partition directory, not a hidden one.
#[test]
fn hidden_directories_are_skipped_and_partition_directories_are_not() -> TestResult {
    let store = Arc::new(MemStore::default());
    store.put("in/_temporary/0/part-0.json", 10, 1, 8);
    store.put("in/_checkpoint/0", 10, 2, 9);
    store.put("in/.hidden/x.json", 10, 3, 7);
    store.put("in/_k=1/f.json", 10, 4, 5);
    let mut run = Run::new(source(&store, &[])?)?;
    assert_eq!(run.drain()?, vec![vec![5]]);
    Ok(())
}

/// Spark ignores `maxFileAge` when `latestFirst` meets `maxFilesPerTrigger`
/// (`FileStreamSource.scala:105-110`), so the oldest file is still read.
#[test]
fn max_file_age_is_ignored_for_latest_first_with_a_file_limit() -> TestResult {
    let day = 86_400_000;
    let store = Arc::new(MemStore::default());
    store.put("in/old.json", 10, 0, 1);
    store.put("in/mid.json", 10, 7 * day, 2);
    store.put("in/new.json", 10, 10 * day, 3);
    let mut run = Run::new(source(
        &store,
        &[
            ("latestFirst", "true"),
            ("maxFilesPerTrigger", "1"),
            ("maxFileAge", "1h"),
        ],
    )?)?;
    assert_eq!(run.drain()?, vec![vec![3], vec![2], vec![1]]);
    Ok(())
}

#[test]
fn latest_first_reads_the_newest_file_first() -> TestResult {
    let store = Arc::new(MemStore::default());
    four_files(&store);
    let mut run = Run::new(source(
        &store,
        &[("latestFirst", "true"), ("maxFilesPerTrigger", "1")],
    )?)?;
    assert_eq!(run.drain()?, vec![vec![3], vec![2], vec![1], vec![0]]);
    Ok(())
}

#[test]
fn clean_source_acts_on_earlier_batches_only() -> TestResult {
    for (id, pairs) in [
        ("clean-source-off", vec![("cleanSource", "off")]),
        ("clean-source-delete", vec![("cleanSource", "delete")]),
        (
            "clean-source-archive",
            vec![("cleanSource", "archive"), ("sourceArchiveDir", "arch")],
        ),
    ] {
        let store = Arc::new(MemStore::default());
        for i in 0..3 {
            store.put(&format!("in/f{i}.json"), 10, 1000 + i, i);
        }
        let mut pairs = pairs;
        pairs.push(("maxFilesPerTrigger", "1"));
        let src = source(&store, &pairs)?;
        assert_eq!(src.committed_is_destructive(), id != "clean-source-off");
        let mut run = Run::new(src)?;
        assert_eq!(run.drain()?, golden_batches(id)?, "{id}");
        let expected = observed(id)?;
        let names = |key: &str| -> Vec<String> {
            expected[key]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_str().map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default()
        };
        let strip = |v: Vec<String>| -> Vec<String> {
            v.iter()
                .map(|p| p.rsplit('/').next().unwrap_or(p).to_owned())
                .collect()
        };
        assert_eq!(strip(store.left()), names("left"), "{id} left");
        assert_eq!(strip(store.archived()), names("archived"), "{id} archived");
    }
    Ok(())
}

#[test]
fn a_cut_adopts_a_batch_above_its_start_and_the_offset_renders_as_spark() -> TestResult {
    let store = Arc::new(MemStore::default());
    four_files(&store);
    let src = source(&store, &[("maxFilesPerTrigger", "2")])?;
    let split = SplitId::new("0");
    let start = Offsets::from([(split.clone(), now(src.initial_offset(split.clone(), true))?)]);
    let first = now(src.latest_offset(&start, &ReadLimit::SourceDefault))?;
    // A second cut from the same start (a crash before the epoch record) returns the same end.
    let again = now(src.latest_offset(&start, &ReadLimit::SourceDefault))?;
    assert_eq!(first, again);
    assert_eq!(src.log().len(), 1);
    assert_eq!(
        FileSource::offset_json(&first[&split])?,
        "{\"logOffset\":0}"
    );
    assert_eq!(
        FileSource::offset_json(&start[&split])?,
        "{\"logOffset\":-1}"
    );
    Ok(())
}

/// `Trigger.Once` asks for everything available: the options' limits do not hold
/// (`FileStreamSource.fetchMaxOffset`), also when another limit stands beside it.
#[test]
fn a_cut_of_everything_available_ignores_the_limits() -> TestResult {
    let beside = ReadLimit::Composite(vec![ReadLimit::MaxFiles(1), ReadLimit::All]);
    for (option, limit, files) in [
        ("maxFilesPerTrigger", ReadLimit::SourceDefault, 1),
        ("maxFilesPerTrigger", ReadLimit::All, 4),
        ("maxBytesPerTrigger", ReadLimit::SourceDefault, 1),
        ("maxBytesPerTrigger", ReadLimit::All, 4),
        ("maxFilesPerTrigger", beside, 4),
    ] {
        let store = Arc::new(MemStore::default());
        four_files(&store);
        let src = source(&store, &[(option, "1")])?;
        let split = SplitId::new("0");
        let from = now(src.initial_offset(split.clone(), true))?;
        let start = Offsets::from([(split.clone(), from.clone())]);
        let end = now(src.latest_offset(&start, &limit))?;
        let units = now(src.read_units(split.clone(), from, end.get(&split).cloned()))?;
        assert_eq!(units.len(), files, "{option} {limit:?}");
    }
    Ok(())
}

#[test]
fn a_restored_log_does_not_select_its_files_again() -> TestResult {
    let store = Arc::new(MemStore::default());
    four_files(&store);
    let src = source(&store, &[("maxFilesPerTrigger", "2")])?;
    let mut run = Run::new(src)?;
    assert!(run.epoch()?.is_some());
    let log = run.source.log();
    let again = source(&store, &[("maxFilesPerTrigger", "2")])?;
    again.restore(log, 0);
    let mut resumed = Run::new(again)?;
    resumed.offsets = run.offsets.clone();
    assert_eq!(resumed.epoch()?, Some(vec![2, 3]));
    Ok(())
}

#[test]
fn archive_dir_must_not_overlap_the_input() -> TestResult {
    let archive = |dir: &str| {
        FileSourceOptions::parse(&options(&[
            ("cleanSource", "archive"),
            ("sourceArchiveDir", dir),
        ]))
    };
    for bad in ["in", "in/done", "in/done/", "/", "x/../in2"] {
        assert!(archive(bad)?.check_archive_dir("in").is_err(), "{bad}");
    }
    archive("archive/in")?.check_archive_dir("in")?;
    archive("other")?.check_archive_dir("in")?;
    FileSourceOptions::parse(&options(&[]))?.check_archive_dir("in")?;
    Ok(())
}

/// The source runs the archive check itself: a directory under, over or equal to the input is refused at
/// construction, as is a `..` part.
#[test]
fn a_source_refuses_an_archive_directory_that_overlaps_its_input() {
    let store = Arc::new(MemStore::default());
    for bad in ["in", "in/done", "x/../elsewhere"] {
        let built = source(
            &store,
            &[("cleanSource", "archive"), ("sourceArchiveDir", bad)],
        );
        assert!(built.is_err(), "{bad}");
    }
    let ok = source(
        &store,
        &[("cleanSource", "archive"), ("sourceArchiveDir", "arch/in")],
    );
    assert!(ok.is_ok());
}

/// Names are tested below the input path only: a `_` or `.` part of the input path itself hides nothing.
#[test]
fn an_input_path_with_an_underscore_or_dot_part_still_reads() -> TestResult {
    for input in ["_staging/in", "data/.zfs/in", "warehouse/_tables/events"] {
        let store = Arc::new(MemStore::default());
        store.put(&format!("{input}/a.json"), 10, 1, 1);
        store.put(&format!("{input}/b.json"), 10, 2, 2);
        store.put(&format!("{input}/_hidden.json"), 10, 3, 3);
        let mut run = Run::new(source_at(&store, &[], input)?)?;
        let mut got: Vec<i64> = run.drain()?.into_iter().flatten().collect();
        got.sort_unstable();
        assert_eq!(got, vec![1, 2], "{input}");
    }
    Ok(())
}

#[test]
fn the_file_source_names_itself_and_refuses_what_is_not_its_own() -> TestResult {
    let store = Arc::new(MemStore::default());
    for (i, name) in ["in/a", "in/b", "in/c"].iter().enumerate() {
        store.put(name, 10, 1_000 + i as i64, i as i64);
    }
    let source = source(&store, &[])?;
    assert!(format!("{source:?}").contains("FileSource"));
    assert_eq!(source.id(), SourceId(0));
    assert_eq!(source.schema().fields().len(), 1);
    assert!(source.replayable());
    assert!(!source.committed_is_destructive());
    let split = now(source.splits())?.remove(0);
    assert_eq!(split, SplitId::new("0"));
    let first = now(source.initial_offset(split.clone(), true))?;
    // Every limit at once holds: two files, a byte budget, and a row count the source ignores.
    let limit = ReadLimit::Composite(vec![
        ReadLimit::MaxFiles(2),
        ReadLimit::MaxBytes(1_000),
        ReadLimit::MaxRows(1),
        ReadLimit::SourceDefault,
        ReadLimit::Composite(vec![ReadLimit::MaxFiles(1)]),
    ]);
    let ends = now(source.latest_offset(&Offsets::from([(split.clone(), first.clone())]), &limit))?;
    let end = ends.get(&split).cloned().ok_or("no end")?;
    assert_ne!(end, first);
    // An offset of another version is not read.
    let foreign = SourceOffset::new(first.version + 1, &first.bytes);
    assert!(now(source.read_units(split.clone(), foreign.clone(), Some(end.clone()))).is_err());
    assert!(now(source.latest_offset(&Offsets::from([(split.clone(), foreign)]), &limit)).is_err());
    // A unit that is not a file read unit.
    let junk = krishiv_stream::ReadUnit {
        split: split.clone(),
        index: 0,
        version: 1,
        descriptor: Arc::from(&b"junk"[..]),
    };
    assert!(now(source.reader(junk)).is_err());
    // The continuous profile is not served; a commit of the offsets only trims the log.
    assert!(source.combine_positions(split.clone(), &[]).is_err());
    now(source.committed(&Offsets::from([(split, end)])))?;
    Ok(())
}

/// A batch of Spark's sink log naming the store's relative `paths`, as a local sink writes
/// them: absolute URIs, resolved against the working directory.
fn sink_batch(paths: &[&str]) -> String {
    let cwd = std::env::current_dir().unwrap_or_default();
    let entries = paths.iter().map(|path| {
        let path = uri_path(&cwd.join(path).display().to_string());
        let entry = serde_json::json!({"path": format!("file://{path}"), "action": "add"});
        format!("\n{entry}")
    });
    format!("v1{}", entries.collect::<String>())
}

/// Spark 4.2.0: a stream over a file sink's output reads the files the log lists.
#[test]
fn a_sink_log_limits_the_stream_to_its_files() -> TestResult {
    let store = Arc::new(MemStore::default());
    store.put("w/out/part-0", 10, 1, 1);
    store.put("w/out/stray", 10, 2, 9);
    store.put_text("w/out/_spark_metadata/0", &sink_batch(&["w/out/part-0"]));
    let mut run = Run::new(source_at(&store, &[], "w/out")?)?;
    assert_eq!(run.drain()?, vec![vec![1]]);
    // A file the sink commits later is read; one it does not is not.
    store.put("w/out/part-1", 10, 3, 2);
    store.put("w/out/stray-1", 10, 4, 9);
    store.put_text("w/out/_spark_metadata/1", &sink_batch(&["w/out/part-1"]));
    assert_eq!(run.drain()?, vec![vec![2]]);
    Ok(())
}

/// Spark 4.2.0 (golden `foreign-hidden-staging-directory`): a logged file is read wherever it
/// lies; the hidden-name rule is for plain listings. A missing one is an error.
#[test]
fn a_logged_file_under_a_hidden_directory_is_read() -> TestResult {
    let store = Arc::new(MemStore::default());
    store.put("w/out/_stage/p=1/part-0", 10, 1, 1);
    store.put("w/out/.staging/part-1", 10, 2, 2);
    store.put("w/out/_stage/stray", 10, 3, 9);
    store.put_text(
        "w/out/_spark_metadata/0",
        &sink_batch(&["w/out/_stage/p=1/part-0", "w/out/.staging/part-1"]),
    );
    let mut run = Run::new(source_at(&store, &[], "w/out")?)?;
    assert_eq!(run.drain()?, vec![vec![1, 2]]);
    store.put_text(
        "w/out/_spark_metadata/1",
        &sink_batch(&["w/out/_stage/gone"]),
    );
    let error = run
        .drain()
        .map_or_else(|e| e.to_string(), |d| format!("{d:?}"));
    assert!(error.contains("FILE_NOT_EXIST"), "{error}");
    Ok(())
}

/// A logged file that is missing was read only if its own path was, not another of its name.
#[test]
fn a_missing_logged_file_is_not_excused_by_a_namesake() -> TestResult {
    let store = Arc::new(MemStore::default());
    store.put("w/out/a/part-0", 10, 1, 1);
    store.put_text("w/out/_spark_metadata/0", &sink_batch(&["w/out/a/part-0"]));
    let mut run = Run::new(source_at(&store, &[], "w/out")?)?;
    assert_eq!(run.drain()?, vec![vec![1]]);
    store.put_text("w/out/_spark_metadata/1", &sink_batch(&["w/out/b/part-0"]));
    let error = run
        .drain()
        .map_or_else(|e| e.to_string(), |d| format!("{d:?}"));
    assert!(error.contains("FILE_NOT_EXIST"), "{error}");
    Ok(())
}

/// A sink that has created its log and committed nothing has no rows yet.
#[test]
fn an_empty_sink_log_directory_reads_nothing() -> TestResult {
    let store = Arc::new(MemStore::default());
    store.put("w/out/part-0", 10, 1, 1);
    store.put_text("w/out/_spark_metadata/", "");
    let mut run = Run::new(source_at(&store, &[], "w/out")?)?;
    assert!(run.drain()?.is_empty());
    store.put_text("w/out/_spark_metadata/0", &sink_batch(&["w/out/part-0"]));
    assert_eq!(run.drain()?, vec![vec![1]]);
    Ok(())
}

/// `fileStreamSink.ignoreMetadata` reads the directory as any other.
#[test]
fn an_ignored_sink_log_leaves_every_file() -> TestResult {
    let store = Arc::new(MemStore::default());
    store.put("w/out/part-0", 10, 1, 1);
    store.put("w/out/stray", 10, 2, 9);
    store.put_text("w/out/_spark_metadata/0", &sink_batch(&["w/out/part-0"]));
    let source = source_at(&store, &[], "w/out")?.with_sink_log_conf(true, 10);
    assert_eq!(Run::new(source)?.drain()?, vec![vec![1, 9]]);
    Ok(())
}

/// Spark 4.2.0 refuses to clean up a sink's output.
#[test]
fn a_sink_log_refuses_clean_source() -> TestResult {
    let store = Arc::new(MemStore::default());
    store.put("w/out/part-0", 10, 1, 1);
    store.put_text("w/out/_spark_metadata/0", &sink_batch(&["w/out/part-0"]));
    let source = source_at(&store, &[("cleanSource", "delete")], "w/out")?;
    let error = Run::new(source)?.drain().err().ok_or("no error")?;
    // The message does not carry the name of a legacy class.
    let error = error.downcast::<KrishivError>()?;
    assert_eq!(error.error_class(), ErrorClass::LegacyErrorTemp2261);
    assert!(
        error
            .message()
            .contains("Clean up source files is not supported")
    );
    Ok(())
}

/// S4 §3.2 (GOLD-S `4.availableNow_file_maxFiles1`: three files, `maxFilesPerTrigger=1`, three
/// batches): `AvailableNow` reads the files listed at the run's start, by the read limit; a file
/// added after the start is not read in the run. A cut before the listing is refused.
#[test]
fn available_now_reads_the_files_listed_at_the_start_by_the_limit() -> TestResult {
    let store = Arc::new(MemStore::default());
    for i in 0..3 {
        store.put(&format!("in/f{i}.json"), 100, 1000 + i, i);
    }
    let source = source(&store, &[])?;
    assert!(source.supports_available_now());
    let split = SplitId::new("0");
    let mut offsets = Offsets::from([(
        split.clone(),
        now(source.initial_offset(split.clone(), true))?,
    )]);
    assert!(now(source.latest_offset_until(&offsets, &ReadLimit::All, &offsets)).is_err());
    let targets = now(source.prepare_available_now(&offsets))?;
    store.put("in/late.json", 100, 2000, 99);
    let mut batches = Vec::new();
    loop {
        let end = now(source.latest_offset_until(&offsets, &ReadLimit::MaxFiles(1), &targets))?;
        if end == offsets {
            break;
        }
        let units = now(source.read_units(
            split.clone(),
            offsets[&split].clone(),
            Some(end[&split].clone()),
        ))?;
        batches.push(units.len());
        now(source.committed(&end))?;
        offsets = end;
        assert!(batches.len() <= 3, "{batches:?}");
    }
    assert_eq!(batches, [1, 1, 1]);
    // The late file is still there for the next run.
    let next = now(source.latest_offset(&offsets, &ReadLimit::All))?;
    assert_ne!(next, offsets);
    Ok(())
}

/// `AvailableNow` over a sink's output lists through the sink log: the logged files are read,
/// also under a hidden directory, and visible files the log does not name are not.
#[test]
fn available_now_over_a_sink_output_reads_the_logged_files_only() -> TestResult {
    let store = Arc::new(MemStore::default());
    store.put("w/out/_stage/part-0", 10, 1, 1);
    store.put("w/out/.staging/part-1", 10, 2, 2);
    store.put("w/out/stray", 10, 3, 9);
    store.put_text(
        "w/out/_spark_metadata/0",
        &sink_batch(&["w/out/_stage/part-0", "w/out/.staging/part-1"]),
    );
    let source = source_at(&store, &[], "w/out")?;
    let split = SplitId::new("0");
    let offsets = Offsets::from([(
        split.clone(),
        now(source.initial_offset(split.clone(), true))?,
    )]);
    let targets = now(source.prepare_available_now(&offsets))?;
    let end = now(source.latest_offset_until(&offsets, &ReadLimit::All, &targets))?;
    let units = now(source.read_units(
        split.clone(),
        offsets[&split].clone(),
        Some(end[&split].clone()),
    ))?;
    let paths: Vec<String> = source.log().into_iter().flatten().map(|f| f.path).collect();
    assert_eq!(paths, ["w/out/_stage/part-0", "w/out/.staging/part-1"]);
    assert_eq!(units.len(), 2);
    Ok(())
}

/// The cuts of an `AvailableNow` run come from the files listed at its start, as Spark's
/// `allFilesForTriggerAvailableNow`: a file deleted meanwhile is still cut and its read fails, so
/// it is not dropped without a word.
#[test]
fn available_now_still_cuts_a_listed_file_that_vanished() -> TestResult {
    let store = Arc::new(MemStore::default());
    for i in 0..3 {
        store.put(&format!("in/f{i}.json"), 100, 1000 + i, i);
    }
    let source = source(&store, &[])?;
    let split = SplitId::new("0");
    let mut offsets = Offsets::from([(
        split.clone(),
        now(source.initial_offset(split.clone(), true))?,
    )]);
    let targets = now(source.prepare_available_now(&offsets))?;
    now(store.delete("in/f1.json"))?;
    let mut batches = Vec::new();
    let mut failed = Vec::new();
    while batches.len() <= 3 {
        let end = now(source.latest_offset_until(&offsets, &ReadLimit::MaxFiles(1), &targets))?;
        if end == offsets {
            break;
        }
        let units = now(source.read_units(
            split.clone(),
            offsets[&split].clone(),
            Some(end[&split].clone()),
        ))?;
        batches.push(units.len());
        for unit in units {
            let mut reader = now(source.reader(unit))?;
            failed.push(now(reader.next()).is_err());
        }
        offsets = end;
    }
    assert_eq!(batches, [1, 1, 1]);
    assert_eq!(failed, [false, true, false]);
    Ok(())
}

/// A cut the read limit held back is not the head: files wait behind it.
#[test]
fn the_head_is_known_only_when_a_cut_took_every_listed_file() -> TestResult {
    let store = Arc::new(MemStore::default());
    four_files(&store);
    let src = source(&store, &[("maxFilesPerTrigger", "3")])?;
    let mut at = Offsets::new();
    for split in now(src.splits())? {
        let offset = now(src.initial_offset(split.clone(), true))?;
        at.insert(split, offset);
    }
    let first = now(src.latest_offset(&at, &ReadLimit::SourceDefault))?;
    assert_eq!(src.head(&first), None);
    let second = now(src.latest_offset(&first, &ReadLimit::SourceDefault))?;
    assert_eq!(src.head(&second), Some(second.clone()));
    for (split, end) in &second {
        assert!(src.reached(split, end, end) && !src.reached(split, &first[split], end));
    }
    Ok(())
}
