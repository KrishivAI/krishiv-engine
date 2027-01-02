// SPDX-License-Identifier: Apache-2.0
//! `krishiv.fileSource.dedupKeys` and `dedupWindow` on the source's side: the options, the hidden column with the
//! arrival time, and that a batch read again has the time it had at first.
//!
//! These options are Krishiv's own, so there is no Spark golden: the expected behaviour is that of the design note
//! `0.4-cloudfiles-parity.md`, section 6.

use std::collections::BTreeMap;
use std::error::Error;
use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::Result as ExecResult;
use krishiv_stream::checkpoint_root::CheckpointRoot;
use krishiv_stream::sources::arrival::{ARRIVAL_COLUMN, DEDUP_KEYS, DEDUP_WINDOW};
use krishiv_stream::sources::cloud_files::CloudFilesOptions;
use krishiv_stream::sources::file::{
    FileDecoder, FileEntry, FileSource, FileSourceOptions, FileStore,
};
use krishiv_stream::{ReadLimit, ReadUnit, SplitEvent, StreamSource, WriterId};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};
use object_store::memory::InMemory;
use object_store::path::Path;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const FORMAT: &str = "cloudFiles";

fn now<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    loop {
        let polled = future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()));
        if let Poll::Ready(out) = polled {
            return out;
        }
    }
}

fn parse(pairs: &[(&str, &str)]) -> ExecResult<CloudFilesOptions> {
    let format = [("cloudFiles.format", "json")];
    let pairs = format.iter().chain(pairs);
    let options: BTreeMap<String, String> = pairs
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    CloudFilesOptions::parse("in", &options)
}

/// The options with deduplication by `id` for an hour, or without it.
fn options(dedup: bool) -> ExecResult<FileSourceOptions> {
    let pairs = [(DEDUP_KEYS, "id"), (DEDUP_WINDOW, "1h")];
    Ok(parse(if dedup { &pairs } else { &[] })?.source)
}

fn message<T>(result: ExecResult<T>) -> String {
    result.err().map(|e| e.to_string()).unwrap_or_default()
}

/// The input directory. A file's only row has the file's path as its `id`.
#[derive(Debug, Default)]
struct Dir(Mutex<Vec<FileEntry>>);

impl Dir {
    fn put(&self, name: &str) {
        if let Ok(mut files) = self.0.lock() {
            let modified_ms = i64::try_from(files.len()).unwrap_or(0);
            files.push(FileEntry {
                path: format!("in/{name}"),
                size: 1,
                modified_ms,
            });
        }
    }
}

impl FileStore for Dir {
    fn is_dir<'a>(&'a self, _: &'a str) -> BoxFuture<'a, ExecResult<bool>> {
        ready(Ok(false)).boxed()
    }

    fn list(&self) -> BoxFuture<'_, ExecResult<Vec<FileEntry>>> {
        ready(Ok(self.0.lock().map(|f| f.clone()).unwrap_or_default())).boxed()
    }
    fn read<'a>(&'a self, _: &'a str) -> BoxFuture<'a, ExecResult<Vec<u8>>> {
        ready(Ok(Vec::new())).boxed()
    }
    fn stat<'a>(&'a self, path: &'a str) -> BoxFuture<'a, ExecResult<Option<FileEntry>>> {
        let found = |f: &Vec<FileEntry>| f.iter().find(|e| e.path == path).cloned();
        ready(Ok(self.0.lock().ok().and_then(|f| found(&f)))).boxed()
    }
    fn delete<'a>(&'a self, _: &'a str) -> BoxFuture<'a, ExecResult<()>> {
        ready(Ok(())).boxed()
    }
    fn rename<'a>(&'a self, _: &'a str, _: &'a str) -> BoxFuture<'a, ExecResult<()>> {
        ready(Ok(())).boxed()
    }
}

fn failed(error: &dyn Error) -> KrishivError {
    InternalError {
        message: error.to_string(),
    }
    .into()
}

fn data_schema(name: &str) -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new(name, DataType::Utf8, true)]))
}

fn source_of(column: &str, dir: &Arc<Dir>, options: FileSourceOptions) -> ExecResult<FileSource> {
    let schema = data_schema(column);
    let data = Arc::clone(&schema);
    let decoder: FileDecoder = Arc::new(move |path: &str, _: &[u8]| {
        let ids = Arc::new(StringArray::from(vec![path])) as ArrayRef;
        let rows = RecordBatch::try_new(Arc::clone(&data), vec![ids]);
        rows.map(Batch::new).map_err(|e| failed(&e))
    });
    let store = Arc::clone(dir) as Arc<dyn FileStore>;
    FileSource::new(SourceId(3), schema, store, decoder, options, "in")
}

/// A query's input over several runs: the directory, the checkpoint and a clock in milliseconds.
struct Input {
    dir: Arc<Dir>,
    root: CheckpointRoot,
    clock: Arc<AtomicI64>,
}

impl Input {
    fn new() -> Self {
        Self {
            dir: Arc::default(),
            root: CheckpointRoot::new(Arc::new(InMemory::new()), Path::from("cp")),
            clock: Arc::default(),
        }
    }

    fn at(&self, clock_ms: i64) {
        self.clock.store(clock_ms, Ordering::Relaxed);
    }

    /// A start of the query whose newest committed log batch is `position`.
    fn start(&self, dedup: bool, position: i64) -> TestResult<FileSource> {
        let clock = Arc::clone(&self.clock);
        let source = source_of("id", &self.dir, options(dedup)?)?
            .with_log(self.root.clone(), WriterId::random())
            .with_clock(Arc::new(move || clock.load(Ordering::Relaxed)));
        now(source.open(position))?;
        Ok(source)
    }
}

fn zero() -> SplitId {
    SplitId::new("0")
}

fn begin(source: &FileSource) -> TestResult<SourceOffset> {
    Ok(now(source.initial_offset(zero(), true))?)
}

/// The end of the next batch after `from`.
fn cut(source: &FileSource, from: &SourceOffset) -> TestResult<SourceOffset> {
    let from = BTreeMap::from([(zero(), from.clone())]);
    let mut end = now(source.latest_offset(&from, &ReadLimit::All))?;
    Ok(end.remove(&zero()).ok_or("no split")?)
}

fn units(source: &FileSource, from: &SourceOffset, to: &SourceOffset) -> TestResult<Vec<ReadUnit>> {
    Ok(now(source.read_units(
        zero(),
        from.clone(),
        Some(to.clone()),
    ))?)
}

/// The files read between two offsets, each with the arrival time of its row in microseconds.
fn read(
    source: &FileSource,
    from: &SourceOffset,
    to: &SourceOffset,
) -> TestResult<Vec<(String, i64)>> {
    let mut rows = Vec::new();
    for unit in units(source, from, to)? {
        let mut reader = now(source.reader(unit))?;
        while let SplitEvent::Data(batch) = now(reader.next())? {
            let data = batch.data();
            assert_eq!(data.schema(), source.schema(), "the promised schema");
            let ids = data.column(0).as_string::<i32>();
            let times = data.column(1).as_primitive::<TimestampMicrosecondType>();
            for row in 0..data.num_rows() {
                let id = ids.value(row).trim_start_matches("in/").to_owned();
                rows.push((id, times.value(row)));
            }
        }
    }
    rows.sort();
    Ok(rows)
}

fn row(name: &str, arrival_us: i64) -> (String, i64) {
    (name.to_owned(), arrival_us)
}

#[test]
fn both_options_are_needed_and_checked() -> TestResult {
    assert!(parse(&[])?.source.dedup.is_none());
    assert!(options(true)?.dedup.is_some());
    // Names of options do not depend on case.
    let upper = [
        ("KRISHIV.FILESOURCE.DEDUPKEYS", "a, b"),
        ("krishiv.filesource.dedupwindow", "10m"),
    ];
    assert!(parse(&upper)?.source.dedup.is_some());
    for (pairs, reason) in [
        (vec![(DEDUP_KEYS, "id")], DEDUP_WINDOW),
        (vec![(DEDUP_WINDOW, "1h")], DEDUP_KEYS),
        (
            vec![(DEDUP_KEYS, "a,,b"), (DEDUP_WINDOW, "1h")],
            "separated by commas",
        ),
        (
            vec![(DEDUP_KEYS, ""), (DEDUP_WINDOW, "1h")],
            "separated by commas",
        ),
        (
            vec![(DEDUP_KEYS, "a,b,a"), (DEDUP_WINDOW, "1h")],
            "'a' twice",
        ),
        (
            vec![(DEDUP_KEYS, "a"), (DEDUP_WINDOW, "0s")],
            "at least 1 ms",
        ),
        (
            vec![(DEDUP_KEYS, "a"), (DEDUP_WINDOW, "-1h")],
            "at least 1 ms",
        ),
        (
            vec![(DEDUP_KEYS, "a"), (DEDUP_WINDOW, "soon")],
            "at least 1 ms",
        ),
    ] {
        let text = message(parse(&pairs));
        assert!(text.contains(reason), "{pairs:?} gives {text:?}");
    }
    Ok(())
}

#[test]
fn the_keys_are_looked_up_in_the_data() -> TestResult {
    let utf8 = |name: &str| Field::new(name, DataType::Utf8, true);
    let schema = Schema::new(vec![utf8("v"), utf8("Id"), utf8("k"), utf8("K")]);
    let find = |keys: &str, case_sensitive| {
        let parsed = parse(&[(DEDUP_KEYS, keys), (DEDUP_WINDOW, "1h")])?;
        let dedup = parsed.source.dedup.expect("the option is on");
        let parts = dedup.key_parts(FORMAT, &schema, case_sensitive)?;
        Ok(parts.into_iter().map(|p| p.ordinal).collect::<Vec<_>>())
    };
    assert_eq!(find("id,v", false)?, [1, 0]);
    assert_eq!(find("K,k", true)?, [3, 2]);
    for (keys, case_sensitive, reason) in [
        ("id", true, "no column 'id'"),
        ("k", false, "more than one column 'k'"),
        ("id,ID", false, "twice"),
        (ARRIVAL_COLUMN, true, "no column"),
    ] {
        let text = message(find(keys, case_sensitive));
        assert!(text.contains(reason), "{keys} gives {text:?}");
    }
    Ok(())
}

#[test]
fn the_arrival_column_is_there_only_with_the_option() -> TestResult {
    let dir = Arc::default();
    let plain = source_of("id", &dir, options(false)?)?;
    assert_eq!(plain.schema(), data_schema("id"));
    let schema = source_of("id", &dir, options(true)?)?.schema();
    let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["id", ARRIVAL_COLUMN]);
    // Data that has this column itself.
    let clash = source_of("_Krishiv_Arrival", &dir, options(true)?);
    assert!(message(clash).contains(ARRIVAL_COLUMN));
    Ok(())
}

#[test]
fn every_row_has_the_time_its_batch_was_cut() -> TestResult {
    let input = Input::new();
    let source = input.start(true, -1)?;
    let from = begin(&source)?;
    input.dir.put("a");
    input.dir.put("b");
    input.at(1_000);
    let one = cut(&source, &from)?;
    assert_eq!(
        read(&source, &from, &one)?,
        [row("a", 1_000_000), row("b", 1_000_000)]
    );
    input.dir.put("c");
    input.at(2_000);
    let two = cut(&source, &one)?;
    assert_eq!(read(&source, &one, &two)?, [row("c", 2_000_000)]);
    // An epoch over both batches: its rows arrive together, at the time of the last one.
    let both: Vec<_> = read(&source, &from, &two)?
        .into_iter()
        .map(|r| r.1)
        .collect();
    assert_eq!(both, [2_000_000; 3]);
    Ok(())
}

/// The operator refuses time that goes back, so a clock that does must not reach it.
#[test]
fn arrival_never_goes_back() -> TestResult {
    let input = Input::new();
    let source = input.start(true, -1)?;
    let from = begin(&source)?;
    input.dir.put("a");
    input.at(5_000);
    let one = cut(&source, &from)?;
    input.dir.put("b");
    input.at(3_000);
    let two = cut(&source, &one)?;
    assert_eq!(read(&source, &one, &two)?, [row("b", 5_000_000)]);
    // Nor after a restart.
    drop(source);
    let source = input.start(true, 1)?;
    input.dir.put("c");
    let three = cut(&source, &two)?;
    assert_eq!(read(&source, &two, &three)?, [row("c", 5_000_000)]);
    Ok(())
}

/// A batch whose log entry was written before a crash is read again with its first arrival time.
#[test]
fn a_replayed_batch_keeps_its_arrival() -> TestResult {
    let input = Input::new();
    let source = input.start(true, -1)?;
    let from = begin(&source)?;
    input.dir.put("a");
    input.at(1_000);
    let end = cut(&source, &from)?;
    drop(source);
    input.at(9_000);
    let source = input.start(true, -1)?;
    let again = cut(&source, &from)?;
    assert_eq!(again, end);
    assert_eq!(read(&source, &from, &again)?, [row("a", 1_000_000)]);
    Ok(())
}

/// The time is in the log of a query without deduplication too, so the option can be turned on later.
#[test]
fn the_option_can_be_turned_on_for_an_old_log() -> TestResult {
    let input = Input::new();
    let source = input.start(false, -1)?;
    let from = begin(&source)?;
    input.dir.put("a");
    input.at(1_000);
    let end = cut(&source, &from)?;
    let plain = units(&source, &from, &end)?;
    assert_eq!(plain.len(), 1);
    drop(source);
    let source = input.start(true, 0)?;
    assert_eq!(read(&source, &from, &end)?, [row("a", 1_000_000)]);
    // A unit of the other kind has another layout and is refused, not misread.
    for unit in plain {
        assert!(now(source.reader(unit)).is_err());
    }
    let stamped = units(&source, &from, &end)?;
    let without = input.start(false, 0)?;
    for unit in stamped {
        assert!(now(without.reader(unit)).is_err());
    }
    Ok(())
}
