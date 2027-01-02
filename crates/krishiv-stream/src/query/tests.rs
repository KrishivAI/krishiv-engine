// SPDX-License-Identifier: Apache-2.0
//! Whole runs of a stateless query over an object-store checkpoint: a first run, a restart, a
//! failed `foreachBatch` replayed, a cancel, and the refusals at start.

mod stateful;
mod watermark;

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::future::{BoxFuture, FutureExt as _};
use krishiv_memory::SystemClock;
use krishiv_plan_codec::ReaderFeatures;
use krishiv_state::StateSnapshot;
use krishiv_types::stream::{QueryId, SourceId, SourceOffset, SplitId};
use object_store::memory::InMemory;
use object_store::path::Path;

use super::*;
use crate::coordinator::drive::{OperatorNoData, Progress};
use crate::generation::{OnCorruptCheckpoint, VerifyDepth, VerifyOutcome};
use crate::local::tests::{rows, runtime, sink_id, values};
use crate::lower::tests::{leaf, lowered};
use crate::recovery::{StartEntry, VerifyError, WriterClaim};
use crate::sinks::foreach::{ForeachBatchSink, ForeachSink, ForeachWriter};
use crate::sinks::memory::{MemorySink, MemoryTables, OutputMode};
use crate::source::{ReadUnit, SplitReader, StreamSource};
use crate::source_ids::PlanSources;
use crate::sources::memory::MemorySource;

struct Checks;

impl StartChecks for Checks {
    fn check_plan(&self, _manifest: &Manifest) -> Result<(), KrishivError> {
        Ok(())
    }

    fn check_fall_back(&self, _: &Manifest, _: bool) -> Result<(), KrishivError> {
        Ok(())
    }

    fn ancestry_depth(&self, _snapshot: &StateSnapshot) -> Option<u16> {
        None
    }

    async fn verify(&self, _: &StateSnapshot, _: VerifyDepth) -> Result<(), VerifyError> {
        Ok(())
    }
}

impl RunState for Checks {}

/// The real clock, with every warning kept.
#[derive(Default)]
struct Env {
    warns: Mutex<Vec<String>>,
}

impl DriverEnv for Env {
    fn now_ms(&self) -> i64 {
        1_765_000_000_000
    }

    fn sleep_until(&self, _at_ms: i64) -> BoxFuture<'_, ()> {
        tokio::task::yield_now().boxed()
    }

    fn operators(&self) -> Vec<OperatorNoData> {
        Vec::new()
    }

    fn progress(&self, _progress: Progress) {}

    fn warn(&self, message: &str) {
        self.warns.lock().unwrap().push(message.to_owned());
    }

    fn info(&self, _message: &str) {}
}

/// One checkpoint and one source, kept across the runs of a test.
struct Query {
    source: Arc<MemorySource>,
    root: CheckpointRoot,
}

impl Query {
    fn new() -> Self {
        let schema = rows(&[]).schema();
        Self {
            source: Arc::new(MemorySource::new(SourceId(0), schema)),
            root: CheckpointRoot::new(Arc::new(InMemory::new()), Path::from("q")),
        }
    }

    fn run(&self, sink: Arc<dyn StreamSink>, trigger: StreamTrigger) -> QueryRun {
        let source: Arc<dyn crate::source::StreamSource> = Arc::<MemorySource>::clone(&self.source);
        let (query, executor) = runtime();
        QueryRun {
            lowered: lowered(leaf(), source, vec![0]).unwrap(),
            sink,
            sink_id: sink_id(),
            trigger,
            source: SourceFacts {
                id: SourceId(0),
                name: "memory".to_owned(),
                supports_available_now: true,
                read_limit: None,
            },
            limit: ReadLimit::SourceDefault,
            parallelism: 2,
            settings: BTreeMap::new(),
            spark_line: "4.2".to_owned(),
            root: self.root.clone(),
            metadata: CheckpointMetadata {
                query_id: QueryId(7),
                created_at_ms: 1,
            },
            start: StartConfig {
                on_corrupt_checkpoint: OnCorruptCheckpoint::Previous,
                verify_state: VerifyDepth::Structure,
                max_failed_starts: 100,
                max_ancestors: 64,
                destructive_hold_back: false,
                state_format_version: 1,
                state_backends: vec!["memory".to_owned()],
                key_group_hash: 1,
                key_groups: 128,
                plan_features: ReaderFeatures::all(),
                sources: PlanSources::Unnamed(1),
                started_at_ms: 1_765_000_000_000,
                claim: WriterClaim::default(),
            },
            key_group_ranges: 2,
            plan_features: BTreeSet::new(),
            query,
            executor,
            clock: Arc::new(SystemClock::default()),
        }
    }

    async fn available_now(&self, sink: Arc<dyn StreamSink>) -> Result<DriveEnd, KrishivError> {
        let run = self.run(sink, StreamTrigger::AvailableNow);
        run_query(run, &Checks, &Env::default(), |_| {}).await
    }

    async fn names(&self, folder: &str) -> Vec<String> {
        let store: &dyn CheckpointStore = &self.root;
        store.list(folder).await.unwrap()
    }

    async fn end(&self, generation: u32) -> GenerationEnd {
        let log = CheckpointLog::new(self.root.clone(), WriterId::random());
        log.end(generation).await.unwrap().unwrap().unwrap()
    }
}

/// A `foreachBatch` that keeps every batch it is given and fails while `fail` is set.
#[derive(Default)]
struct Calls {
    seen: Mutex<Vec<(u64, Vec<i64>)>>,
    fail: AtomicBool,
}

impl Calls {
    fn sink(self: &Arc<Self>) -> Arc<dyn StreamSink> {
        let calls = Arc::clone(self);
        Arc::new(ForeachBatchSink::new(
            sink_id(),
            Arc::new(move |epoch: u64, batches: &[RecordBatch]| {
                let mut rows = values(batches);
                rows.sort_unstable();
                calls.seen.lock().unwrap().push((epoch, rows));
                if calls.fail.load(Ordering::SeqCst) {
                    return Err("the function failed".to_owned());
                }
                Ok(())
            }),
        ))
    }

    fn seen(&self) -> Vec<(u64, Vec<i64>)> {
        self.seen.lock().unwrap().clone()
    }
}

/// Keeps what it is told and how many epochs had run by then, and answers with an error when `refuse` is set.
#[derive(Default)]
struct Observer {
    calls: Arc<Calls>,
    told: Mutex<Vec<(StartOutcome, usize)>>,
    refuse: bool,
}

impl StartObserver for Observer {
    fn start_ended(&self, outcome: StartOutcome) -> BoxFuture<'_, Result<(), KrishivError>> {
        let epochs = self.calls.seen().len();
        self.told.lock().unwrap().push((outcome, epochs));
        let answer = if self.refuse {
            Err(InternalError {
                message: "nobody wants the run".to_owned(),
            }
            .into())
        } else {
            Ok(())
        };
        std::future::ready(answer).boxed()
    }
}

impl Observer {
    async fn run(&self, query: &Query, token: Option<u64>) -> Result<DriveEnd, KrishivError> {
        let mut run = query.run(self.calls.sink(), StreamTrigger::AvailableNow);
        run.start.claim.token = token;
        run_query_observed(run, &Checks, &Env::default(), self, |_| {}).await
    }

    fn told(&self) -> Vec<(StartOutcome, usize)> {
        self.told.lock().unwrap().clone()
    }
}

#[tokio::test]
async fn an_observer_is_told_of_the_start_once_and_before_the_first_epoch() {
    let query = Query::new();
    let observer = Observer::default();
    query.source.add(rows(&[1, 2])).unwrap();
    observer.run(&query, Some(4)).await.unwrap();
    assert_eq!(observer.calls.seen()[0], (0, vec![1, 2]));
    let told = observer.told();
    assert_eq!(told.len(), 1);
    let (outcome, epochs) = &told[0];
    assert_eq!(*epochs, 0);
    assert_eq!(outcome.entry, StartEntry::Written { slot: 0 });
    // A user's function cannot refuse an older writer.
    let report = outcome.report.as_ref().unwrap();
    assert_eq!(report.sinks, BTreeMap::from([(sink_id(), false)]));
}

#[tokio::test]
async fn an_observers_error_ends_the_run_before_an_epoch() {
    let query = Query::new();
    let observer = Observer {
        refuse: true,
        ..Observer::default()
    };
    query.source.add(rows(&[1])).unwrap();
    let error = observer.run(&query, None).await.unwrap_err();
    assert!(
        error.to_string().contains("nobody wants the run"),
        "{error}"
    );
    assert!(observer.calls.seen().is_empty());
    assert!(query.names("epochs/").await.is_empty());
    let end = query.end(0).await;
    assert!(matches!(end.reason, EndReason::Failed { .. }));

    // The next run is an ordinary start, which loses no row.
    query.available_now(observer.calls.sink()).await.unwrap();
    assert_eq!(observer.calls.seen()[0], (0, vec![1]));
}

#[tokio::test]
async fn a_refused_start_is_told_and_keeps_its_own_error() {
    let query = Query::new();
    query.source.add(rows(&[1])).unwrap();
    let first = Observer::default();
    first.run(&query, Some(5)).await.unwrap();
    let observer = Observer {
        refuse: true,
        ..Observer::default()
    };
    let error = observer.run(&query, Some(4)).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("KRISHIV_STREAM_WRITER_FENCED.LOWER_TOKEN"),
        "{error}"
    );
    let refused = StartOutcome {
        entry: StartEntry::NotWritten,
        report: None,
    };
    assert_eq!(observer.told(), [(refused, 0)]);
    assert!(observer.calls.seen().is_empty());
}

#[tokio::test]
async fn a_restart_continues_after_the_last_manifest() {
    let query = Query::new();
    let calls = Arc::new(Calls::default());
    query.source.add(rows(&[1, 2])).unwrap();
    let end = query.available_now(calls.sink()).await.unwrap();
    assert_eq!(end, DriveEnd::Terminated);
    assert_eq!(calls.seen()[0], (0, vec![1, 2]));
    let first = query.end(0).await;
    assert!(matches!(first.reason, EndReason::Graceful));
    // A `Structure` start without state owes no `Full` check (S0 §5.4 step 3a).
    assert_eq!(first.verify, VerifyOutcome::NotNeeded);
    assert!(first.last_manifest.is_some());
    let epochs = query.names("epochs/").await.len();
    assert_eq!(query.names("commits/").await.len(), epochs);

    query.source.add(rows(&[3])).unwrap();
    query.available_now(calls.sink()).await.unwrap();
    let all: Vec<i64> = calls
        .seen()
        .into_iter()
        .flat_map(|(_, rows)| rows)
        .collect();
    assert_eq!(all, vec![1, 2, 3], "no row is lost or given twice");
    let ids: Vec<u64> = calls.seen().into_iter().map(|(epoch, _)| epoch).collect();
    assert!(ids.windows(2).all(|w| w[0] < w[1]), "{ids:?}");
    assert!(query.end(1).await.last_manifest > first.last_manifest);
}

/// The failed epoch has a record and no manifest: the restart gives the same rows under the same
/// id, without the rows that came later.
#[tokio::test]
async fn a_failed_batch_is_replayed_with_its_record() {
    let query = Query::new();
    let calls = Arc::new(Calls::default());
    calls.fail.store(true, Ordering::SeqCst);
    query.source.add(rows(&[1, 2])).unwrap();
    let error = query.available_now(calls.sink()).await.unwrap_err();
    assert!(error.to_string().contains("the function failed"), "{error}");
    let end = query.end(0).await;
    let class = error.error_class().name().to_owned();
    assert!(matches!(end.reason, EndReason::Failed { error_class } if error_class == class));
    assert_eq!(end.last_manifest, None);
    assert_eq!(query.names("epochs/").await.len(), 1);
    assert!(query.names("commits/").await.is_empty());

    calls.fail.store(false, Ordering::SeqCst);
    query.source.add(rows(&[3])).unwrap();
    query.available_now(calls.sink()).await.unwrap();
    let seen = calls.seen();
    assert_eq!(seen[..2], [(0, vec![1, 2]), (0, vec![1, 2])]);
    assert_eq!(seen[2], (1, vec![3]));
}

/// A damaged marker counts as absent: the group is committed again and no epoch is lost.
#[tokio::test]
async fn a_damaged_marker_does_not_stop_a_restart() {
    let query = Query::new();
    let calls = Arc::new(Calls::default());
    query.source.add(rows(&[1])).unwrap();
    query.available_now(calls.sink()).await.unwrap();
    let newest = query.names("commits/").await.pop().unwrap();
    let store: &dyn CheckpointStore = &query.root;
    store.delete(&newest).await.unwrap();
    query.root.create(&newest, b"torn".to_vec()).await.unwrap();

    query.source.add(rows(&[2])).unwrap();
    query.available_now(calls.sink()).await.unwrap();
    let all: Vec<i64> = calls
        .seen()
        .into_iter()
        .flat_map(|(_, rows)| rows)
        .collect();
    assert_eq!(all, vec![1, 2]);
    // The damaged file is left as it is, and does not stop the next restart either.
    assert_eq!(store.read(&newest).await.unwrap().unwrap(), b"torn");
    query.source.add(rows(&[3])).unwrap();
    query.available_now(calls.sink()).await.unwrap();
    assert_eq!(calls.seen().last().unwrap().1, vec![3]);
}

#[tokio::test]
async fn a_cancelled_run_ends_gracefully() {
    let query = Query::new();
    let tables = MemoryTables::new();
    let sink = MemorySink::open(&tables, "t", sink_id(), OutputMode::Append, None).unwrap();
    let run = query.run(
        Arc::new(sink),
        StreamTrigger::ProcessingTime { interval_ms: 0 },
    );
    let env = Env::default();
    let end = run_query(run, &Checks, &env, |cancel| cancel.cancel()).await;
    assert_eq!(end.unwrap(), DriveEnd::Cancelled);
    assert!(matches!(query.end(0).await.reason, EndReason::Graceful));
    assert!(env.warns.lock().unwrap().is_empty());
}

/// The stop arrives while the function holds an epoch whose manifest is not written. Whether that
/// epoch counts as done or comes again, it comes with the same id and rows, and no row is lost.
#[tokio::test]
async fn a_stop_during_a_commit_loses_no_row() {
    let query = Query::new();
    let calls = Arc::new(Calls::default());
    query.source.add(rows(&[1, 2])).unwrap();
    let stop: Arc<Mutex<Option<LocalCancel>>> = Arc::default();
    let sink = {
        let (calls, stop) = (Arc::clone(&calls), Arc::clone(&stop));
        ForeachBatchSink::new(
            sink_id(),
            Arc::new(move |epoch: u64, batches: &[RecordBatch]| {
                let mut rows = values(batches);
                rows.sort_unstable();
                calls.seen.lock().unwrap().push((epoch, rows));
                stop.lock().unwrap().as_ref().expect("started").cancel();
                Ok(())
            }),
        )
    };
    let trigger = StreamTrigger::ProcessingTime { interval_ms: 0 };
    let run = query.run(Arc::new(sink), trigger);
    let started = |cancel| *stop.lock().unwrap() = Some(cancel);
    let end = run_query(run, &Checks, &Env::default(), started).await;
    assert_eq!(end.unwrap(), DriveEnd::Cancelled);
    assert_eq!(calls.seen(), [(0, vec![1, 2])]);

    query.source.add(rows(&[3])).unwrap();
    query.available_now(calls.sink()).await.unwrap();
    let mut epochs = BTreeMap::new();
    for (epoch, rows) in calls.seen() {
        let first = epochs.entry(epoch).or_insert_with(|| rows.clone());
        assert_eq!(*first, rows, "epoch {epoch} came again with other rows");
    }
    let all: Vec<i64> = epochs.into_values().flatten().collect();
    assert_eq!(all, [1, 2, 3]);
}

/// A `foreach` writer that ends the run from inside `process` and goes on for a while after it.
struct Slow {
    stop: Arc<Mutex<Option<LocalCancel>>>,
    /// Writers inside a call of the engine's.
    inside: Arc<AtomicUsize>,
}

impl ForeachWriter for Slow {
    fn open(&mut self, _partition: u32, _epoch: u64) -> Result<bool, String> {
        self.inside.fetch_add(1, Ordering::SeqCst);
        Ok(true)
    }

    fn process(&mut self, _batch: &RecordBatch, _row: usize) -> Result<(), String> {
        let stop = self.stop.lock().map_err(|e| e.to_string())?;
        stop.as_ref().ok_or("not started")?.cancel();
        drop(stop);
        std::thread::sleep(Duration::from_millis(300));
        Ok(())
    }

    fn close(&mut self, _error: Option<&str>) -> Result<(), String> {
        self.inside.fetch_sub(1, Ordering::SeqCst);
        Ok(())
    }
}

/// A new start must not write next to the old one's writer (S0 §2.7).
#[tokio::test]
async fn a_cancelled_run_waits_for_a_foreach_writer_inside_a_call() {
    let query = Query::new();
    query.source.add(rows(&[1, 2])).unwrap();
    let stop: Arc<Mutex<Option<LocalCancel>>> = Arc::default();
    let inside = Arc::new(AtomicUsize::new(0));
    let opened = Arc::new(AtomicBool::new(false));
    let sink = {
        let (stop, inside, opened) = (Arc::clone(&stop), Arc::clone(&inside), Arc::clone(&opened));
        ForeachSink::new(
            sink_id(),
            Arc::new(move || {
                opened.store(true, Ordering::SeqCst);
                Box::new(Slow {
                    stop: Arc::clone(&stop),
                    inside: Arc::clone(&inside),
                })
            }),
        )
    };
    let trigger = StreamTrigger::ProcessingTime { interval_ms: 0 };
    let run = query.run(Arc::new(sink), trigger);
    let started = |cancel| *stop.lock().unwrap() = Some(cancel);
    let end = run_query(run, &Checks, &Env::default(), started).await;
    assert_eq!(end.unwrap(), DriveEnd::Cancelled);
    assert!(opened.load(Ordering::SeqCst));
    assert_eq!(inside.load(Ordering::SeqCst), 0, "a writer is still inside");
}

/// The refusal comes before the checkpoint is touched, so a later start finds it empty.
#[tokio::test]
async fn a_continuous_trigger_is_refused_before_anything_is_written() {
    let query = Query::new();
    let calls = Arc::new(Calls::default());
    let run = query.run(
        calls.sink(),
        StreamTrigger::Continuous { interval_ms: 1000 },
    );
    let mut started = false;
    let refused = run_query(run, &Checks, &Env::default(), |_| started = true).await;
    let error = refused.unwrap_err().to_string();
    assert!(error.contains("continuous"), "{error}");
    assert!(!started);
    assert!(query.names("").await.is_empty());
}

/// A memory source that refuses the bounded triggers, as an inbox source does.
#[derive(Debug)]
struct Unbounded(Arc<MemorySource>);

type Offsets = BTreeMap<SplitId, SourceOffset>;

impl StreamSource for Unbounded {
    fn id(&self) -> SourceId {
        self.0.id()
    }
    fn schema(&self) -> SchemaRef {
        self.0.schema()
    }
    fn replayable(&self) -> bool {
        self.0.replayable()
    }
    fn refuses_bounded_triggers(&self) -> bool {
        true
    }
    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>, KrishivError>> {
        self.0.splits()
    }
    fn initial_offset(
        &self,
        split: SplitId,
        at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset, KrishivError>> {
        self.0.initial_offset(split, at_query_start)
    }
    fn latest_offset<'a>(
        &'a self,
        start: &'a Offsets,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<Offsets, KrishivError>> {
        self.0.latest_offset(start, limit)
    }
    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>, KrishivError>> {
        self.0.read_units(split, from, to)
    }
    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>, KrishivError>> {
        self.0.reader(unit)
    }
    fn combine_positions(
        &self,
        split: SplitId,
        units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset, KrishivError> {
        self.0.combine_positions(split, units)
    }
    fn committed<'a>(&'a self, offsets: &'a Offsets) -> BoxFuture<'a, Result<(), KrishivError>> {
        self.0.committed(offsets)
    }
    fn committed_is_destructive(&self) -> bool {
        self.0.committed_is_destructive()
    }
}

/// Such a run would end at once and report success without reading a message (design
/// 0.4-queues §3).
#[tokio::test]
async fn a_source_can_refuse_the_bounded_triggers() {
    for trigger in [StreamTrigger::AvailableNow, StreamTrigger::Once] {
        let query = Query::new();
        query.source.add(rows(&[1])).unwrap();
        let calls = Arc::new(Calls::default());
        let mut run = query.run(calls.sink(), trigger);
        let source = Arc::new(Unbounded(Arc::clone(&query.source)));
        run.lowered = lowered(leaf(), source, vec![0]).unwrap();
        let mut started = false;
        let refused = run_query(run, &Checks, &Env::default(), |_| started = true).await;
        let error = refused.unwrap_err();
        assert_eq!(error.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
        assert!(error.to_string().contains("AvailableNow"), "{error}");
        assert!(!started, "{trigger:?}");
        assert!(query.names("").await.is_empty(), "{trigger:?}");
    }
}

/// Only the bounded triggers are refused: with another one the same source starts.
#[tokio::test]
async fn a_source_that_refuses_the_bounded_triggers_runs_with_another() {
    let query = Query::new();
    let calls = Arc::new(Calls::default());
    let mut run = query.run(
        calls.sink(),
        StreamTrigger::ProcessingTime { interval_ms: 0 },
    );
    let source = Arc::new(Unbounded(Arc::clone(&query.source)));
    run.lowered = lowered(leaf(), source, vec![0]).unwrap();
    let mut started = false;
    let end = run_query(run, &Checks, &Env::default(), |cancel| {
        started = true;
        cancel.cancel();
    })
    .await;
    assert!(started && end.is_ok(), "{end:?}");
}

/// A source whose commit deletes what it read. It notes how many commit markers exist when it is told.
struct Destructive {
    inner: Arc<MemorySource>,
    root: CheckpointRoot,
    told: Mutex<Vec<usize>>,
}

impl std::fmt::Debug for Destructive {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Destructive").finish_non_exhaustive()
    }
}

impl StreamSource for Destructive {
    fn id(&self) -> SourceId {
        self.inner.id()
    }
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }
    fn replayable(&self) -> bool {
        self.inner.replayable()
    }
    fn refuses_bounded_triggers(&self) -> bool {
        self.inner.refuses_bounded_triggers()
    }
    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>, KrishivError>> {
        self.inner.splits()
    }
    fn initial_offset(
        &self,
        split: SplitId,
        at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset, KrishivError>> {
        self.inner.initial_offset(split, at_query_start)
    }
    fn latest_offset<'a>(
        &'a self,
        start: &'a Offsets,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<Offsets, KrishivError>> {
        self.inner.latest_offset(start, limit)
    }
    fn supports_available_now(&self) -> bool {
        self.inner.supports_available_now()
    }
    fn prepare_available_now<'a>(
        &'a self,
        start: &'a Offsets,
    ) -> BoxFuture<'a, Result<Offsets, KrishivError>> {
        self.inner.prepare_available_now(start)
    }
    fn latest_offset_until<'a>(
        &'a self,
        start: &'a Offsets,
        limit: &'a ReadLimit,
        until: &'a Offsets,
    ) -> BoxFuture<'a, Result<Offsets, KrishivError>> {
        self.inner.latest_offset_until(start, limit, until)
    }
    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>, KrishivError>> {
        self.inner.read_units(split, from, to)
    }
    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>, KrishivError>> {
        self.inner.reader(unit)
    }
    fn combine_positions(
        &self,
        split: SplitId,
        units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset, KrishivError> {
        self.inner.combine_positions(split, units)
    }
    fn committed<'a>(&'a self, offsets: &'a Offsets) -> BoxFuture<'a, Result<(), KrishivError>> {
        async move {
            let store: &dyn CheckpointStore = &self.root;
            let markers = store.list("commits/").await?.len();
            self.told.lock().unwrap().push(markers);
            self.inner.committed(offsets).await
        }
        .boxed()
    }
    fn committed_is_destructive(&self) -> bool {
        true
    }
}

/// Before the marker is durable a restart runs the epoch again, so the source must still hold its rows. The newest
/// epoch is held back too: a source is told of it only once a later one has committed.
#[tokio::test]
async fn a_destructive_source_is_told_only_after_the_marker_of_a_later_epoch() {
    let query = Query::new();
    let source = Arc::new(Destructive {
        inner: std::sync::Arc::<crate::sources::memory::MemorySource>::clone(&query.source),
        root: query.root.clone(),
        told: Mutex::default(),
    });
    for value in 1..=2 {
        query.source.add(rows(&[value])).unwrap();
        let calls = Arc::new(Calls::default());
        let mut run = query.run(calls.sink(), StreamTrigger::AvailableNow);
        run.lowered = lowered(
            leaf(),
            std::sync::Arc::<Destructive>::clone(&source),
            vec![0],
        )
        .unwrap();
        run_query(run, &Checks, &Env::default(), |_| {})
            .await
            .unwrap();
        let told = source.told.lock().unwrap().clone();
        let markers = query.names("commits/").await.len();
        assert!(markers >= 1, "run {value} committed nothing");
        assert!(told.iter().all(|seen| *seen >= 2), "{told:?}");
    }
}

/// A stop ends the loop, which then takes no more calls: closing the open group after it would fail the run.
#[tokio::test]
async fn a_stopped_run_ends_without_an_error() {
    let query = Query::new();
    query.source.add(rows(&[1])).unwrap();
    let calls = Arc::new(Calls::default());
    let run = query.run(
        calls.sink(),
        StreamTrigger::ProcessingTime { interval_ms: 0 },
    );
    let end = run_query(run, &Checks, &Env::default(), |cancel| cancel.stop()).await;
    assert!(matches!(end, Ok(DriveEnd::Stopped)), "{end:?}");
}

/// Spark pins `relevantSQLConfs` in the first record: a session that changed one later does not
/// change the query.
#[tokio::test]
async fn a_restart_keeps_the_pinned_settings() {
    let query = Query::new();
    let calls = Arc::new(Calls::default());
    let key = "spark.sql.shuffle.partitions";
    for (row, partitions) in [(1, "3"), (2, "5")] {
        query.source.add(rows(&[row])).unwrap();
        let mut run = query.run(calls.sink(), StreamTrigger::AvailableNow);
        run.settings.insert(key.to_owned(), partitions.to_owned());
        run_query(run, &Checks, &Env::default(), |_| {})
            .await
            .unwrap();
        let chain = [EpochId(0), EpochId(1)];
        let stored = Stored::read(&query.root, None, &chain).await.unwrap();
        assert_eq!(stored.newest().unwrap().conf[key], "3");
    }
}

#[test]
fn a_removed_source_is_named_with_the_epochs_replayed_without_it() {
    let named = SourceEntry {
        id: SourceId(3),
        name: Some("orders".to_owned()),
    };
    let unnamed = SourceEntry {
        id: SourceId(1),
        name: None,
    };
    let line = |entry, replayed: Option<(u64, u64)>| {
        removed_source_warning(entry, replayed.map(|(a, b)| (EpochId(a), EpochId(b))))
    };
    assert_eq!(
        line(&named, None),
        "the checkpoint's source `orders` (id 3) is no longer in the query; its id is not used again"
    );
    assert_eq!(
        line(&unnamed, Some((5, 5))),
        "the checkpoint's source (id 1) is no longer in the query; its id is not used again; \
         epoch 5 is replayed without its rows"
    );
    assert!(line(&named, Some((5, 7))).ends_with("epochs 5 to 7 are replayed without its rows"));
}
