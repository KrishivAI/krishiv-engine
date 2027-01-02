// SPDX-License-Identifier: Apache-2.0
//! Flows over a ready stream: no SQL text reads a stream of these tests' sources.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicU32, Ordering};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef};
use futures::executor::block_on;
use krishiv_common::secret::OptionValue;
use krishiv_plan::analyzer::{AccessDecision, DenyAll, Privilege, Securable};
use krishiv_stream::sources::memory::MemorySource;
use krishiv_types::stream::SourceId;
use krishiv_types::{DataType, StructField, StructType};

use super::*;
use crate::EngineRuntime;
#[cfg(feature = "delta")]
use crate::pipeline_graph::ScdType;
use crate::pipelines::store::runs::tests::{abandon_in, finish_in, run_in, run_now};
use crate::pipelines::{RunStatus, RunWriter};
use crate::stream_sources::{BuiltStreamSource, StreamSourceDeps, StreamSourceFactory};

#[cfg(all(feature = "delta", unix))]
#[path = "cdc_crash_tests.rs"]
mod cdc_crash;

const ALWAYS: StreamTrigger = StreamTrigger::ProcessingTime { interval_ms: 0 };

/// A policy of short waits that gives up after `most` failures in a row.
fn up_to(most: u32) -> Restarts {
    Restarts {
        most,
        wait: Duration::from_millis(1),
        steady: Duration::from_secs(3600),
    }
}

/// `readStream.format("fake")`: one source for the whole test, one batch per row, which can be told to refuse builds.
#[derive(Debug, Default)]
struct Fake {
    source: OnceLock<Arc<MemorySource>>,
    /// The builds that were asked for.
    builds: AtomicU32,
    /// The next builds that fail.
    failing: AtomicU32,
}

fn schema() -> SchemaRef {
    let fields = vec![Field::new("a", ArrowType::Int64, true)];
    Arc::new(Schema::new(fields))
}

fn add_to(source: &MemorySource, value: i64) {
    let column = Arc::new(Int64Array::from(vec![value]));
    let batch = RecordBatch::try_new(schema(), vec![column]).unwrap();
    source.add(batch).unwrap();
}

impl Fake {
    fn builds(&self) -> u32 {
        self.builds.load(Ordering::SeqCst)
    }

    fn fail_next(&self, builds: u32) {
        self.failing.store(builds, Ordering::SeqCst);
    }

    /// One more row for the queries over the source, which one of them has built.
    fn add(&self, value: i64) {
        add_to(self.source.get().unwrap(), value);
    }
}

impl StreamSourceFactory for Fake {
    fn name(&self) -> &str {
        "fake"
    }

    fn schema(
        &self,
        _options: &BTreeMap<String, OptionValue>,
        _user_schema: Option<&StructType>,
    ) -> Result<StructType, KrishivError> {
        let a = StructField::new("a", DataType::Long, true);
        Ok(StructType::new([a]))
    }

    /// The first source holds the row 1.
    fn build(
        &self,
        id: SourceId,
        _options: &BTreeMap<String, OptionValue>,
        _deps: &StreamSourceDeps,
    ) -> Result<BuiltStreamSource, KrishivError> {
        self.builds.fetch_add(1, Ordering::SeqCst);
        let less = |left: u32| left.checked_sub(1);
        let (set, get) = (Ordering::SeqCst, Ordering::SeqCst);
        if self.failing.try_update(set, get, less).is_ok() {
            return Err(internal("no source today".to_owned()));
        }
        let source = self.source.get_or_init(|| {
            let source = MemorySource::new(id, schema());
            add_to(&source, 1);
            Arc::new(source)
        });
        let source = Arc::<MemorySource>::clone(source);
        Ok(BuiltStreamSource::new(source, "Fake[rows]"))
    }
}

/// A server with a run of its own copy of the pipeline `p`.
struct Server {
    session: Session,
    fake: Arc<Fake>,
}

impl Server {
    fn new() -> Self {
        Self::with_writer(None)
    }

    fn with_writer(token: Option<u64>) -> Self {
        let fake = Arc::new(Fake::default());
        let source: Arc<dyn StreamSourceFactory> = Arc::<Fake>::clone(&fake);
        let runtime = EngineRuntime::builder().stream_source(source).build();
        let session = Session::builder().runtime(runtime.unwrap()).build();
        let session = session.unwrap();
        let writer = token.map(|token| RunWriter {
            token,
            scope: "p".to_owned(),
            request_id: format!("q{token}"),
        });
        run_in(&session, writer);
        Self { session, fake }
    }

    fn flow(&self, name: &str, checkpoint: &tempfile::TempDir) -> Flow {
        Flow {
            name: name.to_owned(),
            query_name: name.to_owned(),
            df: self.session.read_stream().format("fake").load().unwrap(),
            target: Target::Sink {
                format: "noop".to_owned(),
                options: BTreeMap::new(),
            },
            checkpoint: checkpoint.path().display().to_string(),
        }
    }

    fn triggered(&self, flows: Vec<Flow>) -> Result<(), KrishivError> {
        block_on(run_triggered(flows, &self.session, &run_now(&self.session)))
    }

    /// The flow `f`, running.
    fn running(&self, checkpoint: &tempfile::TempDir) -> Running {
        let flows = vec![self.flow("f", checkpoint)];
        let started = block_on(start_all(flows, &run_now(&self.session), ALWAYS));
        started.unwrap().pop().unwrap()
    }

    fn keep(&self, one: &mut Running, restarts: Restarts) -> Result<(), KrishivError> {
        let run = run_now(&self.session);
        block_on(keep(one, &self.session, &run, restarts))
    }

    fn recorded(&self) -> FlowRun {
        let run = run_now(&self.session);
        assert_eq!(run.flows.len(), 1);
        run.flows[0].clone()
    }

    fn active(&self) -> usize {
        self.session.streams().active().len()
    }
}

/// Waits until `done`, and fails the test when that takes a minute.
fn until(done: impl Fn() -> bool) {
    let from = Instant::now();
    while !done() {
        assert!(from.elapsed() < Duration::from_secs(60), "not in time");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn says(error: &KrishivError, text: &str) {
    let whole = format!("{error} {error:?}");
    assert!(whole.contains(text), "{whole}");
}

#[test]
fn a_triggered_run_reads_to_the_end_and_the_next_one_goes_on_from_there() {
    let location = tempfile::tempdir().unwrap();
    let first = Server::new();
    first.triggered(vec![first.flow("f", &location)]).unwrap();
    let before = first.recorded();
    assert_eq!(before.start_slot, Some(0));
    assert_eq!(before.entry, EntryWrite::Written);
    assert!(!before.query_id.is_empty());
    assert_eq!(first.active(), 0);

    // Another server, whose source has the same row: nothing is left to read.
    let second = Server::new();
    second.triggered(vec![second.flow("f", &location)]).unwrap();
    let after = second.recorded();
    assert_eq!(after.query_id, before.query_id, "the same query goes on");
    assert!(after.start_slot > before.start_slot);
}

#[test]
fn a_sinks_own_checkpoint_location_has_no_effect() {
    let (own, first, second) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let server = Server::new();
    let run = |key: &str, checkpoint: &tempfile::TempDir| {
        let mut flow = server.flow("f", checkpoint);
        if let Target::Sink { options, .. } = &mut flow.target {
            options.insert(key.to_owned(), own.path().display().to_string());
        }
        server.triggered(vec![flow]).unwrap();
        server.recorded()
    };
    let before = run("checkpointLocation", &first);
    // As a full refresh does: a new folder, so a new query that reads from the start.
    let after = run("CHECKPOINTLOCATION", &second);
    assert_ne!(after.query_id, before.query_id);
    assert_eq!(after.start_slot, Some(0));
    for (run, folder) in [(&before, &first), (&after, &second)] {
        let name = folder.path().file_name().unwrap().to_str().unwrap();
        assert!(
            run.checkpoint_root.contains(name),
            "{}",
            run.checkpoint_root
        );
        assert!(folder.path().read_dir().unwrap().next().is_some());
    }
    assert!(own.path().read_dir().unwrap().next().is_none());
}

#[test]
fn a_triggered_run_ends_when_it_may_not_go_on() {
    let location = tempfile::tempdir().unwrap();
    let server = Server::new();
    let flow = server.flow("f", &location);
    let run = run_now(&server.session);
    finish_in(&server.session, RunStatus::Cancelled);
    // The run was closed before its flow started, so the flow does not start.
    block_on(run_triggered(vec![flow], &server.session, &run)).unwrap_err();
    assert_eq!(server.active(), 0);
}

#[test]
fn flows_that_started_are_stopped_when_the_next_one_does_not_start() {
    let (one, two) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let server = Server::new();
    let good = server.flow("f", &one);
    let mut bad = server.flow("g", &two);
    bad.target = Target::Sink {
        format: "no_such_sink".to_owned(),
        options: BTreeMap::new(),
    };
    let run = run_now(&server.session);
    let started = block_on(start_all(vec![good, bad], &run, ALWAYS));
    assert!(started.is_err());
    assert_eq!(server.active(), 0);
}

#[test]
fn a_flow_that_ended_starts_again_until_the_run_is_stopped() {
    let location = tempfile::tempdir().unwrap();
    let server = Server::new();
    let mut one = server.running(&location);
    let builds = server.fake.builds();
    server.fake.fail_next(2);
    block_on(one.query.stop()).unwrap();
    std::thread::scope(|scope| {
        let kept = scope.spawn(|| server.keep(&mut one, up_to(3)));
        // Two starts that fail, and one that does not.
        until(|| server.fake.builds() == builds + 3 && server.active() == 1);
        finish_in(&server.session, RunStatus::Cancelled);
        kept.join().unwrap().unwrap();
    });
    assert_eq!(one.failures, 3);
    block_on(stop_all(&[one]));
    assert_eq!(server.active(), 0);
}

#[test]
fn a_flow_that_never_starts_again_fails_the_run_with_its_own_error() {
    let location = tempfile::tempdir().unwrap();
    let server = Server::new();
    let mut one = server.running(&location);
    let builds = server.fake.builds();
    server.fake.fail_next(u32::MAX);
    block_on(one.query.stop()).unwrap();
    let error = server.keep(&mut one, up_to(2)).unwrap_err();
    says(&error, "no source today");
    assert_eq!(server.fake.builds(), builds + 2);
}

#[test]
fn a_flow_that_is_stopped_from_outside_again_and_again_fails_the_run() {
    let location = tempfile::tempdir().unwrap();
    let server = Server::new();
    let mut one = server.running(&location);
    block_on(one.query.stop()).unwrap();
    let error = server.keep(&mut one, up_to(0)).unwrap_err();
    says(&error, "the flow f was stopped again and again");
}

#[test]
fn a_flow_that_ran_long_enough_counts_its_failures_from_one() {
    let location = tempfile::tempdir().unwrap();
    let server = Server::new();
    let mut one = server.running(&location);
    one.failures = 1;
    server.fake.fail_next(u32::MAX);
    block_on(one.query.stop()).unwrap();
    let builds = server.fake.builds();
    let steady = Restarts {
        steady: Duration::ZERO,
        ..up_to(1)
    };
    server.keep(&mut one, steady).unwrap_err();
    assert_eq!(server.fake.builds(), builds + 1, "one more start");
}

#[test]
fn a_run_that_ends_during_the_wait_before_a_start_does_not_wait_for_it() {
    let location = tempfile::tempdir().unwrap();
    let server = Server::new();
    let mut one = server.running(&location);
    let builds = server.fake.builds();
    block_on(one.query.stop()).unwrap();
    let hour = Restarts {
        wait: Duration::from_secs(3600),
        ..up_to(5)
    };
    std::thread::scope(|scope| {
        let kept = scope.spawn(|| server.keep(&mut one, hour));
        // As another server does that took the catalog over.
        abandon_in(&server.session);
        until(|| kept.is_finished());
        kept.join().unwrap().unwrap();
    });
    assert_eq!(server.fake.builds(), builds, "it did not start again");
}

#[test]
fn a_flow_that_a_newer_run_took_over_does_not_run_again() {
    let location = tempfile::tempdir().unwrap();
    let old = Server::with_writer(Some(1));
    let mut one = old.running(&location);
    block_on(one.query.process_all_available()).unwrap();
    let builds = old.fake.builds();

    let newer = Server::with_writer(Some(2));
    newer.triggered(vec![newer.flow("f", &location)]).unwrap();

    // The older server finds out at its next epoch.
    old.fake.add(2);
    let error = old.keep(&mut one, up_to(5)).unwrap_err();
    says(&error, "KRISHIV_STREAM_WRITER_FENCED");
    // It found its epoch's record taken, which does not say by whom. The one start it then tries is refused.
    assert_eq!(old.fake.builds(), builds + 1);
    assert_eq!(old.active(), 0);
}

#[test]
fn the_flows_of_a_member_stop_together() {
    let (one, two) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let server = Server::new();
    let flows = vec![server.flow("f", &one), server.flow("g", &two)];
    let run = run_now(&server.session);
    let running = block_on(start_all(flows, &run, ALWAYS)).unwrap();
    assert_eq!(server.active(), 2);
    let streams = MemberFlows {
        running,
        restarts: up_to(0),
    };
    block_on(streams.stop());
    assert_eq!(server.active(), 0);
    let recorded = run_now(&server.session).flows;
    let names: Vec<_> = recorded.iter().map(|flow| flow.flow.as_str()).collect();
    assert_eq!(names, ["f", "g"]);
}

#[test]
fn flows_start_from_nothing_at_first_and_after_a_start_that_was_not_finished() {
    let known = |query_id: &str| {
        Some(FlowRun {
            flow: "f".to_owned(),
            query_id: query_id.to_owned(),
            checkpoint_root: "file:/c".to_owned(),
            start_slot: None,
            entry: EntryWrite::NotWritten,
            checkpoint_enforced: false,
            sinks: BTreeMap::new(),
        })
    };
    let again = RefreshKind::Incremental;
    assert!(from_nothing(RefreshKind::Initial, &[None]));
    assert!(from_nothing(RefreshKind::Full, &[known("a")]));
    assert!(from_nothing(again, &[known("a"), known("")]));
    assert!(!from_nothing(again, &[known("a"), known("b")]));
    // A flow that was added beside others leaves their rows and their checkpoints.
    assert!(!from_nothing(again, &[known("a"), None]));
    // The run failed at a later flow of the member's first refresh: the flows before it go on.
    assert!(!from_nothing(RefreshKind::Initial, &[known("a")]));
}

#[test]
fn a_flow_policy_allows_the_paths_below_its_folder_and_no_others() {
    let folder = "file:/w/p/_krishiv_flows".to_owned();
    let policy = OwnFolder::new(Arc::new(DenyAll), folder);
    let server = Server::new();
    let principal = &server.session.state.principal;
    let allowed = |path: &str| {
        let path = Securable::Path(OptionValue::Plain(path.to_owned()));
        let decision = block_on(policy.check(principal, &path, Privilege::Modify));
        matches!(decision.unwrap(), AccessDecision::Allow)
    };
    assert!(allowed("file:/w/p/_krishiv_flows/id/run"));
    for other in [
        "file:/w/p/_krishiv_flows/../q",
        "file:/w/p/_krishiv_flows/id/../../q",
        "file:/w/p/_krishiv_flows2/id",
        "file:/w/p",
        "file:/w/q/file:/w/p/_krishiv_flows/id",
    ] {
        assert!(!allowed(other), "{other}");
    }
}

/// The change rows `k = a % 10`, `v = a`, in the order of `v`; from 100 on a change deletes its key.
#[cfg(feature = "delta")]
fn changes_of_a(scd_type: ScdType) -> Arc<CdcFlow> {
    use crate::pipeline_graph::{AutoCdcSpec, CdcExpr};

    let spec = AutoCdcSpec {
        source: "STREAM changes".to_owned(),
        keys: vec!["k".to_owned()],
        sequence_by: CdcExpr::Sql("v".to_owned()),
        delete_when: Some(CdcExpr::Sql("v >= 100".to_owned())),
        columns: None,
        scd_type,
        track_history: None,
        case_sensitive: false,
    };
    let target = ["spark_catalog", "default", "t"].map(str::to_owned);
    Arc::new(CdcFlow::new(target.to_vec(), spec).unwrap())
}

#[cfg(feature = "delta")]
fn sql(server: &Server, text: &str) -> Vec<RecordBatch> {
    let rows = block_on(async { server.session.sql(text).await?.collect().await });
    rows.unwrap_or_else(|e| panic!("{text}: {e}"))
}

/// Creates the target and the auxiliary table of `cdc` with these columns, in folders under `root`.
#[cfg(feature = "delta")]
fn create_cdc_tables(server: &Server, cdc: &CdcFlow, root: &std::path::Path, columns: &[String]) {
    for (n, (table, columns)) in cdc.tables().into_iter().zip(columns).enumerate() {
        let (table, folder) = (
            krishiv_common::names::quote_parts(table),
            root.join(n.to_string()),
        );
        sql(
            server,
            &format!(
                "CREATE TABLE {table} ({columns}) USING delta LOCATION '{}'",
                folder.display()
            ),
        );
    }
}

#[cfg(feature = "delta")]
#[test]
fn an_auto_cdc_flow_applies_the_changes_of_its_stream_and_goes_on_from_its_checkpoint() {
    use krishiv_common::names::quote_parts;

    let (location, tables) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let server = Server::new();
    let cdc = changes_of_a(ScdType::Type1);
    let metadata =
        "__spark_autocdc_metadata STRUCT<deleteSequence: BIGINT, upsertSequence: BIGINT>";
    let columns =
        ["k BIGINT, v BIGINT", "k BIGINT"].map(|columns| format!("{columns}, {metadata}"));
    create_cdc_tables(&server, &cdc, tables.path(), &columns);
    let flow = || {
        let mut flow = server.flow("f", &location);
        flow.df = flow.df.select_expr(["a % 10 AS k", "a AS v"]).unwrap();
        flow.target = Target::AutoCdc(Arc::clone(&cdc));
        flow
    };
    // How many rows `table` has and the sum of `column`.
    let found = |table: &[String], column: &str| {
        let rows = sql(
            &server,
            &format!(
                "SELECT count(*), coalesce(sum({column}), 0) FROM {}",
                quote_parts(table)
            ),
        );
        let value = |i: usize| {
            let values = rows[0].column(i).as_any().downcast_ref::<Int64Array>();
            values.unwrap().value(0)
        };
        (value(0), value(1))
    };
    let [target, auxiliary] = cdc.tables();

    server.triggered(vec![flow()]).unwrap();
    assert_eq!(found(target, "v"), (1, 1));
    assert_eq!(found(auxiliary, "k"), (0, 0));

    // A newer row of key 1, and a key 2 that comes and goes, its older change last.
    for value in [11, 102, 2] {
        server.fake.add(value);
    }
    server.triggered(vec![flow()]).unwrap();
    assert_eq!(found(target, "v"), (1, 11));
    assert_eq!(found(auxiliary, "k"), (1, 2), "the tombstone of key 2");

    // Nothing new: the tables stay as they are.
    server.triggered(vec![flow()]).unwrap();
    assert_eq!(found(target, "v"), (1, 11));
    assert_eq!(found(auxiliary, "k"), (1, 2));
}

#[cfg(feature = "delta")]
#[test]
fn an_auto_cdc_flow_of_type_2_keeps_the_history_over_its_runs() {
    use krishiv_common::names::quote_parts;

    let (location, tables) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let server = Server::new();
    let cdc = changes_of_a(ScdType::Type2);
    let target = "k BIGINT, v BIGINT, __START_AT BIGINT, __END_AT BIGINT, \
                  __spark_autocdc_metadata STRUCT<__RECORD_START_AT: BIGINT>";
    let auxiliary = format!("{target}, __spark_autocdc_deleted_by_batch_id BIGINT");
    create_cdc_tables(
        &server,
        &cdc,
        tables.path(),
        &[target.to_owned(), auxiliary],
    );
    let run = || {
        let mut flow = server.flow("f", &location);
        flow.df = flow.df.select_expr(["a % 10 AS k", "a AS v"]).unwrap();
        flow.target = Target::AutoCdc(Arc::clone(&cdc));
        server.triggered(vec![flow]).unwrap();
    };
    // The versions in the target: key, value, start, and end (0 while it is the current one).
    let versions = || {
        let [target, _] = cdc.tables();
        let rows = sql(
            &server,
            &format!(
                "SELECT k, v, __START_AT, coalesce(__END_AT, 0) FROM {} ORDER BY k, __START_AT",
                quote_parts(target)
            ),
        );
        let mut found = Vec::new();
        for batch in &rows {
            let value = |column: usize, row: usize| {
                let values = batch.column(column).as_any().downcast_ref::<Int64Array>();
                values.unwrap().value(row)
            };
            found.extend((0..batch.num_rows()).map(|row| [0, 1, 2, 3].map(|c| value(c, row))));
        }
        found
    };

    run();
    assert_eq!(versions(), [[1, 1, 1, 0]]);

    // A newer row of key 1, and a key 2 that comes and goes, its older change last.
    for value in [11, 102, 2] {
        server.fake.add(value);
    }
    run();
    let expected = [[1, 1, 1, 11], [1, 11, 11, 0], [2, 2, 2, 102]];
    assert_eq!(versions(), expected);

    // Nothing new: the history stays as it is.
    run();
    assert_eq!(versions(), expected);
}
