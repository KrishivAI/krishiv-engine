// SPDX-License-Identifier: Apache-2.0
//! Whole queries through [`start`]: a memory source into a `foreachBatch` sink, the temporary
//! checkpoint's life and the recovery settings.

use std::sync::Mutex;
use std::time::Duration;

use arrow_array::cast::AsArray as _;
use arrow_array::types::Int64Type;
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef};
use futures::executor::block_on;
use krishiv_common::error::ErrorClass;
use krishiv_exec::physical::{ExprEnv, PhysNode, PhysicalPlan, StreamSourcePlan, WorkerContext};
use krishiv_exec::planner::{ExplainNode, MemoryTables};
use krishiv_plan::{AttrId, BoundColumn, ReadSource};
use krishiv_stream::lower::{SourceBinding, lower};
use krishiv_stream::sinks::foreach::{ForeachBatchSink, ForeachSink, ForeachWriter};
use krishiv_stream::sinks::memory::OutputMode;
use krishiv_stream::sources::memory::MemorySource;
use krishiv_stream::trigger::StreamTrigger;
use krishiv_types::DataType;
use krishiv_types::stream::SourceId;

use super::super::env::Reported;
use super::*;
use crate::session::Session;
use crate::stream::rights::tests::Gate;

/// The values each batch brought, by batch id.
type Seen = Arc<Mutex<Vec<(u64, Vec<i64>)>>>;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("v", ArrowType::Int64, false)]))
}

fn source(values: &[i64]) -> Arc<MemorySource> {
    let source = MemorySource::new(SourceId(0), schema());
    let column = Arc::new(Int64Array::from(values.to_vec()));
    source
        .add(RecordBatch::try_new(schema(), vec![column]).unwrap())
        .unwrap();
    Arc::new(source)
}

/// `source` read as it is, without a filter or a projection.
fn lowered(source: Arc<MemorySource>) -> LoweredQuery {
    let leaf = PhysNode::StreamSource(StreamSourcePlan {
        source: ReadSource::files("memory".to_owned(), Vec::new(), BTreeMap::new()),
        output: vec![BoundColumn {
            id: AttrId(0),
            name: "v".to_owned(),
            data_type: DataType::Long,
            nullable: false,
        }],
    });
    let env = ExprEnv {
        ansi: true,
        legacy_statistical_aggregate: false,
        zone: Some(0),
        zone_name: None,
        query_start_micros: 7,
        user: Arc::from("u"),
        map_key_dedup_last_win: false,
        legacy_java_charsets: false,
        legacy_coding_error_action: false,
        legacy_time_parser: false,
        exception_time_parser: false,
        no_second_offsets: false,
        binary_output_style: None,
        spark_version: None,
    };
    let plan = PhysicalPlan::new(
        leaf,
        Arc::new(Schema::empty()),
        ExplainNode::leaf("Stream", ""),
        env,
    );
    let worker = WorkerContext::new(Arc::new(MemoryTables::new()));
    lower(&plan, &worker, OutputMode::Append, |_| {
        Ok(SourceBinding {
            source,
            columns: vec![0],
        })
    })
    .unwrap()
}

/// A query over `source` whose sink records its batches, or refuses them with `failure`.
fn starting(
    source: Arc<MemorySource>,
    trigger: StreamTrigger,
    checkpoint: Checkpoint,
    seen: &Seen,
    failure: Option<&'static str>,
) -> Starting {
    let seen = Arc::clone(seen);
    Starting {
        name: None,
        lowered: lowered(source),
        source: SourceFacts {
            id: SourceId(0),
            name: "memory".to_owned(),
            supports_available_now: true,
            read_limit: None,
        },
        limit: ReadLimit::SourceDefault,
        sink: Box::new(move |_| {
            Ok(Arc::new(ForeachBatchSink::new(
                SinkId::default_single(),
                Arc::new(move |batch, rows: &[RecordBatch]| {
                    if let Some(text) = failure {
                        return Err(text.to_owned());
                    }
                    let values = rows
                        .iter()
                        .flat_map(|r| r.column(0).as_primitive::<Int64Type>().values().to_vec())
                        .collect();
                    seen.lock().unwrap().push((batch, values));
                    Ok(())
                }),
            )))
        }),
        guarantee: DeliveryGuarantee::AtLeastOnce,
        trigger: trigger.into(),
        plan: "the plan".to_owned(),
        checkpoint,
        rights: Arc::new(Gate::default()).rights(Duration::from_secs(3_600)),
        reported: Reported::new("source".to_owned(), "sink".to_owned(), true),
    }
}

/// A session that spills below `dir`.
fn session(dir: &tempfile::TempDir, conf: &[(&str, &str)]) -> Session {
    // Spilled data must be private, and under umask 002 a new folder is not.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let private = std::fs::Permissions::from_mode(0o700);
        std::fs::set_permissions(dir.path(), private).unwrap();
    }
    conf.iter()
        .fold(
            Session::builder().config("krishiv.spill.dir", dir.path().to_str().unwrap()),
            |b, (k, v)| b.config(*k, *v),
        )
        .build()
        .unwrap()
}

/// The temporary checkpoint folders that exist now.
fn temporary(s: &Session) -> Vec<PathBuf> {
    let root = spill_manager(&s.state)
        .unwrap()
        .session_dir()
        .join("stream-checkpoints");
    match std::fs::read_dir(root) {
        Ok(entries) => entries.map(|e| e.unwrap().path()).collect(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => panic!("{e}"),
    }
}

fn at(dir: &tempfile::TempDir) -> Checkpoint {
    let store = LocalFileSystem::new_with_prefix(dir.path()).unwrap();
    Checkpoint::At(
        CheckpointRoot::new(Arc::new(store), Path::default()),
        CheckpointLocation::Directory(dir.path().to_owned()),
    )
}

const EVERY_10_MS: StreamTrigger = StreamTrigger::ProcessingTime { interval_ms: 10 };

#[test]
fn an_available_now_query_writes_its_rows_and_ends() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(&dir, &[]);
    let seen = Seen::default();
    let new = starting(
        source(&[1, 2, 3]),
        StreamTrigger::AvailableNow,
        Checkpoint::Temporary,
        &seen,
        None,
    );
    let q = block_on(start(&s.state, new)).unwrap();
    block_on(q.await_termination()).unwrap();
    assert!(!q.is_active());
    assert!(q.exception().is_none());
    assert_eq!(*seen.lock().unwrap(), [(0, vec![1, 2, 3])]);
    assert_eq!(q.explain(), "== Physical Plan ==\nthe plan");
    let progress = q.last_progress().unwrap();
    assert_eq!(progress.batch_id, 0);
    assert_eq!(progress.num_input_rows(), 3);
    assert_eq!(progress.sources[0].description, "source");
    assert_eq!(progress.sink.description, "sink");
    assert_eq!(progress.sink.num_output_rows, 3);
    assert!(temporary(&s).is_empty());
}

#[test]
fn progress_names_an_unreported_check_as_the_one_before_it() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(&dir, &[]);
    let seen = Seen::default();
    let input = source(&[1]);
    let new = starting(
        Arc::clone(&input),
        StreamTrigger::ProcessingTime { interval_ms: 50 },
        Checkpoint::Temporary,
        &seen,
        None,
    );
    let q = block_on(start(&s.state, new)).unwrap();
    // Returns only after a check that found nothing, too soon after the batch to be reported.
    block_on(q.process_all_available()).unwrap();
    let column = Arc::new(Int64Array::from(vec![2]));
    input
        .add(RecordBatch::try_new(schema(), vec![column]).unwrap())
        .unwrap();
    block_on(q.process_all_available()).unwrap();
    block_on(q.stop()).unwrap();

    let progress = q.recent_progress();
    let batches: Vec<_> = progress.iter().filter(|p| p.num_input_rows() > 0).collect();
    assert_eq!(batches.len(), 2);
    assert_eq!(batches[0].previous_timestamp_ms, None);
    let previous = batches[1].previous_timestamp_ms.unwrap();
    assert!(previous > batches[0].timestamp_ms, "{previous}");
    assert!(previous < batches[1].timestamp_ms, "{previous}");
}

#[test]
fn a_temporary_checkpoint_lives_as_long_as_its_query() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(&dir, &[]);
    let seen = Seen::default();
    let new = starting(
        source(&[1]),
        EVERY_10_MS,
        Checkpoint::Temporary,
        &seen,
        None,
    );
    let q = block_on(start(&s.state, new)).unwrap();
    let held = temporary(&s);
    assert_eq!(held.len(), 1);
    assert!(held[0].ends_with(q.run_id()));
    block_on(q.process_all_available()).unwrap();
    assert_eq!(*seen.lock().unwrap(), [(0, vec![1])]);
    block_on(q.stop()).unwrap();
    assert!(q.exception().is_none());
    assert!(temporary(&s).is_empty());
}

#[test]
fn a_failed_query_keeps_its_temporary_checkpoint_until_the_session_ends() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(&dir, &[]);
    let new = starting(
        source(&[1]),
        EVERY_10_MS,
        Checkpoint::Temporary,
        &Seen::default(),
        Some("no room"),
    );
    let q = block_on(start(&s.state, new)).unwrap();
    let e = block_on(q.await_termination()).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::StreamFailed);
    assert!(e.message().contains("no room"), "{}", e.message());
    assert_eq!(temporary(&s).len(), 1);
    s.state.streams.close(Duration::from_secs(10));
    assert!(temporary(&s).is_empty());
}

#[test]
fn force_delete_removes_the_temporary_checkpoint_of_a_failed_query() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(&dir, &[(FORCE_DELETE_TEMP, "true")]);
    let new = starting(
        source(&[1]),
        EVERY_10_MS,
        Checkpoint::Temporary,
        &Seen::default(),
        Some("no room"),
    );
    let q = block_on(start(&s.state, new)).unwrap();
    block_on(q.await_termination()).unwrap_err();
    assert!(temporary(&s).is_empty());
}

#[test]
fn a_restart_from_a_location_is_the_same_query_and_reads_only_what_is_new() {
    let dir = tempfile::tempdir().unwrap();
    let location = tempfile::tempdir().unwrap();
    let s = session(&dir, &[]);
    let seen = Seen::default();
    let rows = source(&[1]);
    let run = |rows: &Arc<MemorySource>| {
        let new = starting(
            Arc::clone(rows),
            StreamTrigger::AvailableNow,
            at(&location),
            &seen,
            None,
        );
        let q = block_on(start(&s.state, new)).unwrap();
        block_on(q.await_termination()).unwrap();
        q
    };
    let first = run(&rows);
    let column = Arc::new(Int64Array::from(vec![2]));
    rows.add(RecordBatch::try_new(schema(), vec![column]).unwrap())
        .unwrap();
    let second = run(&rows);
    assert_eq!(first.id(), second.id());
    assert_ne!(first.run_id(), second.run_id());
    assert_eq!(*seen.lock().unwrap(), [(0, vec![1]), (1, vec![2])]);
}

/// Takes every row and keeps none.
struct NoRows;

impl ForeachWriter for NoRows {
    fn open(&mut self, _partition: u32, _epoch: u64) -> Result<bool, String> {
        Ok(true)
    }

    fn process(&mut self, _batch: &RecordBatch, _row: usize) -> Result<(), String> {
        Ok(())
    }

    fn close(&mut self, _error: Option<&str>) -> Result<(), String> {
        Ok(())
    }
}

/// A real-time query never waits between two epochs, so it does not say that it waits.
#[test]
fn a_real_time_query_is_processing_once_it_reported_an_epoch() {
    let dir = tempfile::tempdir().unwrap();
    let min = "spark.sql.streaming.realTimeMode.minBatchDuration";
    let s = session(&dir, &[(min, "0")]);
    let trigger = StreamTrigger::RealTime {
        batch_duration_ms: 20,
    };
    let seen = Seen::default();
    let mut new = starting(source(&[1]), trigger, Checkpoint::Temporary, &seen, None);
    new.sink = Box::new(|_| {
        let writer = Arc::new(|| -> Box<dyn ForeachWriter> { Box::new(NoRows) });
        Ok(Arc::new(ForeachSink::new(SinkId::default_single(), writer)))
    });
    let q = block_on(start(&s.state, new)).unwrap();
    // A report sets the status of a triggered query for a moment, so this waits for the other one.
    let processing = || {
        let status = q.status();
        q.last_progress().is_some()
            && status.message == "Processing new data"
            && status.is_data_available
            && status.is_trigger_active
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while !processing() {
        assert!(q.is_active(), "{:?}", q.exception());
        assert!(std::time::Instant::now() < deadline, "{:?}", q.status());
        std::thread::sleep(Duration::from_millis(1));
    }
    block_on(q.stop()).unwrap();
}

#[test]
fn a_refused_trigger_creates_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let location = tempfile::tempdir().unwrap();
    let s = session(&dir, &[]);
    let refused = |checkpoint| {
        let trigger = StreamTrigger::RealTime {
            batch_duration_ms: 1,
        };
        let new = starting(source(&[1]), trigger, checkpoint, &Seen::default(), None);
        block_on(start(&s.state, new)).err().unwrap().error_class()
    };
    let class = ErrorClass::InvalidStreamingRealTimeModeTriggerInterval;
    assert_eq!(refused(Checkpoint::Temporary), class);
    assert_eq!(refused(at(&location)), class);
    assert!(temporary(&s).is_empty());
    assert_eq!(std::fs::read_dir(location.path()).unwrap().count(), 0);
    assert!(s.streams().active().is_empty());
}

#[test]
fn unset_recovery_settings_behave_as_spark() {
    let c = start_config(&Config::default(), 5);
    assert_eq!(c.on_corrupt_checkpoint, OnCorruptCheckpoint::Fail);
    assert_eq!(c.verify_state, VerifyDepth::Structure);
    assert_eq!((c.max_failed_starts, c.max_ancestors), (0, 0));
    assert!(!c.destructive_hold_back);
    assert_eq!((c.key_groups, c.started_at_ms), (KEY_GROUPS, 5));
    assert_eq!(c.claim, WriterClaim::default());
}

#[test]
fn set_recovery_settings_reach_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(
        &dir,
        &[
            ("krishiv.stream.recovery.onCorruptCheckpoint", "previous"),
            ("krishiv.stream.recovery.verifyState", "full"),
            ("krishiv.stream.recovery.maxFailedStarts", "3"),
            ("krishiv.stream.recovery.maxAncestors", "4"),
        ],
    );
    let c = start_config(&s.state.conf.snapshot(), 5);
    assert_eq!(c.on_corrupt_checkpoint, OnCorruptCheckpoint::Previous);
    assert_eq!(c.verify_state, VerifyDepth::Full);
    assert_eq!((c.max_failed_starts, c.max_ancestors), (3, 4));
    assert!(c.destructive_hold_back);
}

#[test]
fn the_sessions_writer_settings_reach_the_start() {
    let dir = tempfile::tempdir().unwrap();
    for (choice, upgrade) in [
        ("allow", StateFormatUpgrade::Allow),
        ("refuse", StateFormatUpgrade::Refuse),
    ] {
        let s = session(
            &dir,
            &[
                ("krishiv.stream.writerToken", "7"),
                ("krishiv.pipelines.requestId", "q1"),
                ("krishiv.stream.stateFormatUpgrade", choice),
            ],
        );
        let claim = start_config(&s.state.conf.snapshot(), 5).claim;
        assert_eq!(
            claim,
            WriterClaim {
                token: Some(7),
                update_id: Some("q1".to_owned()),
                state_format_upgrade: Some(upgrade),
                ..WriterClaim::default()
            }
        );
    }
}

#[test]
fn a_query_with_a_lower_token_than_its_checkpoint_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let location = tempfile::tempdir().unwrap();
    let run = |token: &str| {
        let s = session(&dir, &[("krishiv.stream.writerToken", token)]);
        let new = starting(
            source(&[1]),
            EVERY_10_MS,
            at(&location),
            &Seen::default(),
            None,
        );
        let query = block_on(start(&s.state, new))?;
        block_on(query.process_all_available())?;
        block_on(query.stop())
    };
    run("2").unwrap();
    let refused = run("1").unwrap_err();
    assert_eq!(
        refused.error_class().name(),
        "KRISHIV_STREAM_WRITER_FENCED.LOWER_TOKEN",
        "{refused}"
    );
}

#[test]
fn a_query_that_loses_its_rights_ends_with_the_refusal_and_keeps_its_epochs() {
    let dir = tempfile::tempdir().unwrap();
    let s = session(&dir, &[]);
    let seen = Seen::default();
    let gate = Arc::new(Gate::default());
    let rows = source(&[1]);
    let mut new = starting(
        Arc::clone(&rows),
        EVERY_10_MS,
        Checkpoint::Temporary,
        &seen,
        None,
    );
    new.rights = gate.rights(Duration::from_secs(3_600));
    let query = block_on(start(&s.state, new)).unwrap();
    block_on(query.process_all_available()).unwrap();
    gate.revoke();
    let column = Arc::new(Int64Array::from(vec![2]));
    rows.add(RecordBatch::try_new(schema(), vec![column]).unwrap())
        .unwrap();
    let e = block_on(query.await_termination()).unwrap_err();
    assert!(e.message().contains("the right is gone"), "{e}");
    assert!(!query.is_active());
    // At most one epoch was already past its check when the right went.
    let seen = seen.lock().unwrap();
    assert_eq!(seen[0], (0, vec![1]));
    assert!(seen.len() <= 2, "{seen:?}");
}
