// SPDX-License-Identifier: Apache-2.0
//! The console, memory, `foreach` and `foreachBatch` sinks against the Spark 4.2.0 goldens in
//! `tests/spark-golden/streaming/sinks/` (S10b, P4-T024).

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::future::Future;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use krishiv_common::error::ErrorClass;
use krishiv_stream::sink::{Delivery, PreparedTxn, StagedCleanup};
use krishiv_stream::sinks::console::{ConsoleSink, render};
use krishiv_stream::sinks::foreach::{ForeachBatchSink, ForeachSink, ForeachWriter};
use krishiv_stream::sinks::memory::{MemorySink, MemoryTables, OutputMode};
use krishiv_stream::{StreamCommit, StreamSink, StreamSinkWriter, StreamTaskContext, WriterId};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, QueryId, SinkId};
use serde_json::Value;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const GOLDEN: &str = include_str!("../../../tests/spark-golden/streaming/sinks/spark-4.2.0.json");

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

fn ints(values: Vec<i64>) -> TestResult<Batch> {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
    Ok(Batch::new(RecordBatch::try_new(
        schema,
        vec![Arc::new(Int64Array::from(values))],
    )?))
}

fn pairs(rows: &[RecordBatch]) -> Vec<Vec<i64>> {
    rows.iter()
        .flat_map(|b| {
            let col = b.column(0).as_any().downcast_ref::<Int64Array>();
            (0..b.num_rows()).map(move |i| col.map_or(-1, |c| c.value(i)))
        })
        .map(|v| vec![v])
        .collect()
}

fn opts(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn text_batch(rows: i64) -> TestResult<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("v", DataType::Int64, true),
        Field::new("s", DataType::Utf8, true),
    ]));
    let s = StringArray::from(vec!["abcdefghijklmnopqrstuvwxyz"; usize::try_from(rows)?]);
    Ok(RecordBatch::try_new(
        schema,
        vec![Arc::new(Int64Array::from_iter_values(0..rows)), Arc::new(s)],
    )?)
}

#[test]
fn console_renders_as_spark_shows() -> TestResult {
    for (id, rows, num_rows, truncate) in [
        ("console-defaults", 22, 20, true),
        ("console-num-rows", 3, 2, true),
        ("console-no-truncate", 1, 20, false),
    ] {
        let text = render(0, &[text_batch(rows)?], num_rows, truncate)?;
        assert_eq!(
            text,
            observed(id)?["stdout"].as_str().ok_or("stdout")?,
            "{id}"
        );
    }
    Ok(())
}

/// The writer keeps the text of the first rows only, whatever the batches are.
#[test]
fn console_prints_the_same_for_one_batch_and_for_many() -> TestResult {
    let whole = text_batch(22)?;
    let expected = observed("console-defaults")?;
    let expected = expected["stdout"].as_str().ok_or("stdout")?;
    for size in [1, 7, 20, 21] {
        let batches: Vec<RecordBatch> = (0..22)
            .step_by(size)
            .map(|at| whole.slice(at, size.min(22 - at)))
            .collect();
        assert_eq!(render(0, &batches, 20, true)?, expected, "{size}");

        let seen = Arc::new(Mutex::new(String::new()));
        let sink_seen = Arc::clone(&seen);
        let out: krishiv_stream::sinks::console::Output = Arc::new(move |t: &str| {
            sink_seen
                .lock()
                .map(|mut s| s.push_str(t))
                .unwrap_or_default();
        });
        let sink = ConsoleSink::try_new(SinkId::default_single(), &opts(&[]), out)?;
        let mut writer = sink.task_writer();
        for batch in batches {
            now(writer.write(&Batch::new(batch)))?;
        }
        now(writer.prepare(EpochId(0)))?;
        assert_eq!(*seen.lock().map_err(|_| "lock")?, expected, "{size}");
        // The next epoch starts empty.
        seen.lock().map_err(|_| "lock")?.clear();
        now(writer.prepare(EpochId(1)))?;
        assert!(!seen.lock().map_err(|_| "lock")?.contains('|'));
    }
    Ok(())
}

/// Spark escapes `\\n`, `\\t` and the like in a cell (`Dataset.scala:344-348`).
#[test]
fn console_escapes_control_characters_in_a_cell() -> TestResult {
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(StringArray::from(vec!["a\nb", "t\tz"]))],
    )?;
    let text = render(0, &[batch], 20, false)?;
    assert!(text.contains("|a\\nb|"), "{text}");
    assert!(text.contains("|t\\tz|"), "{text}");
    assert_eq!(text.lines().filter(|l| l.starts_with('|')).count(), 3);
    Ok(())
}

#[test]
fn console_options_default_and_refuse_text() -> TestResult {
    let out: krishiv_stream::sinks::console::Output = Arc::new(|_: &str| {});
    assert!(ConsoleSink::try_new(SinkId::default_single(), &opts(&[]), Arc::clone(&out)).is_ok());
    let err = ConsoleSink::try_new(SinkId::default_single(), &opts(&[("numRows", "abc")]), out)
        .err()
        .ok_or("accepted")?;
    assert!(err.to_string().contains("For input string: \"abc\""));
    Ok(())
}

#[test]
fn console_writer_prints_at_the_barrier() -> TestResult {
    let seen = Arc::new(Mutex::new(String::new()));
    let sink_seen = Arc::clone(&seen);
    let out: krishiv_stream::sinks::console::Output = Arc::new(move |t: &str| {
        sink_seen
            .lock()
            .map(|mut s| s.push_str(t))
            .unwrap_or_default();
    });
    let sink = ConsoleSink::try_new(SinkId::default_single(), &opts(&[]), out)?;
    let mut writer = sink.task_writer();
    now(writer.write(&ints(vec![1, 2])?))?;
    now(writer.prepare(EpochId(4)))?;
    let text = seen.lock().map(|s| s.clone()).unwrap_or_default();
    assert!(
        text.contains("Batch: 4") && text.contains("|  1|"),
        "{text}"
    );
    Ok(())
}

fn run_epoch(mut writer: Box<dyn StreamSinkWriter>, epoch: u64, values: Vec<i64>) -> TestResult {
    now(writer.write(&ints(values)?))?;
    now(writer.prepare(EpochId(epoch)))?;
    Ok(())
}

#[test]
fn memory_append_complete_and_update() -> TestResult {
    let tables = MemoryTables::new();
    for (mode, expected) in [
        (OutputMode::Append, vec![vec![1], vec![2], vec![3]]),
        (OutputMode::Update, vec![vec![1], vec![2], vec![3]]),
        (OutputMode::Complete, vec![vec![3]]),
    ] {
        let sink = MemorySink::open(&tables, "t", SinkId::default_single(), mode, None)?;
        run_epoch(sink.task_writer(), 0, vec![1, 2])?;
        run_epoch(sink.task_writer(), 1, vec![3])?;
        assert_eq!(pairs(&tables.rows("t")), expected, "{mode:?}");
    }
    Ok(())
}

#[test]
fn memory_restart_rules_match_spark() -> TestResult {
    let tables = MemoryTables::new();
    let append = MemorySink::open(
        &tables,
        "t",
        SinkId::default_single(),
        OutputMode::Append,
        None,
    )?;
    run_epoch(append.task_writer(), 0, vec![1])?;
    let err = MemorySink::open(
        &tables,
        "t",
        SinkId::default_single(),
        OutputMode::Append,
        Some("ck/offsets"),
    )
    .err()
    .ok_or("append restarted")?;
    let message = observed("memory-append-restart")?["runs"][1]["error"]["message"]
        .as_str()
        .ok_or("message")?
        .replace("<dir>/", "");
    assert!(err.to_string().contains(&message), "{err}");
    assert_eq!(err.error_class(), ErrorClass::LegacyErrorTemp1299);

    let complete = MemorySink::open(
        &tables,
        "c",
        SinkId::default_single(),
        OutputMode::Complete,
        None,
    )?;
    run_epoch(complete.task_writer(), 0, vec![1])?;
    let again = MemorySink::open(
        &tables,
        "c",
        SinkId::default_single(),
        OutputMode::Complete,
        Some("ck/offsets"),
    )?;
    run_epoch(again.task_writer(), 1, vec![1, 2])?;
    assert_eq!(pairs(&tables.rows("c")), vec![vec![1], vec![2]]);

    // A new query with the same name replaces the table.
    let fresh = MemorySink::open(
        &tables,
        "t",
        SinkId::default_single(),
        OutputMode::Append,
        None,
    )?;
    assert!(tables.rows("t").is_empty());
    run_epoch(fresh.task_writer(), 0, vec![1])?;
    assert_eq!(pairs(&tables.rows("t")), vec![vec![1]]);
    Ok(())
}

type Events = Arc<Mutex<Vec<String>>>;
type Calls = Arc<Mutex<Vec<(u64, Vec<Vec<i64>>)>>>;

struct Recorder {
    events: Events,
    open_returns: bool,
    fail_at: Option<i64>,
    fail_close: bool,
}

impl ForeachWriter for Recorder {
    fn open(&mut self, partition_id: u32, epoch_id: u64) -> Result<bool, String> {
        self.push(format!("open {partition_id} {epoch_id}"));
        Ok(self.open_returns)
    }
    fn process(&mut self, batch: &RecordBatch, row: usize) -> Result<(), String> {
        let v = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .map_or(-1, |c| c.value(row));
        self.push(format!("process {v}"));
        if self.fail_at == Some(v) {
            Err("boom".to_owned())
        } else {
            Ok(())
        }
    }
    fn close(&mut self, error: Option<&str>) -> Result<(), String> {
        self.push(format!("close {}", error.map_or("none", |_| "error")));
        if self.fail_close {
            Err("cannot flush".to_owned())
        } else {
            Ok(())
        }
    }
}

impl Recorder {
    fn push(&self, event: String) {
        if let Ok(mut e) = self.events.lock() {
            e.push(event);
        }
    }
}

fn foreach(events: &Events, open_returns: bool, fail_at: Option<i64>) -> ForeachSink {
    let events = Arc::clone(events);
    ForeachSink::new(
        SinkId::default_single(),
        Arc::new(move || {
            Box::new(Recorder {
                events: Arc::clone(&events),
                open_returns,
                fail_at,
                fail_close: false,
            })
        }),
    )
}

fn golden_events(id: &str) -> TestResult<Vec<String>> {
    observed(id)?["events"]
        .as_array()
        .ok_or("events")?
        .iter()
        .map(|e| {
            let parts: Vec<String> = e
                .as_array()
                .ok_or("event")?
                .iter()
                .map(|p| match p {
                    Value::Null => "none".to_owned(),
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                })
                .collect();
            Ok(parts.join(" "))
        })
        .collect()
}

#[test]
fn foreach_calls_open_process_close_per_epoch() -> TestResult {
    let events = Events::default();
    let sink = foreach(&events, true, None);
    run_epoch(sink.task_writer(0), 0, vec![1, 2])?;
    run_epoch(sink.task_writer(0), 1, vec![3])?;
    assert_eq!(
        *events.lock().map_err(|_| "lock")?,
        golden_events("foreach-two-epochs")?
    );

    let events = Events::default();
    run_epoch(foreach(&events, false, None).task_writer(0), 0, vec![1])?;
    assert_eq!(
        *events.lock().map_err(|_| "lock")?,
        golden_events("foreach-open-false")?
    );
    Ok(())
}

#[test]
fn foreach_closes_with_the_error_and_the_epoch_fails() -> TestResult {
    let events = Events::default();
    let sink = foreach(&events, true, Some(2));
    let mut writer = sink.task_writer(0);
    now(writer.write(&ints(vec![1, 2, 3])?))?;
    let err = now(writer.prepare(EpochId(0)))
        .err()
        .ok_or("epoch passed")?;
    assert_eq!(err.error_class(), ErrorClass::ForeachUserFunctionError);
    assert_eq!(
        *events.lock().map_err(|_| "lock")?,
        golden_events("foreach-process-raises")?
    );
    Ok(())
}

#[test]
fn an_error_of_foreach_close_fails_the_epoch() -> TestResult {
    for (fail_at, wants) in [
        (None, &["cannot flush"][..]),
        (Some(2), &["boom", "cannot flush"][..]),
    ] {
        let sink = ForeachSink::new(
            SinkId::default_single(),
            Arc::new(move || {
                Box::new(Recorder {
                    events: Events::default(),
                    open_returns: true,
                    fail_at,
                    fail_close: true,
                })
            }),
        );
        let mut writer = sink.task_writer(0);
        now(writer.write(&ints(vec![1, 2])?))?;
        let err = now(writer.prepare(EpochId(0)))
            .err()
            .ok_or("epoch passed")?;
        assert_eq!(err.error_class(), ErrorClass::ForeachUserFunctionError);
        for want in wants {
            assert!(err.to_string().contains(want), "{err}");
        }
    }
    Ok(())
}

fn taken(events: &Events) -> Vec<String> {
    events
        .lock()
        .map(|mut e| std::mem::take(&mut *e))
        .unwrap_or_default()
}

/// The calls are those of the batched epochs, made while the epoch is open.
#[test]
fn foreach_gets_the_rows_of_a_continuous_epoch_as_they_come() -> TestResult {
    let events = Events::default();
    let mut writer = foreach(&events, true, None).task_writer(0);
    writer.begin(EpochId(0), true)?;
    assert_eq!(taken(&events), ["open 0 0"]);
    now(writer.write(&ints(vec![1])?))?;
    assert_eq!(taken(&events), ["process 1"]);
    now(writer.write(&ints(vec![2])?))?;
    now(writer.prepare(EpochId(0)))?;
    assert_eq!(taken(&events), ["process 2", "close none"]);

    // No partition: nothing is called, until rows of a split found in the epoch come.
    writer.begin(EpochId(1), false)?;
    now(writer.write(&ints(vec![])?))?;
    now(writer.prepare_unassigned(EpochId(1)))?;
    assert!(taken(&events).is_empty());
    writer.begin(EpochId(2), false)?;
    now(writer.write(&ints(vec![3])?))?;
    now(writer.prepare_unassigned(EpochId(2)))?;
    assert_eq!(taken(&events), ["open 0 2", "process 3", "close none"]);

    // The task ends inside an epoch.
    writer.begin(EpochId(3), true)?;
    drop(writer);
    assert_eq!(taken(&events), ["open 0 3", "close error"]);

    let mut writer = foreach(&events, false, None).task_writer(0);
    writer.begin(EpochId(0), true)?;
    now(writer.write(&ints(vec![1])?))?;
    now(writer.prepare(EpochId(0)))?;
    assert_eq!(taken(&events), ["open 0 0", "close none"]);
    Ok(())
}

#[test]
fn foreach_closes_once_when_a_row_of_a_continuous_epoch_fails() -> TestResult {
    let events = Events::default();
    let mut writer = foreach(&events, true, Some(2)).task_writer(0);
    writer.begin(EpochId(0), true)?;
    let error = now(writer.write(&ints(vec![1, 2, 3])?)).err();
    let error = error.ok_or("the row passed")?;
    assert_eq!(error.error_class(), ErrorClass::ForeachUserFunctionError);
    drop(writer);
    let calls = ["open 0 0", "process 1", "process 2", "close error"];
    assert_eq!(taken(&events), calls);
    Ok(())
}

#[test]
fn foreach_batch_replays_the_same_batch_id_and_rows() -> TestResult {
    let calls: Calls = Arc::default();
    let seen = Arc::clone(&calls);
    let sink = ForeachBatchSink::new(
        SinkId::default_single(),
        Arc::new(move |id: u64, rows: &[RecordBatch]| {
            seen.lock()
                .map_err(|e| e.to_string())?
                .push((id, pairs(rows)));
            Ok(())
        }),
    );
    assert_eq!(
        sink.delivery(),
        krishiv_stream::sink::Delivery::AtLeastOnceBatch
    );
    let key = |c| StreamCommit {
        query_id: QueryId(1),
        sink_id: SinkId::default_single(),
        c: EpochId(c),
        committed_through: None,
        recovered: false,
        recovered_set_has_files: false,
    };
    for _ in 0..2 {
        // The second pass is the replay of the same epoch after a restart.
        run_epoch(sink.task_writer(), 5, vec![7, 8])?;
        now(sink.commit(key(5), Vec::new()))?;
    }
    let calls = calls.lock().map_err(|_| "lock")?.clone();
    assert_eq!(calls, vec![(5, vec![vec![7], vec![8]]); 2]);
    Ok(())
}

#[test]
fn foreach_batch_function_error_has_its_class() -> TestResult {
    let sink = ForeachBatchSink::new(
        SinkId::default_single(),
        Arc::new(|_: u64, _: &[RecordBatch]| Err("boom".to_owned())),
    );
    let key = StreamCommit {
        query_id: QueryId(1),
        sink_id: SinkId::default_single(),
        c: EpochId(0),
        committed_through: None,
        recovered: false,
        recovered_set_has_files: false,
    };
    run_epoch(sink.task_writer(), 0, vec![1])?;
    let err = now(sink.commit(key, Vec::new()))
        .err()
        .ok_or("function error swallowed")?;
    assert_eq!(err.error_class(), ErrorClass::ForeachBatchUserFunctionError);
    Ok(())
}

#[test]
fn foreach_batch_retry_calls_the_function_again_after_a_failure() -> TestResult {
    let calls = Arc::new(Mutex::new(0_u32));
    let seen = Arc::clone(&calls);
    let sink = ForeachBatchSink::new(
        SinkId::default_single(),
        Arc::new(move |_: u64, _: &[RecordBatch]| {
            let mut n = seen.lock().map_err(|_| "lock".to_owned())?;
            *n += 1;
            if *n == 1 {
                Err("first call fails".to_owned())
            } else {
                Ok(())
            }
        }),
    );
    let key = StreamCommit {
        query_id: QueryId(1),
        sink_id: SinkId::default_single(),
        c: EpochId(0),
        committed_through: None,
        recovered: false,
        recovered_set_has_files: false,
    };
    run_epoch(sink.task_writer(), 0, vec![1])?;
    assert!(now(sink.commit(key.clone(), Vec::new())).is_err());
    now(sink.commit(key, Vec::new()))?;
    assert_eq!(*calls.lock().map_err(|_| "lock")?, 2);
    Ok(())
}

#[test]
fn foreach_batch_is_refused_in_the_continuous_profile() {
    let err = ForeachBatchSink::check_profile(true).err();
    assert!(err.is_some_and(|e| e.to_string().contains("epoch-batched")));
    assert!(ForeachBatchSink::check_profile(false).is_ok());
}

fn task_ctx(partition: u32) -> TestResult<StreamTaskContext> {
    Ok(StreamTaskContext {
        query: QueryId(1),
        task: krishiv_types::stream::TaskId {
            fragment: 0,
            partition,
        },
        generation: 0,
        writer: krishiv_stream::WriterId([1; 16]),
        conf: Arc::default(),
        key_groups: 0..1,
        released: krishiv_stream::ReleasedThrough::default(),
        exec: krishiv_exec::testing::standalone_task_context()?,
    })
}

fn cleanup(keep: &[PreparedTxn]) -> StagedCleanup<'_> {
    static WRITERS: BTreeSet<WriterId> = BTreeSet::new();
    StagedCleanup {
        generation: 0,
        committed_through: None,
        floor: None,
        keep,
        writers: &WRITERS,
    }
}

fn commit_key() -> StreamCommit {
    StreamCommit {
        query_id: QueryId(1),
        sink_id: SinkId::default_single(),
        c: EpochId(1),
        committed_through: None,
        recovered: false,
        recovered_set_has_files: false,
    }
}

/// Every `StreamSink` method of the at-least-once sinks, through the trait: a commit and a
/// recovery have nothing to do, a writer is opened from the task's context.
fn drive_trait(sink: &dyn StreamSink, delivery: Delivery, partition: u32) -> TestResult {
    assert_eq!(sink.delivery(), delivery);
    let ctx = task_ctx(partition)?;
    let mut writer = sink.writer(&ctx)?;
    now(writer.write(&ints(vec![1, 2])?))?;
    let txn: PreparedTxn = now(writer.prepare(EpochId(1)))?;
    now(sink.commit(commit_key(), vec![txn.clone()]))?;
    now(sink.recover(
        QueryId(1),
        &SinkId::default_single(),
        cleanup(std::slice::from_ref(&txn)),
    ))?;
    now(sink.abort(QueryId(1), &SinkId::default_single(), vec![txn]))?;
    Ok(())
}

#[test]
fn the_at_least_once_sinks_serve_the_stream_sink_trait() -> TestResult {
    let out: krishiv_stream::sinks::console::Output = Arc::new(|_: &str| {});
    let console = ConsoleSink::try_new(SinkId::default_single(), &opts(&[]), out)?;
    assert!(format!("{console:?}").contains("ConsoleSink"));
    drive_trait(&console, Delivery::AtLeastOnceRow, 0)?;

    let tables = MemoryTables::new();
    let memory = MemorySink::open(
        &tables,
        "trait",
        SinkId::default_single(),
        OutputMode::Append,
        None,
    )?;
    drive_trait(&memory, Delivery::AtLeastOnceRow, 0)?;
    assert_eq!(pairs(&tables.rows("trait")), vec![vec![1], vec![2]]);

    let events: Events = Arc::default();
    let each = foreach(&events, true, None);
    assert!(format!("{each:?}").contains("ForeachSink"));
    drive_trait(&each, Delivery::AtLeastOnceRow, 3)?;
    assert!(!events.lock().map_err(|_| "lock")?.is_empty());

    let calls: Arc<Mutex<Vec<u64>>> = Arc::default();
    let seen = Arc::clone(&calls);
    let batch = ForeachBatchSink::new(
        SinkId::default_single(),
        Arc::new(move |id: u64, _: &[RecordBatch]| {
            seen.lock().map_err(|e| e.to_string())?.push(id);
            Ok(())
        }),
    );
    assert!(format!("{batch:?}").contains("ForeachBatchSink"));
    drive_trait(&batch, Delivery::AtLeastOnceBatch, 0)?;
    // Recovery drops what a crashed epoch staged and an abort drops one epoch's: a commit after
    // either has nothing to hand the function.
    now(batch.recover(QueryId(1), &SinkId::default_single(), cleanup(&[])))?;
    now(batch.commit(commit_key(), Vec::new()))?;
    Ok(())
}

#[test]
fn console_refuses_a_truncate_that_is_not_a_boolean() -> TestResult {
    let out: krishiv_stream::sinks::console::Output = Arc::new(|_: &str| {});
    for (value, ok) in [("FALSE", true), ("True", true), ("maybe", false)] {
        let r = ConsoleSink::try_new(
            SinkId::default_single(),
            &opts(&[("truncate", value)]),
            Arc::clone(&out),
        );
        assert_eq!(r.is_ok(), ok, "{value}");
        if let Err(e) = r {
            assert!(e.to_string().contains("For input string: \"maybe\""), "{e}");
        }
    }
    Ok(())
}

#[test]
fn console_renders_nothing_for_no_batches_and_null_for_a_null_cell() -> TestResult {
    let empty = render(0, &[], 20, true)?;
    assert!(
        empty.contains("Batch: 0") && !empty.contains('|'),
        "{empty}"
    );
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(StringArray::from(vec![
            Some("a\rb\u{0C}\u{08}\u{0B}\u{07}"),
            None,
        ]))],
    )?;
    let text = render(0, &[batch], 20, false)?;
    assert!(text.contains("|null "), "{text}");
    assert!(text.contains("a\\rb\\f\\b\\v\\a"), "{text}");
    Ok(())
}
