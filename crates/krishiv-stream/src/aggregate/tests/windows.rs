// SPDX-License-Identifier: Apache-2.0
//! Grouping by an event time or a window over one: Spark 4.2.0's tumbling and sliding runs batch by batch, and a
//! reference over random epochs, restarts and watermarks.

use arrow_array::builder::{Int64Builder, ListBuilder};
use arrow_array::{BooleanArray, StringViewArray, StructArray, TimestampMicrosecondArray};
use arrow_schema::{Fields, TimeUnit};

use super::goldens::{goldens, list, mode};
use super::*;

const SECOND: i64 = 1_000_000;

/// The windowed runs of Spark with their window and slide, in seconds.
pub(super) const WINDOWED: [(&str, i64, i64); 18] = [
    ("null_key_tumbling_update", 10, 10),
    ("null_time_tumbling_append", 10, 10),
    ("null_time_tumbling_update", 10, 10),
    ("sliding_10s_4s_update_nowm", 10, 4),
    ("sliding_10s_5s_append", 10, 5),
    ("sliding_10s_5s_complete_nowm", 10, 5),
    ("sliding_10s_5s_update", 10, 5),
    ("sliding_10s_5s_update_negative_times", 10, 5),
    ("tumbling_append", 10, 10),
    ("tumbling_append_allowMultiple_false", 10, 10),
    ("tumbling_append_noDataBatches_disabled", 10, 10),
    ("tumbling_complete", 10, 10),
    ("tumbling_complete_nowm", 10, 10),
    ("tumbling_update", 10, 10),
    ("tumbling_update_allowMultiple_false", 10, 10),
    ("tumbling_update_negative_times", 10, 10),
    ("tumbling_update_noDataBatches_disabled", 10, 10),
    ("tumbling_update_nowm", 10, 10),
];

const WINDOW: StreamAggregateTime = StreamAggregateTime {
    key: 0,
    window: true,
};

const TIMESTAMP: StreamAggregateTime = StreamAggregateTime {
    key: 0,
    window: false,
};

fn timestamp() -> ArrowType {
    ArrowType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

fn timestamps(seconds: impl IntoIterator<Item = Option<i64>>) -> ArrayRef {
    let micros = seconds.into_iter().map(|s| s.map(|s| s * SECOND));
    Arc::new(
        micros
            .collect::<TimestampMicrosecondArray>()
            .with_timezone("UTC"),
    )
}

fn window_fields() -> Fields {
    vec![
        Field::new("start", timestamp(), true),
        Field::new("end", timestamp(), true),
    ]
    .into()
}

/// The columns `time, k, v`, `time` of this type.
fn timed_schema(time: &str, data_type: ArrowType) -> SchemaRef {
    let mut fields = vec![Arc::new(Field::new(time, data_type, true))];
    fields.extend(schema().fields().iter().cloned());
    Arc::new(Schema::new(fields))
}

/// `rows` with the column `time` before theirs.
fn timed(time: &str, column: ArrayRef, input: &[Row<'_>]) -> RecordBatch {
    let schema = timed_schema(time, column.data_type().clone());
    let mut columns = vec![column];
    columns.extend(rows(input).columns().iter().cloned());
    RecordBatch::try_new(schema, columns).expect("a batch")
}

/// The rows the generator below the operator makes: one for each window a row's time (in seconds) is in, none for a
/// NULL time.
fn windowed(input: &[(Option<i64>, Row<'_>)], size: i64, slide: i64) -> RecordBatch {
    let (mut starts, mut found) = (Vec::new(), Vec::new());
    for (time, row) in input {
        let Some(time) = *time else { continue };
        let mut start = time - time.rem_euclid(slide);
        while start > time - size {
            starts.push(start);
            found.push(*row);
            start -= slide;
        }
    }
    let ends = timestamps(starts.iter().map(|s| Some(s + size)));
    let columns = vec![timestamps(starts.into_iter().map(Some)), ends];
    let windows = StructArray::new(window_fields(), columns, None);
    timed("window", Arc::new(windows), &found)
}

fn windowed_spec(
    backend: &Arc<MemoryBackend>,
    keys: &[usize],
    sum: bool,
    time: Option<StreamAggregateTime>,
    output: StreamAggregateOutput,
) -> StreamAggregateSpec {
    let mut aggregates = vec![AggregateExpr::count_star("c")];
    if sum {
        let v = AggregateExpr::new(AggregateFunction::Sum, 2, ArrowType::Int32, "s");
        aggregates.push(v);
    }
    let input = timed_schema("window", ArrowType::Struct(window_fields()));
    StreamAggregateSpec {
        time,
        ..spec_of(backend, input, keys, aggregates, output)
    }
}

/// The rows of `batches` with the window as Spark's runs select it: its start `ws` and end `we` in seconds.
fn flat(batches: &[RecordBatch]) -> Vec<Value> {
    let mut found = json_rows(batches);
    for row in &mut found {
        let cells = row.as_object_mut().expect("a row");
        let window = cells.remove("window").expect("a window");
        for (name, field) in [("ws", "start"), ("we", "end")] {
            let micros = window[field].as_i64().expect("a time");
            assert_eq!(micros % SECOND, 0);
            cells.insert(name.to_owned(), json!(micros / SECOND));
        }
    }
    normal(found)
}

/// The late rows of the epoch and how many groups they are of, the number Spark reports.
async fn late_groups(run: &mut Run, keys: usize) -> (u64, usize) {
    let (mut dropped, mut groups) = (0, BTreeSet::new());
    for late in run.op.take_late(&mut run.local) {
        assert_eq!(late.operator, 3);
        let batch = late.batch.expect("the late rows");
        assert_eq!(late.rows, batch.num_rows() as u64);
        dropped += late.rows;
        for row in 0..batch.num_rows() {
            let columns = batch.data().columns().iter().take(keys);
            let key: Vec<Value> = columns.map(|c| cell(c, row)).collect();
            groups.insert(json!(key).to_string());
        }
    }
    (dropped, groups.len())
}

/// The watermark of a batch in microseconds: Spark's progress prints a time of day of 1970-01-01.
fn watermark_us(batch: &Value) -> Option<i64> {
    batch["progress"]["watermark"].as_str().map(time_of_day_us)
}

fn time_of_day_us(text: &str) -> i64 {
    let time = text.strip_prefix("1970-01-01T").expect("the first day");
    let time = time.strip_suffix(".000Z").expect("whole seconds");
    let seconds = time.split(':').fold(0, |all, part| {
        all * 60 + part.parse::<i64>().expect("a number")
    });
    seconds * SECOND
}

async fn replay(name: &str, (size, slide): (i64, i64), case: &Value, checkpoint_every: u64) {
    let columns = list(case, "schema");
    let has = |column: &str| columns.iter().any(|c| c[0] == column);
    let keys: &[usize] = if has("k") { &[0, 1] } else { &[0] };
    let first = &list(&list(case, "steps")[0], "batches")[0];
    let time = watermark_us(first).map(|_| WINDOW);
    let backend = Arc::new(MemoryBackend::new());
    let spec = windowed_spec(&backend, keys, has("s"), time, mode(case));
    let mut run = Run::new(spec).await;

    let schema = run.op.schema();
    let found: Vec<Value> = (schema.fields().iter().skip(1))
        .map(|field| {
            let data_type = DataType::from_arrow_field(field).expect("a type");
            json!([field.name(), data_type.simple_string(), field.is_nullable()])
        })
        .collect();
    assert_eq!(schema.field(0).name(), "window", "{name}");
    assert_eq!(found, columns[2..], "{name}: the result columns");

    // Spark filters late rows by the watermark of the batch before, which is 0 before the first one.
    let mut before_us = if time.is_some() { 0 } else { i64::MIN };
    for step in list(case, "steps") {
        for (at, batch) in list(step, "batches").iter().enumerate() {
            let eviction_us = watermark_us(batch).unwrap_or(i64::MIN);
            run.begin_at(before_us, eviction_us).await;
            before_us = eviction_us;
            // The batches after a step's first one have no data.
            if at == 0 {
                let input: Vec<(Option<i64>, Row<'_>)> = (list(step, "input").iter())
                    .map(|row| {
                        let v = row["v"].as_i64().map(|v| i32::try_from(v).expect("an int"));
                        (row["t"].as_i64(), (row["k"].as_str(), v))
                    })
                    .collect();
                run.push(windowed(&input, size, slide)).await;
            }
            let held = run.entries().await;
            let kind = if run.epoch.is_multiple_of(checkpoint_every) {
                BarrierKind::Checkpoint
            } else {
                BarrierKind::EpochOnly
            };
            let out = run.barrier(kind).await;
            let at = format!("{name}, batch {}", batch["batchId"]);
            let expected = normal(list(batch, "rows").clone());
            assert_eq!(flat(&out.batches), expected, "{at}");
            let left = run.entries().await;
            let state = &batch["progress"]["stateOperators"][0];
            assert_eq!(state["numRowsTotal"], left, "{at}");
            assert_eq!(state["numRowsUpdated"], out.updated, "{at}");
            assert_eq!(state["numRowsRemoved"], held - left, "{at}");
            let (_, late) = late_groups(&mut run, keys.len()).await;
            assert_eq!(state["numRowsDroppedByWatermark"], late, "{at}");
            if let Some(snapshots) = out.snapshots {
                run = run.restart(snapshots).await;
            }
        }
    }
    assert!(run.epoch > 0, "{name}");
}

#[tokio::test]
async fn sparks_windowed_runs_with_restarts_and_without() {
    let cases = goldens();
    for checkpoint_every in [1, 2, 3, 1_000] {
        for (name, size, slide) in WINDOWED {
            replay(name, (size, slide), &cases[name], checkpoint_every).await;
        }
    }
}

/// A stored window holds its own bounds, so a query goes on with tumbling windows of another size.
#[tokio::test]
async fn a_query_restarts_with_larger_tumbling_windows() {
    let cases = goldens();
    let case = &cases["restart_tumbling_10s_to_20s"];
    // `RESTART_ROWS` of the generator, before and after the restart.
    let input = [
        (Some(1), (Some("a"), Some(5))),
        (Some(3), (Some("b"), Some(7))),
        (Some(12), (Some("a"), None)),
    ];
    let backend = Arc::new(MemoryBackend::new());
    let mut run = Run::new(windowed_spec(&backend, &[0], false, None, Update)).await;
    run.begin().await;
    run.push(windowed(&input, 10, 10)).await;
    let snapshots = run.barrier(BarrierKind::Checkpoint).await.snapshots;
    let mut run = run.restart(snapshots.expect("snapshots")).await;
    run.begin().await;
    run.push(windowed(&input, 20, 20)).await;
    let found = flat(&run.barrier(BarrierKind::Checkpoint).await.batches);
    assert_eq!(found, [json!({"ws": 0, "we": 20, "c": 3})]);
    let window = json!({"start": "1970-01-01 00:00:00", "end": "1970-01-01 00:00:20"});
    assert_eq!(
        case["restart_batches"][0]["rows"],
        json!([{"window": window, "c": 3}])
    );
}

/// `count(*) AS c` by the timestamp `t` and `k`.
fn by_time(backend: &Arc<MemoryBackend>, output: StreamAggregateOutput) -> StreamAggregateSpec {
    let count = vec![AggregateExpr::count_star("c")];
    StreamAggregateSpec {
        time: Some(TIMESTAMP),
        ..spec_of(
            backend,
            timed_schema("t", timestamp()),
            &[0, 1],
            count,
            output,
        )
    }
}

fn by_time_rows(input: &[(Option<i64>, String)]) -> RecordBatch {
    let keys: Vec<Row<'_>> = input
        .iter()
        .map(|(_, k)| (Some(k.as_str()), None))
        .collect();
    timed("t", timestamps(input.iter().map(|(t, _)| *t)), &keys)
}

#[tokio::test]
async fn closed_groups_come_in_parts_from_the_overlay_and_from_the_committed_state() {
    for kind in [BarrierKind::EpochOnly, BarrierKind::Checkpoint] {
        let mut run = Run::new(by_time(&Arc::new(MemoryBackend::new()), Append)).await;
        let input: Vec<_> = (0..20_000)
            .map(|i| (Some(i % 7 + 1), format!("k{i}")))
            .collect();
        run.begin_at(0, 0).await;
        run.push(by_time_rows(&input)).await;
        assert!(run.barrier(kind).await.batches.is_empty());
        // Half of them is closed, then the rest; nothing comes twice.
        let mut names = BTreeSet::new();
        for (late, closed) in [(0, 3), (3, 7), (7, 9)] {
            run.begin_at(late * SECOND, closed * SECOND).await;
            let out = run.barrier(kind).await;
            assert!(out.batches.iter().all(|b| b.num_rows() <= OUTPUT_ROWS));
            for row in json_rows(&out.batches) {
                let time = row["t"].as_i64().expect("a time");
                assert!(time > late * SECOND && time <= closed * SECOND);
                assert_eq!(row["c"], 1);
                assert!(names.insert(row["k"].to_string()), "{row} twice");
            }
        }
        assert_eq!(names.len(), input.len());
        assert_eq!(run.entries().await, 0);
    }
}

/// The batch is split once, and both parts are paid for until its last slice is processed.
#[tokio::test]
async fn the_late_rows_of_a_batch_in_slices_are_split_once_and_paid_for() {
    let mut run = Run::new(by_time(&Arc::new(MemoryBackend::new()), Append)).await;
    let input: Vec<_> = (0..6_000)
        .map(|i| (Some(i % 2 * 10 + 1), format!("k{i}")))
        .collect();
    let batch = Batch::new(by_time_rows(&input));
    run.begin_at(5 * SECOND, 5 * SECOND).await;
    let (mut slices, mut kept) = (0, None);
    loop {
        let step = (run.op.prefetch(0, &batch, 1, &mut run.local).await).expect("a slice");
        let task = run.task();
        let (rows, late) = task.split.as_ref().expect("late rows");
        let parts = new_bytes([rows, late.batch.as_ref().expect("the late rows")], &batch);
        let found = task.cursor.as_ref().expect("a slice").bytes;
        assert_eq!(task.pinned.size(), parts + found);
        // The same columns in every slice, not a new split.
        let column = Arc::clone(rows.data().column(0));
        assert!(Arc::ptr_eq(
            kept.get_or_insert(Arc::clone(&column)),
            &column
        ));
        let output = (run.op.process(0, &batch, &mut run.local)).expect("a processed slice");
        assert!(matches!(output, OperatorOutput::NeedMoreInput(None)));
        slices += 1;
        if step == PrefetchStep::Ready {
            break;
        }
        assert_eq!(run.task().pinned.size(), parts);
        assert!(run.op.take_late(&mut run.local).is_empty(), "counted once");
    }
    assert!(slices > 1);
    assert_eq!(run.task().pinned.size(), 0);
    assert_eq!(late_groups(&mut run, 2).await, (3_000, 3_000));
    assert_eq!(run.entries().await, 3_000);
}

#[test]
fn an_event_time_decides_the_mode_and_the_state() {
    let backend = Arc::new(MemoryBackend::new());
    let refused = |spec| StreamAggregate::new(spec).map(|_| ()).is_err();
    assert!(refused(spec(&backend, true, Append)), "nothing closes");
    let outside = StreamAggregateTime {
        key: 2,
        ..TIMESTAMP
    };
    assert!(refused(StreamAggregateSpec {
        time: Some(outside),
        ..by_time(&backend, Update)
    }));

    let of = |spec| {
        let op = StreamAggregate::new(spec).expect("an operator");
        (op.no_data_epoch(), op.state_name())
    };
    let (advance, name) = of(by_time(&backend, Append));
    assert_eq!(advance, NoDataEpoch::OnWatermarkAdvance);
    let update = of(by_time(&backend, Update));
    assert_eq!(update, (NoDataEpoch::OnWatermarkAdvance, name.clone()));
    // Complete mode evicts nothing and has the same state, so a restart may change the mode.
    let complete = of(by_time(&backend, Complete));
    assert_eq!(complete, (NoDataEpoch::Never, name.clone()));
    let untimed = of(StreamAggregateSpec {
        time: None,
        ..by_time(&backend, Update)
    });
    assert_eq!(untimed.0, NoDataEpoch::Never);
    assert_ne!(untimed.1, name, "its keys have another layout");
    let types = [DataType::Timestamp, DataType::Timestamp];
    let second = aggregate_state_name(
        &NormKeyEncoder::new(&types).expect("an encoder"),
        &types,
        Some(StreamAggregateTime {
            key: 1,
            ..TIMESTAMP
        }),
    );
    assert_ne!(second, name, "another key comes first");
}

/// A watermark may be on a user's struct with its `end` anywhere, and the schema check of a restart does not look at the
/// names of a key's fields: the state's name says which field the time in the key came from.
#[test]
fn the_state_name_says_where_the_end_of_the_window_is() {
    let name = |fields: &[&str]| {
        let fields = (fields.iter()).map(|name| Field::new(*name, timestamp(), true));
        let window = ArrowType::Struct(fields.collect());
        let count = vec![AggregateExpr::count_star("c")];
        let backend = Arc::new(MemoryBackend::new());
        let spec = spec_of(&backend, timed_schema("w", window), &[0], count, Update);
        let spec = StreamAggregateSpec {
            time: Some(WINDOW),
            ..spec
        };
        StreamAggregate::new(spec)
            .expect("an operator")
            .state_name()
    };
    assert_eq!(name(&["start", "end"]), "wagg0.k1");
    assert_eq!(name(&["end", "start"]), "wagg0e0.k1");
    assert_eq!(name(&["a", "b", "end"]), "wagg0e2.k1");
}

/// The parts of a split are copies: nothing is copied before the pool gave their memory.
#[tokio::test]
async fn late_rows_are_split_off_only_once_there_is_memory_for_it() {
    let input: Vec<_> = (0..1_000)
        .map(|i| (Some(i % 2 * 10 + 1), format!("k{i}")))
        .collect();
    let batch = Batch::new(by_time_rows(&input));
    let bytes = split_bytes(&batch);
    assert!(bytes > 8_000);
    let spec = by_time(&Arc::new(MemoryBackend::new()), Append);
    let limit = 1 << 20;
    let mut run = Run::with(spec, Some(limit), 0..KEY_GROUPS).await;
    run.begin_at(5 * SECOND, 5 * SECOND).await;
    // Another holder leaves less than the split needs: a step below `bytes` was refused.
    let mut step = limit;
    while step >= bytes / 2 {
        if run.task().scratch.memory.try_grow(step).is_err() {
            step /= 2;
        }
    }
    let step = (run.op.prefetch(0, &batch, 1 << 20, &mut run.local).await).expect("an answer");
    assert_eq!(step, PrefetchStep::More);
    let task = run.task();
    assert!(task.split.is_none() && task.cursor.is_none());
    assert_eq!(task.pinned.size(), 0);
    assert_eq!(task.unsplit_bytes, bytes);
    assert!(matches!(
        run.op.fold(&batch, run.local.downcast_mut().expect("the task")),
        Ok(OperatorOutput::NeedMemory { bytes: asked }) if asked == bytes
    ));
    assert!(run.task().split.is_none());

    // With the memory `process` takes no row, and the batch then goes on as any other.
    run.task().scratch.release();
    let output = (run.op.process(0, &batch, &mut run.local)).expect("an answer");
    assert!(matches!(output, OperatorOutput::NeedMoreInput(None)));
    assert_eq!(run.task().pinned.size(), bytes, "held for the split");
    assert!(run.op.take_late(&mut run.local).is_empty());
    let output = (run.try_push_within(&batch, 1 << 20).await).expect("a processed batch");
    assert!(matches!(output, OperatorOutput::NeedMoreInput(None)));
    assert_eq!(run.task().pinned.size(), 0);
    assert_eq!(late_groups(&mut run, 2).await, (500, 500));
    assert_eq!(run.entries().await, 500);
}

/// Rows `t, k, v` and a column of lists the aggregate does not read, every second row late at 5 seconds.
fn with_lists(rows: usize, each: usize) -> RecordBatch {
    let input: Vec<_> = (0..rows)
        .map(|i| (Some(i as i64 % 2 * 10 + 1), format!("k{i}")))
        .collect();
    let batch = by_time_rows(&input);
    let mut lists = ListBuilder::new(Int64Builder::new());
    for _ in 0..rows {
        (0..each).for_each(|i| lists.values().append_value(i as i64));
        lists.append(true);
    }
    let lists: ArrayRef = Arc::new(lists.finish());
    let mut fields = batch.schema().fields().to_vec();
    fields.push(Arc::new(Field::new("l", lists.data_type().clone(), true)));
    let mut columns = batch.columns().to_vec();
    columns.push(lists);
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("a batch")
}

fn over_lists(batch: &RecordBatch) -> StreamAggregateSpec {
    let count = vec![AggregateExpr::count_star("c")];
    let backend = Arc::new(MemoryBackend::new());
    StreamAggregateSpec {
        time: Some(TIMESTAMP),
        ..spec_of(&backend, batch.schema(), &[0, 1], count, Append)
    }
}

/// Arrow's buffers grow beyond what was asked for: the rest is paid before the state is read, or the copies go and the
/// whole is asked for.
#[tokio::test]
async fn what_the_copies_took_is_paid_before_the_state_is_read() {
    let batch = with_lists(1_000, 9);
    let mut run = Run::with(over_lists(&batch), Some(1 << 20), 0..KEY_GROUPS).await;
    let batch = Batch::new(batch);
    run.begin_at(5 * SECOND, 5 * SECOND).await;
    let asked = split_bytes(&batch);
    // All but the bytes asked for and a few more is taken.
    let task = run.task();
    task.pinned.try_grow(asked).expect("the bytes asked for");
    let mut step = 1 << 20;
    while step >= 1_024 {
        if task.scratch.memory.try_grow(step).is_err() {
            step /= 2;
        }
    }
    task.pinned.shrink(asked);
    let step = (run.op.prefetch(0, &batch, 1 << 20, &mut run.local).await).expect("an answer");
    assert_eq!(step, PrefetchStep::More);
    let task = run.task();
    assert!(task.split.is_none() && task.cursor.is_none());
    let took = task.unsplit_bytes;
    assert!(took > asked + 1_024, "{took} of {asked}");
    let missing = took - task.pinned.size();
    assert!(matches!(
        run.op.fold(&batch, run.local.downcast_mut().expect("the task")),
        Ok(OperatorOutput::NeedMemory { bytes }) if bytes == missing
    ));

    run.task().scratch.release();
    let output = (run.op.process(0, &batch, &mut run.local)).expect("an answer");
    assert!(matches!(output, OperatorOutput::NeedMoreInput(None)));
    (run.op.prefetch(0, &batch, 1 << 20, &mut run.local).await).expect("a slice");
    assert_eq!(run.task().split_bytes, took);
    let output = (run.op.process(0, &batch, &mut run.local)).expect("an answer");
    assert!(matches!(output, OperatorOutput::NeedMoreInput(None)));
    assert_eq!(run.task().pinned.size(), 0);
    assert_eq!(late_groups(&mut run, 2).await, (500, 500));
}

/// A slice of a batch whose lists hold more than the task may have is split within the task's memory.
#[tokio::test]
async fn a_slice_is_split_with_the_memory_of_its_own_lists() {
    let limit = 1 << 20;
    let whole = with_lists(20_000, 20);
    assert!(whole.get_array_memory_size() > 2 * limit);
    let mut run = Run::with(over_lists(&whole), Some(limit), 0..KEY_GROUPS).await;
    run.begin_at(5 * SECOND, 5 * SECOND).await;
    let output = run.try_push(whole.slice(10_000, 100)).await;
    let output = output.expect("a processed batch");
    assert!(matches!(output, OperatorOutput::NeedMoreInput(None)));
    assert_eq!(late_groups(&mut run, 2).await, (50, 50));
}

/// `batch` and a column of strings in views, ten in each data buffer.
fn with_views(batch: &RecordBatch) -> RecordBatch {
    let words =
        |buffer| (0..10).map(move |i| format!("a word longer than a view holds {buffer} {i}"));
    let words: Vec<_> = (0..batch.num_rows() / 10)
        .map(|buffer| StringViewArray::from_iter_values(words(buffer)))
        .collect();
    let words: Vec<&dyn Array> = words.iter().map(|words| words as &dyn Array).collect();
    let views = arrow_select::concat::concat(&words).expect("the views");
    let mut fields = batch.schema().fields().to_vec();
    fields.push(Arc::new(Field::new("w", views.data_type().clone(), true)));
    let mut columns = batch.columns().to_vec();
    columns.push(views);
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("a batch")
}

/// A batch whose rows are all late is not copied, so it needs no memory for its lists, nor for the 4,000 data buffers
/// of its views.
#[tokio::test]
async fn a_batch_of_late_rows_only_is_not_paid_for() {
    let whole = with_views(&with_lists(40_000, 0));
    let late: BooleanArray = (0..40_000).map(|i| Some(i % 2 == 0)).collect();
    let batch = Batch::new(whole).filter(&late).expect("the late rows");
    let mut run = Run::with(over_lists(batch.data()), Some(1 << 20), 0..KEY_GROUPS).await;
    run.begin_at(5 * SECOND, 5 * SECOND).await;
    assert!(split_bytes(&batch) > 1 << 18);
    let task = run.task();
    while task.scratch.memory.try_grow(1_024).is_ok() {}
    task.scratch.memory.shrink(8 * 1_024);
    let step = (run.op.prefetch(0, &batch, 1 << 20, &mut run.local).await).expect("an answer");
    assert_eq!(step, PrefetchStep::Ready);
    let task = run.task();
    assert_eq!((task.unsplit_bytes, task.split_bytes), (0, 0));
    run.task().scratch.release();
    let output = (run.op.process(0, &batch, &mut run.local)).expect("an answer");
    assert!(matches!(output, OperatorOutput::NeedMoreInput(None)));
    assert_eq!(late_groups(&mut run, 2).await, (20_000, 20_000));
}

/// Many rows of a list view may read the same values, and a copy has them once a row: no memory is asked for it.
#[tokio::test]
async fn a_batch_with_a_list_view_is_refused_before_it_is_measured() {
    let batch = with_lists(1_000, 1);
    let item = Arc::new(Field::new_list_field(arrow_schema::DataType::Int64, true));
    let views =
        arrow_array::new_null_array(&arrow_schema::DataType::ListView(item), batch.num_rows());
    let mut fields = batch.schema().fields().to_vec();
    fields[3] = Arc::new(Field::new("l", views.data_type().clone(), true));
    let mut columns = batch.columns().to_vec();
    columns[3] = views;
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("a batch");
    let mut run = Run::with(over_lists(&batch), Some(1 << 20), 0..KEY_GROUPS).await;
    run.begin_at(5 * SECOND, 5 * SECOND).await;
    let error = (run.op)
        .prefetch(0, &Batch::new(batch), 1 << 20, &mut run.local)
        .await
        .expect_err("a refusal");
    assert!(error.to_string().contains("ListView"), "{error}");
    let task = run.task();
    assert!(task.split.is_none());
    assert_eq!(task.pinned.size(), 0);
}

/// An epoch: its rows of a time in seconds and a key, how far the watermark moves, whether it ends in a checkpoint,
/// and whether the query then restarts.
type TimedEpochs = Vec<(Vec<(Option<i64>, u8)>, i64, bool, bool)>;

fn timed_epochs() -> impl Strategy<Value = TimedEpochs> {
    let row = (proptest::option::weighted(0.9, -2_i64..40), 0u8..3);
    let rows = prop::collection::vec(row, 0..10);
    prop::collection::vec((rows, 0_i64..8, any::<bool>(), any::<bool>()), 1..10)
}

/// What Spark does, one row at a time over a map from the time and key to the count.
fn check_timed(
    output: StreamAggregateOutput,
    epochs: &TimedEpochs,
) -> std::result::Result<(), TestCaseError> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .map_err(|error| TestCaseError::fail(error.to_string()))?;
    runtime.block_on(async {
        let mut run = Run::new(by_time(&Arc::new(MemoryBackend::new()), output)).await;
        let mut model: BTreeMap<(Option<i64>, String), i64> = BTreeMap::new();
        let mut watermark = 0;
        for (input, advance, checkpoint, restart) in epochs {
            let late = watermark;
            watermark += advance;
            run.begin_at(late * SECOND, watermark * SECOND).await;
            let input: Vec<_> = input.iter().map(|(t, k)| (*t, format!("k{k}"))).collect();
            run.push(by_time_rows(&input)).await;
            let closes = |time: Option<i64>, at: i64| {
                output != Complete && time.is_some_and(|time| time <= at)
            };
            let (mut dropped, mut touched) = (0, BTreeSet::new());
            for group in input {
                if closes(group.0, late) {
                    dropped += 1;
                } else {
                    *model.entry(group.clone()).or_insert(0) += 1;
                    touched.insert(group);
                }
            }
            let kind = if *checkpoint {
                BarrierKind::Checkpoint
            } else {
                BarrierKind::EpochOnly
            };
            let out = run.barrier(kind).await;
            let expected = model
                .iter()
                .filter(|(group, _)| match output {
                    Append => closes(group.0, watermark),
                    Update => touched.contains(*group),
                    Complete => true,
                })
                .map(|((t, k), c)| json!({"t": t.map(|t| t * SECOND), "k": k, "c": c}))
                .collect();
            prop_assert_eq!(json_rows(&out.batches), normal(expected));
            model.retain(|group, _| !closes(group.0, watermark));
            prop_assert_eq!(run.entries().await, model.len());
            prop_assert_eq!(late_groups(&mut run, 2).await.0, dropped);
            if let Some(snapshots) = out.snapshots
                && *restart
            {
                run = run.restart(snapshots).await;
            }
        }
        Ok(())
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn append_by_time_matches_the_reference(epochs in timed_epochs()) {
        check_timed(Append, &epochs)?;
    }

    #[test]
    fn update_by_time_matches_the_reference(epochs in timed_epochs()) {
        check_timed(Update, &epochs)?;
    }

    #[test]
    fn complete_by_time_matches_the_reference(epochs in timed_epochs()) {
        check_timed(Complete, &epochs)?;
    }
}
