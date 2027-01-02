// SPDX-License-Identifier: Apache-2.0
//! The session window operator over epochs, watermarks, barriers, restores and a full pool.

use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Array, Int32Array, StringArray, StructArray};
use arrow_buffer::NullBuffer;
use arrow_schema::{Field, Schema};
use futures::StreamExt as _;
use futures::stream::BoxStream;
use krishiv_exec::aggregate::{AggregateExpr, AggregateFunction, AggregateOutput, MomentRules};
use krishiv_exec::testing::{limited_task_context, standalone_task_context};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_memory::MemoryPool;
use krishiv_state::{MemoryBackend, StateSnapshot};
use krishiv_types::stream::{EpochContext, QueryId, TaskId};
use proptest::prelude::*;
use serde_json::{Map, Value, json};

use super::*;
use crate::state_layout::test_layout;

mod goldens;

use SessionOutput::{Append, Complete};

const SECOND: i64 = 1_000_000;

/// No watermark yet.
const NEVER: i64 = i64::MIN;

/// A row: its key, its time and its gap in seconds, and its value.
type Row<'a> = (Option<&'a str>, Option<i64>, Option<i64>, Option<i32>);

/// A row that has all of them.
fn row(k: &str, t: i64, gap: i64, v: i32) -> Row<'_> {
    (Some(k), Some(t), Some(gap), Some(v))
}

fn schema() -> SchemaRef {
    let window: DataType = "struct<start: timestamp, end: timestamp>"
        .parse()
        .expect("a type");
    Arc::new(Schema::new(vec![
        Field::new("k", arrow_schema::DataType::Utf8, true),
        window.to_arrow_field("w", true),
        Field::new("v", arrow_schema::DataType::Int32, true),
    ]))
}

/// The rows as the operator gets them: each with its own window, NULL when its time or its gap is.
fn rows(rows: &[Row<'_>]) -> RecordBatch {
    let keys: StringArray = rows.iter().map(|row| row.0).collect();
    let values: Int32Array = rows.iter().map(|row| row.3).collect();
    let windows: Vec<Option<Bounds>> = (rows.iter())
        .map(|&(_, t, gap, _)| Some(seconds(t?, t? + gap?)))
        .collect();
    let schema = schema();
    let bounds = (windows.iter()).map(|bounds| bounds.unwrap_or(seconds(0, 9)));
    let column = window_column(schema.field(1).data_type(), bounds).expect("windows");
    let (fields, columns, _) = column.as_struct().clone().into_parts();
    let nulls: NullBuffer = windows.iter().map(Option::is_some).collect();
    let column = StructArray::new(fields, columns, Some(nulls));
    let columns: Vec<ArrayRef> = vec![Arc::new(keys), Arc::new(column), Arc::new(values)];
    RecordBatch::try_new(schema, columns).expect("a batch")
}

fn seconds(start: i64, end: i64) -> Bounds {
    Bounds {
        start: start * SECOND,
        end: end * SECOND,
    }
}

/// `aggregates` by `k` and the session.
fn spec_of(
    backend: &Arc<MemoryBackend>,
    aggregates: Vec<AggregateExpr>,
    output: SessionOutput,
) -> SessionAggregateSpec {
    let input = schema();
    let key_types = [0, 1]
        .map(|key| DataType::from_arrow_field(input.field(key)).expect("a type"))
        .to_vec();
    let encoder = NormKeyEncoder::new(&key_types[..1]).expect("an encoder");
    SessionAggregateSpec {
        operator: StateOperatorId(3),
        aggregate: AggregateSpec {
            input,
            group_by: vec![0, 1],
            aggregates,
            output: AggregateOutput::Final,
            ansi: false,
            spill: None,
            require_unit_weights: false,
            moments: MomentRules::default(),
            unsorted_map_keys_from: usize::MAX,
            udafs: None,
        },
        key_types,
        session: 1,
        output,
        watermark: true,
        backend: Arc::clone(backend) as Arc<dyn StateBackend>,
        layout: test_layout(&session_state_names(&encoder)),
        restore: None,
    }
}

/// `count(*) AS c, sum(v) AS s`.
fn spec(backend: &Arc<MemoryBackend>, output: SessionOutput) -> SessionAggregateSpec {
    let aggregates = vec![
        AggregateExpr::count_star("c"),
        AggregateExpr::new(
            AggregateFunction::Sum,
            2,
            arrow_schema::DataType::Int32,
            "s",
        ),
    ];
    spec_of(backend, aggregates, output)
}

fn context(memory: Option<usize>, key_groups: Range<u32>) -> StreamTaskContext {
    let exec = match memory {
        Some(limit) => limited_task_context(limit),
        None => standalone_task_context(),
    };
    StreamTaskContext {
        query: QueryId(1),
        task: TaskId {
            fragment: 0,
            partition: 0,
        },
        generation: 0,
        writer: crate::WriterId([1; 16]),
        conf: Arc::default(),
        key_groups,
        released: crate::released::ReleasedThrough::default(),
        first_epoch: krishiv_types::stream::EpochId(0),
        exec: exec.expect("a task context"),
    }
}

/// A cell as Spark's row JSON shows it.
fn cell(column: &dyn Array, row: usize) -> Value {
    if column.is_null(row) {
        return Value::Null;
    }
    match column.data_type() {
        arrow_schema::DataType::Utf8 => json!(column.as_string::<i32>().value(row)),
        arrow_schema::DataType::Utf8View => json!(column.as_string_view().value(row)),
        arrow_schema::DataType::Int32 => json!(column.as_primitive::<Int32Type>().value(row)),
        arrow_schema::DataType::Int64 => json!(column.as_primitive::<Int64Type>().value(row)),
        arrow_schema::DataType::List(_) => {
            let list = column.as_list::<i32>().value(row);
            (0..list.len()).map(|i| cell(&list, i)).collect()
        }
        other => panic!("no JSON for {other}"),
    }
}

/// The rows of `batches` as JSON objects without their NULLs, the session as its start `ss` and its end `se` in
/// seconds, in the order of their text.
fn json_rows(batches: &[RecordBatch]) -> Vec<Value> {
    let mut out = Vec::new();
    for batch in batches {
        let windows = read_bounds(batch.column(1)).expect("the sessions");
        for (row, window) in windows.into_iter().enumerate() {
            let window = window.expect("a session");
            let mut cells = Map::new();
            cells.insert("ss".to_owned(), json!(window.start / SECOND));
            cells.insert("se".to_owned(), json!(window.end / SECOND));
            for (place, field) in batch.schema().fields().iter().enumerate() {
                if place != 1 {
                    cells.insert(field.name().clone(), cell(batch.column(place), row));
                }
            }
            out.push(Value::Object(cells));
        }
    }
    normal(out)
}

/// `rows` without their NULL cells, in the order of their text.
fn normal(mut rows: Vec<Value>) -> Vec<Value> {
    for row in &mut rows {
        if let Value::Object(cells) = row {
            cells.retain(|_, value| !value.is_null());
        }
    }
    rows.sort_by_key(ToString::to_string);
    rows
}

/// A result row.
fn session(k: &str, start: i64, end: i64, c: i64, s: i64) -> Value {
    json!({"k": k, "ss": start, "se": end, "c": c, "s": s})
}

/// What a barrier gave.
struct Emitted {
    batches: Vec<RecordBatch>,
    snapshots: Option<Vec<StateSnapshot>>,
}

/// One task of the operator, driven epoch by epoch.
struct Run {
    op: SessionAggregate,
    local: LocalState,
    epoch: u64,
}

impl Run {
    async fn new(spec: SessionAggregateSpec) -> Self {
        Self::with(spec, None, 0..KEY_GROUPS).await
    }

    async fn with(spec: SessionAggregateSpec, memory: Option<usize>, groups: Range<u32>) -> Self {
        let op = SessionAggregate::new(spec).expect("an operator");
        let local = op
            .local_state(&context(memory, groups))
            .await
            .expect("a task");
        Self {
            op,
            local,
            epoch: 0,
        }
    }

    /// The query started again from `snapshots`, on the same backend, with another output mode when `output` is one.
    async fn restart(self, snapshots: Vec<StateSnapshot>, output: SessionOutput) -> Self {
        let spec = SessionAggregateSpec {
            restore: RestoreFrom::for_tests(&snapshots),
            output,
            ..self.op.spec.clone()
        };
        let mut next = Self::new(spec).await;
        next.epoch = self.epoch;
        next
    }

    fn task(&mut self) -> &mut Task {
        task_of(&mut self.local).expect("the task")
    }

    async fn emit(&mut self, trigger: EmitTrigger) -> Result<EmitStep> {
        self.op.emit(&trigger, &mut self.local).await
    }

    /// Starts an epoch with the watermarks `late` and `evict`, in seconds.
    async fn begin(&mut self, late: i64, evict: i64) {
        self.epoch += 1;
        // `NEVER` and the largest time stay what they are.
        let micros = |seconds: i64| seconds.saturating_mul(SECOND);
        let epoch = EpochContext {
            epoch: EpochId(self.epoch),
            batch_timestamp_us: 0,
            watermark: WatermarkView {
                for_late_events_us: micros(late),
                for_eviction_us: micros(evict),
            },
        };
        self.emit(EmitTrigger::EpochStart(Arc::new(epoch)))
            .await
            .expect("an epoch");
    }

    /// Offers `batch` as the driver does: each prefetched slice is processed before the next one.
    async fn try_push(&mut self, batch: RecordBatch, budget: usize) -> Result<OperatorOutput> {
        let batch = Batch::new(batch);
        loop {
            let step = self.op.prefetch(0, &batch, budget, &mut self.local).await?;
            let output = self.op.process(0, &batch, &mut self.local)?;
            if step == PrefetchStep::Ready || !matches!(output, OperatorOutput::NeedMoreInput(_)) {
                return Ok(output);
            }
        }
    }

    async fn push_within(&mut self, input: &[Row<'_>], budget: usize) {
        let output = self.try_push(rows(input), budget).await;
        match output.expect("a processed batch") {
            OperatorOutput::NeedMoreInput(None) => {}
            _ => panic!("a session aggregate emits only at a barrier"),
        }
    }

    async fn push(&mut self, input: &[Row<'_>]) {
        self.push_within(input, 1 << 20).await;
    }

    /// The next step of the epoch's barrier.
    async fn barrier_step(&mut self, kind: BarrierKind) -> EmitStep {
        let frame = BarrierFrame {
            epoch: EpochId(self.epoch),
            kind,
        };
        self.emit(EmitTrigger::Barrier(frame))
            .await
            .expect("a barrier")
    }

    async fn barrier(&mut self, kind: BarrierKind) -> Emitted {
        let mut batches = Vec::new();
        loop {
            match self.barrier_step(kind).await {
                EmitStep::Batch(batch) => batches.push(batch.data().clone()),
                EmitStep::Continue => {}
                EmitStep::NeedMemory { .. } => panic!("the pool has no limit"),
                EmitStep::Done(snapshots) => return Emitted { batches, snapshots },
            }
        }
    }

    /// One epoch over `input` with the watermarks `late` and `evict`: its output rows.
    async fn epoch(
        &mut self,
        (late, evict): (i64, i64),
        input: &[Row<'_>],
        kind: BarrierKind,
    ) -> Vec<Value> {
        self.begin(late, evict).await;
        self.push(input).await;
        json_rows(&self.barrier(kind).await.batches)
    }

    /// The epoch's barrier as a checkpoint, and the query started again from it.
    async fn checkpoint_and_restart(mut self, output: SessionOutput) -> (Vec<Value>, Self) {
        let out = self.barrier(BarrierKind::Checkpoint).await;
        let snapshots = out.snapshots.expect("snapshots");
        (
            json_rows(&out.batches),
            self.restart(snapshots, output).await,
        )
    }

    /// The late rows since the last call.
    fn late(&mut self) -> Vec<LateRows> {
        self.op.take_late(&mut self.local)
    }

    /// The sessions in the state, committed or waiting for the next checkpoint, after a check of the index: it has
    /// exactly one entry for each.
    async fn sessions(&mut self) -> Vec<Stored> {
        let groups = self.task().groups.clone();
        let (places, task) = ((self.op.sessions, self.op.index), self.task());
        let sessions = contents(&task.sessions, task.handle.as_ref(), &groups).await;
        let index = contents(&task.index, task.handle.as_ref(), &groups).await;
        let sessions: Vec<Stored> = (sessions.into_iter())
            .map(|(key, value)| Stored::read(places.0, key, value).expect("a session"))
            .collect();
        let expected: BTreeMap<Bytes, Bytes> = (sessions.iter())
            .map(|session| {
                let prefix = &session.key[..session.key.len() - 8];
                (
                    index_key(places.1.slot, prefix, session.bounds),
                    index_value(session.value.len()),
                )
            })
            .collect();
        assert_eq!(index, expected, "the index");
        sessions
    }

    /// The bounds of the sessions in the state, in order.
    async fn bounds(&mut self) -> Vec<(i64, i64)> {
        let mut found: Vec<_> = (self.sessions().await.iter())
            .map(|s| (s.bounds.start / SECOND, s.bounds.end / SECOND))
            .collect();
        found.sort_unstable();
        found
    }
}

/// What a reader of `table` sees.
async fn contents(
    table: &Table,
    handle: &dyn StateHandle,
    groups: &Range<u32>,
) -> BTreeMap<Bytes, Bytes> {
    let mut found = BTreeMap::new();
    for group in groups.clone() {
        let group = key_group(group).expect("a group");
        let from = slot_start(group, table.place.slot);
        let to = slot_end(group, table.place.slot);
        let mut entries = handle.scan_range(KeyRef(&from), KeyRef(&to), LAST_COMMIT);
        while let Some(entry) = entries.next().await {
            let (key, value) = entry.expect("an entry");
            found.insert(key, value);
        }
    }
    let written: Vec<Bytes> = table.overlay.keys().cloned().collect();
    for key in written {
        match table.overlay.get(&key) {
            Some(Some(value)) => {
                let value = value.clone();
                found.insert(key, value);
            }
            Some(None) => {
                found.remove(&key);
            }
            None => {}
        }
    }
    found
}

fn backend() -> Arc<MemoryBackend> {
    Arc::new(MemoryBackend::new())
}

#[tokio::test]
async fn rows_within_a_gap_are_one_session_and_rows_apart_are_two() {
    // 1 and 5 overlap, 10 touches the end of both, 16 is a second later than 15.
    let input = [
        row("a", 10, 5, 4),
        row("a", 1, 5, 1),
        row("a", 16, 5, 8),
        row("b", 1, 5, 16),
        row("a", 5, 5, 2),
    ];
    let expected = normal(vec![
        session("a", 1, 15, 3, 7),
        session("a", 16, 21, 1, 8),
        session("b", 1, 6, 1, 16),
    ]);
    let mut run = Run::new(spec(&backend(), Complete)).await;
    let found = run
        .epoch((NEVER, NEVER), &input, BarrierKind::EpochOnly)
        .await;
    assert_eq!(found, expected);
    // One row a batch gives the same, whatever is already stored.
    let mut run = Run::new(spec(&backend(), Complete)).await;
    for one in input {
        run.epoch((NEVER, NEVER), &[one], BarrierKind::Checkpoint)
            .await;
    }
    let found = run.epoch((NEVER, NEVER), &[], BarrierKind::EpochOnly).await;
    assert_eq!(found, expected);
}

#[tokio::test]
async fn a_row_without_a_session_is_dropped_and_not_counted() {
    let input = [
        (Some("a"), None, Some(5), Some(1)),
        (Some("a"), Some(1), None, Some(1)),
        row("a", 1, 0, 1),
        row("a", 9, -3, 1),
        row("a", 2, 5, 7),
    ];
    for output in [Append, Complete] {
        let mut run = Run::new(spec(&backend(), output)).await;
        run.begin(3, 3).await;
        run.push(&input).await;
        assert!(run.late().is_empty());
        assert_eq!(run.bounds().await, [(2, 7)]);
        // A batch of nothing else.
        run.push(&input[..4]).await;
        assert!(run.late().is_empty());
        assert_eq!(run.bounds().await, [(2, 7)]);
    }
}

#[test]
fn a_window_with_a_null_end_is_no_session() {
    let schema = schema();
    let column = window_column(
        schema.field(1).data_type(),
        [seconds(1, 2), seconds(3, 4)].into_iter(),
    );
    let (fields, mut columns, _) = column.expect("windows").as_struct().clone().into_parts();
    let ends = columns[1].as_primitive::<arrow_array::types::TimestampMicrosecondType>();
    let nulls = Some(NullBuffer::from(vec![true, false]));
    let ends = PrimitiveArrayOf::new(ends.values().clone(), nulls);
    columns[1] = Arc::new(ends.with_timezone("UTC"));
    let column: ArrayRef = Arc::new(StructArray::new(fields, columns, None));
    let found = read_bounds(&column).expect("windows");
    assert_eq!(found, [Some(seconds(1, 2)), None]);
}

type PrimitiveArrayOf = arrow_array::PrimitiveArray<arrow_array::types::TimestampMicrosecondType>;

#[tokio::test]
async fn a_row_joins_two_stored_sessions_into_one() {
    for kind in [BarrierKind::EpochOnly, BarrierKind::Checkpoint] {
        let mut run = Run::new(spec(&backend(), Append)).await;
        let two = [row("a", 1, 5, 1), row("a", 10, 5, 2), row("b", 7, 1, 32)];
        run.epoch((NEVER, 0), &two, kind).await;
        assert_eq!(run.bounds().await, [(1, 6), (7, 8), (10, 15)]);
        // It touches the end of the first and the start of the second.
        run.epoch((0, 0), &[row("a", 6, 4, 4)], kind).await;
        assert_eq!(run.bounds().await, [(1, 15), (7, 8)]);
        let closed = run.epoch((0, 15), &[], BarrierKind::Checkpoint).await;
        let expected = vec![session("a", 1, 15, 3, 7), session("b", 7, 8, 1, 32)];
        assert_eq!(closed, normal(expected));
        assert!(run.sessions().await.is_empty());
    }
}

#[tokio::test]
async fn an_earlier_row_moves_the_start_of_a_session() {
    for kind in [BarrierKind::EpochOnly, BarrierKind::Checkpoint] {
        let mut run = Run::new(spec(&backend(), Append)).await;
        run.epoch((NEVER, 0), &[row("a", 5, 5, 1)], kind).await;
        run.epoch((0, 0), &[row("a", 2, 5, 2)], kind).await;
        assert_eq!(run.bounds().await, [(2, 10)]);
        // A short window inside the session changes neither end.
        run.epoch((0, 0), &[row("a", 3, 1, 4)], kind).await;
        assert_eq!(run.bounds().await, [(2, 10)]);
        let closed = run.epoch((0, 10), &[], BarrierKind::EpochOnly).await;
        assert_eq!(closed, [session("a", 2, 10, 3, 7)]);
    }
}

#[tokio::test]
async fn a_row_is_late_by_its_own_window_beside_an_open_session() {
    let mut run = Run::new(spec(&backend(), Append)).await;
    run.epoch((NEVER, 0), &[row("a", 5, 10, 1)], BarrierKind::Checkpoint)
        .await;
    // The session [5, 15) is open. The window [2, 7) would join it, and ends at the watermark; [3, 8) does not.
    run.begin(7, 7).await;
    run.push(&[row("a", 2, 5, 2), row("a", 3, 5, 4), row("b", 1, 5, 8)])
        .await;
    let late = run.late();
    assert_eq!(late.len(), 1);
    assert_eq!((late[0].operator, late[0].rows), (3, 2));
    assert_eq!(late[0].watermark_us, 7 * SECOND);
    let batch = late[0].batch.as_ref().expect("the rows");
    assert_eq!(
        batch.data(),
        &rows(&[row("a", 2, 5, 2), row("b", 1, 5, 8)]),
        "the late rows keep the input's columns"
    );
    assert!(run.late().is_empty(), "they are taken once");
    run.barrier(BarrierKind::Checkpoint).await;
    assert_eq!(run.bounds().await, [(3, 15)]);
    let closed = run.epoch((7, 20), &[], BarrierKind::Checkpoint).await;
    assert_eq!(closed, [session("a", 3, 15, 2, 5)]);
}

#[tokio::test]
async fn complete_mode_drops_late_rows_and_keeps_every_session() {
    let mut run = Run::new(spec(&backend(), Complete)).await;
    let first = [row("a", 1, 5, 1)];
    run.epoch((NEVER, 0), &first, BarrierKind::Checkpoint).await;
    // The first row is late, also beside a session that complete mode keeps; the second ends behind the watermark.
    let input = [row("a", 2, 5, 2), row("a", 88, 5, 4)];
    let found = run.epoch((90, 100), &input, BarrierKind::Checkpoint).await;
    let expected = [session("a", 1, 6, 1, 1), session("a", 88, 93, 1, 4)];
    assert_eq!(found, normal(expected.to_vec()));
    let late = run.late();
    assert_eq!((late.len(), late[0].rows), (1, 1));
    assert_eq!(run.bounds().await, [(1, 6), (88, 93)]);
}

#[tokio::test]
async fn a_batch_may_write_and_close_a_session_in_one_epoch() {
    // Without no-data batches the rows are held to the watermark before, the sessions to the new one.
    let mut run = Run::new(spec(&backend(), Append)).await;
    let input = [row("a", 1, 5, 1), row("a", 50, 5, 2)];
    let closed = run.epoch((0, 10), &input, BarrierKind::EpochOnly).await;
    assert_eq!(closed, [session("a", 1, 6, 1, 1)]);
    // The watermark stays where it is, and a session the epoch wrote is still found behind it.
    let closed = run
        .epoch((0, 10), &[row("b", 3, 7, 4)], BarrierKind::EpochOnly)
        .await;
    assert_eq!(closed, [session("b", 3, 10, 1, 4)]);
    assert_eq!(run.bounds().await, [(50, 55)]);
}

#[tokio::test]
async fn sessions_before_1970_sort_and_close_in_time_order() {
    let mut run = Run::new(spec(&backend(), Append)).await;
    let input = [
        row("a", -100, 5, 1),
        row("a", -3, 5, 2),
        row("a", 2, 5, 4),
        row("a", -50, 5, 8),
    ];
    run.epoch((NEVER, NEVER), &input, BarrierKind::Checkpoint)
        .await;
    assert_eq!(run.bounds().await, [(-100, -95), (-50, -45), (-3, 7)]);
    let closed = run.epoch((NEVER, -45), &[], BarrierKind::Checkpoint).await;
    let expected = vec![session("a", -100, -95, 1, 1), session("a", -50, -45, 1, 8)];
    assert_eq!(closed, normal(expected));
    let closed = run.epoch((-45, 7), &[], BarrierKind::Checkpoint).await;
    assert_eq!(closed, [session("a", -3, 7, 2, 6)]);
}

#[tokio::test]
async fn a_restart_in_the_middle_of_a_session_goes_on_with_it() {
    let mut run = Run::new(spec(&backend(), Append)).await;
    run.begin(NEVER, 0).await;
    let input = [
        row("a", 1, 5, 1),
        (None, Some(2), Some(5), Some(2)),
        row("b", 1, 2, 4),
    ];
    run.push(&input).await;
    let (_, mut run) = run.checkpoint_and_restart(Append).await;
    assert_eq!(run.bounds().await, [(1, 3), (1, 6), (2, 7)]);
    // The gap may be another one now: a stored session keeps its end.
    run.begin(0, 3).await;
    run.push(&[row("a", 6, 10, 8), (None, Some(4), Some(10), None)])
        .await;
    let (closed, mut run) = run.checkpoint_and_restart(Append).await;
    assert_eq!(closed, [session("b", 1, 3, 1, 4)]);
    assert_eq!(run.bounds().await, [(1, 16), (2, 14)]);
    // The first sweep after a restart looks at the whole state, also for a watermark that has not moved.
    let (none, mut run) = {
        run.begin(3, 3).await;
        run.checkpoint_and_restart(Append).await
    };
    assert!(none.is_empty());
    let closed = run.epoch((3, 16), &[], BarrierKind::Checkpoint).await;
    let expected = vec![
        session("a", 1, 16, 2, 9),
        json!({"ss": 2, "se": 14, "c": 2, "s": 2}),
    ];
    assert_eq!(closed, normal(expected));
}

#[tokio::test]
async fn a_session_that_grows_between_checkpoints_leaves_no_old_entry() {
    let mut run = Run::new(spec(&backend(), Append)).await;
    run.epoch((NEVER, 0), &[row("a", 10, 5, 1)], BarrierKind::Checkpoint)
        .await;
    // Both ends move in an epoch that is not committed, then again in the one that is.
    run.epoch((0, 0), &[row("a", 7, 20, 2)], BarrierKind::EpochOnly)
        .await;
    assert_eq!(run.bounds().await, [(7, 27)]);
    run.begin(0, 0).await;
    run.push(&[row("a", 4, 30, 4)]).await;
    let (closed, mut run) = run.checkpoint_and_restart(Append).await;
    assert!(closed.is_empty());
    assert_eq!(run.bounds().await, [(4, 34)]);
    // Nothing closes at the ends it had.
    for watermark in [15, 27, 33] {
        let closed = run.epoch((0, watermark), &[], BarrierKind::EpochOnly).await;
        assert!(closed.is_empty(), "{watermark}");
    }
    let closed = run.epoch((0, 34), &[], BarrierKind::Checkpoint).await;
    assert_eq!(closed, [session("a", 4, 34, 3, 7)]);
}

/// The state has no trace of the mode, so both ways go on from it. `goldens.rs` replays Spark's run of the first.
#[tokio::test]
async fn a_query_restarts_with_the_other_output_mode() {
    for (first, second) in [(Append, Complete), (Complete, Append)] {
        let mut run = Run::new(spec(&backend(), first)).await;
        run.begin(NEVER, 0).await;
        run.push(&[row("a", 1, 5, 1), row("b", 2, 9, 2)]).await;
        let (_, mut run) = run.checkpoint_and_restart(second).await;
        let input = [row("a", 6, 5, 4)];
        let found = run.epoch((0, 11), &input, BarrierKind::Checkpoint).await;
        let expected = vec![session("a", 1, 11, 2, 5), session("b", 2, 11, 1, 2)];
        assert_eq!(found, normal(expected));
        let left = run.sessions().await.len();
        assert_eq!(left, if second == Append { 0 } else { 2 });
    }
}

/// What append mode emitted is no longer in the state, so complete mode cannot show it.
#[tokio::test]
async fn complete_mode_after_append_shows_only_the_sessions_still_open() {
    let mut run = Run::new(spec(&backend(), Append)).await;
    run.begin(NEVER, 6).await;
    run.push(&[row("a", 1, 5, 1), row("b", 50, 5, 2)]).await;
    let (closed, mut run) = run.checkpoint_and_restart(Complete).await;
    assert_eq!(closed, [session("a", 1, 6, 1, 1)]);
    let found = run.epoch((6, 6), &[], BarrierKind::Checkpoint).await;
    assert_eq!(found, [session("b", 50, 55, 1, 2)]);
}

#[tokio::test]
async fn a_function_of_the_order_sees_the_parts_by_their_start() {
    let list = AggregateExpr::new(
        AggregateFunction::CollectList,
        2,
        arrow_schema::DataType::Int32,
        "l",
    );
    let mut run = Run::new(spec_of(&backend(), vec![list], Complete)).await;
    let first = [row("a", 10, 5, 3), row("a", 1, 5, 1), row("b", 1, 5, 1)];
    run.epoch((NEVER, NEVER), &first, BarrierKind::Checkpoint)
        .await;
    // `a`: between two stored sessions. `b`: a stored session comes before a row with the same start.
    let second = [row("a", 5, 5, 2), row("b", 1, 3, 9)];
    let found = run
        .epoch((NEVER, NEVER), &second, BarrierKind::Checkpoint)
        .await;
    let expected = vec![
        json!({"k": "a", "ss": 1, "se": 15, "l": [1, 2, 3]}),
        json!({"k": "b", "ss": 1, "se": 6, "l": [1, 9]}),
    ];
    assert_eq!(found, normal(expected));
}

#[tokio::test]
async fn a_batch_over_the_prefetch_budget_is_merged_in_slices() {
    let keys: Vec<String> = (0..100).map(|n| format!("k{n}")).collect();
    let each = |t: i64, v: i32| {
        let rows = keys.iter().map(move |key| row(key, t, 5, v));
        rows.collect::<Vec<_>>()
    };
    let mut run = Run::new(spec(&backend(), Append)).await;
    run.epoch((NEVER, 0), &each(10, 1), BarrierKind::Checkpoint)
        .await;
    // Late rows and rows without a session lie between the others; each key comes twice.
    let mut input = Vec::new();
    for (one, two) in each(12, 2).into_iter().zip(each(8, 4)) {
        input.extend([one, row("late", 1, 1, 0), row("none", 1, 0, 0), two]);
    }
    input.extend(each(14, 8));
    run.begin(3, 3).await;
    let batch = Batch::new(rows(&input));
    let first = run.op.prefetch(0, &batch, 1, &mut run.local).await;
    assert_eq!(first.expect("a prefetch"), PrefetchStep::More);
    assert!(run.task().pinned.size() > 0);
    run.push_within(&input, 1).await;
    assert_eq!(run.task().pinned.size(), 0);
    let late = run.late();
    assert_eq!(late.len(), 1, "all with the first slice");
    assert_eq!(late[0].rows, 100);
    run.barrier(BarrierKind::Checkpoint).await;
    let closed = run.epoch((3, 19), &[], BarrierKind::Checkpoint).await;
    let expected = keys.iter().map(|key| session(key, 8, 19, 4, 15)).collect();
    assert_eq!(closed, normal(expected));
}

/// `i64::MAX`, then `+1` and `-1` in one batch: the sum overflows only when the two are merged one after the other.
#[tokio::test]
async fn a_slice_never_parts_the_rows_of_a_key() {
    let mut fields = schema().fields().to_vec();
    fields[2] = Arc::new(Field::new("v", arrow_schema::DataType::Int64, true));
    let schema = Arc::new(Schema::new(fields));
    let longs = |input: &[(&str, i64)]| {
        let narrow: Vec<Row<'_>> = input.iter().map(|(k, _)| row(k, 1, 5, 0)).collect();
        let mut columns = rows(&narrow).columns().to_vec();
        columns[2] = Arc::new(arrow_array::Int64Array::from_iter_values(
            input.iter().map(|(_, v)| *v),
        ));
        RecordBatch::try_new(Arc::clone(&schema), columns).expect("a batch")
    };
    let sum = AggregateExpr::new(
        AggregateFunction::Sum,
        2,
        arrow_schema::DataType::Int64,
        "s",
    );
    let others: Vec<String> = (0..40).map(|n| format!("k{n}")).collect();
    let mut input = vec![("a", 1)];
    input.extend(others.iter().map(|key| (key.as_str(), 7)));
    input.push(("a", -1));
    let mut spec = spec_of(&backend(), vec![sum], Complete);
    spec.aggregate.input = Arc::clone(&schema);
    // An overflow is an error and does not wrap back.
    spec.aggregate.ansi = true;
    // The control: as two batches the same rows overflow.
    let mut run = Run::new(spec.clone()).await;
    run.begin(NEVER, NEVER).await;
    let first = run.try_push(longs(&[("a", i64::MAX)]), 1).await;
    first.expect("the first batch");
    assert!(run.try_push(longs(&[("a", 1)]), 1).await.is_err());
    for budget in [1, 1 << 20] {
        let spec = spec.clone();
        let mut run = Run::new(spec).await;
        run.begin(NEVER, NEVER).await;
        let first = run.try_push(longs(&[("a", i64::MAX)]), budget).await;
        first.expect("the first batch");
        let second = run.try_push(longs(&input), budget).await;
        second.expect("the second batch");
        let found = json_rows(&run.barrier(BarrierKind::EpochOnly).await.batches);
        assert_eq!(found.len(), 41);
        let expected = json!({"k": "a", "ss": 1, "se": 6, "s": i64::MAX});
        assert!(found.contains(&expected), "{budget}: {:?}", found[0]);
    }
}

#[tokio::test]
async fn a_prefetch_holds_only_the_sessions_a_row_touches() {
    let many: Vec<Row<'_>> = (0..3_000).map(|n| row("a", n * 10, 5, 1)).collect();
    let mut run = Run::new(spec(&backend(), Append)).await;
    run.epoch((NEVER, NEVER), &many, BarrierKind::Checkpoint)
        .await;
    run.begin(NEVER, NEVER).await;
    // One touches the end of the first session, one the start of the last; 2,998 lie between them.
    let input = [row("a", 5, 1, 2), row("a", 29_989, 1, 4)];
    let batch = Batch::new(rows(&input));
    let step = run.op.prefetch(0, &batch, 1 << 20, &mut run.local).await;
    assert_eq!(step.expect("a prefetch"), PrefetchStep::Ready);
    let cursor = run.task().cursor.as_ref().expect("a slice");
    let held: Vec<Bounds> = cursor.open.values().flatten().map(|s| s.bounds).collect();
    assert_eq!(held, [seconds(0, 5), seconds(29_990, 29_995)]);
    run.push(&input).await;
    let bounds = run.bounds().await;
    assert_eq!(bounds.len(), 3_000);
    assert_eq!((bounds[0], bounds[2_999]), ((0, 6), (29_989, 29_995)));
}

#[tokio::test]
async fn a_key_over_the_prefetch_budget_is_a_slice_of_its_own() {
    let keys = ["a", "b", "c", "d"];
    let many: Vec<Row<'_>> = (keys.iter())
        .flat_map(|key| (0..3_000).map(move |n| row(key, n * 10, 5, 1)))
        .collect();
    let mut run = Run::new(spec(&backend(), Append)).await;
    run.epoch((NEVER, NEVER), &many, BarrierKind::Checkpoint)
        .await;
    run.begin(NEVER, NEVER).await;
    let input = keys.map(|key| row(key, 0, 30_000, 1));
    let batch = Batch::new(rows(&input));
    let step = run.op.prefetch(0, &batch, 1, &mut run.local).await;
    assert_eq!(step.expect("a prefetch"), PrefetchStep::More);
    let cursor = run.task().cursor.as_ref().expect("a slice");
    assert_eq!((cursor.next, cursor.open.len()), (Some(1), 1));
    run.push_within(&input, 1).await;
    let closed = run.barrier(BarrierKind::Checkpoint).await;
    assert!(closed.batches.is_empty());
    let closed = run.epoch((0, 30_000), &[], BarrierKind::Checkpoint).await;
    let expected = keys.map(|key| session(key, 0, 30_000, 3_001, 3_001));
    assert_eq!(closed, normal(expected.to_vec()));
}

/// The pool holds a few of the sessions, not all of them.
#[tokio::test]
async fn a_barrier_emits_large_sessions_a_few_at_a_time() {
    let keys: Vec<String> = (0..64).map(|n| format!("k{n}")).collect();
    let input: Vec<Row<'_>> = (keys.iter())
        .flat_map(|key| (0..2_000).map(move |v| row(key, 1, 5, v)))
        .collect();
    for output in [Append, Complete] {
        let list = AggregateExpr::new(
            AggregateFunction::CollectList,
            2,
            arrow_schema::DataType::Int32,
            "l",
        );
        let mut run = Run::new(spec_of(&backend(), vec![list], output)).await;
        run.begin(NEVER, NEVER).await;
        run.push(&input).await;
        let out = run.barrier(BarrierKind::Checkpoint).await;
        let spec = SessionAggregateSpec {
            restore: RestoreFrom::for_tests(&out.snapshots.expect("snapshots")),
            ..run.op.spec.clone()
        };
        let mut run = Run::with(spec, Some(256 << 10), 0..KEY_GROUPS).await;
        run.epoch = 1;
        run.begin(NEVER, 6).await;
        let out = run.barrier(BarrierKind::Checkpoint).await;
        assert!(out.batches.len() > 1, "{output:?}");
        let found = json_rows(&out.batches);
        assert_eq!(found.len(), keys.len());
        let whole = |row: &Value| row["l"].as_array().is_some_and(|list| list.len() == 2_000);
        assert!(found.iter().all(whole));
        let left = run.sessions().await.len();
        assert_eq!(left, if output == Append { 0 } else { keys.len() });
    }
}

#[tokio::test]
async fn a_session_that_ends_at_the_largest_time_closes() {
    let mut run = Run::new(spec(&backend(), Append)).await;
    run.begin(NEVER, i64::MAX / SECOND).await;
    let bounds = Bounds {
        start: i64::MAX - 5,
        end: i64::MAX,
    };
    let schema = schema();
    let mut columns = rows(&[row("a", 1, 5, 7)]).columns().to_vec();
    columns[1] =
        window_column(schema.field(1).data_type(), [bounds].into_iter()).expect("a window");
    let batch = RecordBatch::try_new(schema, columns).expect("a batch");
    run.try_push(batch, 1).await.expect("a processed batch");
    let out = run.barrier(BarrierKind::Checkpoint).await;
    assert!(out.batches.is_empty());
    assert_eq!(run.sessions().await[0].bounds, bounds);
    run.begin(NEVER, i64::MAX).await;
    let out = run.barrier(BarrierKind::Checkpoint).await;
    assert_eq!(json_rows(&out.batches).len(), 1);
    assert!(run.sessions().await.is_empty());
}

#[tokio::test]
async fn a_result_larger_than_a_batch_comes_in_parts() {
    let keys: Vec<String> = (0..20_000).map(|i| format!("k{i}")).collect();
    let input: Vec<Row<'_>> = keys.iter().map(|key| row(key, 1, 5, 1)).collect();
    for output in [Append, Complete] {
        // The sessions are read from the overlay, then from the committed state.
        for committed in [false, true] {
            let mut run = Run::new(spec(&backend(), output)).await;
            if committed {
                run.epoch((NEVER, 0), &input, BarrierKind::Checkpoint).await;
                run.begin(0, 6).await;
            } else {
                run.begin(0, 6).await;
                run.push(&input).await;
            }
            let out = run.barrier(BarrierKind::Checkpoint).await;
            assert!((3..100).contains(&out.batches.len()));
            assert!(out.batches.iter().all(|b| b.num_rows() <= OUTPUT_ROWS));
            let found = json_rows(&out.batches);
            assert_eq!(found.len(), keys.len());
            let names: BTreeSet<&str> = found.iter().filter_map(|r| r["k"].as_str()).collect();
            assert_eq!(names, keys.iter().map(String::as_str).collect());
            let left = run.sessions().await.len();
            assert_eq!(left, if output == Append { 0 } else { keys.len() });
        }
    }
}

#[tokio::test]
async fn two_smaller_tasks_go_on_from_the_state_of_one() {
    let keys: Vec<String> = (0..200).map(|i| format!("k{i}")).collect();
    let input: Vec<Row<'_>> = keys.iter().map(|key| row(key, 1, 5, 3)).collect();
    let good = spec(&backend(), Append);
    let mut run = Run::new(good.clone()).await;
    run.begin(NEVER, 0).await;
    run.push(&input).await;
    let snapshots = run.barrier(BarrierKind::Checkpoint).await.snapshots;
    let restore = snapshots.expect("snapshots");
    let mut found = Vec::new();
    for groups in [0..KEY_GROUPS / 2, KEY_GROUPS / 2..KEY_GROUPS] {
        let spec = SessionAggregateSpec {
            restore: RestoreFrom::for_tests(&restore),
            ..good.clone()
        };
        let mut run = Run::with(spec, None, groups).await;
        run.epoch = 1;
        let closed = run.epoch((0, 6), &[], BarrierKind::Checkpoint).await;
        assert!(!closed.is_empty() && closed.len() < 200);
        found.extend(closed);
        // A row of the other task is a fault of the exchange.
        run.begin(0, 6).await;
        let later: Vec<Row<'_>> = keys.iter().map(|key| row(key, 9, 5, 3)).collect();
        assert!(run.try_push(rows(&later), 1 << 20).await.is_err());
    }
    let expected = keys.iter().map(|key| session(key, 1, 6, 1, 3)).collect();
    assert_eq!(normal(found), normal(expected));
}

/// The same two epochs under a pool of every size: each step runs, or asks for memory and changes nothing.
#[tokio::test]
async fn a_full_pool_asks_for_memory_and_changes_nothing() {
    let keys: Vec<String> = (0..50).map(|i| format!("k{i}")).collect();
    let input: Vec<Row<'_>> = keys.iter().map(|key| row(key, 1, 5, 1)).collect();
    let mut refused_input = 0;
    let mut done = 0;
    for limit in (6..=26).map(|bits| 1_usize << bits) {
        let mut run = Run::with(spec(&backend(), Append), Some(limit), 0..KEY_GROUPS).await;
        run.begin(0, 6).await;
        let output = run.try_push(rows(&input), 1 << 20).await;
        if let OperatorOutput::NeedMemory { bytes } = output.expect("an answer") {
            assert!(bytes > 0);
            assert!(run.sessions().await.is_empty());
            let task = run.task();
            assert!(task.cursor.is_some() && task.touched.is_empty());
            assert_eq!(task.scratch.memory.size(), 0);
            // The driver offers the batch again without another prefetch.
            let again = run.op.process(0, &Batch::new(rows(&input)), &mut run.local);
            let again = again.expect("an answer");
            assert!(matches!(again, OperatorOutput::NeedMemory { .. }));
            refused_input += 1;
            continue;
        }
        let mut batches = Vec::new();
        loop {
            match run.barrier_step(BarrierKind::Checkpoint).await {
                EmitStep::Batch(batch) => batches.push(batch.data().clone()),
                EmitStep::Continue => {}
                EmitStep::NeedMemory { bytes } => {
                    assert!(bytes > 0);
                    let emitted: usize = batches.iter().map(RecordBatch::num_rows).sum();
                    assert_eq!(run.sessions().await.len(), keys.len() - emitted);
                    assert_eq!(run.task().scratch.memory.size(), 0);
                    break;
                }
                EmitStep::Done(_) => {
                    assert_eq!(json_rows(&batches).len(), keys.len());
                    assert!(run.sessions().await.is_empty());
                    assert_eq!(run.task().memory.size(), 0);
                    done += 1;
                    break;
                }
            }
        }
    }
    assert!(refused_input > 0 && done > 0, "{refused_input}, {done}");
}

#[tokio::test]
async fn calls_out_of_order_are_errors() {
    let mut run = Run::new(spec(&backend(), Append)).await;
    let input = rows(&[row("a", 1, 5, 5)]);
    assert!(run.try_push(input.clone(), 1).await.is_err(), "no epoch");
    run.begin(NEVER, NEVER).await;
    let batch = Batch::new(input);
    let early = run.op.process(0, &batch, &mut run.local);
    assert!(early.is_err(), "no prefetch");
    let prefetch = run.op.prefetch(0, &batch, 1, &mut run.local).await;
    prefetch.expect("a prefetch");
    let frame = |epoch| {
        EmitTrigger::Barrier(BarrierFrame {
            epoch: EpochId(epoch),
            kind: BarrierKind::EpochOnly,
        })
    };
    assert!(run.emit(frame(1)).await.is_err(), "inside a batch");
    run.op.process(0, &batch, &mut run.local).expect("a batch");
    assert!(run.emit(frame(9)).await.is_err(), "another epoch");
}

#[test]
fn a_spec_that_does_not_fit_is_refused() {
    let good = spec(&backend(), Append);
    assert!(SessionAggregate::new(good.clone()).is_ok());
    let mut no_types = good.clone();
    no_types.key_types.clear();
    let mut outside = good.clone();
    outside.session = 2;
    let mut not_a_window = good.clone();
    not_a_window.session = 0;
    let mut alone = good;
    alone.aggregate.group_by = vec![1];
    alone.key_types.remove(0);
    alone.session = 0;
    for (name, spec) in [
        ("no key types", no_types),
        ("no such key", outside),
        ("a string for a session", not_a_window),
        ("no other key", alone),
    ] {
        assert!(SessionAggregate::new(spec).is_err(), "{name}");
    }
}

#[test]
fn keys_the_state_cannot_tell_apart_are_refused() {
    let collated: DataType = "string collate utf8_lcase".parse().expect("a type");
    let mut by_collated = spec(&backend(), Append);
    let mut fields = by_collated.aggregate.input.fields().to_vec();
    fields[0] = Arc::new(collated.to_arrow_field("k", true));
    by_collated.aggregate.input = Arc::new(Schema::new(fields));
    by_collated.key_types[0] = collated;
    let mut by_map = spec(&backend(), Append);
    by_map.aggregate.unsorted_map_keys_from = 0;
    for spec in [by_collated, by_map] {
        let refused = SessionAggregate::new(spec).map(|_| ());
        assert_eq!(
            refused.expect_err("refused").error_class(),
            krishiv_common::error::ErrorClass::KrishivUnsupportedFeature
        );
    }
}

/// The stored form, byte by byte. A change here needs a new format version and a reader for this one.
#[tokio::test]
async fn the_stored_bytes_are_format_version_1() {
    let mut run = Run::new(spec(&backend(), Append)).await;
    // `k1` is the version of the key bytes.
    assert_eq!(run.op.names, ["session.k1", "session_expiry_index.k1"]);
    run.epoch((NEVER, 0), &[row("a", 1, 5, 7)], BarrierKind::Checkpoint)
        .await;
    let groups = 0..KEY_GROUPS;
    let task = run.task();
    let sessions = contents(&task.sessions, task.handle.as_ref(), &groups).await;
    let index = contents(&task.index, task.handle.as_ref(), &groups).await;
    let key: ArrayRef = Arc::new(StringArray::from(vec!["a"]));
    let norm = run.op.encoder.encode(&[Arc::clone(&key)], 1).expect("norm");
    let norm: Vec<u8> = norm.first().expect("a key").clone();
    let group = run.op.encoder.key_groups(&[key], 1).expect("a group")[0];
    let group = group.to_be_bytes();
    // 1,000,000 and 6,000,000 microseconds with the sign bit turned, so that they sort.
    let start = [0x80, 0, 0, 0, 0, 0x0f, 0x42, 0x40];
    let end = [0x80, 0, 0, 0, 0, 0x5b, 0x8d, 0x80];
    let (found, value) = sessions.first_key_value().expect("a session");
    assert_eq!(sessions.len(), 1);
    assert_eq!(found[..], [&group[..], &[0, 6], &norm, &start].concat());
    // No TTL, the schema id, version 1, the end as it is, the state row.
    assert_eq!(value[..12], [0, 0, 0, 1, 0, 0, 0, 0, 0, 0x5b, 0x8d, 0x80]);
    let mut state = Vec::new();
    let partial = (run.op.keyed)
        .partial(&Batch::new(rows(&[row("a", 1, 5, 7)])), &mut |_| true)
        .expect("a state row")
        .expect("no limit");
    encode_row(partial.columns(), 0, &mut state).expect("a state row");
    assert_eq!(value[12..], state);
    let (found, value) = index.first_key_value().expect("an index entry");
    assert_eq!(index.len(), 1);
    assert_eq!(
        found[..],
        [&group[..], &[0, 7], &end, &norm, &start].concat()
    );
    // No TTL, the size class of the session's value.
    assert_eq!(value[..], [0, size_class(12 + state.len())]);
}

#[test]
fn a_size_class_is_the_next_power_of_two() {
    for (len, class) in [
        (0, 0),
        (1, 0),
        (2, 1),
        (3, 2),
        (4, 2),
        (5, 3),
        (1 << 20, 20),
    ] {
        assert_eq!(size_class(len), class, "{len}");
        assert!(indexed_size(&index_value(len)).expect("a size") >= len);
    }
    assert_eq!(size_class((1 << 20) + 1), 21);
}

#[tokio::test]
async fn a_damaged_index_value_is_an_error_and_reserves_nothing() {
    // Empty, cut short, too long, with a TTL, classes no session has, and one too small for the session.
    let damaged: [&'static [u8]; 7] =
        [&[], &[0], &[0, 5, 0], &[9, 5], &[0, 41], &[0, 255], &[0, 3]];
    for value in damaged {
        let mut run = Run::new(spec(&backend(), Append)).await;
        run.begin(NEVER, 6).await;
        run.push(&[row("a", 1, 5, 5)]).await;
        let key = run.sessions().await.remove(0).key;
        let key = index_key(run.op.index.slot, &key[..key.len() - 8], seconds(1, 6));
        let table = &mut run.task().index;
        table.overlay.put(key, Bytes::from_static(value));
        let frame = BarrierFrame {
            epoch: EpochId(1),
            kind: BarrierKind::EpochOnly,
        };
        let closed = run.emit(EmitTrigger::Barrier(frame)).await;
        assert!(closed.is_err(), "{value:?}");
        assert_eq!(run.task().scratch.memory.size(), 0, "{value:?}");
    }
}

/// Both states are in one snapshot, and a checkpoint of an epoch that changed nothing names the last one again.
#[tokio::test]
async fn a_checkpoint_has_one_snapshot_and_an_idle_epoch_writes_none() {
    for output in [Append, Complete] {
        let mut run = Run::new(spec(&backend(), output)).await;
        run.begin(NEVER, 0).await;
        run.push(&[row("a", 1, 5, 1)]).await;
        let first = run.barrier(BarrierKind::Checkpoint).await.snapshots;
        let first = first.expect("snapshots");
        assert_eq!(first.len(), 1);
        run.begin(0, 3).await;
        // A late row changes no state either.
        run.push(&[row("a", -9, 5, 1)]).await;
        let idle = run.barrier(BarrierKind::Checkpoint).await.snapshots;
        assert_eq!(idle.as_ref(), Some(&first), "{output:?}");
        let (_, mut run) = {
            run.begin(3, 3).await;
            run.checkpoint_and_restart(output).await
        };
        assert_eq!(run.bounds().await, [(1, 6)], "{output:?}");
    }
}

/// `collect_list(v) AS l`.
fn lists(output: SessionOutput) -> SessionAggregateSpec {
    let int = arrow_schema::DataType::Int32;
    let list = AggregateExpr::new(AggregateFunction::CollectList, 2, int, "l");
    spec_of(&backend(), vec![list], output)
}

#[tokio::test]
async fn a_session_that_grows_in_place_gets_a_new_size_in_the_index() {
    let mut run = Run::new(lists(Append)).await;
    let class = |session: &Stored| size_class(session.value.len());
    run.epoch((NEVER, 0), &[row("a", 1, 5, 7)], BarrierKind::Checkpoint)
        .await;
    // `sessions` compares each index entry with the size of its session.
    let small = class(&run.sessions().await[0]);
    let more = vec![row("a", 1, 5, 7); 1_000];
    run.epoch((0, 0), &more, BarrierKind::Checkpoint).await;
    let sessions = run.sessions().await;
    assert_eq!((sessions.len(), sessions[0].bounds), (1, seconds(1, 6)));
    assert!(class(&sessions[0]) > small);
    let closed = run.epoch((0, 6), &[], BarrierKind::Checkpoint).await;
    assert_eq!(closed[0]["l"].as_array().map(Vec::len), Some(1_001));
}

/// All the scans of a wave end with their first read, and together they found more than the budget.
#[tokio::test]
async fn a_prefetch_keeps_only_the_keys_that_fit_its_budget() {
    let keys: Vec<String> = (0..SCANS).map(|n| format!("k{n}")).collect();
    let many: Vec<Row<'_>> = (keys.iter())
        .flat_map(|key| (0..1_000).map(move |v| row(key, 1, 5, v)))
        .collect();
    let mut run = Run::new(lists(Append)).await;
    run.epoch((NEVER, 0), &many, BarrierKind::Checkpoint).await;
    let one = STORED_BYTES + run.sessions().await[0].value.len();
    let budget = 4 * one;
    run.begin(0, 0).await;
    let input: Vec<Row<'_>> = keys.iter().map(|key| row(key, 2, 5, 1)).collect();
    let batch = Batch::new(rows(&input));
    let step = run.op.prefetch(0, &batch, budget, &mut run.local).await;
    assert_eq!(step.expect("a prefetch"), PrefetchStep::More);
    let cursor = run.task().cursor.as_ref().expect("a slice");
    let held: usize = (cursor.open.values().flatten())
        .map(|stored| STORED_BYTES + stored.key.len() + stored.value.len())
        .sum();
    assert!(held <= budget, "{held} of {budget}");
    assert!((2..=4).contains(&cursor.open.len()));
    run.push_within(&input, budget).await;
    run.barrier(BarrierKind::Checkpoint).await;
    assert_eq!(run.bounds().await, vec![(1, 7); SCANS]);
}

/// The sessions' handle, which checks at every read that the pool holds the bytes the read returns.
struct Guarded {
    inner: Box<dyn StateHandle>,
    pool: Arc<dyn MemoryPool>,
    /// What the pool held before the step.
    before: usize,
    /// The bytes read.
    read: Arc<AtomicUsize>,
}

impl StateHandle for Guarded {
    fn multi_get<'a>(
        &'a self,
        keys: &'a [KeyRef<'a>],
        at: EpochId,
    ) -> BoxFuture<'a, Result<Vec<Option<Bytes>>>> {
        let held = self.pool.reserved() - self.before;
        let (values, total) = (self.inner.multi_get(keys, at), Arc::clone(&self.read));
        Box::pin(async move {
            let values = values.await?;
            let keys: usize = keys.iter().map(|key| key.0.len()).sum();
            let read = keys + values.iter().flatten().map(Bytes::len).sum::<usize>();
            assert!(read <= held, "read {read} bytes and held {held}");
            total.fetch_add(read, Ordering::SeqCst);
            Ok(values)
        })
    }

    fn scan_range<'a>(
        &'a self,
        from: KeyRef<'a>,
        to: KeyRef<'a>,
        at: EpochId,
    ) -> BoxStream<'a, Result<(Bytes, Bytes)>> {
        self.inner.scan_range(from, to, at)
    }

    fn put(&mut self, key: Bytes, value: Bytes) {
        self.inner.put(key, value);
    }

    fn delete(&mut self, key: Bytes) {
        self.inner.delete(key);
    }

    fn delete_range(&mut self, from: KeyRef<'_>, to: KeyRef<'_>) {
        self.inner.delete_range(from, to);
    }

    fn buffered_bytes(&self) -> usize {
        self.inner.buffered_bytes()
    }

    fn flush(&mut self) -> BoxFuture<'_, Result<()>> {
        self.inner.flush()
    }

    fn commit_epoch(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<StateSnapshot>> {
        self.inner.commit_epoch(epoch)
    }

    fn release(&mut self, through: EpochId) -> BoxFuture<'_, ()> {
        self.inner.release(through)
    }
}

/// Any handle, to stand in for one that is moved.
async fn unopened() -> Box<dyn StateHandle> {
    let op = SessionAggregate::new(spec(&backend(), Append)).expect("an operator");
    open_state(
        op.spec.backend.as_ref(),
        &context(None, 0..1),
        op.spec.operator,
        &op.spec.layout,
        None,
    )
    .await
    .expect("a state handle")
}

/// Small sessions, then large ones, all committed: the pool holds what a step reads when the state is asked for it, by
/// the sizes in the index, and a step the pool refuses reads nothing.
#[tokio::test]
async fn a_barrier_holds_the_memory_of_the_sessions_before_it_reads_them() {
    const LARGE: usize = 65_000;
    for (small, limit) in [
        (600, None),
        (600, Some(200 << 10)),
        (0, None),
        (0, Some(200 << 10)),
        (0, Some(32 << 10)),
    ] {
        let at = format!("{small} small, {limit:?}");
        let op = SessionAggregate::new(spec(&backend(), Append)).expect("an operator");
        let ctx = context(limit, 0..KEY_GROUPS);
        let mut local = op.local_state(&ctx).await.expect("a task");
        let task = task_of(&mut local).expect("the task");
        let pool = Arc::clone(ctx.exec.query().pool());
        let read = Arc::new(AtomicUsize::new(0));
        for n in 0..small + 200 {
            let start = i64::try_from(n).expect("a time") * 10;
            let bounds = seconds(start, start + 5);
            let mut value = value_header(op.sessions, bounds.end);
            value.resize(if n < small { 30 } else { LARGE }, 0);
            let prefix = encode_key(key_group(0).expect("a group"), op.sessions.slot, &[7]);
            let index = index_key(op.index.slot, &prefix, bounds);
            task.handle.put(index, index_value(value.len()));
            let key = session_key(&prefix, bounds.start);
            task.handle.put(key, value.into());
        }
        let committed = task.handle.commit_epoch(EpochId(1)).await;
        committed.expect("a commit");
        task.watermark.for_eviction_us = 10_000 * SECOND;
        task.emission = Some(op.emission(task).expect("an emission"));
        let wave = read_wave(&task.index, task.handle.as_ref(), task.emission.as_ref()).await;
        let wave = wave.expect("index entries");
        // From here on only the sessions are read.
        let inner = std::mem::replace(&mut task.handle, unopened().await);
        task.handle = Box::new(Guarded {
            inner,
            before: pool.reserved(),
            pool,
            read: Arc::clone(&read),
        });
        let closed = read_closed(task, &wave).await.expect("an answer");
        let held = task.scratch.memory.size();
        let read = read.load(Ordering::SeqCst);
        let Some(closed) = closed else {
            // Not even one fits.
            assert!(limit.is_some_and(|limit| limit < LARGE), "{at}");
            assert!(task.scratch.refused >= LARGE, "{at}");
            assert_eq!((held, read), (0, 0), "{at}");
            continue;
        };
        let given: usize = closed.iter().map(|(k, v)| k.len() + v.len()).sum();
        assert!(!closed.is_empty() && given == read, "{at}: {given}, {read}");
        // The step goes on with them, so their memory is still held.
        assert!(given <= held, "{at}: {given} of {held}");
        assert!(held <= limit.unwrap_or(STEP_BYTES), "{at}: {held}");
        assert!(closed.len() < small + 200, "{at}");
        if limit.is_none() {
            assert!(closed.len() > small, "{at}: {}", closed.len());
        }
    }
}

/// Without a watermark the operator's view is 0, as it is before the first event of a query that has one.
#[tokio::test]
async fn only_a_query_with_a_watermark_has_late_rows() {
    let input = [row("a", -20, 5, 1), row("b", -5, 5, 2), row("c", -4, 5, 4)];
    for (watermark, late, expected) in [
        (
            false,
            0,
            vec![
                session("a", -20, -15, 1, 1),
                session("b", -5, 0, 1, 2),
                session("c", -4, 1, 1, 4),
            ],
        ),
        (true, 2, vec![session("c", -4, 1, 1, 4)]),
    ] {
        let mut spec = spec(&backend(), Complete);
        spec.watermark = watermark;
        let mut run = Run::new(spec).await;
        let found = run.epoch((0, 0), &input, BarrierKind::EpochOnly).await;
        assert_eq!(found, normal(expected), "{watermark}");
        let found: u64 = run.late().iter().map(|late| late.rows).sum();
        assert_eq!(found, late, "{watermark}");
    }
    // Append mode could never emit.
    let mut spec = spec(&backend(), Append);
    spec.watermark = false;
    assert!(SessionAggregate::new(spec).is_err());
}

#[tokio::test]
async fn a_damaged_value_is_an_error() {
    let damaged: [&'static [u8]; 8] = [
        &[],
        &[9, 0, 0, 1, 0, 0, 0, 0, 0, 0x5b, 0x8d, 0x80],
        // A schema the state does not have.
        &[0, 0, 9, 1, 0, 0, 0, 0, 0, 0x5b, 0x8d, 0x80],
        // Another version, an end cut short, one before the start, no state row, a damaged one.
        &[0, 0, 0, 2, 0, 0, 0, 0, 0, 0x5b, 0x8d, 0x80],
        &[0, 0, 0, 1, 0, 0, 0],
        &[0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0],
        &[0, 0, 0, 1, 0, 0, 0, 0, 0, 0x5b, 0x8d, 0x80],
        &[
            0, 0, 0, 1, 0, 0, 0, 0, 0, 0x5b, 0x8d, 0x80, 0xff, 0xff, 0xff,
        ],
    ];
    for value in damaged {
        let mut run = Run::new(spec(&backend(), Append)).await;
        let input = [row("a", 1, 5, 5)];
        run.epoch((NEVER, 0), &input, BarrierKind::EpochOnly).await;
        let key = run.sessions().await.remove(0).key;
        let table = &mut run.task().sessions;
        table.overlay.put(key.clone(), Bytes::from_static(value));
        run.begin(0, 6).await;
        assert!(run.try_push(rows(&input), 1).await.is_err(), "{value:?}");
        // The barrier reads the same value through the index.
        let mut run = Run::new(spec(&backend(), Append)).await;
        run.begin(NEVER, 6).await;
        run.push(&input).await;
        let table = &mut run.task().sessions;
        table.overlay.put(key, Bytes::from_static(value));
        let frame = BarrierFrame {
            epoch: EpochId(1),
            kind: BarrierKind::EpochOnly,
        };
        let closed = run.emit(EmitTrigger::Barrier(frame)).await;
        assert!(closed.is_err(), "{value:?}");
    }
}

#[tokio::test]
async fn an_index_entry_without_its_session_is_an_error() {
    let mut run = Run::new(spec(&backend(), Append)).await;
    run.begin(NEVER, 6).await;
    run.push(&[row("a", 1, 5, 5)]).await;
    let key = run.sessions().await.remove(0).key;
    run.task().sessions.overlay.delete(key);
    let frame = BarrierFrame {
        epoch: EpochId(1),
        kind: BarrierKind::EpochOnly,
    };
    assert!(run.emit(EmitTrigger::Barrier(frame)).await.is_err());
}

#[tokio::test]
async fn only_append_asks_for_an_epoch_without_data() {
    for (output, expected) in [
        (Append, NoDataEpoch::OnWatermarkAdvance),
        (Complete, NoDataEpoch::Never),
    ] {
        let op = SessionAggregate::new(spec(&backend(), output)).expect("an operator");
        assert_eq!(op.no_data_epoch(), expected);
    }
}

/// A generated row: its key, time, gap and value.
type Generated = (Option<u8>, Option<i64>, Option<i64>, Option<i32>);

/// A generated epoch.
#[derive(Debug, Clone)]
struct Epoch {
    batches: Vec<Vec<Generated>>,
    /// How far the watermark moves, in seconds.
    advance: i64,
    checkpoint: bool,
    restart: bool,
    /// The prefetch budget.
    budget: usize,
}

fn epochs() -> impl Strategy<Value = Vec<Epoch>> {
    let row = (
        proptest::option::weighted(0.9, 0u8..4),
        proptest::option::weighted(0.95, -20_i64..80),
        proptest::option::weighted(0.95, -1_i64..12),
        proptest::option::weighted(0.8, any::<i32>()),
    );
    let batches = prop::collection::vec(prop::collection::vec(row, 0..12), 0..4);
    let epoch = (
        batches,
        0_i64..15,
        any::<bool>(),
        any::<bool>(),
        prop_oneof![Just(1_usize), Just(1 << 20)],
    );
    let epoch = epoch.prop_map(|(batches, advance, checkpoint, restart, budget)| Epoch {
        batches,
        advance,
        checkpoint,
        restart,
        budget,
    });
    prop::collection::vec(epoch, 1..8)
}

/// A session of the reference: its key, start, end, count and sum.
type Reference = (Option<String>, i64, i64, i64, Option<i64>);

/// Adds one row to the sessions it overlaps or touches.
fn add_to_reference(
    open: &mut Vec<Reference>,
    key: Option<String>,
    t: i64,
    gap: i64,
    v: Option<i32>,
) {
    let mut merged: Reference = (key, t, t + gap, 1, v.map(i64::from));
    // The window meets a session or not by its own ends: two sessions never touch each other.
    let (start, end) = (t, t + gap);
    open.retain(|(key, from, to, count, sum)| {
        if *key != merged.0 || *from > end || *to < start {
            return true;
        }
        merged.1 = merged.1.min(*from);
        merged.2 = merged.2.max(*to);
        merged.3 += count;
        merged.4 = match (merged.4, *sum) {
            (Some(a), Some(b)) => Some(a + b),
            (a, b) => a.or(b),
        };
        false
    });
    open.push(merged);
}

/// Compares the operator with one row at a time over a list of sessions.
fn check_against_the_reference(
    output: SessionOutput,
    epochs: &[Epoch],
) -> std::result::Result<(), TestCaseError> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .map_err(|error| TestCaseError::fail(error.to_string()))?;
    runtime.block_on(async {
        let mut run = Run::new(spec(&backend(), output)).await;
        let mut open: Vec<Reference> = Vec::new();
        let mut late_at = NEVER;
        let mut now = -20;
        for epoch in epochs {
            now += epoch.advance;
            run.begin(late_at, now).await;
            let mut late = 0;
            for batch in &epoch.batches {
                let named: Vec<_> = (batch.iter())
                    .map(|&(k, t, gap, v)| (k.map(|k| format!("k{k}")), t, gap, v))
                    .collect();
                let input: Vec<Row<'_>> = (named.iter())
                    .map(|(k, t, gap, v)| (k.as_deref(), *t, *gap, *v))
                    .collect();
                run.push_within(&input, epoch.budget).await;
                for (k, t, gap, v) in named {
                    let (Some(t), Some(gap @ 1..)) = (t, gap) else {
                        continue;
                    };
                    if t + gap <= late_at {
                        late += 1;
                    } else {
                        add_to_reference(&mut open, k, t, gap, v);
                    }
                }
            }
            let found: u64 = run.late().iter().map(|late| late.rows).sum();
            prop_assert_eq!(found, late);
            let closed = |session: &Reference| output == Complete || session.2 <= now;
            let expected = (open.iter().filter(|session| closed(session)))
                .map(|(k, ss, se, c, s)| json!({"k": k, "ss": ss, "se": se, "c": c, "s": s}))
                .collect();
            if output == Append {
                open.retain(|session| session.2 > now);
            }
            let kind = if epoch.checkpoint {
                BarrierKind::Checkpoint
            } else {
                BarrierKind::EpochOnly
            };
            let out = run.barrier(kind).await;
            prop_assert_eq!(json_rows(&out.batches), normal(expected));
            if let Some(snapshots) = out.snapshots
                && epoch.restart
            {
                run = run.restart(snapshots, output).await;
            }
            let mut left: Vec<_> = open.iter().map(|session| (session.1, session.2)).collect();
            left.sort_unstable();
            prop_assert_eq!(run.bounds().await, left);
            late_at = now;
        }
        Ok(())
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn append_matches_the_reference(epochs in epochs()) {
        check_against_the_reference(Append, &epochs)?;
    }

    #[test]
    fn complete_matches_the_reference(epochs in epochs()) {
        check_against_the_reference(Complete, &epochs)?;
    }
}
